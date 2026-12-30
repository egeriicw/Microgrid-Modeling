"""Security review of stage 1: the downloaders and the hourly reducer. Each test fails until its finding is fixed.

Local only: the store is a fake, and every file is made here. See docs/security/s1-security-review.md.
"""

from __future__ import annotations

import http.client
import io
import urllib.error
import urllib.request

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from microgrid.datasets import oedi
from microgrid.profiles import ProfileError
from microgrid.profiles.reduce import HourlyReducer, annual_fields
from tests.test_datasets_timeseries import LOCAL, fetch, sel, store  # noqa: F401  (fixtures)

MB = 1 << 20


def test_a_part_file_is_not_written_through_a_link(sel, store, tmp_path) -> None:  # noqa: F811
    """S1-SEC-04: the temporary name of a part is known in advance and is opened without O_EXCL or O_NOFOLLOW."""
    root, victim = tmp_path / "data", tmp_path / "victim.txt"
    (root / LOCAL).mkdir(parents=True)
    victim.write_bytes(b"precious")
    (root / LOCAL / ".part-00000.parquet.part").symlink_to(victim)
    try:
        fetch(sel, root, store)
    except oedi.OediError:
        pass  # refusing is fine
    assert victim.read_bytes() == b"precious"


def test_the_folder_of_raw_files_is_not_followed_out_of_the_data_root(sel, store, tmp_path) -> None:  # noqa: F811
    """S1-SEC-04: raw.tmp may be a link; files with a raw file's name are then deleted where it leads."""
    root, elsewhere = tmp_path / "data", tmp_path / "elsewhere"
    (root / LOCAL).mkdir(parents=True)
    elsewhere.mkdir()
    (elsewhere / "2-0.parquet").write_text("precious")
    (root / LOCAL / "raw.tmp").symlink_to(elsewhere)
    try:
        fetch(sel, root, store)
    except (oedi.OediError, OSError):
        pass
    assert (elsewhere / "2-0.parquet").exists()


def test_a_redirect_to_another_host_is_refused() -> None:
    """S1-SEC-05: only the scheme of a redirect is checked, not where it leads."""
    request = urllib.request.Request(oedi.STORE_URL + "x")
    handler = oedi._HttpsOnlyRedirects()
    with pytest.raises(urllib.error.HTTPError):
        handler.redirect_request(request, None, 302, "Found", http.client.HTTPMessage(), "https://other.invalid/x")


def test_a_listing_is_read_up_to_a_limit() -> None:
    """S1-SEC-03: the answer to a listing is read whole, whatever its size."""
    asked: list[int | None] = []

    class Endless(io.BytesIO):
        def read(self, size: int | None = -1) -> bytes:
            asked.append(size)
            return b"<"

    with pytest.raises(oedi.OediError):
        oedi.list_objects("x", opener=lambda url: Endless())
    assert asked and all(n is not None and n > 0 for n in asked)


def test_a_small_file_that_unpacks_to_a_huge_one_is_refused_before_it_is_read(tmp_path) -> None:
    """S1-SEC-03: the number of rows is in the file's footer, but it is only checked once all rows are in memory."""
    fields = annual_fields("resstock", "2025_release_1", "amy2018")
    names = sorted({f for fs in fields.values() for f in fs})
    reducer = HourlyReducer("resstock", "2025_release_1", "amy2018", "DC", {})
    rows, path = 1_000_001, tmp_path / "7-0.parquet"  # a real file has 35,040
    columns = {"bldg_id": pa.array([7] * rows, pa.int64()), "timestamp": pa.array([0] * rows, pa.timestamp("us"))}
    pq.write_table(pa.table(columns | dict.fromkeys(names, pa.array([0.0] * rows))), path, compression="zstd")
    assert path.stat().st_size < MB
    before, held = pa.total_allocated_bytes(), []
    real = pq.ParquetFile.read

    def read(self, *args, **kwargs):
        table = real(self, *args, **kwargs)
        held.append(pa.total_allocated_bytes() - before)
        return table

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(pq.ParquetFile, "read", read)
        with pytest.raises(ProfileError):
            reducer(path, "7")
    assert max(held, default=0) < 100 * MB, f"{path.stat().st_size:,} bytes became {max(held):,} in memory"
