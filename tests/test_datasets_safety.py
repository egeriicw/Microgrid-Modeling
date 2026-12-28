"""Fixes of the first security review in the downloaders and the readers (S1-15). The store is a fake."""

from __future__ import annotations

import http.client
import io
import urllib.error
import urllib.request

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from microgrid.datasets import manifest as manifest_module
from microgrid.datasets import oedi, timeseries
from microgrid.datasets.inspect import inspect_dataset, render_markdown
from microgrid.datasets.manifest import MANIFEST_NAME, read_manifest, write_manifest
from microgrid.profiles import ProfileError
from microgrid.profiles.reduce import HourlyReducer, annual_fields
from microgrid.reference import ReferenceDataError
from microgrid.reference.strict import mapping, read_entries, text
from tests.test_datasets_oedi import COM_ARGS, COUNTIES, com_key, run
from tests.test_datasets_oedi import fetch as fetch_annual
from tests.test_datasets_oedi import store as annual_store  # noqa: F401  (fixture)
from tests.test_datasets_timeseries import IDS, LOCAL, fetch, key, rows, sel, store  # noqa: F401  (fixtures)

PARTS = "0" * 32 + "-2"  # the ETag of a file uploaded in parts: not an MD5


# --- links --------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["raw.tmp", "part-00000.parquet", ".part-00000.parquet.part"])
@pytest.mark.parametrize("dangling", [True, False])
def test_a_link_in_the_states_folder_is_refused_before_anything_is_fetched(sel, store, tmp_path, name, dangling):  # noqa: F811
    root, target = tmp_path / "data", tmp_path / "elsewhere"
    (root / LOCAL).mkdir(parents=True)
    if not dangling:
        target.mkdir()
        (target / "2-0.parquet").write_text("mine")
    (root / LOCAL / name).symlink_to(target)
    with pytest.raises(oedi.OediError, match="is a link"):
        fetch(sel, root, store)
    assert (root / LOCAL / name).is_symlink() and store.gets == []
    assert dangling or (target / "2-0.parquet").read_text() == "mine"


def test_a_part_that_a_killed_run_left_half_written_is_removed(sel, store, tmp_path):  # noqa: F811
    (tmp_path / LOCAL).mkdir(parents=True)
    for name in (".part-00000.parquet.part", f".part-00000.parquet.{'a' * 32}.part"):
        (tmp_path / LOCAL / name).write_bytes(b"half")
    fetch(sel, tmp_path, store)
    assert sorted(p.name for p in (tmp_path / LOCAL).iterdir()) == ["part-00000.parquet"]
    assert set(rows(tmp_path)) == set(IDS)


# --- redirects and listings ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("to", "ok"),
    [
        (oedi.STORE_URL + "y", True),
        ("https://OEDI-data-lake.s3.amazonaws.com:443/y", True),
        ("https://oedi-data-lake.s3.amazonaws.com:8443/y", False),
        ("http://oedi-data-lake.s3.amazonaws.com/y", False),
        ("https://oedi-data-lake.s3.amazonaws.com.other.invalid/y", False),
        ("https://oedi-data-lake.s3.amazonaws.com@other.invalid/y", False),
        ("https://oedi-data-lake.s3.amazonaws.com:x/y", False),
    ],
)
def test_a_redirect_stays_with_the_store(to, ok, monkeypatch):
    request = urllib.request.Request(oedi.STORE_URL + "x")

    def follow():
        return oedi._HttpsOnlyRedirects().redirect_request(request, None, 302, "", http.client.HTTPMessage(), to)

    answer = io.BytesIO(b"")
    answer.url = to  # type: ignore[attr-defined]
    monkeypatch.setattr(urllib.request, "urlopen", lambda url, timeout: answer)
    if ok:
        assert follow().full_url == to and oedi._urlopen(oedi.STORE_URL + "x") is answer
        return
    with pytest.raises(urllib.error.HTTPError):
        follow()
    with pytest.raises(oedi.OediError, match="redirected"):
        oedi._urlopen(oedi.STORE_URL + "x")


def test_a_page_of_a_listing_that_is_too_long_is_refused(store, monkeypatch):  # noqa: F811
    monkeypatch.setattr(oedi, "MAX_PAGE_BYTES", 100)
    with pytest.raises(oedi.OediError, match="more than 100 bytes"):
        oedi.list_objects(key("2"), opener=store)


# --- how a download was checked -----------------------------------------------------------------------------------------


def test_the_manifest_says_which_annual_files_were_checked_by_size_only(tmp_path, annual_store, capsys):  # noqa: F811
    annual_store.etags[com_key(COUNTIES[0])] = PARTS
    fetch_annual(tmp_path, annual_store)
    found = {
        r.rsplit("/", 1)[-1]: e.extra["store"]["checked"]
        for r, e in read_manifest(tmp_path / MANIFEST_NAME).files.items()
    }
    assert found.pop(f"ZZ_{COUNTIES[0]}_upgrade0.parquet") == "size only" and set(found.values()) == {"md5"}
    before = (tmp_path / MANIFEST_NAME).read_bytes()
    assert fetch_annual(tmp_path, annual_store).downloaded == 0
    assert (tmp_path / MANIFEST_NAME).read_bytes() == before  # a second run forgets nothing
    line = "checked on arrival: 5 files by the store's MD5, 1 by size only, 0 not recorded"
    for offline in ([], ["--offline"]):
        assert run(annual_store, *COM_ARGS, "--data-root", str(tmp_path), "--verify", *offline) == 0
        assert line in capsys.readouterr().out
    assert manifest_module.main(["verify", "--data-root", str(tmp_path)]) == 0
    assert line in capsys.readouterr().out


def without_checked(root) -> None:
    """The manifest as it was before this was recorded."""
    path = root / MANIFEST_NAME
    old = read_manifest(path)
    for entry in old.files.values():
        entry.extra.get("store", {}).pop("checked", None)
        for model in entry.extra.get("hourly", {}).get("models", []):
            model.pop("checked", None)
    write_manifest(old, path, root=root)


def test_files_from_before_are_not_recorded_and_are_not_fetched_again(tmp_path, annual_store, capsys):  # noqa: F811
    annual_store.etags[com_key(COUNTIES[0])] = PARTS
    fetch_annual(tmp_path, annual_store)
    without_checked(tmp_path)
    before = (tmp_path / MANIFEST_NAME).read_bytes()
    assert fetch_annual(tmp_path, annual_store).downloaded == 0
    assert (tmp_path / MANIFEST_NAME).read_bytes() == before
    assert run(annual_store, *COM_ARGS, "--data-root", str(tmp_path), "--verify", "--offline") == 0
    assert "0 files by the store's MD5, 0 by size only, 6 not recorded" in capsys.readouterr().out


def test_the_manifest_says_which_hourly_sources_were_checked_by_size_only(sel, store, tmp_path, capsys):  # noqa: F811
    store.etags[key("7")] = store.etags[key("31")] = PARTS
    said: list[str] = []
    fetch(sel, tmp_path, store, log=said.append)
    (part,) = timeseries.recorded_parts(sel, tmp_path)
    assert {s.model_id: s.checked for s in part.sources} == {
        "2": "md5", "7": "size only", "10": "md5", "31": "size only", "100": "md5",
    }  # fmt: skip
    line = "checked on arrival: 3 files by the store's MD5, 2 by size only, 0 not recorded"
    assert any(line in s for s in said)
    assert manifest_module.main(["verify", "--data-root", str(tmp_path)]) == 0
    assert line in capsys.readouterr().out
    without_checked(tmp_path)
    (part,) = timeseries.recorded_parts(sel, tmp_path)
    assert {s.checked for s in part.sources} == {""}
    assert manifest_module.main(["verify", "--data-root", str(tmp_path)]) == 0
    assert "0 by size only, 5 not recorded" in capsys.readouterr().out


# --- files that are too large -------------------------------------------------------------------------------------------


def test_a_model_file_with_too_much_in_it_is_refused_before_it_is_read(tmp_path, monkeypatch):
    path = tmp_path / "7-0.parquet"
    pq.write_table(pa.table({"bldg_id": [7], "timestamp": pa.array([0], pa.timestamp("us")), "x": ["a" * 5000]}), path)
    monkeypatch.setattr("microgrid.profiles.reduce.MAX_BYTES", 1000)
    monkeypatch.setattr(pq.ParquetFile, "read", lambda *a, **k: pytest.fail("it was read"))
    with pytest.raises(ProfileError, match="7-0.parquet.*bytes"):
        HourlyReducer("resstock", "2025_release_1", "amy2018", "DC", {})(path, "7")


def test_a_refused_value_is_shortened(tmp_path):
    deep: list = ["x" * 50] * 50
    for _ in range(12):
        deep = [deep] * 50  # written out in full: more than any memory holds
    for raw in (deep, {"a": deep}, "x" * 10**6, 10**400):
        with pytest.raises(ReferenceDataError) as refused:
            text([raw], "here")
        assert len(str(refused.value)) < 500
    with pytest.raises(ReferenceDataError) as refused:
        mapping({f"{'k' * 1000}{i}": 1 for i in range(1000)}, "here", ("a",))
    assert len(str(refused.value)) < 500 and "kkk" in str(refused.value)
    with pytest.raises(ReferenceDataError, match="'short'"):
        mapping("short", "here", ("a",))
    path = tmp_path / "x.yaml"
    path.write_text(f"{'k' * 900}: 1\n{'k' * 900}: 2\n")
    with pytest.raises(ReferenceDataError) as refused:
        read_entries(path, 1, "places")
    assert len(str(refused.value)) < 600 and "written twice" in str(refused.value)


# --- the inspection report ----------------------------------------------------------------------------------------------


def test_the_inspection_report_does_not_say_where_the_data_is(tmp_path):
    root = tmp_path / "owner-name" / "data"
    (root / "input").mkdir(parents=True)
    (root / "input/a.txt").write_text("x")
    rep = inspect_dataset(root)
    assert rep["data_root"] == rep["layout"]["root"] == "<data root>"
    assert "owner-name" not in str(rep) + render_markdown(rep)


@pytest.mark.parametrize("column", ["bldg_id", "timestamp", "out.electricity.total.energy_consumption..kwh"])
def test_a_long_text_repeated_in_every_row_is_refused_before_it_is_read(tmp_path, monkeypatch, column):
    """Stored once and named in every row, it takes no room in the file, and all the memory once it is read."""
    fields = annual_fields("resstock", "2025_release_1", "amy2018")
    columns = {n: pa.array([0.0] * 9) for fs in fields.values() for n in fs}
    columns |= {"bldg_id": pa.array([7] * 9), "timestamp": pa.array([0] * 9, pa.timestamp("us"))}
    assert column in columns
    path = tmp_path / "7-0.parquet"
    pq.write_table(pa.table(columns | {column: ["a" * 5000] * 9}), path)
    monkeypatch.setattr(pq.ParquetFile, "read", lambda *a, **k: pytest.fail("it was read"))
    with pytest.raises(ProfileError, match=f"{column} holds string"):
        HourlyReducer("resstock", "2025_release_1", "amy2018", "DC", {})(path, "7")
