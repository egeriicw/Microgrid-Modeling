"""Downloader for the time series of single models (S1-8). No network: the store is the fake of the annual tests."""

from __future__ import annotations

import errno
import hashlib
import threading
import urllib.error
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from microgrid.datasets import oedi, timeseries
from microgrid.datasets.manifest import MANIFEST_NAME, FileEntry, Manifest, read_manifest, write_manifest
from microgrid.datasets.oedi import OediError
from tests.test_datasets_oedi import RES, FakeStore

FOLDER = RES + "timeseries_individual_buildings/by_state/upgrade=0/state=ZZ/"
LOCAL = "hourly/2025/resstock_amy2018_release_1/upgrade=0/state=ZZ/"
IDS = ("2", "7", "10", "31", "100")


def key(model: str, state: str = "ZZ") -> str:
    return f"{FOLDER.replace('state=ZZ', 'state=' + state)}{model}-0.parquet"


@pytest.fixture
def store() -> FakeStore:
    return FakeStore({key(m): f"raw-{m}".encode() * 10 for m in IDS})


@pytest.fixture
def sel() -> oedi.Selection:
    return oedi.select("resstock", "2025_release_1", "amy2018", "ZZ")


def reduce(path: Path, model: str) -> pa.Table:
    assert path.read_bytes() == f"raw-{model}".encode() * 10
    return pa.table({"model_id": [model] * 3, "x": pa.array([1.0, 2.0, float(model)], pa.float32())})


def fetch(sel: oedi.Selection, root: Path, store: FakeStore, **kw) -> timeseries.SeriesResult:
    kw.setdefault("reduce", reduce)
    kw.setdefault("sleep", lambda s: None)
    kw.setdefault("log", lambda _: None)
    return timeseries.download_series(sel, root, opener=store, **kw)


def rows(root: Path) -> list[str]:
    parts = sorted((root / LOCAL).glob("part-*.parquet"))
    return [m for p in parts for m in pq.read_table(p, columns=["model_id"]).column(0).to_pylist()]


# --- listing ---


def test_models_are_listed_in_number_order_across_pages(sel, store) -> None:
    assert list(timeseries.list_models(sel, opener=store)) == ["2", "7", "10", "31", "100"]
    assert store.list_calls > 2


def test_a_state_without_series_names_the_available_ones(store) -> None:
    other = oedi.select("resstock", "2025_release_1", "amy2018", "QQ")
    with pytest.raises(OediError, match="QQ.*ZZ"):
        timeseries.list_models(other, opener=store)


@pytest.mark.parametrize("name", ["abc.parquet", "5-1.parquet", "x/5-0.parquet", "05-0.parquet"])
def test_an_unexpected_file_in_the_listing_is_refused(sel, store, name) -> None:
    store.objects[FOLDER + name] = b"?"
    with pytest.raises(OediError, match="unexpected"):
        timeseries.list_models(sel, opener=store)


def test_an_empty_file_in_the_listing_is_refused(sel, store) -> None:
    store.objects[key("5")] = b""
    with pytest.raises(OediError, match="empty"):
        timeseries.list_models(sel, opener=store)


# --- downloading ---


def test_download_keeps_the_reduced_rows_and_removes_every_raw_file(sel, store, tmp_path) -> None:
    result = fetch(sel, tmp_path, store, batch=2)
    assert (result.downloaded, result.skipped, result.failed, result.complete) == (5, 0, {}, True)
    assert result.bytes_downloaded == sum(map(len, store.objects.values()))
    assert rows(tmp_path) == [m for m in IDS for _ in range(3)]
    left = sorted(p.relative_to(tmp_path).as_posix() for p in tmp_path.rglob("*") if p.is_file())
    assert left == [".manifest.json.lock", *(f"{LOCAL}part-0000{i}.parquet" for i in range(3)), MANIFEST_NAME]
    assert not [p for p in (tmp_path / LOCAL).iterdir() if p.is_dir()]


def test_each_model_has_its_own_row_group_in_the_recorded_order(sel, store, tmp_path) -> None:
    fetch(sel, tmp_path, store, batch=3)
    for part in timeseries.recorded_parts(sel, tmp_path):
        file = pq.ParquetFile(tmp_path / part.path)
        found = [file.read_row_group(i, ["model_id"]).column(0)[0].as_py() for i in range(file.num_row_groups)]
        assert found == [s.model_id for s in part.sources]


def test_the_manifest_records_where_each_model_came_from(sel, store, tmp_path) -> None:
    fetch(sel, tmp_path, store)
    (part,) = timeseries.recorded_parts(sel, tmp_path)
    source = next(s for s in part.sources if s.model_id == "31")
    raw = store.objects[key("31")]
    assert source.url == oedi.STORE_URL + key("31")
    assert (source.size, source.sha256) == (len(raw), hashlib.sha256(raw).hexdigest())
    assert source.etag == hashlib.md5(raw).hexdigest()
    assert len(source.fetched) == 10 and source.fetched[4] == "-"
    entry = read_manifest(tmp_path / MANIFEST_NAME).files[part.path]
    assert entry.sha256 == hashlib.sha256((tmp_path / part.path).read_bytes()).hexdigest()


def test_a_note_on_a_model_is_kept_with_its_source(sel, store, tmp_path) -> None:
    def noting(path: Path, model: str) -> pa.Table:
        table = reduce(path, model)
        return table.replace_schema_metadata({"clock": "x"} | ({"note": "odd"} if model == "2" else {}))

    fetch(sel, tmp_path, store, reduce=noting)
    (part,) = timeseries.recorded_parts(sel, tmp_path)
    assert {s.model_id: s.note for s in part.sources if s.note} == {"2": "odd"}
    metadata = pq.read_schema(tmp_path / part.path).metadata
    assert metadata[b"clock"] == b"x" and b"note" not in metadata


def test_other_manifest_entries_are_kept(sel, store, tmp_path) -> None:
    before = Manifest({"a/b": FileEntry(1, "0" * 64, 2, {"note": "x"})}, extra={"oedi_states": {"s": 1}})
    write_manifest(before, tmp_path / MANIFEST_NAME)
    fetch(sel, tmp_path, store)
    after = read_manifest(tmp_path / MANIFEST_NAME)
    assert after.files["a/b"] == before.files["a/b"] and after.extra["oedi_states"] == {"s": 1}


def test_a_second_run_fetches_nothing(sel, store, tmp_path) -> None:
    fetch(sel, tmp_path, store)
    before = (tmp_path / MANIFEST_NAME).read_bytes()
    store.gets.clear()
    result = fetch(sel, tmp_path, store)
    assert (result.downloaded, result.skipped, store.gets) == (0, 5, [])
    assert (tmp_path / MANIFEST_NAME).read_bytes() == before


def test_limit_takes_the_first_models_and_does_not_claim_the_state_is_complete(sel, store, tmp_path) -> None:
    result = fetch(sel, tmp_path, store, limit=2)
    assert not result.complete and rows(tmp_path) == ["2"] * 3 + ["7"] * 3
    record = timeseries.recorded_state(sel, tmp_path)
    assert record is not None and not record.complete and set(record.models) == set(IDS)
    assert fetch(sel, tmp_path, store).downloaded == 3  # the rest, on top of what is there
    record = timeseries.recorded_state(sel, tmp_path)
    assert record is not None and record.complete


def test_only_the_models_asked_for_are_fetched(sel, store, tmp_path) -> None:
    fetch(sel, tmp_path, store, models=["100", "7"])
    assert sorted(store.gets) == sorted([key("7"), key("100")])


def test_a_model_the_store_does_not_have_is_refused_before_anything_is_fetched(sel, store, tmp_path) -> None:
    with pytest.raises(OediError, match="999"):
        fetch(sel, tmp_path, store, models=["7", "999"])
    assert store.gets == [] and list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("kw", [{"limit": 0}, {"workers": 0}, {"workers": 99}, {"batch": 0}, {"models": []}])
def test_senseless_options_are_refused(sel, store, tmp_path, kw) -> None:
    with pytest.raises(OediError):
        fetch(sel, tmp_path, store, **kw)


def test_a_run_that_is_cut_off_keeps_its_finished_parts_and_resumes(sel, store, tmp_path) -> None:
    def cut(path: Path, model: str) -> pa.Table:
        if model == "31":
            raise KeyboardInterrupt
        return reduce(path, model)

    with pytest.raises(KeyboardInterrupt):
        fetch(sel, tmp_path, store, reduce=cut, batch=2, workers=1)
    assert sorted(set(rows(tmp_path))) == ["2", "7"]
    record = timeseries.recorded_state(sel, tmp_path)
    assert record is not None and not record.complete
    result = fetch(sel, tmp_path, store, batch=2)
    assert (result.downloaded, result.skipped, result.complete) == (3, 2, True)
    assert sorted(rows(tmp_path), key=int) == [m for m in IDS for _ in range(3)]


def test_what_a_killed_run_left_is_cleared_and_nothing_else(sel, store, tmp_path) -> None:
    raw = tmp_path / LOCAL / timeseries.RAW_FOLDER
    raw.mkdir(parents=True)
    (raw / "7-0.parquet").write_bytes(b"half reduced")
    (raw / f".7-0.parquet.{'a' * 32}.part").write_bytes(b"half")
    (tmp_path / LOCAL / "part-00000.parquet").write_bytes(b"written but never recorded")
    (tmp_path / LOCAL / "notes.txt").write_text("a person's file")
    fetch(sel, tmp_path, store)
    assert not raw.exists() and (tmp_path / LOCAL / "notes.txt").exists()
    assert set(rows(tmp_path)) == set(IDS)


def test_a_file_that_is_not_ours_in_the_raw_folder_is_kept(sel, store, tmp_path) -> None:
    raw = tmp_path / LOCAL / timeseries.RAW_FOLDER
    raw.mkdir(parents=True)
    (raw / "mine.txt").write_text("x")
    fetch(sel, tmp_path, store)
    assert (raw / "mine.txt").exists()


def test_a_part_that_is_gone_is_fetched_again(sel, store, tmp_path) -> None:
    fetch(sel, tmp_path, store, batch=2)
    (tmp_path / LOCAL / "part-00001.parquet").unlink()
    result = fetch(sel, tmp_path, store, batch=2)
    assert (result.downloaded, result.complete) == (2, True)
    assert sorted(rows(tmp_path), key=int) == [m for m in IDS for _ in range(3)]


def test_a_part_that_was_changed_stops_the_run(sel, store, tmp_path) -> None:
    fetch(sel, tmp_path, store)
    (tmp_path / LOCAL / "part-00000.parquet").write_bytes(b"changed")
    with pytest.raises(OediError, match="changed"):
        fetch(sel, tmp_path, store)


def test_a_model_the_store_has_since_replaced_stops_the_run(sel, store, tmp_path) -> None:
    fetch(sel, tmp_path, store)
    store.objects[key("7")] = b"raw-7" * 11
    with pytest.raises(OediError, match="7.*replaced|replaced.*7"):
        fetch(sel, tmp_path, store)


# --- failures ---


class Flaky(FakeStore):
    """Fails the first ``times`` GETs of every object."""

    def __init__(self, objects: dict[str, bytes], times: int, code: int = 503) -> None:
        super().__init__(objects)
        self.times, self.code, self.lock = times, code, threading.Lock()

    def __call__(self, url: str):
        if "?" not in url:
            name = url.removeprefix(oedi.STORE_URL)
            with self.lock:
                self.gets.append(name)
                n = self.gets.count(name)
            if n <= self.times:
                raise urllib.error.HTTPError(url, self.code, "slow down", None, None)  # type: ignore[arg-type]
            self.gets.pop()
        return super().__call__(url)


def test_a_passing_fault_is_retried_with_growing_waits(sel, store, tmp_path) -> None:
    waits: list[float] = []
    flaky = Flaky({key("7"): store.objects[key("7")]}, times=2)
    assert fetch(sel, tmp_path, flaky, sleep=waits.append).complete
    assert len(waits) == 2 and waits[1] > waits[0] > 0


def test_a_missing_file_is_not_retried_and_does_not_stop_the_others(sel, store, tmp_path) -> None:
    store.fail[key("10")] = 404
    result = fetch(sel, tmp_path, store)
    assert list(result.failed) == ["10"] and "404" in result.failed["10"]
    assert store.gets.count(key("10")) == 1
    assert not result.complete and result.downloaded == 4


def test_a_truncated_answer_is_never_reduced(sel, store, tmp_path) -> None:
    store.served[key("10")] = b"raw-10"
    result = fetch(sel, tmp_path, store)
    assert "truncated" in result.failed["10"] and "10" not in rows(tmp_path)


def test_a_model_that_cannot_be_reduced_is_reported_and_left_out(sel, store, tmp_path) -> None:
    def picky(path: Path, model: str) -> pa.Table:
        if model == "10":
            raise ValueError("odd file")
        return reduce(path, model)

    result = fetch(sel, tmp_path, store, reduce=picky)
    assert result.failed == {"10": "odd file"} and not result.complete
    assert not (tmp_path / LOCAL / timeseries.RAW_FOLDER).exists()


def test_a_batch_that_fails_as_a_whole_does_not_keep_the_next_ones_from_being_fetched(sel, store, tmp_path) -> None:
    for m in IDS[:2]:
        store.fail[key(m)] = 404
    result = fetch(sel, tmp_path, store, batch=2)
    assert sorted(result.failed) == ["2", "7"] and (result.downloaded, result.not_tried) == (3, 0)


def test_when_every_model_fails_the_result_lists_them_all(sel, store, tmp_path) -> None:
    for m in IDS:
        store.fail[key(m)] = 404
    result = fetch(sel, tmp_path, store, batch=2)
    assert set(result.failed) == set(IDS) and result.downloaded == 0 and not result.complete


def test_the_run_ends_early_without_an_error_when_the_store_is_out_of_reach(sel, store, tmp_path) -> None:
    for m in IDS:
        store.fail[key(m)] = 503
    result = fetch(sel, tmp_path, store, batch=2)
    assert sorted(result.failed) == ["2", "7"] and result.not_tried == 3 and not result.complete


def test_settings_details_and_facts_are_recorded(sel, store, tmp_path) -> None:
    def detailed(path: Path, model: str) -> pa.Table:
        return reduce(path, model).replace_schema_metadata({"details": '{"x": 1.5}'} if model == "2" else {})

    facts = {m: {"place": f"p{m}"} for m in IDS}
    fetch(sel, tmp_path, store, reduce=detailed, models=["2", "7"], settings={"limit": 1.0}, facts=facts)
    (part,) = timeseries.recorded_parts(sel, tmp_path)
    assert part.settings == {"limit": 1.0} and [s.details for s in part.sources] == [{"x": 1.5}, {}]
    assert timeseries.recorded_facts(sel, tmp_path) == {"2": {"place": "p2"}, "7": {"place": "p7"}}
    assert b"details" not in (pq.read_schema(tmp_path / part.path).metadata or {})
    fetch(sel, tmp_path, store, reduce=detailed, facts=facts)
    assert timeseries.recorded_facts(sel, tmp_path) == facts


def test_an_error_that_is_not_about_one_model_stops_the_run(sel, store, tmp_path) -> None:
    def wrong_clock(path: Path, model: str) -> pa.Table:
        raise RuntimeError("another clock")

    with pytest.raises(RuntimeError, match="another clock"):
        fetch(sel, tmp_path, store, reduce=wrong_clock)
    assert rows(tmp_path) == [] and not (tmp_path / LOCAL / timeseries.RAW_FOLDER).exists()


def test_a_full_disk_stops_the_run(sel, store, tmp_path) -> None:
    def full(path: Path, model: str) -> pa.Table:
        raise OSError(errno.ENOSPC, "No space left on device")

    with pytest.raises(OSError, match="No space"):
        fetch(sel, tmp_path, store, reduce=full)


def test_too_little_disk_space_is_refused_before_fetching(sel, store, tmp_path, monkeypatch) -> None:
    monkeypatch.setattr(timeseries, "_free_bytes", lambda root: 10)
    with pytest.raises(OediError, match="disk space"):
        fetch(sel, tmp_path, store)
    assert store.gets == []


def test_two_runs_on_one_state_do_not_mix(sel, store, tmp_path) -> None:
    seen: list[str] = []

    def nested(path: Path, model: str) -> pa.Table:
        if not seen:
            seen.append(model)
            with pytest.raises(OediError, match="another run"):
                fetch(sel, tmp_path, store)
        return reduce(path, model)

    assert fetch(sel, tmp_path, store, reduce=nested, workers=1).complete


def test_an_unreadable_record_is_an_error(sel, store, tmp_path) -> None:
    fetch(sel, tmp_path, store)
    manifest = read_manifest(tmp_path / MANIFEST_NAME)
    manifest.extra["oedi_hourly"][LOCAL] = {"complete": "yes"}
    write_manifest(manifest, tmp_path / MANIFEST_NAME)
    with pytest.raises(OediError, match="unreadable"):
        timeseries.recorded_state(sel, tmp_path)
