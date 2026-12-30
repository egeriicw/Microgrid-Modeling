"""Independent review of S1-8: the downloader on a fake store. Tests marked DEFECT in their docstring fail until fixed."""

from __future__ import annotations

import threading
from pathlib import Path

import pyarrow as pa
import pytest

from microgrid.datasets import oedi, timeseries
from tests.test_datasets_oedi import FakeStore
from tests.test_datasets_timeseries import FOLDER, IDS, LOCAL, fetch, key, reduce, rows


@pytest.fixture
def store() -> FakeStore:
    return FakeStore({key(m): f"raw-{m}".encode() * 10 for m in IDS})


@pytest.fixture
def sel() -> oedi.Selection:
    return oedi.select("resstock", "2025_release_1", "amy2018", "ZZ")


def test_one_bad_model_alone_in_the_last_batch_is_reported_like_any_other(sel, store, tmp_path) -> None:
    """DEFECT: with 5 models in batches of 2 the last batch is one model; if that one fails the run raises."""
    store.fail[key("100")] = 404
    result = fetch(sel, tmp_path, store, batch=2)
    assert list(result.failed) == ["100"] and result.downloaded == 4 and not result.complete


def test_a_second_run_with_only_the_bad_model_left_reports_it(sel, store, tmp_path) -> None:
    """DEFECT: the runbook says a failed model is listed at the end (exit code 1) and tried again by the next run."""
    store.fail[key("7")] = 404
    assert list(fetch(sel, tmp_path, store).failed) == ["7"]
    again = fetch(sel, tmp_path, store)
    assert list(again.failed) == ["7"] and (again.downloaded, again.skipped, again.complete) == (0, 4, False)


def test_a_model_asked_for_twice_is_fetched_and_stored_once(sel, store, tmp_path) -> None:
    result = fetch(sel, tmp_path, store, models=["7", "7", "2"])
    assert result.downloaded == 2 and sorted(store.gets) == sorted([key("2"), key("7")])
    assert rows(tmp_path) == ["2"] * 3 + ["7"] * 3


def test_a_damaged_file_of_the_right_length_is_never_reduced(sel, store, tmp_path) -> None:
    store.served[key("10")] = b"raw-1X" * 10
    result = fetch(sel, tmp_path, store)
    assert "checksum" in result.failed["10"] and "10" not in rows(tmp_path)
    assert store.gets.count(key("10")) == timeseries.ATTEMPTS


def test_a_damaged_file_is_fetched_by_the_next_run_once_the_store_is_well(sel, store, tmp_path) -> None:
    store.served[key("10")] = b"raw-1X" * 10
    assert not fetch(sel, tmp_path, store).complete
    store.served.clear()
    result = fetch(sel, tmp_path, store)
    assert (result.downloaded, result.complete) == (1, True)
    assert sorted(set(rows(tmp_path)), key=int) == list(IDS)


def test_killed_between_writing_a_part_and_recording_it(sel, store, tmp_path, monkeypatch) -> None:
    real, calls = timeseries._update_manifest, []

    def die_on_second_part(root: Path, change) -> None:
        calls.append(1)
        if len(calls) == 3:  # 1: the start of the run, 2: the first part, 3: the second part
            raise KeyboardInterrupt
        real(root, change)

    monkeypatch.setattr(timeseries, "_update_manifest", die_on_second_part)
    with pytest.raises(KeyboardInterrupt):
        fetch(sel, tmp_path, store, batch=2)
    monkeypatch.setattr(timeseries, "_update_manifest", real)
    assert (tmp_path / LOCAL / "part-00001.parquet").exists()  # written, not recorded
    assert len(timeseries.recorded_parts(sel, tmp_path)) == 1
    result = fetch(sel, tmp_path, store, batch=2)
    assert (result.downloaded, result.skipped, result.complete) == (3, 2, True)
    assert sorted(rows(tmp_path), key=int) == [m for m in IDS for _ in range(3)]


def test_workers_never_mix_up_models(sel, tmp_path) -> None:
    ids = [str(n) for n in range(1, 61)]
    store = FakeStore({key(m): f"raw-{m}".encode() * 10 for m in ids}, page=100)
    assert fetch(sel, tmp_path, store, workers=16, batch=25).complete
    assert rows(tmp_path) == [m for m in ids for _ in range(3)]
    listed = [s.model_id for p in timeseries.recorded_parts(sel, tmp_path) for s in p.sources]
    assert listed == ids


def test_two_states_at_the_same_time_both_end_up_in_the_manifest(sel, store, tmp_path) -> None:
    other = oedi.select("resstock", "2025_release_1", "amy2018", "YY")
    objects = {key(m, "YY"): f"raw-{m}".encode() * 10 for m in IDS}
    stores = [(sel, store), (other, FakeStore(objects))]
    together = threading.Barrier(2, timeout=20)
    errors: list[BaseException] = []

    def go(which: oedi.Selection, where: FakeStore) -> None:
        first = threading.Event()

        def slow(path: Path, model: str) -> pa.Table:
            if not first.is_set():
                first.set()
                together.wait()
            return reduce(path, model)

        try:
            fetch(which, tmp_path, where, reduce=slow, batch=1, workers=1)
        except BaseException as exc:  # noqa: BLE001 - shown by the assertion below
            errors.append(exc)

    threads = [threading.Thread(target=go, args=pair) for pair in stores]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    assert errors == []
    for which, _ in stores:
        state = timeseries.recorded_state(which, tmp_path)
        assert state is not None and state.complete
        assert len(timeseries.recorded_parts(which, tmp_path)) == len(IDS)


def test_a_new_model_in_the_store_makes_the_state_incomplete_until_it_is_fetched(sel, store, tmp_path) -> None:
    assert fetch(sel, tmp_path, store).complete
    store.objects[f"{FOLDER}500-0.parquet"] = b"raw-500" * 10
    assert not fetch(sel, tmp_path, store, models=["7"]).complete
    assert fetch(sel, tmp_path, store).complete
