"""Independent QA review of story L1-3 (loader memory): hostile-caller and cache-semantics checks.

The first three tests FAIL against the L1-3 change as reviewed: the engine path hands every caller the cached
``DatetimeIndex`` object itself (``kwh_15min.index``), so a caller can change what the next read returns.
"""

from __future__ import annotations

import threading

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import config_from_dict
from tests.test_run_facade import build_tiny_config

MF = "Multi-Family with 2 - 4 Units"
ONE_BUILDING_BYTES = 35040 * (8 + 4)


@pytest.fixture(autouse=True)
def _fresh_cache(monkeypatch):
    monkeypatch.delenv(loader.CACHE_ENV, raising=False)
    loader.clear_cache()
    yield
    loader.clear_cache()


def _load(ds, bid, mult=1.0, btype=""):
    cfg = config_from_dict(build_tiny_config(ds))
    return loader.load_and_scale_profile(BuildingSelection(bid, "c", "resstock", mult), ds.data_dirs, cfg, None, btype)


# --- criterion 4: a caller's mutation must not reach the cache -------------------------------------------------


def test_qa_writing_through_a_numpy_view_of_the_returned_index_does_not_corrupt_the_next_read(synthetic_dataset):
    bid = synthetic_dataset.resstock_ids[0]
    first = _load(synthetic_dataset, bid)
    want = first.kwh_15min.index.copy(deep=True)  # Index.copy() alone shares the data
    view = np.asarray(first.kwh_15min.index)
    if view.flags.writeable:  # a read-only view is an acceptable fix
        view[0] = np.datetime64("2000-01-01")
    again = _load(synthetic_dataset, bid)
    pd.testing.assert_index_equal(again.kwh_15min.index, want)


def test_qa_renaming_the_returned_index_does_not_leak_into_the_next_read(synthetic_dataset):
    bid = synthetic_dataset.resstock_ids[0]
    first = _load(synthetic_dataset, bid)
    first.kwh_15min.index.name = "renamed by a caller"
    assert _load(synthetic_dataset, bid).kwh_15min.index.name == "timestamp"


def test_qa_setting_freq_on_the_returned_index_does_not_leak_into_the_next_read(synthetic_dataset):
    bid = synthetic_dataset.resstock_ids[0]
    first = _load(synthetic_dataset, bid)
    first.kwh_15min.index.freq = "15min"
    assert _load(synthetic_dataset, bid).kwh_15min.index.freq is None


def test_qa_two_profiles_of_the_same_building_share_no_index_object(synthetic_dataset):
    bid = synthetic_dataset.resstock_ids[0]
    a, b = _load(synthetic_dataset, bid), _load(synthetic_dataset, bid)
    assert a.kwh_15min.index is not b.kwh_15min.index


# --- criterion 1: the engine path reads two columns from disk, not the wide table ------------------------------


def test_qa_engine_path_reads_only_timestamp_and_total_from_disk(synthetic_dataset, monkeypatch):
    seen: list[object] = []
    real = loader._read_parquet

    def spy(path, columns):
        seen.append(None if columns is None else list(columns))
        return real(path, columns)

    monkeypatch.setattr(loader, "_read_parquet", spy)
    _load(synthetic_dataset, synthetic_dataset.resstock_ids[0])
    assert seen == [["timestamp", loader.RESSTOCK_KWH_COL]]


# --- LRU semantics (results never depend on them, memory and speed do) -----------------------------------------


def test_qa_eviction_drops_the_least_recently_used_building(synthetic_dataset, monkeypatch):
    monkeypatch.setenv(loader.CACHE_ENV, "1")  # 1 MiB: exactly two buildings fit
    assert 2 * ONE_BUILDING_BYTES <= 2**20 < 3 * ONE_BUILDING_BYTES
    a, b, c = synthetic_dataset.resstock_ids[:3]
    _load(synthetic_dataset, a)
    _load(synthetic_dataset, b)
    _load(synthetic_dataset, a)  # hit: a becomes most recently used
    _load(synthetic_dataset, c)  # must evict b, not a
    before = loader.cache_stats()
    _load(synthetic_dataset, a)
    after = loader.cache_stats()
    assert after.hits == before.hits + 1 and after.misses == before.misses
    assert before.evictions == 1


# --- multifamily scaling exactly once, also on a cache hit ----------------------------------------------------


def test_qa_unit_multiplier_applied_once_on_hit_and_not_remembered(synthetic_dataset):
    bid = synthetic_dataset.resstock_ids[0]
    raw = loader.load_building_profile(bid, "resstock", synthetic_dataset.data_dirs, "0", "DC")
    v = raw[loader.RESSTOCK_KWH_COL]
    for _ in range(2):  # miss, then hit
        p = _load(synthetic_dataset, bid, 3.0, MF)
        np.testing.assert_array_equal(p.kwh_15min.to_numpy(), (v * 3.0).to_numpy(dtype="float64"))
    plain = _load(synthetic_dataset, bid, 1.0, MF)
    np.testing.assert_array_equal(plain.kwh_15min.to_numpy(), v.to_numpy(dtype="float64"))
    single = _load(synthetic_dataset, bid, 3.0, "Single-Family Detached")
    np.testing.assert_array_equal(single.kwh_15min.to_numpy(), v.to_numpy(dtype="float64"))


# --- loud failures unchanged ----------------------------------------------------------------------------------


def test_qa_missing_file_still_fails_loudly(synthetic_dataset):
    with pytest.raises(FileNotFoundError):
        _load(synthetic_dataset, 987654321)
    assert loader.cache_stats().entries == 0


# --- threads (Celery prefork gives each process its own cache; threads share one) -------------------------------


def test_qa_concurrent_threads_get_identical_results_within_the_bound(synthetic_dataset, monkeypatch):
    monkeypatch.setenv(loader.CACHE_ENV, "1")
    ids = synthetic_dataset.resstock_ids[:6]
    want = {bid: _load(synthetic_dataset, bid).hourly_kwh for bid in ids}
    loader.clear_cache()
    errors: list[BaseException] = []

    def work(order):
        try:
            for bid in order:
                pd.testing.assert_series_equal(_load(synthetic_dataset, bid).hourly_kwh, want[bid], check_exact=True)
        except BaseException as e:  # noqa: BLE001 - collected and re-raised below
            errors.append(e)

    threads = [threading.Thread(target=work, args=(ids[i:] + ids[:i],)) for i in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors[0]
    s = loader.cache_stats()
    assert s.bytes <= s.max_bytes and s.bytes == s.entries * ONE_BUILDING_BYTES
