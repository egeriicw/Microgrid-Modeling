"""Per-file interval-stamp detection and alignment (launch plan D1, owner-approved).

A source file must be one full calendar year, evenly spaced, stamped either at interval START (first stamp
``Y-01-01 00:00``, last ``Y-12-31 23:45``) or at interval END (first ``Y-01-01 00:15``, last ``Y+1-01-01 00:00``).
End-stamped files are relabelled by interval start (every stamp moves back one step); start-stamped files are
untouched. Anything else fails loudly; nothing is coerced.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader, run, temperature
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import config_from_dict
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_run_facade import build_tiny_config

COL = loader.RESSTOCK_KWH_COL


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()
    yield
    loader.clear_cache()


def _year(year: int, end: bool, freq: str = "15min", tz: str | None = None) -> pd.DatetimeIndex:
    idx = pd.date_range(f"{year}-01-01", f"{year + 1}-01-01", freq=freq, inclusive="left", tz=tz)
    return idx + (idx[1] - idx[0]) if end else idx


# --- the rule ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("year,n", [(2018, 35040), (2020, 35136)])
@pytest.mark.parametrize("end", [False, True])
def test_full_years_are_classified_and_aligned_to_interval_start(year, n, end):
    stamps = _year(year, end)
    aligned, kind = loader.align_interval_stamps(stamps, "f")
    assert len(stamps) == n
    assert kind == ("end" if end else "start")
    assert aligned.equals(_year(year, False))


def test_start_stamped_index_is_returned_unchanged():
    stamps = _year(2018, False)
    aligned, _ = loader.align_interval_stamps(stamps, "f")
    assert aligned.equals(stamps)


def test_end_stamped_last_stamp_in_next_year_becomes_last_interval_of_this_year():
    stamps = _year(2018, True)
    assert stamps[-1] == pd.Timestamp("2019-01-01 00:00")
    aligned, _ = loader.align_interval_stamps(stamps, "f")
    assert aligned[-1] == pd.Timestamp("2018-12-31 23:45") and (aligned.year == 2018).all()


def test_hourly_files_follow_the_same_rule():
    aligned, kind = loader.align_interval_stamps(_year(2018, True, "h"), "f")
    assert kind == "end" and aligned.equals(_year(2018, False, "h"))


def test_time_zone_aware_stamps_are_judged_on_their_own_clock():
    aligned, kind = loader.align_interval_stamps(_year(2018, True, tz="America/New_York"), "f")
    assert kind == "end" and aligned.equals(_year(2018, False, tz="America/New_York"))


@pytest.mark.parametrize(
    "stamps,msg",
    [
        (pd.date_range("2018-01-01", periods=96, freq="15min"), "neither"),  # one day: partial year
        (pd.date_range("2018-01-01 00:15", periods=96, freq="15min"), "neither"),  # partial, end-stamped start
        (_year(2018, False)[:-1], "neither"),  # one interval short
        (_year(2018, True)[1:], "neither"),
        (_year(2018, False) + pd.Timedelta(minutes=5), "neither"),  # stamped mid-interval
        (_year(2018, False).delete(500), "evenly spaced"),  # a gap
        (_year(2018, False).insert(10, pd.Timestamp("2018-01-01 02:20")), "evenly spaced"),
        (pd.DatetimeIndex(["2018-01-01"]), "at least two"),
        (pd.date_range("2018-01-01", periods=400, freq="1D"), "step"),
        (pd.date_range("2018-01-01", periods=10, freq="7min"), "step"),
        (_year(2018, False)[::-1], "increasing"),
    ],
)
def test_files_that_fit_neither_convention_fail_loudly(stamps, msg):
    with pytest.raises(ValueError, match=msg):
        loader.align_interval_stamps(pd.DatetimeIndex(stamps), "building resstock/9")


def test_refusal_names_the_file_and_what_was_found():
    with pytest.raises(ValueError) as e:
        loader.align_interval_stamps(pd.date_range("2018-03-01", periods=96, freq="15min"), "building resstock/9")
    text = str(e.value)
    assert "building resstock/9" in text and "96 rows" in text and "2018-03-01" in text


# --- the engine path -------------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def leap_end(tmp_path_factory):
    return build_synthetic_dataset(tmp_path_factory.mktemp("leap_end"), year=2020, end_stamped=True)


@pytest.fixture(scope="module")
def leap_start(tmp_path_factory):
    return build_synthetic_dataset(tmp_path_factory.mktemp("leap_start"), year=2020)


@pytest.fixture(scope="module")
def end_stamped(tmp_path_factory):
    return build_synthetic_dataset(tmp_path_factory.mktemp("end"), end_stamped=True)


def _profile(ds, bid, source="resstock"):
    cfg = config_from_dict(build_tiny_config(ds))
    return loader.load_and_scale_profile(BuildingSelection(bid, "c", source, 1.0), ds.data_dirs, cfg)


def test_leap_year_end_stamped_gives_8784_hours(leap_end, leap_start):
    for bid in leap_end.resstock_ids:
        end, start = _profile(leap_end, bid), _profile(leap_start, bid)
        assert len(end.hourly_kwh) == 8784 and end.hourly_kwh.index[-1] == pd.Timestamp("2020-12-31 23:00")
        pd.testing.assert_series_equal(end.hourly_kwh, start.hourly_kwh, check_exact=True)
        pd.testing.assert_series_equal(end.kwh_15min, start.kwh_15min, check_exact=True)


def test_hourly_and_15min_agree_hour_by_hour_after_alignment(end_stamped):
    for src, ids in (("resstock", end_stamped.resstock_ids), ("comstock", end_stamped.comstock_ids)):
        for bid in ids:
            p = _profile(end_stamped, bid, src)
            q = p.kwh_15min.to_numpy(dtype="float64").reshape(-1, 4).sum(axis=1)
            np.testing.assert_allclose(p.hourly_kwh.to_numpy(dtype="float64"), q, rtol=1e-6)
            assert p.kwh_15min.index[::4].equals(p.hourly_kwh.index)


def test_cached_stamps_stay_read_only_and_each_read_gets_a_fresh_index(end_stamped):
    bid = end_stamped.resstock_ids[0]
    a, b = _profile(end_stamped, bid), _profile(end_stamped, bid)
    assert loader.cache_stats().hits == 1
    assert a.kwh_15min.index is not b.kwh_15min.index
    entry = next(iter(loader._cache.values()))
    assert not entry.stamps.flags.writeable and entry.interval_stamp == "end"


def test_a_partial_year_file_fails_loudly_through_the_engine(tmp_path, end_stamped):
    base = tmp_path / "upgrade=0" / "state=DC"
    base.mkdir(parents=True)
    stamps = pd.date_range("2018-01-01", periods=96 * 30, freq="15min")
    pd.DataFrame({"timestamp": stamps, COL: np.ones(len(stamps), dtype="float32")}).to_parquet(base / "1-0.parquet")
    cfg = config_from_dict(build_tiny_config(end_stamped))
    with pytest.raises(ValueError, match="fit neither"):
        loader.load_and_scale_profile(BuildingSelection(1, "c", "resstock", 1.0), {"resstock": tmp_path}, cfg)


# --- mixed stampings in one run and the results document --------------------------------------------------------


@pytest.fixture(scope="module")
def mixed(tmp_path_factory, end_stamped):
    """The end-stamped dataset with its ComStock files replaced by start-stamped copies (same values)."""
    root = tmp_path_factory.mktemp("mixed")
    ds = build_synthetic_dataset(root, end_stamped=True)
    start = build_synthetic_dataset(tmp_path_factory.mktemp("mixed_start"))
    for bid in ds.comstock_ids:
        rel = f"upgrade=0/state=DC/{bid}-0.parquet"
        (ds.comstock_dir / rel).write_bytes((start.comstock_dir / rel).read_bytes())
    return ds, start


def _run_cfg(ds, **extra):
    cfg = build_tiny_config(ds)
    cfg["composition"] = {
        "total_buildings": 5,
        "categories": {
            "mf_small": {"min_fraction": 0.5, "max_fraction": 1.0, "source": "resstock"},
            "mf_mid": {"min_fraction": 0.0, "max_fraction": 0.5, "source": "resstock"},
            "office": {"fixed_count": 1, "source": "comstock"},
        },
    }
    cfg["archetype_filters"]["comstock"] = {"office": {"building_types": ["SmallOffice", "MediumOffice"]}}
    cfg["ensemble"] = {"mode": "fixed", "max_runs": 3}
    cfg.update(extra)
    return cfg


def test_mixed_start_and_end_stamped_buildings_in_one_run_are_each_aligned(mixed):
    ds, start = mixed
    got = run.run_scenario(_run_cfg(ds)).to_dict()
    want = run.run_scenario(_run_cfg(start)).to_dict()
    assert got["metrics"] == want["metrics"]
    assert got["results"]["envelopes"] == want["results"]["envelopes"]
    det = got["results"]["time"]["interval_stamp_detected"]
    assert det["end"] > 0 and det["start"] > 0
    assert want["results"]["time"]["interval_stamp_detected"]["end"] == 0


def test_results_time_block_records_what_was_found(end_stamped):
    t = run.run_scenario(_run_cfg(end_stamped)).to_dict()["results"]["time"]
    assert t["interval_stamp_assumed"] == "start"
    assert t["interval_stamp_verified"] is True
    assert t["interval_stamp_detected"]["start"] == 0 and t["interval_stamp_detected"]["end"] >= 1
    assert "end" in t["interval_stamp_alignment"] and "start" in t["interval_stamp_alignment"]
    assert t["hourly"]["count"] == 8760 and t["hourly"]["start"] == "2018-01-01T00:00:00"
    assert t["15min"]["start"] == "2018-01-01T00:00:00" and t["year"] == 2018


def test_temperature_column_on_end_stamped_files_is_aligned_like_the_load(tmp_path_factory):
    end = build_synthetic_dataset(tmp_path_factory.mktemp("t_end"), end_stamped=True, temperature_column="t_out")
    start = build_synthetic_dataset(tmp_path_factory.mktemp("t_start"), temperature_column="t_out")
    temp = {"temperature_source": "timeseries_column", "temperature_column": "t_out", "temperature_units": "C"}

    def doc(ds):
        cfg = build_tiny_config(ds)
        cfg["data"] = {**ds.data, **temp}
        return run.run_scenario(cfg).to_dict()["results"]["temperature"]

    a, b = doc(end), doc(start)
    assert a["available"] and a["hourly"] == b["hourly"] and a["15min"] == b["15min"]
    assert temperature.UNITS == a["units"]
