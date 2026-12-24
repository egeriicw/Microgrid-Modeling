"""Independent QA of the interval-stamp alignment (launch plan D1, owner-approved): expected values derived by hand.

Every file here is written by the test itself (no real data). The rule under test: a file must be one full calendar
year on a regular step; an end-stamped file (first ``Y-01-01 00:15``, last ``Y+1-01-01 00:00``) is relabelled by
interval start; a start-stamped file is unchanged; anything else is refused.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader, run
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import ScenarioConfig
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_run_facade import build_tiny_config

COL = loader.RESSTOCK_KWH_COL
Q = pd.Timedelta(minutes=15)


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()
    yield
    loader.clear_cache()


def _cfg() -> ScenarioConfig:
    c = ScenarioConfig()
    c.data.upgrade, c.data.state = "0", "DC"
    return c


def _write(root: Path, bid: int, stamps, values=None, extra: dict | None = None) -> Path:
    d = root / "upgrade=0" / "state=DC"
    d.mkdir(parents=True, exist_ok=True)
    n = len(stamps)
    v = np.arange(1, n + 1, dtype="float32") % 97 / 10 if values is None else values
    df = pd.DataFrame({"timestamp": stamps, COL: np.asarray(v, dtype="float32"), **(extra or {})})
    p = d / f"{bid}-0.parquet"
    df.to_parquet(p, index=False)
    return p


def _load(root: Path, bid: int, mult: float = 1.0, btype: str = "Single-Family Detached"):
    sel = BuildingSelection(bid, "x", "resstock", mult)
    return loader.load_and_scale_profile(sel, {"resstock": root}, _cfg(), building_type=btype)


def _year(y: int, freq: str = "15min", end: bool = False, tz=None) -> pd.DatetimeIndex:
    i = pd.date_range(f"{y}-01-01", f"{y + 1}-01-01", freq=freq, inclusive="left", tz=tz)
    return i + pd.tseries.frequencies.to_offset(freq) if end else i


# --- hand-derived values -----------------------------------------------------------------------------------------


def test_end_stamped_hour_h_is_the_four_intervals_that_physically_lie_in_it(tmp_path):
    """Values chosen so each interval is identifiable: interval k (0-based, ending at 00:15 + 15k min) holds k."""
    stamps = _year(2018, end=True)
    vals = np.arange(len(stamps), dtype="float64")
    _write(tmp_path, 1, stamps, vals.astype("float32"))
    p = _load(tmp_path, 1)
    h = p.hourly_kwh
    # hour 0 (00:00-01:00) = intervals ending 00:15, 00:30, 00:45, 01:00 = 0+1+2+3
    assert h.index[0] == pd.Timestamp("2018-01-01 00:00") and h.iloc[0] == 6.0
    # hour 1 = intervals 4..7 (ending 01:15..02:00) = 22
    assert h.iloc[1] == 4 + 5 + 6 + 7
    # last hour (23:00-24:00 on 31 Dec) = the last four intervals, ending 23:15 .. 2019-01-01 00:00
    n = len(vals)
    assert h.index[-1] == pd.Timestamp("2018-12-31 23:00") and len(h) == 8760
    assert h.iloc[-1] == pytest.approx(float(vals[n - 4 :].sum()), rel=1e-6)
    assert float(h.sum()) == pytest.approx(float(vals.sum()), rel=1e-6)
    # the 15-minute series: stamp = interval start; first value is the interval that ended at 00:15
    assert p.kwh_15min.index[0] == pd.Timestamp("2018-01-01 00:00") and p.kwh_15min.iloc[0] == 0.0
    assert p.kwh_15min.index[-1] == pd.Timestamp("2018-12-31 23:45") and p.kwh_15min.iloc[-1] == vals[-1]
    assert p.interval_stamps == {"resstock/1": "end"}


def test_start_stamped_file_loads_exactly_as_before(tmp_path):
    stamps = _year(2018)
    vals = (np.arange(len(stamps)) % 13).astype("float32")
    _write(tmp_path, 1, stamps, vals)
    p = _load(tmp_path, 1)
    assert p.hourly_kwh.index.equals(pd.date_range("2018-01-01", periods=8760, freq="h"))
    np.testing.assert_array_equal(p.hourly_kwh.to_numpy(), vals.astype("float64").reshape(-1, 4).sum(axis=1))
    assert p.kwh_15min.index.equals(stamps)
    assert p.interval_stamps == {"resstock/1": "start"}


def test_end_and_start_stamped_copies_give_identical_runs_number_for_number(tmp_path_factory):
    start = build_synthetic_dataset(tmp_path_factory.mktemp("qa_s"), temperature_column="t")
    end = build_synthetic_dataset(tmp_path_factory.mktemp("qa_e"), temperature_column="t", end_stamped=True)

    def doc(ds):
        raw = build_tiny_config(ds)
        raw["perturbation"] = {"enabled": True, "max_temporal_shift_hours": 2}
        raw["data"].update(temperature_source="timeseries_column", temperature_column="t", temperature_units="C")
        loader.clear_cache()
        d = run.run_scenario(raw).to_dict()
        d.pop("engine_version")
        d.pop("config_snapshot")  # carries the dataset paths
        return d

    a, b = doc(start), doc(end)
    da, db = a["results"]["time"].pop("interval_stamp_detected"), b["results"]["time"].pop("interval_stamp_detected")
    assert da["end"] == 0 and db["start"] == 0 and da["start"] == db["end"] > 0
    assert json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def test_leap_year_end_stamped_has_8784_hours_and_feb_29(tmp_path):
    stamps = _year(2020, end=True)
    _write(tmp_path, 1, stamps)
    h = _load(tmp_path, 1).hourly_kwh
    assert (
        len(h) == 8784
        and pd.Timestamp("2020-02-29 23:00") in h.index
        and h.index[-1] == pd.Timestamp("2020-12-31 23:00")
    )


def test_hourly_step_end_stamped_file_moves_back_one_hour(tmp_path):
    stamps = _year(2018, "1h", end=True)  # 01:00 .. 2019-01-01 00:00
    vals = np.arange(8760, dtype="float32")
    _write(tmp_path, 1, stamps, vals)
    h = _load(tmp_path, 1).hourly_kwh
    assert h.index[0] == pd.Timestamp("2018-01-01 00:00") and h.iloc[0] == 0.0 and h.iloc[-1] == 8759.0


@pytest.mark.parametrize("freq,per_hour", [("30min", 2), ("5min", 12)])
def test_other_sub_hourly_steps_sum_the_right_intervals(tmp_path, freq, per_hour):
    stamps = _year(2018, freq, end=True)
    vals = np.arange(len(stamps), dtype="float64")
    _write(tmp_path, 1, stamps, vals.astype("float32"))
    h = _load(tmp_path, 1).hourly_kwh
    assert len(h) == 8760
    np.testing.assert_allclose(h.to_numpy(), vals.reshape(-1, per_hour).sum(axis=1), rtol=1e-6)


@pytest.mark.parametrize("freq", ["1h", "30min", "5min"])
def test_a_file_that_is_not_15_minute_never_feeds_the_15_minute_peak(tmp_path, freq):
    """DEFECT (expected to fail until fixed). The loader accepts any step that divides the hour, but the profile's
    ``kwh_15min`` is then the file's own step (hourly or 30- or 5-minute kWh) and ``peak_15min_kw`` multiplies its
    maximum by 4, so an hourly file reports a "15-minute peak" four times its hourly peak. Either refuse non-15-
    minute files on the engine path, or give no 15-minute series (None), or resample it to 15 minutes."""
    _write(tmp_path, 1, _year(2018, freq, end=True))
    q = _load(tmp_path, 1).kwh_15min
    assert q is None or (q.index[1] - q.index[0]) == Q, f"kwh_15min carries {q.index[1] - q.index[0]} intervals"


@pytest.mark.parametrize(
    "tz", [dt.timezone.utc, dt.timezone(dt.timedelta(hours=-5)), "dateutil/America/New_York"], ids=str
)
def test_time_zone_aware_end_stamped_file(tmp_path, tz):
    stamps = _year(2018, end=True, tz=tz)
    vals = np.arange(len(stamps), dtype="float32")
    _write(tmp_path, 1, stamps, vals)
    p = _load(tmp_path, 1)
    assert len(p.hourly_kwh) == 8760 and p.hourly_kwh.iloc[0] == 6.0
    assert p.hourly_kwh.index.tz is not None  # the zone is kept (its object may be re-created by parquet)
    assert p.hourly_kwh.index[0] == pd.Timestamp("2018-01-01 00:00", tz=tz)


# --- refusals: classification must never be a guess --------------------------------------------------------------

_S = _year(2018)


@pytest.mark.parametrize(
    "stamps",
    [
        pytest.param(_S[1:], id="start-stamped-first-row-missing-starts-00:15"),
        pytest.param(_S[:-1], id="start-stamped-last-row-missing"),
        pytest.param(_year(2018, end=True)[:-1], id="end-stamped-last-row-missing"),
        pytest.param(_S.insert(10, _S[10]), id="duplicated-stamp"),
        pytest.param(_S[[1, 0, *range(2, len(_S))]], id="unsorted-rows"),
        pytest.param(_S[~((_S >= "2018-03-11 02:00") & (_S < "2018-03-11 03:00"))], id="dst-gap"),
        pytest.param(
            _S.append(_S[(_S >= "2018-11-04 01:00") & (_S < "2018-11-04 02:00")]).sort_values(), id="dst-repeat"
        ),
        pytest.param(pd.date_range("2018-07-01", periods=35040, freq="15min"), id="mid-year-start"),
        pytest.param(_S + pd.Timedelta(minutes=7), id="off-grid"),
        pytest.param(_S - Q, id="shifted-one-step-early"),
        pytest.param(pd.date_range("2018-01-01", "2020-01-01", freq="15min", inclusive="left"), id="two-years"),
        pytest.param(_year(2018, "2h", end=True), id="two-hour-step"),
        pytest.param(_year(2018, end=True, tz="UTC") + pd.Timedelta(hours=5), id="utc-stamps-of-a-local-year"),
    ],
)
def test_files_that_fit_neither_convention_are_refused_through_the_engine(tmp_path, stamps):
    _write(tmp_path, 1, stamps)
    with pytest.raises(ValueError, match=r"1-0\.parquet"):
        _load(tmp_path, 1)


def test_an_end_stamped_file_is_not_mistaken_for_start_stamped_with_a_missing_row(tmp_path):
    """The only stamping that starts at 00:15 AND is accepted must end at the next 1 January 00:00."""
    s = _year(2018, end=True)
    _write(tmp_path, 1, s[:-1].append(pd.DatetimeIndex([pd.Timestamp("2018-12-31 23:59")])))
    with pytest.raises(ValueError):
        _load(tmp_path, 1)


# --- cache --------------------------------------------------------------------------------------------------------


def test_cache_only_ever_holds_aligned_stamps_and_the_wide_path_stays_raw(tmp_path):
    stamps = _year(2018, end=True)
    path = _write(tmp_path, 1, stamps)
    wide_first = loader.load_building_profile(1, "resstock", {"resstock": tmp_path}, "0", "DC", ["timestamp", COL])
    assert wide_first["timestamp"].iloc[0] == pd.Timestamp("2018-01-01 00:15")  # wide path: as the file is
    a = _load(tmp_path, 1)
    b = _load(tmp_path, 1)  # served from the cache
    assert loader.cache_stats().hits >= 1
    assert a.kwh_15min.index[0] == b.kwh_15min.index[0] == pd.Timestamp("2018-01-01 00:00")
    entry = loader._cache[(str(path), COL)]
    assert pd.Timestamp(entry.stamps[0]) == pd.Timestamp("2018-01-01 00:00") and entry.interval_stamp == "end"
    wide_after = loader.load_building_profile(1, "resstock", {"resstock": tmp_path}, "0", "DC", ["timestamp", COL])
    assert wide_after["timestamp"].iloc[0] == pd.Timestamp("2018-01-01 00:15")


def test_a_mutated_returned_index_cannot_unalign_the_next_read(tmp_path):
    _write(tmp_path, 1, _year(2018, end=True))
    a = _load(tmp_path, 1)
    a.kwh_15min.index = a.kwh_15min.index + Q  # a caller "un-aligning" its own copy
    b = _load(tmp_path, 1)
    assert b.kwh_15min.index[0] == pd.Timestamp("2018-01-01 00:00")


# --- temperature ------------------------------------------------------------------------------------------------


def test_temperature_column_of_an_end_stamped_file_is_relabelled_like_the_load(tmp_path_factory):
    """The fixture writes temperature_c(interval start) on the row stamped at interval end; after relabelling, the
    value at stamp s must be temperature_c(s) (hand-computed), and the module must say the instant-vs-average
    reading of an end-stamped temperature row is unconfirmed."""
    from microgrid.community_load.synthetic import temperature as temp_mod
    from microgrid.community_load.synthetic.config import config_from_dict
    from tests.fixtures.synthetic_data import temperature_c

    end = build_synthetic_dataset(tmp_path_factory.mktemp("qa_te"), temperature_column="t", end_stamped=True)
    raw = build_tiny_config(end)
    raw["data"].update(temperature_source="timeseries_column", temperature_column="t", temperature_units="C")
    res = run.run_scenario(raw)
    ref, _ = temp_mod._from_buildings(config_from_dict(res.config_snapshot), res.ensemble.runs, end.data_dirs)
    q_idx = pd.date_range("2018-01-01", periods=35040, freq="15min")
    assert ref.index[0] == q_idx[0] and ref.index[-1] == q_idx[-1]
    np.testing.assert_allclose(ref.to_numpy(), temperature_c(q_idx).astype("float32"), atol=1e-5)
    src = Path(temp_mod.__file__).read_text()
    assert "instant or an interval average" in src and "[verify]" in src
