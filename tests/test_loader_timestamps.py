"""Interval time-stamp convention (launch plan defect D1, story L1-4).

The owner's real ResStock files stamp each 15-minute interval at its END (first stamp 2018-01-01 00:15, last stamp
2019-01-01 00:00). The loader sums by clock hour, so on such a file each hour takes three of its own intervals plus
the first interval of the next hour, and the year has 8,761 hours. The default fixtures stamp at interval START,
so no other test sees this.

The fix changes real-data numbers and waits for the owner's decision (launch plan section 7, item 2). Until then:

* ``test_today_*`` documents today's behaviour and PASSES; it must be changed when the fix lands.
* the ``xfail(strict=True)`` tests state the target behaviour; they fail today and will XPASS (and so fail the
  suite) the moment the fix lands, forcing whoever lands it to remove the marks.

Every test loads through ``_hourly`` (the engine path), so a fix that needs a declared per-dataset convention only
has to change ``_cfg``.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader
from microgrid.community_load.synthetic._types import BuildingSelection, PerturbedProfile
from microgrid.community_load.synthetic.config import ScenarioConfig, config_from_dict
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_run_facade import build_tiny_config

D1 = (
    "launch plan D1: end-stamped 15-minute data is summed by clock hour (8,761 hours, each borrowing 15 minutes "
    "from the next); the fix waits for the owner"
)
YEAR_START = pd.Timestamp("2018-01-01 00:00")
YEAR_END = pd.Timestamp("2019-01-01 00:00")


@pytest.fixture(scope="module")
def end_stamped(tmp_path_factory: pytest.TempPathFactory):
    """The default synthetic dataset (same seed, same values), stamped at interval end."""
    return build_synthetic_dataset(tmp_path_factory.mktemp("end_stamped"), end_stamped=True)


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()
    yield
    loader.clear_cache()


def _cfg(ds) -> ScenarioConfig:
    return config_from_dict(build_tiny_config(ds))


def _profile(ds, bid: int) -> PerturbedProfile:
    return loader.load_and_scale_profile(BuildingSelection(bid, "c", "resstock", 1.0), ds.data_dirs, _cfg(ds))


def _hourly(ds, bid: int) -> pd.Series:
    return _profile(ds, bid).hourly_kwh


def _raw(ds, bid: int) -> pd.DataFrame:
    return loader.load_building_profile(bid, "resstock", ds.data_dirs, "0", "DC")


# --- the fixture itself --------------------------------------------------------------------------------------


def test_end_stamped_fixture_moves_only_the_time_stamps(synthetic_dataset, end_stamped):
    for src, ids in (("resstock", synthetic_dataset.resstock_ids), ("comstock", synthetic_dataset.comstock_ids)):
        for bid in ids:
            a = loader.load_building_profile(bid, src, synthetic_dataset.data_dirs, "0", "DC")
            b = loader.load_building_profile(bid, src, end_stamped.data_dirs, "0", "DC")
            assert b["timestamp"].iloc[0] == pd.Timestamp("2018-01-01 00:15")
            assert b["timestamp"].iloc[-1] == YEAR_END
            assert len(b) == 35040
            assert (b["timestamp"] - a["timestamp"] == pd.Timedelta(minutes=15)).all()
            pd.testing.assert_frame_equal(a.drop(columns="timestamp"), b.drop(columns="timestamp"))


def test_default_fixture_is_still_start_stamped(synthetic_dataset):
    raw = _raw(synthetic_dataset, synthetic_dataset.resstock_ids[0])
    assert raw["timestamp"].iloc[0] == YEAR_START
    assert raw["timestamp"].iloc[-1] == pd.Timestamp("2018-12-31 23:45")


# --- today's behaviour (passes; update it when D1 is fixed) ---------------------------------------------------


def test_today_an_end_stamped_year_gives_8761_hours(end_stamped):
    """Documents the defect: 8,761 hourly rows, the first holding 3 intervals and the last holding 1."""
    bid = end_stamped.resstock_ids[0]
    hourly = _hourly(end_stamped, bid)
    v = _raw(end_stamped, bid)[loader.RESSTOCK_KWH_COL].to_numpy(dtype="float64")
    assert len(hourly) == 8761
    assert hourly.index[0] == YEAR_START and hourly.index[-1] == YEAR_END
    assert hourly.iloc[0] == pytest.approx(v[:3].sum(), rel=1e-6)  # 00:15, 00:30, 00:45 only
    assert hourly.iloc[1] == pytest.approx(v[3:7].sum(), rel=1e-6)  # 01:00 (belongs to hour 0) + three of hour 1
    assert hourly.iloc[-1] == pytest.approx(v[-1], rel=1e-6)  # 2019-01-01 00:00 alone
    assert float(hourly.sum()) == pytest.approx(v.sum(), rel=1e-6)  # energy is conserved, just misplaced


# --- target behaviour (strict expected failures until the owner approves the D1 fix) ---------------------------


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=D1)
def test_end_stamped_year_gives_8760_hours_of_2018_and_conserves_energy(end_stamped):
    for bid in end_stamped.resstock_ids:
        hourly = _hourly(end_stamped, bid)
        assert len(hourly) == 8760
        assert (hourly.index.year == 2018).all()
        assert hourly.index[0] == YEAR_START and hourly.index[-1] == pd.Timestamp("2018-12-31 23:00")
        v = _raw(end_stamped, bid)[loader.RESSTOCK_KWH_COL].to_numpy(dtype="float64")
        assert float(hourly.sum()) == pytest.approx(v.sum(), rel=1e-6)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=D1)
def test_end_stamped_hour_h_is_the_four_intervals_ending_in_it(end_stamped):
    """Hour h (labelled h:00) = intervals stamped h:15, h:30, h:45 and (h+1):00."""
    bid = end_stamped.resstock_ids[0]
    raw = _raw(end_stamped, bid)
    hourly = _hourly(end_stamped, bid)
    want_index = pd.date_range(YEAR_START, YEAR_END, freq="h", inclusive="left")
    assert len(hourly) == len(want_index)
    assert (hourly.index == want_index).all()
    stamps = pd.DatetimeIndex(raw["timestamp"])
    v = raw[loader.RESSTOCK_KWH_COL].to_numpy(dtype="float64")
    for h in (0, 1, 13, 4000, 8759):
        start = want_index[h]
        ends = [start + pd.Timedelta(minutes=m) for m in (15, 30, 45, 60)]
        want = v[stamps.isin(ends)]
        assert len(want) == 4
        assert hourly.iloc[h] == pytest.approx(want.sum(), rel=1e-6)
    np.testing.assert_allclose(hourly.to_numpy(), v.reshape(-1, 4).sum(axis=1), rtol=1e-6)


@pytest.mark.xfail(strict=True, raises=AssertionError, reason=D1)
def test_start_and_end_stamped_copies_give_identical_hourly_series(synthetic_dataset, end_stamped):
    for bid in synthetic_dataset.resstock_ids:
        a = _hourly(synthetic_dataset, bid)
        b = _hourly(end_stamped, bid)
        pd.testing.assert_series_equal(b, a, check_exact=True)
