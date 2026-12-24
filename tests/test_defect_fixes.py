"""Regression tests for the three defects listed in docs/branch-handoff.md."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic._types import ArchetypePool, NeighborhoodComposition
from microgrid.community_load.synthetic.composition import building_draw_probabilities, sample_buildings
from microgrid.community_load.synthetic.config import (
    CategoryBounds, CompositionConfig, MultifamilyConfig, ScenarioConfig,
)
from microgrid.community_load.synthetic.loader import parse_unit_count, resample_to_hourly
from microgrid.community_load.synthetic.multifamily import draw_donors

C = "kwh"


def _rs(idx, full=False):
    return resample_to_hourly(pd.DataFrame({"timestamp": idx, C: 1.0}), C, require_full_year=full)


# -- 1. timestamp alignment -------------------------------------------------------------------------------

def test_end_stamped_full_year_is_8760_hours_four_quarters_each():
    r = _rs(pd.date_range("2018-01-01 00:15", "2019-01-01 00:00", freq="15min"), full=True)
    assert len(r) == 8760 and r.index[0] == pd.Timestamp("2018-01-01") and (r == 4.0).all()


def test_start_stamped_full_year_unchanged():
    r = _rs(pd.date_range("2018-01-01 00:00", "2018-12-31 23:45", freq="15min"), full=True)
    assert len(r) == 8760 and r.index[0] == pd.Timestamp("2018-01-01") and (r == 4.0).all()


def test_end_stamped_hourly_is_aligned_to_hour_starts():
    r = _rs(pd.date_range("2018-01-01 01:00", periods=8760, freq="h"), full=True)
    assert r.index[0] == pd.Timestamp("2018-01-01 00:00") and r.index[-1] == pd.Timestamp("2018-12-31 23:00")


def test_start_stamped_file_missing_its_first_row_is_refused_not_shifted():
    idx = pd.date_range("2018-01-01 00:00", "2018-12-31 23:45", freq="15min")[1:]
    with pytest.raises(ValueError, match="Cannot tell"):
        _rs(idx)


def test_partial_data_stopping_mid_day_is_refused():
    with pytest.raises(ValueError, match="Cannot tell"):
        _rs(pd.date_range("2018-01-01 00:15", periods=50, freq="15min"))


def test_gaps_and_duplicates_are_errors_not_silent_zeros():
    idx = pd.date_range("2018-01-01 00:15", "2018-01-03 00:00", freq="15min").delete(40)
    with pytest.raises(ValueError, match="Irregular timestamps"):
        _rs(idx)


def test_partial_year_accepted_by_default_rejected_when_a_full_year_is_required():
    ten_days = pd.date_range("2018-01-01 00:15", "2018-01-11 00:00", freq="15min")
    assert len(_rs(ten_days)) == 240
    with pytest.raises(ValueError, match="full calendar year"):
        _rs(ten_days, full=True)


def test_leap_year_and_year_not_starting_in_january():
    assert len(_rs(pd.date_range("2020-01-01 00:15", "2021-01-01 00:00", freq="15min"), full=True)) == 8784
    with pytest.raises(ValueError, match="full calendar year"):
        _rs(pd.date_range("2018-03-01 00:15", "2019-03-01 00:00", freq="15min"), full=True)


def test_timestep_that_does_not_divide_an_hour_is_refused():
    with pytest.raises(ValueError, match="does not divide an hour"):
        _rs(pd.date_range("2018-01-01 00:07", periods=300, freq="7min"))


def test_data_config_defaults_to_requiring_a_full_year():
    from microgrid.community_load.synthetic.config import DataConfig
    assert DataConfig().require_full_year is True


# -- 2. 'None' text in the units column ----------------------------------------------------------------------

@pytest.mark.parametrize("v,expected", [("24", 24.0), (24, 24.0), (" 7 ", 7.0), ("None", None), ("", None), (None, None),
                                         (float("nan"), None), ("abc", None), (0, None), ("0.5", None), ("12.0", 12.0)])
def test_parse_unit_count(v, expected):
    assert parse_unit_count(v) == expected


def test_single_family_rows_with_text_none_no_longer_crash_the_sampler():
    ch = pd.DataFrame({"bldg_id": [1, 2], "in.geometry_building_number_units_mf": ["None", "None"],
                       "in.geometry_building_type_height": ["Single-Family Detached"] * 2})
    cfg = ScenarioConfig()
    cfg.composition = CompositionConfig(total_buildings=2, categories={"sf": CategoryBounds(source="resstock")})
    sels = sample_buildings(NeighborhoodComposition({"sf": 2}, {"sf": 1.0}), ArchetypePool({"sf": [1, 2]}, {}, ch, pd.DataFrame()),
                            cfg, np.random.default_rng(0), resstock_chars=ch)
    assert [s.unit_multiplier for s in sels] == [1.0, 1.0]


def test_text_numbers_and_text_none_mix_correctly_in_draw_probabilities():
    ch = pd.DataFrame({"bldg_id": [1, 2, 3], "in.geometry_building_number_units_mf": ["4", "None", "4"]})
    assert building_draw_probabilities([1, 2, 3], ch) == pytest.approx(np.array([0.25, 1.0, 0.25]) / 1.5)


def test_multifamily_text_counts_still_scale_the_building():
    ch = pd.DataFrame({"bldg_id": [1], "in.geometry_building_number_units_mf": ["24"],
                       "in.geometry_building_type_height": ["Multi-Family with 5+ Units, 1-3 Stories"]})
    cfg = ScenarioConfig()
    cfg.composition = CompositionConfig(total_buildings=1, categories={"m": CategoryBounds(source="resstock")})
    s = sample_buildings(NeighborhoodComposition({"m": 1}, {"m": 1.0}), ArchetypePool({"m": [1]}, {}, ch, pd.DataFrame()),
                         cfg, np.random.default_rng(0), resstock_chars=ch)
    assert s[0].unit_multiplier == 24.0


# -- 3. bedroom fallback must not repeat apartments ---------------------------------------------------------------

def _chars(n=6, beds=1):
    return pd.DataFrame([{"bldg_id": i, "in.geometry_building_type_height": "H", "in.hvac_heating_type_and_fuel": "G",
                          "in.vintage": "v", "in.bedrooms": beds} for i in range(1, n + 1)])


def test_fallback_group_draws_only_apartments_not_already_taken():
    ch = _chars(6)                                                 # nobody has 4 bedrooms
    mf = MultifamilyConfig(mode="sampled", min_pool=1, unit_mix={1: 0.5, 4: 0.5})
    for seed in range(50):
        d = draw_donors(1, 6, list(ch.bldg_id), ch, mf, np.random.default_rng(seed))
        assert len(set(d.donor_ids)) == 6                          # 6 units from a 6-apartment pool: all distinct
        assert d.match_level == len(mf.match_on)


def test_repeats_only_when_the_pool_runs_out_and_never_before():
    ch = _chars(4)
    mf = MultifamilyConfig(mode="sampled", min_pool=1, unit_mix={1: 0.5, 4: 0.5})
    d = draw_donors(1, 10, list(ch.bldg_id), ch, mf, np.random.default_rng(0))
    assert len(d.donor_ids) == 10 and set(d.donor_ids) == {1, 2, 3, 4}
    counts = pd.Series(d.donor_ids).value_counts()
    assert counts.max() - counts.min() <= 1                          # forced repeats are spread evenly: 3,3,2,2
