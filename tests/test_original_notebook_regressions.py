"""Regression tests for defects found in the original monolithic notebook.

See docs/original-notebook-review.md. Each test names the defect it pins down.
"""
from __future__ import annotations

import logging

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import aggregation, loader, outputs, validation
from microgrid.community_load.synthetic._types import (
    ArchetypePool, NeighborhoodComposition, NeighborhoodResult, PerturbedProfile,
)
from microgrid.community_load.synthetic.composition import sample_buildings, sample_composition
from microgrid.community_load.synthetic.config import CategoryBounds, CompositionConfig
from microgrid.community_load.synthetic.rng import make_rng_bundle

COL = "out.electricity.total.energy_consumption..kwh"


def _quarter_hourly(stamps: pd.DatetimeIndex) -> pd.DataFrame:
    return pd.DataFrame({"timestamp": stamps, COL: 1.0})


# -- hour alignment (review item: resample of interval-ending stamps) -------------------

def test_interval_ending_year_resamples_to_8760_aligned_hours():
    stamps = pd.date_range("2018-01-01 00:15", "2019-01-01 00:00", freq="15min")
    hourly = loader.resample_to_hourly(_quarter_hourly(stamps), COL)
    assert len(hourly) == 8760
    assert hourly.index[0] == pd.Timestamp("2018-01-01 00:00")
    assert hourly.index[-1] == pd.Timestamp("2018-12-31 23:00")
    assert (hourly == 4.0).all()          # every hour holds its own four quarters


def test_interval_starting_year_is_unchanged():
    stamps = pd.date_range("2018-01-01 00:00", "2018-12-31 23:45", freq="15min")
    hourly = loader.resample_to_hourly(_quarter_hourly(stamps), COL)
    assert len(hourly) == 8760 and (hourly == 4.0).all()


def test_resampling_conserves_energy():
    stamps = pd.date_range("2018-01-01 00:15", "2019-01-01 00:00", freq="15min")
    df = _quarter_hourly(stamps)
    assert loader.resample_to_hourly(df, COL).sum() == pytest.approx(df[COL].sum())


# -- strict joins (review item: silent union/zero-fill) ---------------------------------

def test_add_profiles_rejects_misaligned_years():
    a = pd.Series(1.0, index=pd.date_range("2018-01-01", periods=24, freq="h"))
    b = pd.Series(1.0, index=pd.date_range("2019-01-01", periods=24, freq="h"))
    with pytest.raises(ValueError, match="indexes differ"):
        aggregation.add_profiles(a, b, "residential + commercial")


def test_aggregate_profiles_rejects_misaligned_buildings():
    def prof(bid, start):
        s = pd.Series(1.0, index=pd.date_range(start, periods=24, freq="h"))
        return PerturbedProfile(bid, "mf_small", "resstock", s, 24.0, 24.0, {})
    with pytest.raises(ValueError, match="building 2"):
        aggregation.aggregate_profiles([prof(1, "2018-01-01"), prof(2, "2018-01-02")])


# -- per-run validation (review item: no length check) ----------------------------------

def test_per_sample_validation_flags_wrong_length():
    idx = pd.date_range("2018-01-01", periods=8761, freq="h")
    p = pd.Series(1.0, index=idx)
    r = NeighborhoodResult(0, p, pd.Series(dtype=float), p, NeighborhoodComposition({}, {}),
                           [], 1.0, 8761.0, 0.5, True, 0.0)
    assert any("8761" in w for w in validation.validate_per_sample(r))


# -- building counts (review item: ceil inflated 50 -> 55) ------------------------------

def test_composition_hits_total_exactly_with_fixed_commercial(minimal_cfg):
    minimal_cfg.composition = CompositionConfig(
        total_buildings=50,
        categories={
            "mf_small": CategoryBounds(min_fraction=0.0, max_fraction=1.0),
            "mf_mid": CategoryBounds(min_fraction=0.0, max_fraction=1.0),
            "commercial": CategoryBounds(fixed_count=4, source="comstock"),
        },
    )
    for seed in range(20):
        comp = sample_composition(None, minimal_cfg, make_rng_bundle(seed, seed + 1, seed + 2).composition)
        assert sum(comp.counts.values()) == 50
        assert comp.counts["commercial"] == 4


# -- per-run outputs (review item: CSV written before its folder existed) ---------------

def test_write_run_outputs_creates_missing_run_folder(tmp_path):
    idx = pd.date_range("2018-01-01", periods=24, freq="h")
    p = pd.Series(1.0, index=idx)
    r = NeighborhoodResult(0, p, p, p, NeighborhoodComposition({}, {}), [], 1.0, 24.0, 0.5, True, 0.0)
    run_dir = tmp_path / "123" / "Run-1"            # does not exist yet
    outputs.write_run_outputs(r, run_dir, "123")
    assert (run_dir / "123_Run-1_building_selections.csv").exists()


# -- missing multifamily unit counts (review item: silent default to 1) -----------------

def test_missing_mf_unit_count_is_logged_once(minimal_cfg, caplog):
    from microgrid.community_load.synthetic import composition as comp_mod
    comp_mod._warn_missing_units.cache_clear()
    chars = pd.DataFrame({
        "bldg_id": [7],
        "in.geometry_building_type_height": ["Multi-Family with 2 - 4 Units"],
        "in.geometry_building_number_units_mf": [np.nan],
    })
    pool = ArchetypePool(residential={"mf_small": [7]}, commercial={},
                         resstock_chars=chars, comstock_chars=pd.DataFrame())
    minimal_cfg.composition = CompositionConfig(
        total_buildings=3, categories={"mf_small": CategoryBounds(source="resstock")})
    comp = NeighborhoodComposition({"mf_small": 3}, {"mf_small": 1.0})
    with caplog.at_level(logging.WARNING):
        sels = sample_buildings(comp, pool, minimal_cfg, np.random.default_rng(0), resstock_chars=chars)
    assert [s.unit_multiplier for s in sels] == [1.0, 1.0, 1.0]
    assert sum("no in.geometry_building_number_units_mf" in m for m in caplog.messages) == 1
