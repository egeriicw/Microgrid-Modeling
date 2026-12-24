"""End-use perturbation must touch only electric end-uses and move the total consistently."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import ensemble
from microgrid.community_load.synthetic._types import ArchetypePool
from microgrid.community_load.synthetic.config import (
    CategoryBounds, CompositionConfig, EndUseFactorConfig, MultifamilyConfig, PerturbationConfig,
)
from microgrid.community_load.synthetic.perturbation import apply_end_use_factors
from microgrid.community_load.synthetic.rng import make_rng_bundle

TOT = "out.electricity.total.energy_consumption..kwh"
LOW = "Multi-Family with 5+ Units, 1-3 Stories"


def _frame(n=96):
    idx = pd.date_range("2018-01-01 00:15", periods=n, freq="15min")
    return pd.DataFrame({
        "timestamp": idx, "bldg_id": 1, "in.sqft": 900.0,
        TOT: 1.0,
        "out.electricity.lighting_interior.energy_consumption..kwh": 0.10,
        "out.electricity.cooling.energy_consumption..kwh": 0.30,
        "out.electricity.refrigerator.energy_consumption..kwh": 0.05,   # no group: untouched
        "out.electricity.cooling.energy_consumption_intensity..kwh_per_ft2": 0.30 / 900,
        "out.natural_gas.heating.energy_consumption..kwh": 0.50,        # a fuel, not electricity
        "out.electricity.pv.energy_consumption..kwh": -0.2,
        "out.electricity.net.energy_consumption..kwh": 0.8,
    })


def test_only_electric_end_uses_are_scaled_and_total_moves_by_the_exact_delta():
    df = _frame()
    out = apply_end_use_factors(df, {"hvac": 2.0, "lighting": 0.5}, TOT)
    assert (out["out.electricity.cooling.energy_consumption..kwh"] == 0.60).all()
    assert (out["out.electricity.lighting_interior.energy_consumption..kwh"] == 0.05).all()
    for untouched in ["out.natural_gas.heating.energy_consumption..kwh",
                      "out.electricity.cooling.energy_consumption_intensity..kwh_per_ft2",
                      "out.electricity.refrigerator.energy_consumption..kwh",
                      "out.electricity.pv.energy_consumption..kwh", "out.electricity.net.energy_consumption..kwh", "in.sqft"]:
        pd.testing.assert_series_equal(out[untouched], df[untouched])
    assert out[TOT].iloc[0] == pytest.approx(1.0 + 0.30 - 0.05)        # +0.30 cooling, -0.05 lighting
    assert not (out.drop(columns=["timestamp"]).equals(df.drop(columns=["timestamp"])))


def test_identity_factors_leave_the_total_exactly_unchanged():
    df = _frame()
    out = apply_end_use_factors(df, {"hvac": 1.0, "lighting": 1.0, "plug_loads": 1.0}, TOT)
    pd.testing.assert_series_equal(out[TOT], df[TOT])


def test_total_scale_multiplies_the_delta_for_unit_scaled_totals():
    df = _frame()
    df[TOT] = df[TOT] * 10                                             # as apply_mf_unit_multiplier does
    out = apply_end_use_factors(df, {"hvac": 2.0}, TOT, total_scale=10.0)
    assert out[TOT].iloc[0] == pytest.approx(10.0 + 10 * 0.30)


def test_input_frame_is_not_mutated():
    df = _frame(); before = df.copy()
    apply_end_use_factors(df, {"hvac": 3.0}, TOT)
    pd.testing.assert_frame_equal(df, before)


# -- through the ensemble path --------------------------------------------------------------------------

@pytest.fixture
def data(tmp_path):
    base = tmp_path / "upgrade=0" / "state=DC"; base.mkdir(parents=True)
    n = 365 * 96
    idx = pd.date_range("2018-01-01 00:15", periods=n, freq="15min")
    for i in (1, 2, 3):
        df = _frame(n); df["timestamp"] = idx
        df.to_parquet(base / f"{i}-0.parquet")
    chars = pd.DataFrame({"bldg_id": [1, 2, 3], "in.geometry_building_type_height": LOW,
                          "in.geometry_building_number_units_mf": [4, 4, 4],
                          "in.hvac_heating_type_and_fuel": "Natural Gas Fuel Furnace", "in.vintage": "1970s",
                          "in.bedrooms": 2})
    return {"resstock": tmp_path}, ArchetypePool({"mf_small": [1, 2, 3]}, {}, chars, pd.DataFrame())


def _run(minimal_cfg, data, factors, mode="copy"):
    dd, pool = data
    minimal_cfg.composition = CompositionConfig(total_buildings=3, categories={"mf_small": CategoryBounds(fixed_count=3, source="resstock")})
    minimal_cfg.multifamily = MultifamilyConfig(mode=mode, min_pool=2)
    minimal_cfg.perturbation = PerturbationConfig(enabled=True, max_temporal_shift_hours=0,
                                                  end_use_factors={k: EndUseFactorConfig(sigma=s) for k, s in factors.items()})
    return ensemble._run_single(0, pool, minimal_cfg, make_rng_bundle(1, 2, 3), dd)


def test_ensemble_applies_end_use_factors_with_unit_scaling(minimal_cfg, data):
    off = _run(minimal_cfg, data, {})
    on = _run(minimal_cfg, data, {"hvac": 0.4})
    logs = [s for s in on.perturbation_logs if "end_use_factors" in s]
    assert len(logs) == 3
    # Each building: 4 units x (total 1.0 per 15 min) base; the hvac delta (cooling 0.30 x (f-1)) is also x4.
    base_kwh = off.total_profile.sum()
    expected = base_kwh + sum(4 * (lg["end_use_factors"]["hvac"] - 1) * 0.30 * 365 * 96 for lg in logs)
    assert on.total_profile.sum() == pytest.approx(expected, rel=1e-6)
    assert len(on.total_profile) == 8760


def test_sampled_multifamily_skips_end_use_factors_and_says_so(minimal_cfg, data):
    on = _run(minimal_cfg, data, {"hvac": 0.4}, mode="sampled")
    assert all("end_use_factors" not in lg for lg in on.perturbation_logs)
    assert all(lg.get("end_use_factors_skipped") == "sampled multifamily donors" for lg in on.perturbation_logs)


def test_run_seeds_use_both_the_root_draw_and_the_run_index():
    from microgrid.community_load.synthetic.rng import derive_run_rng
    # Determinism and per-run distinctness only; the old additive scheme also passes these, and its
    # collision chance (~1e-5 over 300 runs) is too small to test directly.
    a = derive_run_rng(make_rng_bundle(1, 2, 3), 5)
    b = derive_run_rng(make_rng_bundle(1, 2, 3), 5)
    assert a.composition.random() == b.composition.random()
    assert len({derive_run_rng(make_rng_bundle(1, 2, 3), i).archetype.random() for i in range(200)}) == 200
