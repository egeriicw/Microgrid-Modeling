"""End-use scaling (perturbation.end_use_factors, launch plan D3): random per-building multipliers on groups of
electric end uses, applied to the hourly and 15-minute load, recorded in the results, and never silently skipped.

Expected values are worked out by hand on small constant-load files, or read from the files with pandas,
independently of the engine's loader.
"""

from __future__ import annotations

import copy
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from microgrid.community_load.synthetic import ensemble, loader, outputs, run
from microgrid.community_load.synthetic._types import ArchetypePool, BuildingSelection
from microgrid.community_load.synthetic.config import (
    CategoryBounds,
    CompositionConfig,
    DataConfig,
    EndUseFactorConfig,
    EnsembleConfig,
    MultifamilyConfig,
    PerturbationConfig,
    ScenarioConfig,
    config_from_dict,
    load_config,
)
from microgrid.community_load.synthetic.end_uses import END_USE_COLUMN_GROUPS, END_USE_GROUPS, end_use_of
from microgrid.community_load.synthetic.perturbation import draw_end_use_factors
from microgrid.community_load.synthetic.rng import derive_run_rng, make_rng_bundle
from tests.fixtures.synthetic_data import RESSTOCK_KWH_COL, build_synthetic_dataset
from tests.test_run_facade import build_tiny_config

TOT = "out.electricity.total.energy_consumption..kwh"
LOW = "Multi-Family with 5+ Units, 1-3 Stories"


def _col(use: str) -> str:
    return f"out.electricity.{use}.energy_consumption..kwh"


#: kWh per 15 minutes of the hand-made building. Binary fractions, so float32 holds them exactly.
USES = {"lighting_interior": 0.125, "cooling": 0.25, "heating_fans_pumps": 0.0625, "refrigerator": 0.03125}
DECOYS = {
    "in.sqft": 900.0,
    "out.electricity.cooling.energy_consumption_intensity..kwh_per_ft2": 7.0,
    "out.natural_gas.heating.energy_consumption..kwh": 11.0,
    "out.natural_gas.hot_water.energy_consumption..kwh": 13.0,
    "out.site_energy.total.energy_consumption..kwh": 17.0,
    _col("net"): 19.0,
    _col("pv"): -23.0,
}
FACTORS = {"hvac": 2.0, "lighting": 0.5}
#: By hand, per 15 minutes and dwelling: hvac (0.25 + 0.0625) x (2 - 1) + lighting 0.125 x (0.5 - 1) = +0.25 kWh.
DELTA = 0.25


def _frame(step: str = "15min", end_stamped: bool = False, uses: dict[str, float] = USES, total: float = 1.0):
    idx = pd.date_range("2018-01-01", "2019-01-01", freq=step, inclusive="left")
    stamps = idx + pd.Timedelta(step) if end_stamped else idx
    ramp = np.where(idx.hour == 12, 2.0, 1.0)  # the noon hour uses double, so a misplaced hour is visible
    cols = {TOT: ramp * total, **{_col(u): ramp * v for u, v in uses.items()}}
    cols[_col("freezer")] = cols[TOT] - ramp * sum(uses.values())  # unscaled: the end uses add up to the total
    df = pd.DataFrame({k: v.astype("float32") for k, v in cols.items()})
    df.insert(0, "timestamp", stamps)
    return df.assign(**DECOYS)


def _write(root: Path, bldg_id: int, df: pd.DataFrame) -> Path:
    base = root / "upgrade=0" / "state=DC"
    base.mkdir(parents=True, exist_ok=True)
    path = base / f"{bldg_id}-0.parquet"
    df.to_parquet(path, index=False)
    return path


def _sel(units: float = 1.0, source: str = "resstock", bldg_id: int = 1) -> BuildingSelection:
    return BuildingSelection(bldg_id=bldg_id, category="c", source=source, unit_multiplier=units)


CFG = ScenarioConfig(data=DataConfig(upgrade="0", state="DC"))


def _base_and_scaled(root: Path, units: float = 1.0, factors: dict[str, float] | None = None, btype: str = LOW):
    dirs = {"resstock": root}
    base = loader.load_and_scale_profile(_sel(units), dirs, CFG, building_type=btype)
    found = loader.load_end_use_change(_sel(units), dirs, CFG, factors or FACTORS, building_type=btype)
    return base, ensemble.perturbation.add_end_use_change(base, found.change)


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()


# --- 1. what is scaled, in both series ---------------------------------------------------------------------------


@pytest.mark.parametrize("end_stamped", [False, True], ids=["start_stamped", "end_stamped"])
@pytest.mark.parametrize("units", [1.0, 4.0])
def test_total_moves_by_the_scaled_electric_end_uses_times_the_unit_count(tmp_path, end_stamped, units):
    _write(tmp_path, 1, _frame(end_stamped=end_stamped))
    base, out = _base_and_scaled(tmp_path, units)
    noon = out.hourly_kwh.index.hour == 12
    # hand: 4 quarters x (1.0 + 0.25) kWh x units, doubled in the noon hour
    np.testing.assert_array_equal(out.hourly_kwh.to_numpy(), np.where(noon, 2.0, 1.0) * 4 * (1.0 + DELTA) * units)
    q_noon = out.kwh_15min.index.hour == 12
    np.testing.assert_array_equal(out.kwh_15min.to_numpy(), np.where(q_noon, 2.0, 1.0) * (1.0 + DELTA) * units)
    np.testing.assert_array_equal(out.kwh_15min.to_numpy().reshape(-1, 4).sum(axis=1), out.hourly_kwh.to_numpy())
    assert out.hourly_kwh.index.equals(base.hourly_kwh.index) and out.kwh_15min.index.equals(base.kwh_15min.index)
    assert (len(out.hourly_kwh), out.hourly_kwh.index[0]) == (8760, pd.Timestamp("2018-01-01"))
    # 35,040 quarters, plus the 365 noon hours' 4 quarters counted once more
    assert out.perturbed_annual_kwh - out.original_annual_kwh == DELTA * units * (35040 + 365 * 4)


def test_unit_count_is_not_applied_where_the_total_was_not_multiplied(tmp_path):
    """A unit count on a building type that is not multifamily never multiplies the total, so not the change either."""
    _write(tmp_path, 1, _frame())
    _, out = _base_and_scaled(tmp_path, 4.0, btype="Single-Family Detached")
    assert out.hourly_kwh.iloc[0] == 4 * (1.0 + DELTA)


@pytest.mark.parametrize(("step", "per_hour"), [("60min", 1), ("30min", 2), ("5min", 12)])
def test_a_file_not_on_15_minutes_is_scaled_in_the_hourly_series_only(tmp_path, step, per_hour):
    _write(tmp_path, 1, _frame(step=step, end_stamped=True))
    _, out = _base_and_scaled(tmp_path, 3.0)
    assert out.kwh_15min is None
    assert out.hourly_kwh.iloc[0] == per_hour * (1.0 + DELTA) * 3
    assert out.hourly_kwh.iloc[12] == 2 * per_hour * (1.0 + DELTA) * 3


def test_real_shaped_values_conserve_energy_every_quarter_hour(synthetic_dataset):
    """Independent check with pandas on the fixture's noisy files: total + sum of (scaled - original)."""
    bid = synthetic_dataset.resstock_ids[0]
    path = synthetic_dataset.resstock_dir / "upgrade=0" / "state=DC" / f"{bid}-0.parquet"
    df = pd.read_parquet(path).astype({c: "float64" for c in pd.read_parquet(path).columns if c.startswith("out.")})
    f = {"hvac": 1.7, "lighting": 0.6, "plug_loads": 1.1}
    want = df[TOT].copy()
    for use, g in (("cooling", "hvac"), ("heating", "hvac"), ("lighting", "lighting"), ("plug_loads", "plug_loads")):
        want += df[_col(use)] * f[g] - df[_col(use)]
    dirs = synthetic_dataset.data_dirs
    base = loader.load_and_scale_profile(_sel(bldg_id=bid), dirs, CFG)
    out = ensemble.perturbation.add_end_use_change(
        base, loader.load_end_use_change(_sel(bldg_id=bid), dirs, CFG, f).change
    )
    np.testing.assert_allclose(out.kwh_15min.to_numpy(), want.to_numpy(), rtol=1e-12)
    np.testing.assert_allclose(out.hourly_kwh.to_numpy(), want.to_numpy().reshape(-1, 4).sum(axis=1), rtol=1e-6)


def test_a_group_with_zero_use_leaves_the_profile_bit_for_bit_unchanged(tmp_path):
    """Real files carry every column, zero where the home lacks it (e.g. gas water heating)."""
    _write(tmp_path, 1, _frame(uses={**USES, "hot_water": 0.0}))
    base, out = _base_and_scaled(tmp_path, factors={"hot_water": 3.0})
    pd.testing.assert_series_equal(out.hourly_kwh, base.hourly_kwh, check_exact=True)
    pd.testing.assert_series_equal(out.kwh_15min, base.kwh_15min, check_exact=True)


@pytest.mark.parametrize(("ratio", "word"), [(1.01, "more"), (0.99, "less")])
def test_a_home_whose_end_uses_do_not_add_up_to_its_total_is_refused(tmp_path, ratio, word):
    """11,199 published DC and MD models agree within 0.08%, five 15-minute files within 0.004%."""
    df = _frame()
    ends = [c for c in df.columns if end_use_of(c)]
    df[ends] = (df[ends] * ratio).astype("float32")
    _write(tmp_path, 1, df)
    with pytest.raises(ValueError, match=rf"building resstock/1\b.*{word} than the electricity total"):
        _base_and_scaled(tmp_path)


def test_a_home_file_with_some_end_uses_without_a_unit_is_refused_naming_them(tmp_path):
    _write(tmp_path, 1, _frame().rename(columns={_col("cooling"): "out.electricity.cooling.energy_consumption"}))
    with pytest.raises(ValueError, match=r"resstock/1\b.*mix.*out\.electricity\.cooling\.energy_consumption\b"):
        _base_and_scaled(tmp_path)


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -0.001])
def test_a_missing_or_negative_end_use_value_fails_loudly_and_names_the_building(tmp_path, bad):
    df = _frame()
    df.loc[5, _col("cooling")] = bad
    _write(tmp_path, 1, df)
    with pytest.raises(ValueError, match=r"building resstock/1\b.*cooling.*negative, missing or non-finite"):
        _base_and_scaled(tmp_path)


# --- 4. the column table ------------------------------------------------------------------------------------------

#: The 30 out.electricity.<name>.energy_consumption..kwh columns of five real DC ResStock 2025 Release 1 files
#: (read 2026-12-28; all five files have the same 192 columns).
REAL_RESSTOCK = {
    "lighting": ["lighting_exterior", "lighting_garage", "lighting_interior"],
    "plug_loads": ["plug_loads"],
    "hvac": [
        "cooling",
        "cooling_fans_pumps",
        "heating",
        "heating_fans_pumps",
        "heating_hp_bkup",
        "heating_hp_bkup_fa",
    ],
    "hot_water": ["hot_water", "hot_water_solar_th"],
    None: [
        "ceiling_fan",
        "clothes_dryer",
        "clothes_washer",
        "dishwasher",
        "ev_charging",
        "freezer",
        "mech_vent",
        "permanent_spa_heat",
        "permanent_spa_pump",
        "pool_heater",
        "pool_pump",
        "range_oven",
        "refrigerator",
        "television",
        "well_pump",
    ],
}


def test_every_real_resstock_end_use_column_has_a_stated_group_or_is_stated_unscaled():
    for group, uses in REAL_RESSTOCK.items():
        for use in uses:
            assert end_use_of(_col(use)) == use
            assert END_USE_COLUMN_GROUPS[use] == group, use
    assert sum(len(v) for v in REAL_RESSTOCK.values()) + len(("total", "net", "pv")) == 30
    assert set(END_USE_COLUMN_GROUPS.values()) == {*END_USE_GROUPS, None}


@pytest.mark.parametrize(
    "column",
    [
        *DECOYS,
        TOT,
        _col("purchased"),
        "out.electricity.total.jan.energy_consumption..kwh",
        "out.electricity.cooling.energy_savings..kwh",
        "out.electricity.cooling.energy_consumption",  # the unsuffixed ComStock spelling: not supported
        "x" + _col("cooling"),
        _col("cooling") + "\n",
        "timestamp",
    ],
)
def test_columns_that_are_never_end_uses(column):
    assert end_use_of(column) is None


def test_an_unknown_end_use_column_is_left_unscaled_and_named(tmp_path):
    _write(tmp_path, 1, _frame(uses={**USES, "water_heating_new": 0.5}))  # contains "heating"; must not become hvac
    found = loader.load_end_use_change(_sel(), {"resstock": tmp_path}, CFG, FACTORS)
    assert found.unrecognised == ("water_heating_new",)
    assert found.change.iloc[0] == DELTA


# --- 2. nothing changes when off ----------------------------------------------------------------------------------


def _mixed(ds, perturbation: dict | None) -> dict:
    raw = build_tiny_config(ds)
    raw["composition"] = {
        "total_buildings": 6,
        "method": "dirichlet",
        "categories": {
            "sfd": {"min_fraction": 0.1, "max_fraction": 0.7},
            "mf_mid": {"min_fraction": 0.1, "max_fraction": 0.7},
            "office": {"fixed_count": 1, "source": "comstock"},
        },
    }
    raw["archetype_filters"] = {
        "resstock": {
            "sfd": {"building_type_heights": ["Single-Family Detached"]},
            "mf_mid": {"building_type_heights": ["Multi-Family with 5+ Units, 4-7 Stories"]},
        },
        "comstock": {"office": {"building_types": ["SmallOffice", "MediumOffice"]}},
    }
    raw["ensemble"] = {"mode": "fixed", "max_runs": 4}
    raw.pop("perturbation")
    if perturbation is not None:
        raw["perturbation"] = perturbation
    return raw


SIGMAS = {"hvac": {"sigma": 0.3}, "lighting": {"sigma": 0.2}}
ON = {"enabled": True, "max_temporal_shift_hours": 2, "end_use_factors": SIGMAS}


def _doc(raw: dict) -> dict:
    return json.loads(json.dumps(run.run_scenario(copy.deepcopy(raw)).to_dict(), allow_nan=False))


def _strip_setting(doc: dict) -> dict:
    doc["config_snapshot"]["perturbation"].pop("end_use_factors")
    return doc


def test_off_or_empty_factors_change_nothing_and_read_no_extra_column(synthetic_dataset, monkeypatch):
    seen: list[list[str] | None] = []
    real = loader._read_parquet
    monkeypatch.setattr(loader, "_read_parquet", lambda p, c: (seen.append(c if c is None else list(c)), real(p, c))[1])
    off = {"enabled": False, "max_temporal_shift_hours": 2}
    assert _strip_setting(_doc(_mixed(synthetic_dataset, {**off, "end_use_factors": SIGMAS}))) == _strip_setting(
        _doc(_mixed(synthetic_dataset, off))
    )
    shift_only = {"enabled": True, "max_temporal_shift_hours": 2}
    empty = _doc(_mixed(synthetic_dataset, {**shift_only, "end_use_factors": {}}))
    assert empty == _doc(_mixed(synthetic_dataset, shift_only))
    assert "end_use_factors" not in empty["results"]
    assert seen and all(c is not None and len(c) == 2 for c in seen)


# --- 3. random draws ----------------------------------------------------------------------------------------------


def _shifts(res) -> list[list[int]]:
    return [[log.get("shift_hours", 0) for log in r.perturbation_logs] for r in res.ensemble.runs]


def _picked(res) -> list:
    return [(r.composition.counts, r.selections) for r in res.ensemble.runs]


@pytest.mark.parametrize("mode", ["copy", "sampled"])
def test_turning_factors_on_moves_no_other_random_draw(synthetic_dataset, mode):
    raws = [_mixed(synthetic_dataset, {**ON, "end_use_factors": f}) for f in ({}, SIGMAS)]
    if mode == "sampled":
        for raw in raws:
            raw["multifamily"] = {"mode": "sampled", "match_on": ["geometry_building_type_height"], "min_pool": 1}
    off, on = (run.run_scenario(raw) for raw in raws)
    assert _picked(on) == _picked(off)
    assert _shifts(on) == _shifts(off) and any(any(s) for s in _shifts(off))
    assert [m["annual_energy_kwh"] for m in on.metrics] != [m["annual_energy_kwh"] for m in off.metrics]


def test_same_seed_same_numbers_and_another_perturbation_seed_other_factors(synthetic_dataset):
    raw = _mixed(synthetic_dataset, ON)
    first = _doc(raw)
    assert _doc(raw) == first
    raw["rng"]["perturbation_seed"] += 1
    assert [m["annual_energy_kwh"] for m in _doc(raw)["metrics"]] != [m["annual_energy_kwh"] for m in first["metrics"]]


def test_the_factor_stream_is_its_own_and_draws_all_groups_in_a_fixed_order():
    """Stream: SeedSequence(perturbation seed, spawn_key=(4, run)). Per building: one standard normal per group in
    END_USE_GROUPS order, whether configured or not; factor = exp(sigma x z)."""
    cfg = PerturbationConfig(enabled=True, end_use_factors={g: EndUseFactorConfig(s) for g, s in (("hvac", 0.3),)})
    rng = derive_run_rng(make_rng_bundle(1, 2, 3), 7)
    z = np.random.default_rng(np.random.SeedSequence(entropy=3, spawn_key=(4, 7))).standard_normal((2, 4))
    assert END_USE_GROUPS == ("lighting", "plug_loads", "hvac", "hot_water")
    for i in range(2):
        assert draw_end_use_factors(cfg, rng.end_use) == {"hvac": pytest.approx(math.exp(0.3 * z[i, 2]), rel=1e-15)}
    # the shift stream is untouched
    fresh = derive_run_rng(make_rng_bundle(1, 2, 3), 7)
    assert rng.perturbation.bit_generator.state == fresh.perturbation.bit_generator.state


def test_adding_a_group_does_not_change_another_groups_factors(synthetic_dataset):
    def hvac(factors):
        res = run.run_scenario(_mixed(synthetic_dataset, {**ON, "end_use_factors": factors}))
        return [[log.get("end_use_factors", {}).get("hvac") for log in r.perturbation_logs] for r in res.ensemble.runs]

    assert hvac({"hvac": {"sigma": 0.3}}) == hvac({"plug_loads": {"sigma": 0.5}, "hvac": {"sigma": 0.3}})


def test_factors_have_median_one_and_the_configured_spread():
    cfg = PerturbationConfig(enabled=True, end_use_factors={"hvac": EndUseFactorConfig(0.2)})
    rng = np.random.default_rng(0)
    logs = np.log([draw_end_use_factors(cfg, rng)["hvac"] for _ in range(20000)])
    assert abs(np.median(logs)) < 0.006 and logs.std() == pytest.approx(0.2, rel=0.02)


# --- 5 and 4: files or groups without columns ---------------------------------------------------------------------


@pytest.fixture
def own_dataset(tmp_path):
    return build_synthetic_dataset(tmp_path / "ds")


def _drop_columns(ds, keep, only: set[int] | None = None) -> None:
    """Drop columns; the energy of dropped end uses goes to the refrigerator, so the rest still add up."""
    for path in (ds.resstock_dir / "upgrade=0" / "state=DC").glob("*.parquet"):
        if only is None or int(path.stem.split("-")[0]) in only:
            df = pd.read_parquet(path)
            if keep(_col("refrigerator")):
                df[_col("refrigerator")] += df[[c for c in df.columns if end_use_of(c) and not keep(c)]].sum(axis=1)
            df[[c for c in df.columns if keep(c)]].to_parquet(path, index=False)


def test_a_totals_only_home_file_fails_loudly_only_when_factors_are_on(own_dataset):
    _drop_columns(own_dataset, lambda c: c in ("timestamp", RESSTOCK_KWH_COL))
    run.run_scenario(_mixed(own_dataset, {**ON, "enabled": False}))
    with pytest.raises(ValueError, match=r"-0\.parquet.*no electric end-use column.*end_use_factors"):
        run.run_scenario(_mixed(own_dataset, ON))


def test_a_group_no_building_has_fails_the_run(own_dataset):
    """The fixture files have no hot water column."""
    raw = _mixed(own_dataset, {**ON, "end_use_factors": {**SIGMAS, "hot_water": {"sigma": 0.1}}})
    with pytest.raises(ValueError, match=r"perturbation\.end_use_factors: .*hot_water"):
        run.run_scenario(raw)


def test_a_group_only_some_buildings_have_is_recorded_not_fatal(own_dataset):
    pool = pd.read_excel(own_dataset.resstock_chars, sheet_name="building_characteristics")
    sfd = set(pool.loc[pool["in.geometry_building_type_height"] == "Single-Family Detached", "bldg_id"])
    _drop_columns(own_dataset, lambda c: "lighting" not in c, only=sfd)
    res = run.run_scenario(_mixed(own_dataset, ON))
    block = res.to_dict()["results"]["end_use_factors"]
    n = {c: sum(s.category == c for r in res.ensemble.runs for s in r.selections) for c in ("sfd", "mf_mid", "office")}
    assert min(n.values()) > 0
    assert block["groups"]["lighting"] == {
        "sigma": 0.2,
        "n_buildings_scaled": n["mf_mid"] + n["office"],
        "n_buildings_without_columns": n["sfd"],
    }
    assert block["groups"]["hvac"]["n_buildings_scaled"] == sum(n.values())
    logs = [log for r in res.ensemble.runs for log in r.perturbation_logs]
    assert [log["end_use_groups_without_columns"] for log in logs if "end_use_groups_without_columns" in log] == [
        ["lighting"]
    ] * n["sfd"]


# --- 7. what the results say --------------------------------------------------------------------------------------


def test_results_record_settings_and_counts_homes_and_commercial_alike(synthetic_dataset):
    doc = _doc(_mixed(synthetic_dataset, ON))
    assert doc["schema_version"] == doc["results"]["schema_version"] == "1.5"
    block = doc["results"]["end_use_factors"]
    assert block["applied"] is True and block["n_buildings"] == 24
    assert block["n_buildings_scaled"] == 24
    assert block["n_buildings_not_scaled"] == {}
    assert {g: v["sigma"] for g, v in block["groups"].items()} == {"hvac": 0.3, "lighting": 0.2}
    assert block["unrecognised_end_uses"] == []
    assert "median 1" in block["note"]


def test_sampled_multifamily_buildings_skip_factors_and_the_results_say_so(synthetic_dataset):
    sampled = {"mode": "sampled", "match_on": ["geometry_building_type_height"], "min_pool": 1}
    off, on = (
        run.run_scenario({**_mixed(synthetic_dataset, {**ON, "end_use_factors": f}), "multifamily": sampled})
        for f in ({}, SIGMAS)
    )
    n_mf = sum(bool(s.donor_ids) for r in on.ensemble.runs for s in r.selections)
    assert n_mf > 0
    block = on.to_dict()["results"]["end_use_factors"]
    assert block["n_buildings_not_scaled"] == {"sampled_multifamily": n_mf}
    for a, b in zip(off.ensemble.runs, on.ensemble.runs, strict=True):
        pd.testing.assert_series_equal(a.category_profiles["mf_mid"], b.category_profiles["mf_mid"], check_exact=True)


def _refused_up_front(raw: dict) -> None:
    tried: list[int] = []
    with pytest.raises(ValueError, match=r"perturbation\.end_use_factors: .*no building category .*can be scaled"):
        run.run_scenario(raw, should_cancel=lambda: bool(tried.append(1)))
    assert tried == []  # polled before each variation: none was started


SAMPLED = {"mode": "sampled", "match_on": ["geometry_building_type_height"], "min_pool": 1}


def test_a_run_of_only_sampled_multifamily_is_refused_before_the_first_variation(synthetic_dataset):
    raw = build_tiny_config(synthetic_dataset)
    raw["perturbation"] = ON
    run.run_scenario(raw)  # copy mode: can be scaled
    _refused_up_front({**raw, "multifamily": SAMPLED})
    run.run_scenario({**raw, "multifamily": SAMPLED, "perturbation": {**ON, "enabled": False}})


@pytest.mark.parametrize("empty", [{"fixed_count": 0}, {"min_fraction": 0.0, "max_fraction": 0.0}])
@pytest.mark.parametrize("source", ["resstock", "comstock"])
def test_a_scalable_category_that_can_only_be_empty_does_not_count(synthetic_dataset, empty, source):
    """The other category, sampled multifamily buildings, is never scaled."""
    raw = {**_mixed(synthetic_dataset, ON), "multifamily": SAMPLED}
    name = "sfd" if source == "resstock" else "office"
    sampled = {"min_fraction": 0.0, "max_fraction": 1.0}
    raw["composition"] = {"total_buildings": 3, "categories": {name: {**empty, "source": source}, "mf_mid": sampled}}
    _refused_up_front(raw)
    raw["composition"]["categories"] = {
        name: {"min_fraction": 0, "max_fraction": 1, "source": source},
        "mf_mid": {**sampled, "fixed_count": 3},
    }
    _refused_up_front(raw)  # the fixed multifamily buildings leave nothing for the ranged category


def _homes_optional(ds, hot_water: bool) -> dict:
    """Two buildings, homes 0 to 30% of them: many variations have no home."""
    factors = {"hot_water": {"sigma": 0.1}} if hot_water else {"hvac": {"sigma": 0.3}}
    raw = _mixed(ds, {**ON, "end_use_factors": factors})
    raw["composition"] = {
        "total_buildings": 2,
        "categories": {
            "sfd": {"min_fraction": 0.0, "max_fraction": 0.3},
            "office": {"min_fraction": 0.7, "max_fraction": 1.0, "source": "comstock"},
        },
    }
    return raw


def test_a_run_whose_homes_may_be_absent_never_fails_for_want_of_a_home(synthetic_dataset):
    """Valid files and settings: the outcome is the same for every seed, also when no home is drawn at all."""
    has_home = set()
    for seed in range(12):
        raw = _homes_optional(synthetic_dataset, hot_water=False)
        raw["rng"]["composition_seed"], raw["ensemble"]["max_runs"] = seed, 1
        res = run.run_scenario(raw)
        assert res.to_dict()["results"]["end_use_factors"]["applied"] is True  # the offices are scaled
        has_home.add(any(s.source == "resstock" for s in res.ensemble.runs[0].selections))
    assert has_home == {True, False}


def test_a_group_no_home_has_fails_after_the_first_variation_when_every_variation_has_a_home(synthetic_dataset):
    raw = _mixed(synthetic_dataset, {**ON, "end_use_factors": {"hot_water": {"sigma": 0.1}}})
    del raw["composition"]["categories"]["mf_mid"]  # sfd is the only ranged category, so always present
    raw["composition"]["categories"]["sfd"] = {"min_fraction": 0.0, "max_fraction": 1.0}
    tried: list[int] = []
    with pytest.raises(ValueError, match=r"after the first variation.*hot_water"):
        run.run_scenario(raw, should_cancel=lambda: bool(tried.append(1)))
    assert len(tried) == 1


def _seed_whose_first_variation_has_a_home(ds) -> int:
    for seed in range(50):
        raw = _homes_optional(ds, hot_water=False)
        raw["rng"]["composition_seed"], raw["ensemble"]["max_runs"] = seed, 1
        if any(s.source == "resstock" for s in run.run_scenario(raw).ensemble.runs[0].selections):
            return seed
    raise AssertionError("no seed gave a home")


def test_a_group_no_home_has_warns_first_and_fails_at_the_end_when_homes_may_be_absent(synthetic_dataset, caplog):
    raw = _homes_optional(synthetic_dataset, hot_water=True)
    raw["ensemble"]["max_runs"] = 12
    raw["rng"]["composition_seed"] = _seed_whose_first_variation_has_a_home(synthetic_dataset)
    tried: list[int] = []
    with caplog.at_level("WARNING"), pytest.raises(ValueError, match=r"no building in the run.*hot_water"):
        run.run_scenario(raw, should_cancel=lambda: bool(tried.append(1)))
    assert len(tried) == 12
    assert sum("hot_water" in r.getMessage() for r in caplog.records) == 1


def test_the_block_is_present_when_no_variation_was_accepted(synthetic_dataset):
    raw = _mixed(synthetic_dataset, ON)
    raw["feasibility"] = {"hard": {"peak_kw": {"min": 1e8}}}
    block = _doc(raw)["results"]["end_use_factors"]
    assert (block["applied"], block["n_buildings"], block["groups"]["hvac"]["sigma"]) == (False, 0, 0.3)


def test_the_overview_file_names_the_factors_only_when_they_are_on(synthetic_dataset, tmp_path):
    texts = []
    for i, f in enumerate(({}, SIGMAS)):
        cfg = config_from_dict(_mixed(synthetic_dataset, {**ON, "end_use_factors": f}))
        outputs.write_overview_txt(cfg, run.run_scenario(cfg).ensemble, tmp_path, str(i))
        texts.append((tmp_path / f"{i}-overview.txt").read_text())
    assert "End-use" not in texts[0]
    assert "End-use factors (lognormal sigma): hvac=0.3, lighting=0.2" in texts[1]


def test_the_note_gives_each_groups_mean_multiplier_as_a_number(synthetic_dataset):
    note = _doc(_mixed(synthetic_dataset, ON))["results"]["end_use_factors"]["note"]
    assert "lighting 1.0202, hvac 1.0460" in note  # exp(0.2^2 / 2) and exp(0.3^2 / 2)
    assert "slightly above" not in note and "not calibrated" in note


def test_the_results_count_buildings_beyond_the_energy_tolerance(synthetic_dataset):
    res = run.run_scenario(_mixed(synthetic_dataset, {**ON, "energy_tolerance": 0.04}))
    block = res.to_dict()["results"]["end_use_factors"]
    want = 0
    for r in res.ensemble.runs:
        for sel, log in zip(r.selections, r.perturbation_logs, strict=True):
            if "end_use_factors" not in log:
                continue
            path = synthetic_dataset.data_dirs[sel.source] / "upgrade=0" / "state=DC" / f"{sel.bldg_id}-0.parquet"
            kwh = pd.read_parquet(path).drop(columns="timestamp").astype("float64").sum()
            if sel.source == "comstock":  # its own names, without a unit
                kwh = kwh.rename(lambda c: f"{c}..kwh".replace("interior_lighting", "lighting"))
            f = log["end_use_factors"]
            moved = (f["hvac"] - 1) * (kwh[_col("cooling")] + kwh[_col("heating")])
            want += abs(moved + (f["lighting"] - 1) * kwh[_col("lighting")]) > 0.04 * kwh[TOT]
    assert 0 < want < block["n_buildings_scaled"]
    assert (block["energy_tolerance"], block["n_buildings_beyond_energy_tolerance"]) == (0.04, want)


# --- 8. conservation through a whole run, by hand -----------------------------------------------------------------


@pytest.mark.parametrize("shift", [0, 3])
def test_run_energy_change_equals_the_weighted_end_use_change_by_hand(tmp_path, shift):
    for i in (1, 2, 3):
        _write(tmp_path, i, _frame(end_stamped=i == 2, total=float(i)))
    chars = pd.DataFrame(
        {
            "bldg_id": [1, 2, 3],
            "in.geometry_building_type_height": LOW,
            "in.geometry_building_number_units_mf": [4.0, 5.0, 6.0],
        }
    )
    pool = ArchetypePool({"mf": [1, 2, 3]}, {}, chars, pd.DataFrame())
    cfg = ScenarioConfig(
        data=DataConfig(upgrade="0", state="DC"),
        composition=CompositionConfig(total_buildings=5, categories={"mf": CategoryBounds(fixed_count=5)}),
        perturbation=PerturbationConfig(
            enabled=True,
            max_temporal_shift_hours=shift,
            end_use_factors={"hvac": EndUseFactorConfig(0.4), "lighting": EndUseFactorConfig(0.4)},
        ),
        ensemble=EnsembleConfig(mode="fixed", max_runs=1),
        multifamily=MultifamilyConfig(),
    )
    r = ensemble._run_single(0, pool, cfg, derive_run_rng(make_rng_bundle(1, 2, 3), 0), {"resstock": tmp_path})
    weight = 35040 + 365 * 4  # quarters of the year, noon ones counted twice
    want_total = want_change = 0.0
    for sel, log in zip(r.selections, r.perturbation_logs, strict=True):
        f, units = log["end_use_factors"], 3 + sel.bldg_id
        assert sel.unit_multiplier == units
        want_total += units * sel.bldg_id * weight
        want_change += units * weight * ((0.25 + 0.0625) * (f["hvac"] - 1) + 0.125 * (f["lighting"] - 1))
    assert abs(want_change) > 100
    assert r.annual_energy_kwh - want_total == pytest.approx(want_change, rel=1e-9)
    assert r.residential_profile_15min.sum() - want_total == pytest.approx(want_change, rel=1e-9)
    np.testing.assert_allclose(
        r.residential_profile_15min.to_numpy().reshape(-1, 4).sum(axis=1), r.total_profile.to_numpy(), rtol=1e-12
    )


def test_per_building_profiles_replay_the_recorded_factors(synthetic_dataset):
    cfg = config_from_dict(_mixed(synthetic_dataset, ON))
    d = cfg.data
    pool = ensemble_pool(cfg, d)
    res = run.run_scenario(cfg, pool=pool)
    for r in res.ensemble.runs:
        ps = ensemble.building_profiles(r, pool, cfg, synthetic_dataset.data_dirs)  # checks the sums itself
        np.testing.assert_allclose(sum(p.hourly_kwh.to_numpy() for p in ps), r.total_profile.to_numpy(), rtol=1e-12)
        assert [p.perturbation_log for p in ps] == r.perturbation_logs
        for p in ps:
            assert p.perturbed_annual_kwh == pytest.approx(p.hourly_kwh.sum())


def ensemble_pool(cfg, d):
    from microgrid.community_load.synthetic import archetype

    bg = Path(d.background_dir)
    return archetype.build_archetype_pool(bg / d.resstock_chars_file, bg / d.comstock_chars_file, cfg)


# --- 6. memory: only the needed columns, inside the same bound ----------------------------------------------------


def test_only_the_configured_groups_columns_are_read_once_and_cached_read_only(tmp_path, monkeypatch):
    seen: list[list[str]] = []
    real = loader._read_parquet
    monkeypatch.setattr(loader, "_read_parquet", lambda p, c: (seen.append(list(c)), real(p, c))[1])
    _write(tmp_path, 1, _frame())
    for _ in range(3):
        _base_and_scaled(tmp_path, factors={"hvac": 2.0})
    # every end use is read once, to check it against the total; only the configured group's sum is kept
    assert [sorted(c) for c in seen] == [sorted(["timestamp", TOT]), sorted(_col(u) for u in [*USES, "freezer"])]
    stats = loader.cache_stats()
    assert stats.entries == 2 and stats.bytes >= 35040 * (8 + 4 + 8)
    for entry in loader._cache.values():
        for arr in entry.sums.values() if isinstance(entry, loader._EndUseSums) else [entry.values]:
            assert not arr.flags.writeable


def test_the_cache_bound_holds_with_end_use_entries(tmp_path, monkeypatch):
    monkeypatch.setenv(loader.CACHE_ENV, "2")
    for i in range(1, 7):
        _write(tmp_path, i, _frame())
        for load in (loader.load_and_scale_profile, lambda *a: loader.load_end_use_change(*a, FACTORS)):
            load(_sel(bldg_id=i), {"resstock": tmp_path}, CFG)
            assert loader.cache_stats().bytes <= 2 * 2**20
    assert loader.cache_stats().evictions > 0
    monkeypatch.setenv(loader.CACHE_ENV, "0")
    loader.clear_cache()
    _base_and_scaled(tmp_path)
    assert loader.cache_stats().entries == 0


def test_results_do_not_depend_on_the_cache_size(synthetic_dataset, monkeypatch):
    raw = _mixed(synthetic_dataset, ON)
    want = _doc(raw)
    monkeypatch.setenv(loader.CACHE_ENV, "0")
    loader.clear_cache()
    assert _doc(raw) == want


# --- 9. configuration ---------------------------------------------------------------------------------------------


def _cfg_with(factors) -> dict:
    return {
        "composition": {"total_buildings": 1, "categories": {"a": {"fixed_count": 1}}},
        "perturbation": {"enabled": True, "end_use_factors": factors},
    }


@pytest.mark.parametrize(
    "sigma", [-0.1, 0, 0.0, float("nan"), float("inf"), 1.01, 50, True, "0.1", None], ids=lambda v: repr(v)
)
def test_bad_sigmas_are_refused_at_load_even_when_perturbation_is_off(sigma):
    raw = _cfg_with({"hvac": {"sigma": sigma}})
    raw["perturbation"]["enabled"] = False
    with pytest.raises(ValueError, match=r"perturbation\.end_use_factors\.hvac\.sigma"):
        config_from_dict(raw)


def test_unknown_group_missing_sigma_and_wrong_shapes_are_refused_at_load():
    with pytest.raises(ValueError, match=r"end_use_factors\.plug_load: unknown group.*did you mean `plug_loads`"):
        config_from_dict(_cfg_with({"plug_load": {"sigma": 0.1}}))
    with pytest.raises(ValueError, match=r"end_use_factors\.cooling: unknown group"):
        config_from_dict(_cfg_with({"cooling": {"sigma": 0.1}}))
    with pytest.raises(ValueError, match=r"end_use_factors\.hvac\.sigma: required"):
        config_from_dict(_cfg_with({"hvac": {}}))
    for shape in ([], None, "hvac", 0.1):
        with pytest.raises(ValueError, match=r"perturbation\.end_use_factors: expected a mapping"):
            config_from_dict(_cfg_with(shape))
    with pytest.raises(ValueError, match=r"end_use_factors\.hvac: expected a mapping"):
        config_from_dict(_cfg_with({"hvac": 0.1}))


def _layers(tmp_path, *factor_layers) -> ScenarioConfig:
    """Files l0 <- l1 <- l2 ..., each extending the one before; a layer is its end_use_factors."""
    comp = {"total_buildings": 1, "categories": {"a": {"fixed_count": 1}}}
    for i, factors in enumerate(factor_layers):
        doc = {"perturbation": {"end_use_factors": factors}}
        doc |= {"composition": comp} if i == 0 else {"extends": f"l{i - 1}.yaml"}
        (tmp_path / f"l{i}.yaml").write_text(yaml.safe_dump(doc))
    return load_config(tmp_path / f"l{len(factor_layers) - 1}.yaml")


TWO = {"hvac": {"sigma": 0.1}, "lighting": {"sigma": 0.2}}


def test_an_overlay_removes_inherited_groups_with_null(tmp_path):
    def groups(*layers):
        return {g: f.sigma for g, f in _layers(tmp_path, *layers).perturbation.end_use_factors.items()}

    assert groups(TWO, {"hvac": None}) == {"lighting": 0.2}
    assert groups(TWO, {"hvac": None, "lighting": {"sigma": 0.3}}) == {"lighting": 0.3}
    assert groups(TWO, None) == groups(TWO, {}) == groups(TWO, {"hvac": None, "lighting": None}) == {}
    assert groups(TWO, {"hvac": None}, {"hvac": {"sigma": 0.5}}) == {"hvac": 0.5, "lighting": 0.2}
    assert groups(TWO, {}, {"hvac": {"sigma": 0.5}}) == {"hvac": 0.5}


def test_null_that_removes_nothing_is_refused(tmp_path):
    with pytest.raises(ValueError, match=r"l1\.yaml.*hot_water.*not inherited"):
        _layers(tmp_path, TWO, {"hot_water": None})
    with pytest.raises(ValueError, match=r"end_use_factors\.hvacs: unknown group"):
        _layers(tmp_path, TWO, {"hvacs": None})
    with pytest.raises(ValueError, match=r"end_use_factors\.hvac: null .*extends"):
        config_from_dict(_cfg_with({"hvac": None}))


def test_refusals_say_what_to_change(tmp_path):
    with pytest.raises(ValueError, match=r"hvac\.sigma.*remove the group.*`hvac: null`"):
        _layers(tmp_path, TWO, {"hvac": {"sigma": 0}})
    with pytest.raises(ValueError, match=r"heating: unknown group.*`hvac`"):
        config_from_dict(_cfg_with({"heating": {"sigma": 0.2}}))
    with pytest.raises(ValueError, match=r"refrigerator: unknown group.*never scaled.*remove"):
        config_from_dict(_cfg_with({"refrigerator": {"sigma": 0.2}}))


@pytest.mark.parametrize("factors", [{"cooling": EndUseFactorConfig(0.1)}, {"hvac": EndUseFactorConfig(float("nan"))}])
def test_a_config_built_in_code_is_held_to_the_same_rules(factors):
    cfg = config_from_dict(_cfg_with({}))
    cfg.perturbation.end_use_factors = factors
    with pytest.raises(ValueError, match="end_use_factors"):
        run.run_scenario(cfg)


@pytest.mark.parametrize("name", ["dc_multifamily_baseline", "dc_mixed_adaptive"])
def test_the_owners_scenario_files_still_load(name):
    cfg = load_config(Path(__file__).parent.parent / "configs" / "scenarios" / f"{name}.yaml")
    assert set(cfg.perturbation.end_use_factors) == set(END_USE_GROUPS)
