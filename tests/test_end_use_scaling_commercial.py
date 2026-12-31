"""End-use scaling of commercial (ComStock) buildings (owner decision of 2026-12-30: "Scale commercial too").

The column names and the shape of the hand-made files are those of five real DC ComStock 2025 Release 3 files (read
2026-12-30): no unit in the name, kWh per 15 minutes, stamped at interval end, float32. Expected values are worked
out by hand, independently of the engine's loader.
"""

from __future__ import annotations

import copy
import json
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import ensemble, loader, run
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import DataConfig, ScenarioConfig, config_from_dict
from microgrid.community_load.synthetic.end_uses import (
    COLUMN_GROUPS_BY_SOURCE,
    COMMERCIAL_END_USE_COLUMN_GROUPS,
    END_USE_COLUMN_GROUPS,
    END_USE_GROUPS,
    end_use_of,
)
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_end_use_scaling import ON, SAMPLED, _doc, _mixed, ensemble_pool

TOT = "out.electricity.total.energy_consumption"


def _col(use: str) -> str:
    return f"out.electricity.{use}.energy_consumption"


#: Every electric end use of the real files, by the group the commercial table gives it.
REAL_COMSTOCK = {
    "lighting": ["exterior_lighting", "interior_lighting"],
    "plug_loads": ["interior_equipment"],
    "hvac": ["cooling", "fans", "heat_recovery", "heat_rejection", "heating", "pumps"],
    "hot_water": ["water_systems"],
    None: ["refrigeration"],
}

#: kWh per 15 minutes of the hand-made building: binary fractions, exact in float32. They add up to 1.0.
USES = {
    "interior_lighting": 0.125,
    "exterior_lighting": 0.0625,
    "interior_equipment": 0.25,
    "cooling": 0.125,
    "heating": 0.0625,
    "fans": 0.0625,
    "pumps": 0.03125,
    "heat_rejection": 0.015625,
    "heat_recovery": 0.015625,
    "water_systems": 0.125,
    "refrigeration": 0.125,
}
DECOYS = {
    "out.electricity.cooling.energy_consumption_intensity": 7.0,
    "out.natural_gas.heating.energy_consumption": 11.0,
    "out.natural_gas.interior_equipment.energy_consumption": 13.0,
    "out.district_heating.water_systems.energy_consumption": 17.0,
    "out.district_cooling.cooling.energy_consumption": 19.0,
    "out.site_energy.total.energy_consumption": 23.0,
    _col("net"): 29.0,
    _col("purchased"): 31.0,
    _col("pv"): -37.0,
}
FACTORS = {"lighting": 0.5, "plug_loads": 1.5, "hvac": 2.0, "hot_water": 3.0}
#: By hand: lighting 0.1875 x -0.5, plug 0.25 x 0.5, hvac 0.3125 x 1, hot water 0.125 x 2.
DELTA = -0.09375 + 0.125 + 0.3125 + 0.25


def _frame(step: str = "15min", end_stamped: bool = True, uses: dict[str, float] = USES, total: float = 1.0):
    idx = pd.date_range("2018-01-01", "2019-01-01", freq=step, inclusive="left")
    ramp = np.where(idx.hour == 12, 2.0, 1.0)  # the noon hour uses double, so a misplaced hour is visible
    cols = {TOT: ramp * total, **{_col(u): ramp * v for u, v in uses.items()}}
    df = pd.DataFrame({k: v.astype("float32") for k, v in cols.items()})
    df.insert(0, "timestamp", idx + pd.Timedelta(step) if end_stamped else idx)
    return df.assign(**DECOYS)


def _write(root: Path, df: pd.DataFrame, bldg_id: int = 1) -> None:
    base = root / "upgrade=0" / "state=DC"
    base.mkdir(parents=True, exist_ok=True)
    df.to_parquet(base / f"{bldg_id}-0.parquet", index=False)


CFG = ScenarioConfig(data=DataConfig(upgrade="0", state="DC"))
SEL = BuildingSelection(bldg_id=1, category="office", source="comstock", unit_multiplier=1.0)


def _base_and_scaled(root: Path, factors: dict[str, float] = FACTORS):
    dirs = {"comstock": root}
    base = loader.load_and_scale_profile(SEL, dirs, CFG)
    return base, ensemble.perturbation.add_end_use_change(
        base, loader.load_end_use_change(SEL, dirs, CFG, factors).change
    )


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()


@pytest.fixture
def own_dataset(tmp_path):
    return build_synthetic_dataset(tmp_path / "ds")


def _rewrite(directory: Path, change) -> None:
    for path in directory.rglob("*.parquet"):
        change(pd.read_parquet(path)).to_parquet(path, index=False)


# --- the column table ---------------------------------------------------------------------------------------------


def test_every_real_comstock_end_use_column_has_a_stated_group_or_is_stated_unscaled():
    for group, uses in REAL_COMSTOCK.items():
        for use in uses:
            assert end_use_of(_col(use), "comstock") == use
            assert COMMERCIAL_END_USE_COLUMN_GROUPS[use] == group, use
    # 14 real electricity columns: 11 end uses, and three that are not end uses (with the total, 15)
    assert sum(len(v) for v in REAL_COMSTOCK.values()) == 11
    extra = set(COMMERCIAL_END_USE_COLUMN_GROUPS) - {u for v in REAL_COMSTOCK.values() for u in v}
    assert extra == {"humidification"}  # named in NREL's own definition of the HVAC group, absent from the files
    assert set(COMMERCIAL_END_USE_COLUMN_GROUPS.values()) == {*END_USE_GROUPS, None}
    assert COLUMN_GROUPS_BY_SOURCE == {"resstock": END_USE_COLUMN_GROUPS, "comstock": COMMERCIAL_END_USE_COLUMN_GROUPS}


@pytest.mark.parametrize("column", [TOT, *DECOYS, _col("cooling") + "..kwh", _col("cooling") + "..kbtu", "timestamp"])
def test_columns_that_are_never_commercial_end_uses(column):
    assert end_use_of(column, "comstock") is None


# --- what is scaled, in both series -------------------------------------------------------------------------------


@pytest.mark.parametrize("end_stamped", [False, True], ids=["start_stamped", "end_stamped"])
def test_the_total_moves_by_the_scaled_commercial_end_uses(tmp_path, end_stamped):
    _write(tmp_path, _frame(end_stamped=end_stamped))
    base, out = _base_and_scaled(tmp_path)
    noon = np.where(out.hourly_kwh.index.hour == 12, 2.0, 1.0)
    np.testing.assert_array_equal(out.hourly_kwh.to_numpy(), noon * 4 * (1.0 + DELTA))
    np.testing.assert_array_equal(out.kwh_15min.to_numpy(), np.repeat(noon, 4) * (1.0 + DELTA))
    assert out.hourly_kwh.index.equals(base.hourly_kwh.index) and out.kwh_15min.index.equals(base.kwh_15min.index)
    assert out.kwh_15min.index[0] == pd.Timestamp("2018-01-01")
    assert out.perturbed_annual_kwh - out.original_annual_kwh == DELTA * (35040 + 365 * 4)


@pytest.mark.parametrize("group", END_USE_GROUPS)
def test_each_group_moves_only_its_own_columns(tmp_path, group):
    _write(tmp_path, _frame())
    base, out = _base_and_scaled(tmp_path, {group: 2.0})
    want = sum(USES[u] for u in REAL_COMSTOCK[group])
    assert out.kwh_15min.iloc[0] - base.kwh_15min.iloc[0] == want


@pytest.mark.parametrize(("step", "per_hour"), [("60min", 1), ("5min", 12)])
def test_a_commercial_file_on_another_step_is_scaled_in_the_hourly_series_only(tmp_path, step, per_hour):
    _write(tmp_path, _frame(step=step))
    _, out = _base_and_scaled(tmp_path)
    assert out.kwh_15min is None
    assert (out.hourly_kwh.iloc[0], out.hourly_kwh.iloc[12]) == (per_hour * (1 + DELTA), 2 * per_hour * (1 + DELTA))


def test_an_unknown_commercial_end_use_is_left_unscaled_and_named(tmp_path):
    _write(tmp_path, _frame(uses={**USES, "exterior_equipment": 0.5, "plug_loads": 0.5}, total=2.0))
    found = loader.load_end_use_change(SEL, {"comstock": tmp_path}, CFG, FACTORS)
    assert found.unrecognised == ("exterior_equipment", "plug_loads")  # a residential name is not a commercial one
    assert found.change.iloc[0] == DELTA


# --- bad files ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), -0.001])
def test_a_missing_or_negative_commercial_value_fails_loudly_and_names_the_building(tmp_path, bad):
    df = _frame()
    df.loc[5, _col("fans")] = bad
    _write(tmp_path, df)
    with pytest.raises(ValueError, match=r"building comstock/1\b.*fans.*negative, missing or non-finite"):
        _base_and_scaled(tmp_path)


@pytest.mark.parametrize(("ratio", "word"), [(3.412, "more"), (1 / 3.412, "less"), (1.002, "more"), (0.998, "less")])
@pytest.mark.parametrize("groups", [("lighting",), END_USE_GROUPS], ids=["one_group", "all_groups"])
def test_end_uses_that_do_not_add_up_to_the_total_are_refused(tmp_path, ratio, word, groups):
    """The real column names state no unit, so nothing in a name would show a change of unit (kBtu for kWh, say)."""
    df = _frame()
    ends = [_col(u) for u in USES]
    df[ends] = (df[ends] * ratio).astype("float32")
    _write(tmp_path, df)
    with pytest.raises(ValueError, match=rf"building comstock/1\b.*{word} than the electricity total.*same unit"):
        _base_and_scaled(tmp_path, dict.fromkeys(groups, 1.5))


def test_end_uses_within_a_thousandth_of_the_total_are_accepted(tmp_path):
    """3,501 published DC and MD models agree within 0.04%."""
    df = _frame()
    ends = [_col(u) for u in USES]
    for ratio in (0.9995, 1.0005):
        loader.clear_cache()
        _write(tmp_path, df.assign(**{c: (df[c] * ratio).astype("float32") for c in ends}))
        _, out = _base_and_scaled(tmp_path)
        assert out.kwh_15min.iloc[0] == pytest.approx(1 + DELTA * ratio, rel=1e-6)


def test_a_missing_value_in_an_unscaled_end_use_is_refused_too(tmp_path):
    """It would make the sum of the end uses, and so the check against the total, meaningless."""
    df = _frame()
    df.loc[5, _col("refrigeration")] = float("nan")
    _write(tmp_path, df)
    with pytest.raises(ValueError, match=r"building comstock/1\b.*refrigeration.*missing or non-finite"):
        _base_and_scaled(tmp_path)


def test_a_file_with_some_end_uses_in_another_spelling_is_refused_naming_them(tmp_path):
    _write(tmp_path, _frame().rename(columns={_col("fans"): _col("fans") + "..kwh"}))
    with pytest.raises(ValueError, match=r"comstock/1\b.*mix.*out\.electricity\.fans\.energy_consumption\.\.kwh"):
        _base_and_scaled(tmp_path)


def test_one_file_is_never_served_from_the_other_products_cache_entry(tmp_path):
    """Same path, both products: the home's cached sums must not answer for a commercial building."""
    _write(tmp_path, _frame().rename(columns=lambda c: c + "..kwh" if c.startswith("out.") else c))
    dirs = {"resstock": tmp_path, "comstock": tmp_path}
    home, office = (
        loader.load_end_use_change(replace(SEL, source=s), dirs, CFG, FACTORS) for s in ("resstock", "comstock")
    )
    assert home.has_end_uses and home.groups == ("hvac",)
    assert not office.has_end_uses and office.groups == () and office.change is None


def test_a_totals_only_commercial_file_fails_loudly_only_when_factors_are_on(own_dataset):
    _rewrite(own_dataset.comstock_dir, lambda df: df[["timestamp", TOT]])
    run.run_scenario(_mixed(own_dataset, {**ON, "enabled": False}))
    with pytest.raises(ValueError, match=r"-0\.parquet.*no electric end-use column.*end_use_factors"):
        run.run_scenario(_mixed(own_dataset, ON))


# --- whole runs ---------------------------------------------------------------------------------------------------


def _commercial_only(ds, perturbation=ON) -> dict:
    raw = _mixed(ds, perturbation)
    raw["composition"] = {"total_buildings": 2, "categories": {"office": {"fixed_count": 2, "source": "comstock"}}}
    del raw["archetype_filters"]["resstock"]
    return raw


def test_an_all_commercial_run_is_scaled_and_equals_a_recomputation_from_the_files(synthetic_dataset):
    raw = _commercial_only(synthetic_dataset, {**ON, "max_temporal_shift_hours": 0})
    res = run.run_scenario(raw)
    base = synthetic_dataset.comstock_dir / "upgrade=0" / "state=DC"
    for r in res.ensemble.runs:
        want = np.zeros(35040)
        for sel, log in zip(r.selections, r.perturbation_logs, strict=True):
            df = pd.read_parquet(base / f"{sel.bldg_id}-0.parquet")
            f = log["end_use_factors"]
            kwh = {c: df[c].to_numpy(dtype="float64") for c in df.columns if c != "timestamp"}
            want += kwh[TOT] + (f["lighting"] - 1) * kwh[_col("interior_lighting")]
            want += (f["hvac"] - 1) * (kwh[_col("cooling")] + kwh[_col("heating")])
        np.testing.assert_allclose(r.commercial_profile_15min.to_numpy(), want, rtol=1e-12)
        np.testing.assert_allclose(r.total_profile.to_numpy(), want.reshape(-1, 4).sum(axis=1), rtol=1e-6)
    block = res.to_dict()["results"]["end_use_factors"]
    assert (block["applied"], block["n_buildings"], block["n_buildings_scaled"]) == (True, 8, 8)
    assert block["n_buildings_not_scaled"] == {} and block["unrecognised_end_uses"] == []


def test_scaling_commercial_buildings_moves_no_residential_number(synthetic_dataset, monkeypatch):
    """The commercial building comes first in every variation, so a changed draw order would show in the homes."""
    raw = _mixed(synthetic_dataset, ON)
    cats = raw["composition"]["categories"]
    raw["composition"]["categories"] = {k: cats[k] for k in ("office", "sfd", "mf_mid")}
    on = run.run_scenario(copy.deepcopy(raw))
    real = ensemble._scale_end_uses
    monkeypatch.setattr(ensemble, "_scale_end_uses", lambda p, s, *a: p if s.source == "comstock" else real(p, s, *a))
    homes_only = run.run_scenario(raw)
    for a, b in zip(on.ensemble.runs, homes_only.ensemble.runs, strict=True):
        assert a.selections[0].source == "comstock" and len(a.selections) > 1
        pd.testing.assert_series_equal(a.residential_profile, b.residential_profile, check_exact=True)
        pd.testing.assert_series_equal(a.residential_profile_15min, b.residential_profile_15min, check_exact=True)
        assert not np.array_equal(a.commercial_profile.to_numpy(), b.commercial_profile.to_numpy())


def test_commercial_profiles_replay_the_recorded_factors(synthetic_dataset):
    cfg = config_from_dict(_commercial_only(synthetic_dataset))
    pool = ensemble_pool(cfg, cfg.data)
    for r in run.run_scenario(cfg, pool=pool).ensemble.runs:
        profiles = ensemble.building_profiles(r, pool, cfg, synthetic_dataset.data_dirs)  # checks the sums itself
        assert [p.perturbation_log for p in profiles] == r.perturbation_logs
        assert all("end_use_factors" in log for log in r.perturbation_logs)


def test_sampled_homes_with_a_commercial_building_are_not_refused_and_counted_apart(synthetic_dataset):
    raw = {**_mixed(synthetic_dataset, ON), "multifamily": SAMPLED}
    del raw["composition"]["categories"]["sfd"], raw["archetype_filters"]["resstock"]["sfd"]
    raw["composition"]["categories"]["mf_mid"] = {"min_fraction": 0.0, "max_fraction": 1.0}
    block = _doc(raw)["results"]["end_use_factors"]
    assert block["n_buildings_scaled"] == 4 and block["n_buildings_not_scaled"] == {"sampled_multifamily": 20}


def test_the_note_no_longer_says_commercial_buildings_are_not_scaled(synthetic_dataset):
    note = _doc(_mixed(synthetic_dataset, ON))["results"]["end_use_factors"]["note"]
    assert "not scaled" not in note
    assert "same sigmas apply to homes and commercial buildings" in note


# --- a group no building has a column for -------------------------------------------------------------------------


HOT_WATER = {**ON, "end_use_factors": {"hot_water": {"sigma": 0.1}}}


def _add_water(df: pd.DataFrame) -> pd.DataFrame:
    """Move a little of the unscaled use to water heating, so the end uses still add up to the total."""
    rest = df[_col("refrigeration")]
    return df.assign(**{_col("water_systems"): rest / 4, _col("refrigeration"): rest * 3 / 4})


def test_a_group_no_commercial_building_has_fails_after_the_first_variation(synthetic_dataset):
    tried: list[int] = []
    with pytest.raises(ValueError, match=r"after the first variation.*hot_water"):
        run.run_scenario(_commercial_only(synthetic_dataset, HOT_WATER), should_cancel=lambda: bool(tried.append(1)))
    assert len(tried) == 1


def test_a_group_only_commercial_buildings_have_is_recorded_not_fatal(own_dataset):
    _rewrite(own_dataset.comstock_dir, _add_water)
    block = _doc(_mixed(own_dataset, HOT_WATER))["results"]["end_use_factors"]
    assert block["groups"]["hot_water"] == {"sigma": 0.1, "n_buildings_scaled": 4, "n_buildings_without_columns": 20}
    assert block["n_buildings_not_scaled"] == {"no_column_for_any_configured_group": 20}


def test_a_group_only_optional_commercial_buildings_have_never_fails_because_of_the_seed(own_dataset):
    """Homes (always present) lack hot water, offices (sometimes present) have it: valid for every seed."""
    _rewrite(own_dataset.comstock_dir, _add_water)
    drawn = set()
    for seed in range(12):
        raw = _mixed(own_dataset, HOT_WATER)
        raw["composition"] = {
            "total_buildings": 3,
            "categories": {
                "sfd": {"fixed_count": 1},
                "mf_mid": {"min_fraction": 0.5, "max_fraction": 1.0},
                "office": {"min_fraction": 0.0, "max_fraction": 0.5, "source": "comstock"},
            },
        }
        raw["ensemble"]["max_runs"], raw["rng"]["composition_seed"] = 1, seed
        drawn.add(run.run_scenario(raw).to_dict()["results"]["end_use_factors"]["applied"])
    assert drawn == {True, False}


# --- configuration and memory -------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "hint"), [("interior_equipment", "`plug_loads`"), ("water_systems", "`hot_water`"), ("fans", "`hvac`")]
)
def test_a_commercial_end_use_name_in_place_of_a_group_is_explained(name, hint):
    raw = {
        "composition": {"total_buildings": 1, "categories": {"a": {"fixed_count": 1}}},
        "perturbation": {"enabled": True, "end_use_factors": {name: {"sigma": 0.1}}},
    }
    with pytest.raises(ValueError, match=rf"{name}: unknown group.*{hint}"):
        config_from_dict(raw)


def test_every_end_use_is_read_once_for_the_check_but_only_the_configured_groups_are_kept(tmp_path, monkeypatch):
    seen: list[list[str]] = []
    real = loader._read_parquet
    monkeypatch.setattr(loader, "_read_parquet", lambda p, c: (seen.append(list(c)), real(p, c))[1])
    _write(tmp_path, _frame())
    for _ in range(2):
        _base_and_scaled(tmp_path, {"lighting": 2.0})
    assert [sorted(c) for c in seen] == [
        ["out.electricity.total.energy_consumption", "timestamp"],
        sorted(_col(u) for u in USES),
    ]
    # time stamps (8 bytes) + total (4) + one float64 sum (8) per quarter hour, and 1 KiB of overhead
    assert loader.cache_stats().bytes == 35040 * (8 + 4 + 8) + 1024


def test_off_commercial_results_do_not_depend_on_the_end_use_columns(own_dataset):
    off = {"enabled": True, "max_temporal_shift_hours": 2}
    want = _doc(_commercial_only(own_dataset, off))
    _rewrite(own_dataset.comstock_dir, lambda df: df[["timestamp", TOT]])
    loader.clear_cache()
    assert _doc(_commercial_only(own_dataset, off)) == want
    assert "end_use_factors" not in json.dumps(want["results"])
