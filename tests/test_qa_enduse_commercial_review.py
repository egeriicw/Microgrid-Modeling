"""Independent review of end-use scaling for commercial (ComStock) buildings.

Nothing here uses the engine's column tables or its factor-drawing function: groups, spelling, random stream and
expected loads are written out again, so an error in the engine shows as a difference.
"""

from __future__ import annotations

import copy
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader, run
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import DataConfig, ScenarioConfig
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_qa_enduse_recompute import mixed_config

GROUPS = ("lighting", "plug_loads", "hvac", "hot_water")  # the order the four draws are made in
#: The 11 electric end uses of the real files and their factor group (None: left unscaled).
USES = {
    "exterior_lighting": "lighting",
    "interior_lighting": "lighting",
    "interior_equipment": "plug_loads",
    "cooling": "hvac",
    "fans": "hvac",
    "heat_recovery": "hvac",
    "heat_rejection": "hvac",
    "heating": "hvac",
    "pumps": "hvac",
    "water_systems": "hot_water",
    "refrigeration": None,
}
SIGMAS = {"lighting": 0.2, "plug_loads": 0.3, "hvac": 0.4, "hot_water": 0.5}
TOTAL = "out.electricity.total.energy_consumption"
CFG = ScenarioConfig(data=DataConfig(upgrade="0", state="DC"))
SAMPLED = {"mode": "sampled", "match_on": ["geometry_building_type_height"], "min_pool": 1}


def _col(use: str) -> str:
    return f"out.electricity.{use}.energy_consumption"


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()


@pytest.fixture(scope="module")
def real_shaped(tmp_path_factory):
    """The synthetic dataset, end-stamped, with commercial files that have the 11 real end uses adding up to the
    total, each with its own time pattern, plus columns that must never count."""
    ds = build_synthetic_dataset(tmp_path_factory.mktemp("real_shaped"), end_stamped=True)
    for path in ds.comstock_dir.rglob("*.parquet"):
        old = pd.read_parquet(path)
        rng = np.random.default_rng(int(path.stem.split("-")[0]))
        shares = rng.dirichlet(np.ones(len(USES)), size=len(old))
        parts = {_col(u): (shares[:, i] * old[TOTAL]).astype("float32") for i, u in enumerate(USES)}
        new = pd.DataFrame({"timestamp": old["timestamp"], TOTAL: old[TOTAL], **parts})
        for never in ("out.district_cooling.cooling", "out.natural_gas.heating", "out.electricity.net"):
            new[f"{never}.energy_consumption"] = old[TOTAL]
        new[_col("cooling") + "_intensity"] = old[TOTAL]
        new.to_parquet(path, index=False)
    return ds


def _raw(ds, categories: dict, total: int, sigmas: dict = SIGMAS, **sections) -> dict:
    raw = mixed_config(ds, total, **sections)
    raw["composition"]["categories"] = copy.deepcopy(categories)
    for source in ("resstock", "comstock"):
        keep = {n: f for n, f in raw["archetype_filters"][source].items() if n in categories}
        raw["archetype_filters"][source] = keep
    raw["archetype_filters"] = {k: v for k, v in raw["archetype_filters"].items() if v}
    raw["perturbation"]["end_use_factors"] = {g: {"sigma": s} for g, s in sigmas.items()}
    return raw


OFFICES = {"office": {"fixed_count": 2, "source": "comstock"}}
HOMES = {"sfd": {"min_fraction": 0.1, "max_fraction": 0.7}, "mf_mid": {"min_fraction": 0.1, "max_fraction": 0.7}}


@pytest.mark.parametrize("cats", [OFFICES, {**OFFICES, **HOMES}], ids=["commercial_only", "office_first_then_homes"])
def test_commercial_load_and_draws_recomputed_without_the_engine(real_shaped, cats):
    """Four standard normals per building, in selection order, from the end-use stream; then the load from the files."""
    raw = _raw(real_shaped, cats, 2 if cats is OFFICES else 8)
    result = run.run_scenario(raw)
    shifted = 0
    for i, r in enumerate(result.ensemble.runs):
        seq = np.random.SeedSequence(raw["rng"]["perturbation_seed"], spawn_key=(4, r.run_index))
        z = np.random.default_rng(seq).standard_normal((len(r.selections), 4))
        load = np.zeros(35040)
        for sel, log, draws in zip(r.selections, r.perturbation_logs, z, strict=True):
            f = {g: np.exp(SIGMAS[g] * d) for g, d in zip(GROUPS, draws, strict=True)}
            assert log["end_use_factors"] == pytest.approx({g: f[g] for g in log["end_use_factors"]}, rel=1e-12)
            if sel.source != "comstock":
                continue
            assert set(log["end_use_factors"]) == set(GROUPS) and sel.unit_multiplier == 1.0
            path = Path(real_shaped.comstock_dir) / "upgrade=0" / "state=DC" / f"{sel.bldg_id}-0.parquet"
            df = pd.read_parquet(path).drop(columns="timestamp").astype("float64")
            kwh = df[TOTAL] + sum((f[g] - 1.0) * df[_col(u)] for u, g in USES.items() if g)
            shift = log.get("shift_hours", 0)
            shifted += shift != 0
            load += np.roll(kwh.to_numpy(), 4 * shift)
        np.testing.assert_allclose(r.commercial_profile_15min.to_numpy(), load, rtol=1e-9)
        np.testing.assert_allclose(r.commercial_profile.to_numpy(), load.reshape(-1, 4).sum(axis=1), rtol=1e-6)
        if cats is OFFICES:
            row = result.metrics[i]
            assert row["annual_energy_kwh"] == pytest.approx(load.sum(), rel=1e-6)
            assert row["peak_kw"] == pytest.approx(load.reshape(-1, 4).sum(axis=1).max(), rel=1e-6)
            assert row["peak_15min_kw"] == pytest.approx(4 * load.max(), rel=1e-6)
    assert shifted > 3


@pytest.mark.parametrize(
    ("cats", "n", "sections", "scaled_sources"),
    [
        (OFFICES, 2, {}, {"comstock"}),
        (HOMES, 5, {}, {"resstock"}),
        ({**HOMES, **OFFICES}, 7, {}, {"comstock", "resstock"}),
        ({**HOMES, **OFFICES}, 7, {"multifamily": SAMPLED}, {"comstock", "resstock"}),
        ({"mf_mid": HOMES["mf_mid"] | {"max_fraction": 1.0}, **OFFICES}, 5, {"multifamily": SAMPLED}, {"comstock"}),
    ],
    ids=["commercial_only", "homes_only", "mixed", "mixed_sampled", "sampled_plus_offices"],
)
def test_counts_add_up(real_shaped, cats, n, sections, scaled_sources):
    # a group that no home file has a column for is refused in a homes-only run, so it is left out there
    sigmas = {g: s for g, s in SIGMAS.items() if g != "hot_water" or cats is not HOMES}
    result = run.run_scenario(_raw(real_shaped, cats, n, sigmas, **sections))
    picks = [s for r in result.ensemble.runs for s in r.selections]
    block = result.to_dict()["results"]["end_use_factors"]
    sampled = sum(bool(s.donor_ids) for s in picks)
    assert block["n_buildings"] == len(picks) == n * len(result.metrics)
    assert block["n_buildings_scaled"] == len(picks) - sampled
    assert block["n_buildings_not_scaled"] == ({"sampled_multifamily": sampled} if sampled else {})
    assert {s.source for s in picks if not s.donor_ids} == scaled_sources
    if cats is HOMES:
        return
    offices = sum(s.source == "comstock" for s in picks)
    water = block["groups"]["hot_water"]  # the fixture's homes have no hot-water column, the offices have
    homes = block["n_buildings_scaled"] - offices
    assert (water["n_buildings_scaled"], water["n_buildings_without_columns"]) == (offices, homes)


# --- the unit check ----------------------------------------------------------------------------------------------


def _change(root: Path, uses: dict[str, float], total: float, factors: dict[str, float]):
    idx = pd.date_range("2018-01-01 00:15", "2019-01-01", freq="15min")
    df = pd.DataFrame({"timestamp": idx, TOTAL: np.full(len(idx), total, dtype="float32")})
    for use, value in uses.items():
        df[_col(use)] = np.full(len(idx), value, dtype="float32")
    base = root / "upgrade=0" / "state=DC"
    base.mkdir(parents=True)
    df.to_parquet(base / "1-0.parquet", index=False)
    sel = BuildingSelection(bldg_id=1, category="office", source="comstock", unit_multiplier=1.0)
    return loader.load_end_use_change(sel, {"comstock": root}, CFG, factors).change


@pytest.mark.parametrize(
    ("cooling", "total"),
    [(0.0, 1.0), (0.0, 0.0), (0.1, 0.1), (1e-9, 1e-9), (1.0004, 1.0)],
    ids=["use_all_zero", "building_without_electricity", "all_cooling", "tiny", "rounding_of_the_published_sums"],
)
def test_sound_commercial_files_are_not_refused(tmp_path, cooling, total):
    """1.0004: the largest excess of the end uses over the total in the published annual figures of 3,501 models."""
    change = _change(tmp_path, {"cooling": cooling}, total, {"hvac": 1.5})
    np.testing.assert_allclose(change.to_numpy(), 0.5 * cooling, rtol=1e-6)


def test_end_uses_just_over_the_tolerance_are_refused(tmp_path):
    with pytest.raises(ValueError, match="more than the electricity total"):
        _change(tmp_path, {"cooling": 1.002}, 1.0, {"hvac": 1.5})


@pytest.mark.parametrize("groups", [("lighting", "plug_loads", "hvac"), ("lighting",)], ids=["all", "lighting_only"])
def test_a_file_whose_end_uses_exceed_its_total_is_refused_whatever_groups_are_configured(tmp_path, groups):
    """End uses in kBtu next to a total in kWh: the file is just as wrong when only one group is configured, and that
    group's change is then 3.4 times too large."""
    uses = {"interior_lighting": 0.2 * 3.412, "interior_equipment": 0.4 * 3.412, "cooling": 0.4 * 3.412}
    with pytest.raises(ValueError, match="more than the electricity total"):
        _change(tmp_path, uses, 1.0, dict.fromkeys(groups, 1.5))
