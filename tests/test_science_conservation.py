"""Scientific tests (PRD section 8): conservation of energy, determinism and scaling invariance (story L2-7).

These run on the realistic synthetic fixture (``tests/fixtures/synthetic_data.py``: seasonal and daily shapes with
noise, multifamily buildings of 2 to 40 units, offices). The independent reference for a run's energy is the test's
own reading of each sampled building's parquet file with pandas (float64 sum of the total-electricity column, times
the unit count from the characteristics sheet for a multifamily building: D7, accepted method). Circular time shifts
are permutations, so they never change a building's annual energy. Everything else is an accounting identity of the
results document checked with a few lines of numpy.

Tolerance: the files hold float32 values, which the engine sums by the hour in float32 before the results document
adds them up in float64; 1e-5 relative (the engine's own ENERGY_RTOL, restated here as a number) covers that.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader, run
from tests.fixtures.synthetic_data import COMSTOCK_KWH_COL, RESSTOCK_KWH_COL, build_synthetic_dataset

RTOL = 1e-5
MF_TYPES = {
    "Multi-Family with 2 - 4 Units",
    "Multi-Family with 5+ Units, 1-3 Stories",
    "Multi-Family with 5+ Units, 4-7 Stories",
    "Multi-Family with 5+ Units, 8+ Stories",
}
SEASON_DAYS_2018 = {"winter": 31 + 31 + 28, "spring": 31 + 30 + 31, "summer": 30 + 31 + 31, "fall": 30 + 31 + 30}
SCALE = 3.0


@pytest.fixture(scope="module")
def real_like(tmp_path_factory: pytest.TempPathFactory):
    return build_synthetic_dataset(tmp_path_factory.mktemp("l2-7-science-base"))


@pytest.fixture(scope="module")
def scaled(tmp_path_factory: pytest.TempPathFactory, real_like):
    """The same dataset with every building's total electricity multiplied by SCALE (a relabelling of units)."""
    ds = build_synthetic_dataset(tmp_path_factory.mktemp("l2-7-science-scaled"))
    for src, col in (("resstock", RESSTOCK_KWH_COL), ("comstock", COMSTOCK_KWH_COL)):
        for path in (Path(ds.data_dirs[src]) / "upgrade=0" / "state=DC").glob("*.parquet"):
            df = pd.read_parquet(path)
            df[col] = (df[col].astype("float64") * SCALE).astype("float32")
            df.to_parquet(path, index=False)
    loader.clear_cache()
    return ds


def _cfg(ds, name: str) -> dict:
    """Three configurations covering fixed and ranged counts, both sampling methods, multifamily and commercial."""
    filters = {
        "resstock": {
            "sfd": {"building_type_heights": ["Single-Family Detached"]},
            "mf_small": {"building_type_heights": ["Multi-Family with 2 - 4 Units"]},
            "mf_mid": {"building_type_heights": ["Multi-Family with 5+ Units, 4-7 Stories"]},
        },
        "comstock": {
            "office": {"building_types": ["SmallOffice", "MediumOffice"]},
            "school": {"building_types": ["PrimarySchool"], "include_public": True},
        },
    }
    if name == "residential_fixed":
        comp = {
            "total_buildings": 5,
            "method": "dirichlet",
            "categories": {"sfd": {"fixed_count": 2}, "mf_small": {"fixed_count": 3}},
        }
        ens, pert = 4, {"enabled": False}
    elif name == "mixed_dirichlet_shifted":
        comp = {
            "total_buildings": 8,
            "method": "dirichlet",
            "categories": {
                "sfd": {"min_fraction": 0.1, "max_fraction": 0.6},
                "mf_mid": {"min_fraction": 0.0, "max_fraction": 0.5},
                "office": {"min_fraction": 0.1, "max_fraction": 0.5, "source": "comstock"},
            },
        }
        ens, pert = 6, {"enabled": True, "max_temporal_shift_hours": 3}
    elif name == "mixed_uniform_partly_fixed":
        comp = {
            "total_buildings": 7,
            "method": "uniform_renorm",
            "categories": {
                "school": {"fixed_count": 1, "source": "comstock"},
                "mf_small": {"min_fraction": 0.2, "max_fraction": 0.8},
                "office": {"min_fraction": 0.2, "max_fraction": 0.8, "source": "comstock"},
            },
        }
        ens, pert = 5, {"enabled": True, "max_temporal_shift_hours": 2}
    else:  # pragma: no cover
        raise KeyError(name)
    return {
        "scenario": {"name": f"l2-7-{name}"},
        "rng": {"composition_seed": 101, "archetype_seed": 202, "perturbation_seed": 303},
        "data": ds.data,
        "composition": comp,
        "archetype_filters": filters,
        "ensemble": {"mode": "fixed", "max_runs": ens},
        "perturbation": pert,
    }


CONFIGS = ["residential_fixed", "mixed_dirichlet_shifted", "mixed_uniform_partly_fixed"]


def _run(raw: dict):
    loader.clear_cache()
    res = run.run_scenario(copy.deepcopy(raw))
    return res, json.loads(json.dumps(res.to_dict(), allow_nan=False))


def _file_energy(ds, source: str, bldg_id: int) -> float:
    """Annual kWh of one building as the test reads it, independently of the engine's loader."""
    col = RESSTOCK_KWH_COL if source == "resstock" else COMSTOCK_KWH_COL
    path = Path(ds.data_dirs[source]) / "upgrade=0" / "state=DC" / f"{bldg_id}-0.parquet"
    kwh = float(pd.read_parquet(path, columns=[col])[col].astype("float64").sum())
    if source == "resstock":
        chars = pd.read_excel(ds.resstock_chars, sheet_name="building_characteristics").set_index("bldg_id")
        row = chars.loc[bldg_id]
        units = row["in.geometry_building_number_units_mf"]
        if row["in.geometry_building_type_height"] in MF_TYPES and not pd.isna(units) and units > 1:
            kwh *= float(units)
    return kwh


@pytest.fixture(scope="module")
def runs(real_like):
    return {name: _run(_cfg(real_like, name)) for name in CONFIGS}


# =================================================================================================================
# 1. Conservation
# =================================================================================================================


@pytest.mark.parametrize("name", CONFIGS)
def test_science_run_energy_equals_sum_of_sampled_buildings(real_like, runs, name):
    """Every run's annual energy (total, residential, commercial, per building type) equals the sum of its sampled
    buildings' file energy, each multifamily building counted as one unit times its unit count (D7)."""
    res, doc = runs[name]
    cache: dict[tuple[str, int], float] = {}
    per_run_res, per_run_com = [], []
    for r, row in zip(res.ensemble.runs, doc["metrics"], strict=True):
        by_cat: dict[str, float] = {}
        tot = {"resstock": 0.0, "comstock": 0.0}
        for sel in r.selections:
            key = (sel.source, int(sel.bldg_id))
            if key not in cache:
                cache[key] = _file_energy(real_like, *key)
            tot[sel.source] += cache[key]
            by_cat[sel.category] = by_cat.get(sel.category, 0.0) + cache[key]
        assert row["annual_energy_kwh"] == pytest.approx(tot["resstock"] + tot["comstock"], rel=RTOL)
        for cat, e in by_cat.items():
            assert float(r.category_profiles[cat].sum()) == pytest.approx(e, rel=RTOL), cat
        per_run_res.append(tot["resstock"])
        per_run_com.append(tot["comstock"])
    sc = doc["results"]["scalars"]
    assert sc["annual_energy_residential_kwh"]["mean"] == pytest.approx(np.mean(per_run_res), rel=RTOL)
    assert sc["annual_energy_commercial_kwh"]["mean"] == pytest.approx(np.mean(per_run_com), rel=RTOL)


@pytest.mark.parametrize("name", CONFIGS)
def test_science_document_energy_adds_up_at_every_level(runs, name):
    """Inside the results document: total = residential + commercial (scalars and every hour of the mean envelope);
    the per-type means add to the total; hourly, 15-minute, load-duration and seasonal views all integrate to the
    same mean annual energy; the 15-minute mean summed by the hour equals the hourly mean at every hour."""
    _, doc = runs[name]
    out = doc["results"]
    mean_e = out["scalars"]["annual_energy_kwh"]["mean"]
    sc = out["scalars"]
    assert sc["annual_energy_residential_kwh"]["mean"] + sc["annual_energy_commercial_kwh"]["mean"] == pytest.approx(
        mean_e, rel=RTOL
    )
    hourly = {k: np.array(out["envelopes"]["hourly"][k]["mean_kw"]) for k in ("total", "residential", "commercial")}
    np.testing.assert_allclose(hourly["residential"] + hourly["commercial"], hourly["total"], rtol=RTOL, atol=1e-9)
    assert hourly["total"].sum() == pytest.approx(mean_e, rel=RTOL)  # 1 kW for 1 hour = 1 kWh
    quarter = {k: np.array(out["envelopes"]["15min"][k]["mean_kw"]) for k in ("total", "residential", "commercial")}
    assert out["time"]["15min"]["count"] == 4 * out["time"]["hourly"]["count"]
    for k in quarter:
        assert quarter[k].sum() / 4.0 == pytest.approx(hourly[k].sum(), rel=RTOL), k  # 1 kW for 15 min = 0.25 kWh
        np.testing.assert_allclose(quarter[k].reshape(-1, 4).mean(axis=1), hourly[k], rtol=RTOL, atol=1e-9)
    types = out["by_building_type"]
    assert sum(t["mean_annual_energy_kwh"] for t in types.values()) == pytest.approx(mean_e, rel=RTOL)
    np.testing.assert_allclose(
        np.sum([np.array(t["hourly"]["mean_kw"]) for t in types.values()], axis=0), hourly["total"], rtol=RTOL
    )
    assert np.array(out["load_duration"]["hourly"]["total"]["mean_kw"]).sum() == pytest.approx(mean_e, rel=RTOL)
    seasonal = out["seasonal_daily"]["profiles"]["total"]
    assert sum(SEASON_DAYS_2018[s] * sum(seasonal[s]["mean_kw"]) for s in SEASON_DAYS_2018) == pytest.approx(
        mean_e, rel=RTOL
    )
    assert doc["diversity_metrics"]["mean_annual_energy_kwh"] == pytest.approx(mean_e, rel=1e-12)
    for case in out["representative_cases"].values():
        assert sum(case["hourly_total_kw"]) == pytest.approx(case["metrics"]["annual_energy_kwh"], rel=RTOL)
    assert out["energy_check"]["checked"] is True
    counts = out["composition_summary"]["by_building_type"]
    assert sum(c["mean"] for c in counts.values()) == pytest.approx(out["composition_summary"]["total_buildings"])


@pytest.mark.parametrize("name", CONFIGS)
def test_science_scalar_statistics_follow_from_the_per_run_rows(runs, name):
    """Mean, sample sd, P10 / P50 / P90, min and max of each scalar equal what numpy gives on the per-run rows."""
    _, doc = runs[name]
    rows = doc["metrics"]
    for key in ("peak_kw", "annual_energy_kwh", "load_factor", "peak_15min_kw"):
        v = np.array([r[key] for r in rows], dtype=float)
        st = doc["results"]["scalars"][key]
        p10, p50, p90 = np.percentile(v, [10, 50, 90])
        assert st["n"] == len(v)
        assert st["mean"] == pytest.approx(v.mean(), rel=1e-12), key
        assert st["std"] == pytest.approx(v.std(ddof=1), rel=1e-9), key
        assert (st["p10"], st["p50"], st["p90"]) == pytest.approx((p10, p50, p90), rel=1e-12), key
        assert (st["min"], st["max"]) == (v.min(), v.max()), key
    for r in rows:  # load factor = annual / (hourly peak x 8,760 hours)
        assert r["load_factor"] == pytest.approx(r["annual_energy_kwh"] / (r["peak_kw"] * 8760), rel=1e-12)
        assert r["peak_15min_kw"] >= r["peak_kw"] * (1 - 1e-6)


def test_science_configured_end_use_scaling_is_applied(real_like, runs):
    """D3: lognormal end-use factors (sigma 0.5 on HVAC and lighting) change each run's energy by exactly the weighted
    end-use change: per building, unit count x sum over groups of (factor - 1) x the group's own kWh, which the test
    reads from the files with pandas, offices included. The same buildings are drawn as without factors."""
    raw = _cfg(real_like, "mixed_dirichlet_shifted")
    raw["perturbation"]["end_use_factors"] = {"hvac": {"sigma": 0.5}, "lighting": {"sigma": 0.5}}
    res, doc = _run(raw)
    plain_res, plain = runs["mixed_dirichlet_shifted"]
    columns = {
        "resstock": {"hvac": ("cooling", "heating"), "lighting": ("lighting",)},
        "comstock": {"hvac": ("cooling", "heating"), "lighting": ("interior_lighting",)},
    }
    for r, r0, row, row0 in zip(
        res.ensemble.runs, plain_res.ensemble.runs, doc["metrics"], plain["metrics"], strict=True
    ):
        assert r.selections == r0.selections
        change = 0.0
        for sel, log in zip(r.selections, r.perturbation_logs, strict=True):
            unit = "..kwh" if sel.source == "resstock" else ""
            path = Path(real_like.data_dirs[sel.source]) / "upgrade=0" / "state=DC" / f"{sel.bldg_id}-0.parquet"
            df = pd.read_parquet(path).drop(columns="timestamp").astype("float64")
            for group, uses in columns[sel.source].items():
                kwh = sum(df[f"out.electricity.{u}.energy_consumption{unit}"].sum() for u in uses)
                change += sel.unit_multiplier * (log["end_use_factors"][group] - 1.0) * kwh
        assert abs(change) > 0.001 * row0["annual_energy_kwh"]
        # both annual figures carry float32 rounding (RTOL), so compare the change on the scale of the total
        assert row["annual_energy_kwh"] == pytest.approx(row0["annual_energy_kwh"] + change, rel=RTOL)
    assert doc["results"]["energy_check"]["checked"] is True


# =================================================================================================================
# 3. Determinism (same seed: byte for byte; different seed: different numbers)
# =================================================================================================================


def _bytes(doc: dict) -> bytes:
    return json.dumps(doc, sort_keys=True, allow_nan=False).encode()


def test_science_same_seed_reproduces_the_document_byte_for_byte(real_like, runs):
    raw = _cfg(real_like, "mixed_dirichlet_shifted")
    _, again = _run(raw)
    _, first = runs["mixed_dirichlet_shifted"]
    assert _bytes(again) == _bytes(first)


@pytest.mark.parametrize("layer", ["composition_seed", "archetype_seed", "perturbation_seed"])
def test_science_a_different_seed_changes_the_numbers(real_like, runs, layer):
    """Changing any one seed changes the per-run figures, not only the recorded seeds."""
    raw = _cfg(real_like, "mixed_dirichlet_shifted")
    raw["rng"][layer] += 1
    _, other = _run(raw)
    _, first = runs["mixed_dirichlet_shifted"]
    assert _bytes(other) != _bytes(first)
    numbers = [(m["peak_kw"], m["annual_energy_kwh"], m["peak_15min_kw"]) for m in other["metrics"]]
    assert numbers != [(m["peak_kw"], m["annual_energy_kwh"], m["peak_15min_kw"]) for m in first["metrics"]]


# =================================================================================================================
# 4. Invariance under relabelling (scaling every building by a constant)
# =================================================================================================================


@pytest.mark.parametrize("name", CONFIGS)
def test_science_scaling_every_building_scales_energy_and_peak_only(real_like, scaled, runs, name):
    """Every building x 3: the same seeds draw the same buildings and shifts (sampling never looks at loads), so
    energy, hourly and 15-minute peaks and every envelope scale by exactly 3, while load factor, coincidence and
    diversity factors do not change. Tolerance 1e-6: x 3 in float32 rounds each value by up to 6e-8 relative."""
    base_res, base = runs[name]
    big_res, big = _run(_cfg(scaled, name))
    assert [[(s.source, s.bldg_id) for s in r.selections] for r in big_res.ensemble.runs] == [
        [(s.source, s.bldg_id) for s in r.selections] for r in base_res.ensemble.runs
    ]
    assert [r.perturbation_logs for r in big_res.ensemble.runs] == [r.perturbation_logs for r in base_res.ensemble.runs]
    for b, s in zip(base["metrics"], big["metrics"], strict=True):
        for key in ("peak_kw", "annual_energy_kwh", "peak_15min_kw"):
            assert s[key] == pytest.approx(SCALE * b[key], rel=1e-6), key
        for key in (
            "load_factor",
            "coincidence_factor_hourly",
            "coincidence_factor_15min",
            "diversity_factor_hourly",
            "diversity_factor_15min",
        ):
            assert s[key] == pytest.approx(b[key], rel=1e-6), key
    for res_key in ("hourly", "15min"):
        for k in ("mean_kw", "p10_kw", "p50_kw", "p90_kw"):
            np.testing.assert_allclose(
                np.array(big["results"]["envelopes"][res_key]["total"][k]),
                SCALE * np.array(base["results"]["envelopes"][res_key]["total"][k]),
                rtol=1e-6,
            )
