"""L2-1 (FR-ENG-7, launch plan D6): additions to the results document; schema 1.3.

15-minute peak, coincidence and diversity factors, representative cases, composition summary and time conventions.
Every addition is a NEW key; no existing value changes (the before/after identity proof is run by hand on fixture
configs and reported with the story; ``test_existing_keys_are_unchanged_in_order`` pins the key order here).
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import aggregation, archetype, ensemble, loader, run
from microgrid.community_load.synthetic._types import PerturbedProfile
from microgrid.community_load.synthetic.config import config_from_dict
from microgrid.community_load.synthetic.results import SCHEMA_VERSION, build_results
from tests.test_run_facade import build_tiny_config

H4 = pd.date_range("2018-01-01", periods=4, freq="h")
Q8 = pd.date_range("2018-01-01", periods=8, freq="15min")
NEW_ROW_KEYS = [
    "peak_15min_kw",
    "coincidence_factor_hourly",
    "diversity_factor_hourly",
    "coincidence_factor_15min",
    "diversity_factor_15min",
]
OLD_ROW_KEYS = ["run_index", "peak_kw", "annual_energy_kwh", "load_factor", "soft_score", "feasible"]


def _bp(hourly: list[float], quarter: list[float] | None = None, idx: pd.DatetimeIndex = H4) -> PerturbedProfile:
    h = pd.Series(hourly, index=idx[: len(hourly)], dtype=float)
    q = None if quarter is None else pd.Series(quarter, index=Q8[: len(quarter)], dtype=float)
    return PerturbedProfile(1, "c", "resstock", h, float(h.sum()), float(h.sum()), {}, q)


def _mixed_config(ds, perturb: bool = False) -> dict:
    raw = build_tiny_config(ds)
    raw["composition"] = {
        "total_buildings": 6,
        "method": "dirichlet",
        "categories": {
            "mf_small": {"fixed_count": 2, "source": "resstock"},
            "sf": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
            "office": {"min_fraction": 0.0, "max_fraction": 0.5, "source": "comstock"},
        },
    }
    raw["archetype_filters"] = {
        "resstock": {
            "mf_small": {"building_type_heights": ["Multi-Family with 2 - 4 Units"]},
            "sf": {"building_type_heights": ["Single-Family Detached"]},
        },
        "comstock": {"office": {"building_types": ["SmallOffice", "MediumOffice"]}},
    }
    raw["perturbation"] = {"enabled": perturb, "max_temporal_shift_hours": 2}
    return raw


@pytest.fixture(scope="module")
def mixed_run(synthetic_dataset):
    loader.clear_cache()
    cfg = config_from_dict(_mixed_config(synthetic_dataset, perturb=True))
    bg = Path(cfg.data.background_dir)
    pool = archetype.build_archetype_pool(bg / cfg.data.resstock_chars_file, bg / cfg.data.comstock_chars_file, cfg)
    return cfg, pool, run.run_scenario(cfg, pool=pool)


# ---- 1. 15-minute peak -----------------------------------------------------------------------------------------


def test_peak_15min_known_answer():
    # hour 1: one spike of 1 kWh in its first quarter (hourly average 1 kW, 15-minute demand 4 kW)
    # hour 2: a flat 0.5 kWh per quarter (2 kW all hour, hourly average 2 kW)
    res = pd.Series([1.0, 0, 0, 0, 0.5, 0.5, 0.5, 0.5], index=Q8)
    com = pd.Series([0.0, 0, 0, 0, 0, 0, 0, 0.25], index=Q8)
    assert aggregation.compute_peak_15min_kw(res, com) == pytest.approx(4.0)
    hourly = (res + com).groupby(np.arange(8) // 4).sum()
    assert float(hourly.max()) == pytest.approx(2.25)  # the hourly peak understates the 15-minute peak


def test_peak_15min_empty_side_counts_as_zero_and_missing_side_gives_none():
    com = pd.Series([0.1, 0.2, 0.3, 0.1], index=Q8[:4])
    assert aggregation.compute_peak_15min_kw(pd.Series(dtype=float), com) == pytest.approx(1.2)
    assert aggregation.compute_peak_15min_kw(None, com) is None
    assert aggregation.compute_peak_15min_kw(pd.Series(dtype=float), pd.Series(dtype=float)) is None


def test_peak_15min_is_at_least_the_hourly_peak_for_every_variation(mixed_run):
    _, _, result = mixed_run
    rows = result.to_dict()["metrics"]
    assert rows
    for row in rows:
        assert row["peak_15min_kw"] is not None
        assert row["peak_15min_kw"] >= row["peak_kw"] * (1 - 1e-9)


# ---- 2. coincidence and diversity factors ----------------------------------------------------------------------


def test_existing_coincidence_function_matches_the_standard_definition():
    a, b = _bp([3, 0, 1, 0]), _bp([0, 2, 0, 1])
    total = aggregation.aggregate_profiles([a, b])
    # neighbourhood peak 3 / (3 + 2) individual peaks
    assert aggregation.compute_coincidence_factor([a, b], total) == pytest.approx(0.6)


def test_coincidence_identical_buildings_is_one():
    ps = [_bp([1, 4, 2, 0]) for _ in range(5)]
    assert aggregation.coincidence_factor([float(p.hourly_kwh.max()) for p in ps], 5 * 4.0) == pytest.approx(1.0)
    assert aggregation.compute_coincidence_factor(ps, aggregation.aggregate_profiles(ps)) == pytest.approx(1.0)


def test_coincidence_non_overlapping_peaks_known_answer():
    # peaks at different hours: neighbourhood [3, 2, 1, 1] peaks at 3; individual peaks 3 + 2 = 5
    assert aggregation.coincidence_factor([3.0, 2.0], 3.0) == pytest.approx(0.6)
    assert 1.0 / aggregation.coincidence_factor([3.0, 2.0], 3.0) == pytest.approx(5.0 / 3.0)


def test_coincidence_15min_known_answer():
    a = _bp([1, 1], [1.0, 0, 0, 0, 0, 0, 0, 1.0])
    b = _bp([1, 1], [0, 1.0, 0, 0, 0, 0, 1.0, 0])
    cf = aggregation.compute_coincidence_factor_15min([a, b])
    assert cf == pytest.approx(0.5)  # neighbourhood 15-minute peak 1 / (1 + 1)
    # the same two buildings are perfectly coincident by the hour
    assert aggregation.compute_coincidence_factor([a, b], aggregation.aggregate_profiles([a, b])) == 1.0


def test_coincidence_undefined_cases_are_none():
    assert aggregation.coincidence_factor([], 1.0) is None
    assert aggregation.coincidence_factor([0.0, 0.0], 0.0) is None
    assert aggregation.compute_coincidence_factor_15min([_bp([1.0])]) is None  # no 15-minute data


def test_multifamily_building_is_one_building(mixed_run, synthetic_dataset):
    """Units of one multifamily building are multiplied, not sampled: the building counts once (launch plan D7)."""
    cfg, pool, result = mixed_run
    rows = result.to_dict()["metrics"]
    saw_mf = False
    for r, row in zip(result.ensemble.runs, rows, strict=True):
        profiles = ensemble.building_profiles(r, pool, cfg, synthetic_dataset.data_dirs)
        assert len(profiles) == len(r.selections)
        saw_mf |= any(s.unit_multiplier > 1 for s in r.selections)
        peaks = [float(p.hourly_kwh.max()) for p in profiles]
        expected = float(r.total_profile.max()) / sum(peaks)
        assert row["coincidence_factor_hourly"] == pytest.approx(expected, rel=1e-12)
        assert row["diversity_factor_hourly"] == pytest.approx(1.0 / expected, rel=1e-12)
        q_peaks = [float(p.kwh_15min.max()) for p in profiles if p.kwh_15min is not None]
        total_q = aggregation.aggregate_profiles_15min(profiles)
        assert total_q is not None
        assert row["coincidence_factor_15min"] == pytest.approx(float(total_q.max()) / sum(q_peaks), rel=1e-9)
        assert 0 < row["coincidence_factor_hourly"] <= 1 + 1e-12
        assert 0 < row["coincidence_factor_15min"] <= 1 + 1e-12
    assert saw_mf, "the fixture must sample a multifamily building with more than one unit"


# ---- metrics rows and scalars ----------------------------------------------------------------------------------


def test_existing_keys_are_unchanged_in_order(mixed_run):
    _, _, result = mixed_run
    d = result.to_dict()
    assert d["schema_version"] == SCHEMA_VERSION == "1.4"
    for row in d["metrics"]:
        assert list(row) == OLD_ROW_KEYS + NEW_ROW_KEYS
    res = d["results"]
    assert list(res)[:12] == [
        "schema_version",
        "units",
        "n_runs",
        "percentiles",
        "time",
        "envelopes",
        "by_building_type",
        "load_duration",
        "seasonal_daily",
        "scalars",
        "energy_check",
        "temperature",
    ]
    assert list(res)[12:] == ["representative_cases", "composition_summary", "definitions", "multifamily"]  # 1.4
    assert list(res["scalars"]) == [
        "peak_kw",
        "annual_energy_kwh",
        "load_factor",
        "annual_energy_residential_kwh",
        "annual_energy_commercial_kwh",
        *NEW_ROW_KEYS,
    ]
    assert list(res["time"]) == ["hourly", "15min", "time_zone", "time_zone_note", "interval_stamp_assumed",
                                 "interval_stamp_note", "interval_stamp_verified", "interval_stamp_verified_note",
                                 "interval_stamp_detected", "interval_stamp_alignment",  # schema 1.4
                                 "year"]  # fmt: skip


def test_new_scalars_summarize_the_rows(mixed_run):
    _, _, result = mixed_run
    d = result.to_dict()
    for key in NEW_ROW_KEYS:
        vals = np.array([row[key] for row in d["metrics"]], dtype=float)
        s = d["results"]["scalars"][key]
        assert s["n"] == len(vals)
        assert s["mean"] == pytest.approx(vals.mean())
        assert s["min"] == pytest.approx(vals.min()) and s["max"] == pytest.approx(vals.max())
        assert s["p50"] == pytest.approx(np.percentile(vals, 50))
    json.dumps(d, allow_nan=False)


# ---- 3. representative cases -----------------------------------------------------------------------------------


def test_representative_cases_are_emitted(mixed_run):
    _, _, result = mixed_run
    d = result.to_dict()
    cases = d["results"]["representative_cases"]
    ens_cases = result.ensemble.representative_cases
    assert set(cases) == set(ens_cases) == {"median", "high_peak", "low_load_factor"}
    rows = {row["run_index"]: row for row in d["metrics"]}
    for name, case in cases.items():
        r = ens_cases[name]
        assert case["run_index"] == r.run_index
        assert case["metrics"] == rows[r.run_index]
        assert case["composition"] == {k: int(v) for k, v in r.composition.counts.items()}
        assert case["hourly_total_kw"] == pytest.approx(r.total_profile.to_numpy().tolist())
        assert isinstance(case["rule"], str) and case["rule"]
    assert cases["high_peak"]["metrics"]["peak_kw"] == max(row["peak_kw"] for row in d["metrics"])
    assert cases["low_load_factor"]["metrics"]["load_factor"] == min(row["load_factor"] for row in d["metrics"])


# ---- 4. composition summary ------------------------------------------------------------------------------------


def test_composition_summary(mixed_run):
    _, _, result = mixed_run
    d = result.to_dict()
    cs = d["results"]["composition_summary"]
    assert cs["total_buildings"] == 6 and cs["method"] == "dirichlet"
    bt = cs["by_building_type"]
    assert list(bt) == ["mf_small", "sf", "office"]
    assert bt["mf_small"]["requested"] == {"rule": "fixed_count", "count": 2}
    assert bt["office"]["requested"] == {"rule": "fraction_range", "min_fraction": 0.0, "max_fraction": 0.5}
    assert bt["office"]["source"] == "comstock"
    for r in result.ensemble.runs:  # the sampled composition is what was actually drawn, building by building
        drawn = {c: sum(s.category == c for s in r.selections) for c in r.composition.counts}
        assert drawn == r.composition.counts
    for cat, entry in bt.items():
        counts = [r.composition.counts[cat] for r in result.ensemble.runs]
        assert entry["min"] == min(counts) and entry["max"] == max(counts)
        assert entry["mean"] == pytest.approx(sum(counts) / len(counts))
    assert bt["mf_small"]["min"] == bt["mf_small"]["max"] == 2


def test_composition_summary_without_a_config_has_no_requested_rule(mixed_run):
    _, _, result = mixed_run
    cs = build_results(result.ensemble).to_dict()["composition_summary"]
    assert cs["total_buildings"] is None and cs["method"] is None
    assert all(e["requested"] is None for e in cs["by_building_type"].values())
    assert cs["by_building_type"]["office"]["source"] == "comstock"  # still known from the sampled buildings


# ---- 5. time conventions ---------------------------------------------------------------------------------------


def test_time_conventions(mixed_run):
    _, _, result = mixed_run
    t = result.to_dict()["results"]["time"]
    assert t["time_zone"] is None and t["time_zone_note"] == "not stated"
    assert "interval_stamp" not in t  # only the explicit keys below
    assert t["interval_stamp_assumed"] == "start"
    # schema 1.4: the loader classifies every file (D1 fixed, owner-approved); the fixture is start-stamped
    assert t["interval_stamp_verified"] is True
    assert "checked every source file" in t["interval_stamp_verified_note"]
    assert t["interval_stamp_detected"]["end"] == 0 and t["interval_stamp_detected"]["start"] > 0
    assert "end" in t["interval_stamp_note"] and "START" in t["interval_stamp_note"]
    assert t["year"] == 2018


def test_time_zone_is_reported_when_the_stamps_carry_one():
    idx = pd.date_range("2018-01-01", periods=8760, freq="h", tz="America/New_York")
    from microgrid.community_load.synthetic.results import time_conventions

    t = time_conventions(idx)
    assert t["time_zone"] == "America/New_York"
    assert t["year"] == 2018


def test_empty_ensemble_document_has_the_new_keys():
    from microgrid.community_load.synthetic._types import EnsembleResult

    d = build_results(EnsembleResult(runs=[], converged=None, n_attempted=3, n_rejected=3)).to_dict()
    assert d["time"] is None and d["scalars"] is None  # unchanged
    assert d["representative_cases"] == {}
    assert d["composition_summary"] is None


# ---- fix pass: definitions in the document, one source for representative rules, strict JSON ------------------


def test_definitions_are_stated_in_the_document(mixed_run):
    _, _, result = mixed_run
    defs = result.to_dict()["results"]["definitions"]
    assert set(defs) == set(NEW_ROW_KEYS) | {"diversity_factor_statistics"}
    for key in NEW_ROW_KEYS:
        assert isinstance(defs[key], str) and defs[key]
    for key in ("coincidence_factor_hourly", "coincidence_factor_15min"):
        assert "a multifamily building counts as one building whose units peak together" in defs[key]
    assert "reciprocal" in defs["diversity_factor_statistics"]
    assert "1 / mean" in defs["diversity_factor_statistics"]


def test_empty_document_also_states_definitions():
    from microgrid.community_load.synthetic._types import EnsembleResult

    d = build_results(EnsembleResult(runs=[], converged=None, n_attempted=1, n_rejected=1)).to_dict()
    assert set(d["definitions"]) == set(NEW_ROW_KEYS) | {"diversity_factor_statistics"}


def test_representative_rules_and_selection_come_from_one_table(mixed_run):
    from microgrid.community_load.synthetic import representative

    _, _, result = mixed_run
    runs = result.ensemble.runs
    cases = result.to_dict()["results"]["representative_cases"]
    assert [c.name for c in representative.CASES] == list(result.ensemble.representative_cases) == list(cases)
    for case in representative.CASES:
        assert cases[case.name]["rule"] == case.rule
        assert cases[case.name]["run_index"] == case.select(runs).run_index


def test_all_zero_neighbourhood_cv_peak_is_null_in_the_document():
    from microgrid.community_load.synthetic._types import EnsembleResult

    ens = EnsembleResult(
        runs=[],
        converged=None,
        n_attempted=2,
        n_rejected=0,
        diversity_metrics={"mean_peak_kw": 0.0, "std_peak_kw": 0.0, "cv_peak": float("nan")},
    )
    rr = run.RunResult(ensemble=ens, metrics=[], seeds={}, engine_version="x")
    dm = rr.to_dict()["diversity_metrics"]
    assert dm == {"mean_peak_kw": 0.0, "std_peak_kw": 0.0, "cv_peak": None}
    json.dumps(rr.to_dict(), allow_nan=False)
