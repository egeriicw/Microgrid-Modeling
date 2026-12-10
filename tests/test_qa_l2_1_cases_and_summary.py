"""QA review of L2-1: representative cases and composition summary with rejected (non-contiguous) runs."""

from __future__ import annotations

import copy
import json

import numpy as np
import pytest

from microgrid.community_load.synthetic import loader, run
from tests.test_run_facade import build_tiny_config


def _mixed(ds, runs: int = 14) -> dict:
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
    raw["perturbation"] = {"enabled": True, "max_temporal_shift_hours": 2}
    raw["ensemble"] = {"mode": "fixed", "max_runs": runs}
    return raw


@pytest.fixture(scope="module")
def runs_with_rejects(synthetic_dataset):
    loader.clear_cache()
    free = run.run_scenario(copy.deepcopy(_mixed(synthetic_dataset)))
    peaks = sorted(m["peak_kw"] for m in free.metrics)
    # reject the lowest peaks so the FIRST run indices are typically rejected and the accepted set is sparse
    raw = _mixed(synthetic_dataset)
    raw["feasibility"] = {"hard": {"peak_kw": {"min": peaks[len(peaks) // 2], "max": 1e9}}}
    loader.clear_cache()
    capped = run.run_scenario(copy.deepcopy(raw))
    doc = json.loads(json.dumps(capped.to_dict(), allow_nan=False))
    return free, capped, doc


def test_qa_l2_1_rejects_make_run_indices_non_contiguous(runs_with_rejects):
    _, capped, doc = runs_with_rejects
    idx = [m["run_index"] for m in doc["metrics"]]
    assert doc["n_rejected"] > 0
    assert idx != list(range(len(idx))), "fixture must give non-contiguous accepted run indices"


def test_qa_l2_1_representative_rules_by_own_selection(runs_with_rejects):
    _, capped, doc = runs_with_rejects
    rows = doc["metrics"]
    peaks = np.array([r["peak_kw"] for r in rows])
    med = float(np.median(peaks))
    expect = {
        "median": rows[int(np.argmin(np.abs(peaks - med)))]["run_index"],  # argmin: first on a tie
        "high_peak": rows[int(np.argmax(peaks))]["run_index"],
        "low_load_factor": rows[int(np.argmin([r["load_factor"] for r in rows]))]["run_index"],
    }
    cases = doc["results"]["representative_cases"]
    assert set(cases) == set(expect)
    by_index = {r.run_index: r for r in capped.ensemble.runs}
    rows_by_index = {r["run_index"]: r for r in rows}
    for name, ri in expect.items():
        case = cases[name]
        assert case["run_index"] == ri, name
        assert case["metrics"] == rows_by_index[ri], name
        r = by_index[ri]
        drawn: dict[str, int] = {}
        for s in r.selections:
            drawn[s.category] = drawn.get(s.category, 0) + 1
        assert {k: v for k, v in case["composition"].items() if v} == drawn, name
        own = np.sum([p.to_numpy() for p in (r.residential_profile, r.commercial_profile) if len(p)], axis=0)
        np.testing.assert_allclose(case["hourly_total_kw"], own, rtol=1e-12)
        assert len(case["hourly_total_kw"]) == doc["results"]["time"]["hourly"]["count"]


def test_qa_l2_1_composition_summary_counts_accepted_runs_only(runs_with_rejects):
    free, capped, doc = runs_with_rejects
    accepted = {m["run_index"] for m in doc["metrics"]}
    cs = doc["results"]["composition_summary"]["by_building_type"]
    differs = False
    for cat, entry in cs.items():
        all_counts = {m.run_index: sum(s.category == cat for s in m.selections) for m in free.ensemble.runs}
        acc = [c for i, c in all_counts.items() if i in accepted]
        assert entry["min"] == min(acc) and entry["max"] == max(acc), cat
        assert entry["mean"] == pytest.approx(np.mean(acc), rel=1e-12), cat
        differs |= (min(acc), max(acc), np.mean(acc)) != (
            min(all_counts.values()),
            max(all_counts.values()),
            np.mean(list(all_counts.values())),
        )
    assert differs, "fixture must make the accepted-only summary differ from an all-runs summary"
    snap = doc["config_snapshot"]["composition"]
    assert doc["results"]["composition_summary"]["total_buildings"] == snap["total_buildings"]
    assert doc["results"]["composition_summary"]["method"] == snap["method"]


def test_qa_l2_1_peak_15min_is_direct_max_times_four(runs_with_rejects):
    _, capped, doc = runs_with_rejects
    for r, row in zip(capped.ensemble.runs, doc["metrics"], strict=True):
        q = r.residential_profile_15min.to_numpy() + r.commercial_profile_15min.to_numpy()
        assert row["peak_15min_kw"] == pytest.approx(4 * q.max(), rel=1e-12)
        h = q.reshape(-1, 4).sum(axis=1)
        # the hourly series is the quarters summed (hourly sums are float32, 15-minute float64: rounding only)
        assert row["peak_kw"] == pytest.approx(h.max(), rel=1e-6)
        assert row["peak_15min_kw"] >= row["peak_kw"] * (1 - 1e-6)
        assert 0 < row["coincidence_factor_hourly"] <= 1 and 0 < row["coincidence_factor_15min"] <= 1


def test_qa_l2_1_single_variation(synthetic_dataset):
    raw = _mixed(synthetic_dataset, runs=1)
    loader.clear_cache()
    doc = json.loads(json.dumps(run.run_scenario(raw).to_dict(), allow_nan=False))
    (row,) = doc["metrics"]
    res = doc["results"]
    for case in res["representative_cases"].values():
        assert case["run_index"] == 0 and case["metrics"] == row
    for k in ("peak_15min_kw", "coincidence_factor_hourly", "diversity_factor_15min"):
        s = res["scalars"][k]
        assert s["n"] == 1 and s["std"] == 0.0 and s["min"] == s["max"] == s["mean"] == row[k]
    for e in res["composition_summary"]["by_building_type"].values():
        assert e["min"] == e["max"] == e["mean"]
    t = res["time"]
    assert t["year"] == 2018 and t["time_zone"] is None and t["interval_stamp_assumed"] == "start"
