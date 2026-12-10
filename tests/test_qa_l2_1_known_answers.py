"""QA review of L2-1 (results schema 1.3): known-answer checks computed from first principles.

Every expected number here comes from hand-written 15-minute kWh arrays (``_HAND``) and the engine's own record of
what it sampled (bldg ids, categories, temporal shifts), never from the engine's aggregation or results helpers.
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

N_Q = 35040  # 15-minute intervals in 2018
MF_UNITS = 10
NEW = [
    "peak_15min_kw",
    "coincidence_factor_hourly",
    "diversity_factor_hourly",
    "coincidence_factor_15min",
    "diversity_factor_15min",
]


def _spiky(base: float, at: int, spike: float) -> np.ndarray:
    a = np.full(N_Q, base)
    a[at] = spike
    return a


# bldg role -> raw (unscaled, per-unit for MF) 15-minute kWh
_HAND = {
    "A": _spiky(0.1, 4, 1.0),  # single-family detached, spike at 01:00
    "B": _spiky(0.1, 12, 2.0),  # single-family attached, spike at 03:00
    "MF": _spiky(0.05, 21, 0.3),  # one unit of a 10-unit building, spike at 05:15
    "OFF": np.zeros(N_Q),  # zero-load office
}


@pytest.fixture(scope="module")
def hand(tmp_path_factory: pytest.TempPathFactory):
    root = tmp_path_factory.mktemp("qa_l2_1_hand")
    ds = build_synthetic_dataset(
        root,
        resstock_by_height={
            "Single-Family Detached": 1,
            "Single-Family Attached": 1,
            "Multi-Family with 2 - 4 Units": 1,
        },
        comstock_by_type={"SmallOffice": 1},
    )
    chars = pd.read_excel(ds.resstock_chars, sheet_name="building_characteristics")
    good = chars[chars["bldg_id"].isin(ds.resstock_ids)]
    role: dict[int, str] = {}
    for _, r in good.iterrows():
        h = r["in.geometry_building_type_height"]
        role[int(r["bldg_id"])] = {"Single-Family Detached": "A", "Single-Family Attached": "B"}.get(h, "MF")
    mf_id = next(b for b, x in role.items() if x == "MF")
    chars.loc[chars["bldg_id"] == mf_id, "in.geometry_building_number_units_mf"] = float(MF_UNITS)
    chars.to_excel(ds.resstock_chars, sheet_name="building_characteristics", index=False)
    role[ds.comstock_ids[0]] = "OFF"
    for bid, x in role.items():
        src, col = ("comstock", COMSTOCK_KWH_COL) if x == "OFF" else ("resstock", RESSTOCK_KWH_COL)
        path = Path(ds.data_dirs[src]) / "upgrade=0" / "state=DC" / f"{bid}-0.parquet"
        df = pd.read_parquet(path)
        df[col] = _HAND[x].astype("float32")
        df.to_parquet(path, index=False)
    loader.clear_cache()
    return ds, role


def _cfg(ds, cats: dict, runs: int = 3, shift: int = 0) -> dict:
    return {
        "scenario": {"name": "qa-hand"},
        "rng": {"composition_seed": 5, "archetype_seed": 6, "perturbation_seed": 7},
        "data": ds.data,
        "composition": {
            "total_buildings": sum(c.get("fixed_count", 0) for c in cats.values()) or 5,
            "method": "dirichlet",
            "categories": cats,
        },
        "archetype_filters": {
            "resstock": {
                "a": {"building_type_heights": ["Single-Family Detached"]},
                "b": {"building_type_heights": ["Single-Family Attached"]},
                "mf": {"building_type_heights": ["Multi-Family with 2 - 4 Units"]},
            },
            "comstock": {"off": {"building_types": ["SmallOffice"]}},
        },
        "ensemble": {"mode": "fixed", "max_runs": runs},
        "perturbation": {"enabled": shift > 0, "max_temporal_shift_hours": max(shift, 1)},
    }


def _fixed(n: int, src: str = "resstock") -> dict:
    return {"fixed_count": n, "source": src}


def _run(ds, raw: dict, allow_nan: bool = False):
    loader.clear_cache()
    res = run.run_scenario(copy.deepcopy(raw))
    doc = json.loads(json.dumps(res.to_dict(), allow_nan=allow_nan))
    return res, doc


def _buildings(r, role) -> list[np.ndarray]:
    """Each sampled building's 15-minute kWh after MF scaling and the recorded temporal shift (my own model)."""
    out = []
    for sel, log in zip(r.selections, r.perturbation_logs, strict=True):
        a = _HAND[role[int(sel.bldg_id)]].astype("float32").astype("float64")
        if role[int(sel.bldg_id)] == "MF":
            a = a * MF_UNITS
        a = np.roll(a, 4 * int(log.get("shift_hours", 0)))
        out.append(a)
    return out


def _expected(bs: list[np.ndarray]) -> dict:
    q = np.vstack(bs)
    h = q.reshape(len(bs), -1, 4).sum(axis=2)
    tot_q, tot_h = q.sum(axis=0), h.sum(axis=0)
    sh, sq = h.max(axis=1).sum(), q.max(axis=1).sum()
    cf_h = None if sh == 0 else tot_h.max() / sh
    cf_q = None if sq == 0 else tot_q.max() / sq
    return {
        "peak_kw": tot_h.max(),
        "peak_15min_kw": 4 * tot_q.max(),
        "coincidence_factor_hourly": cf_h,
        "diversity_factor_hourly": None if cf_h is None else 1 / cf_h,
        "coincidence_factor_15min": cf_q,
        "diversity_factor_15min": None if cf_q is None else 1 / cf_q,
        "hourly": tot_h,
    }


def _check_row(row: dict, exp: dict) -> None:
    for k in ["peak_kw", *NEW]:
        if exp[k] is None:
            assert row[k] is None, k
        else:
            assert row[k] == pytest.approx(exp[k], rel=1e-6), k


# ---- hand values ------------------------------------------------------------------------------------------------


def test_qa_l2_1_hand_known_answer_duplicate_mf_and_zero_building(hand):
    """A sampled twice (two physical buildings), B once, a 10-unit MF building once, a zero-load office once.

    Hourly: base 0.4+0.4+0.4+2.0 = 3.2; hour 1 +0.9*2 = 5.0; hour 3 +1.9 = 5.1; hour 5 +2.5 = 5.7 -> peak 5.7.
    Building hourly peaks 1.3+1.3+2.3+4.5+0 = 9.4. 15-minute: base 0.8; worst quarter 05:15 = 3.3 kWh -> 13.2 kW;
    building 15-minute peaks 1+1+2+3+0 = 7.
    """
    ds, role = hand
    raw = _cfg(ds, {"a": _fixed(2), "b": _fixed(1), "mf": _fixed(1), "off": _fixed(1, "comstock")}, runs=2)
    res, doc = _run(ds, raw)
    assert len(doc["metrics"]) == 2
    for row in doc["metrics"]:
        assert row["peak_kw"] == pytest.approx(5.7, rel=1e-6)
        assert row["peak_15min_kw"] == pytest.approx(13.2, rel=1e-6)
        assert row["coincidence_factor_hourly"] == pytest.approx(5.7 / 9.4, rel=1e-6)
        assert row["diversity_factor_hourly"] == pytest.approx(9.4 / 5.7, rel=1e-6)
        assert row["coincidence_factor_15min"] == pytest.approx(3.3 / 7.0, rel=1e-6)
        assert row["diversity_factor_15min"] == pytest.approx(7.0 / 3.3, rel=1e-6)


def test_qa_l2_1_identical_buildings_coincidence_is_one(hand):
    ds, _ = hand
    _, doc = _run(ds, _cfg(ds, {"b": _fixed(4)}, runs=2))
    for row in doc["metrics"]:
        assert row["coincidence_factor_hourly"] == pytest.approx(1.0, rel=1e-9)
        assert row["coincidence_factor_15min"] == pytest.approx(1.0, rel=1e-9)
        assert row["diversity_factor_hourly"] == pytest.approx(1.0, rel=1e-9)


def test_qa_l2_1_two_buildings_peaking_apart(hand):
    """A + B: hourly total base 0.8, hour 1 = 1.7, hour 3 = 2.7 -> 2.7 / (1.3 + 2.3); 15-min 2.1 / (1 + 2)."""
    ds, _ = hand
    _, doc = _run(ds, _cfg(ds, {"a": _fixed(1), "b": _fixed(1)}, runs=1))
    (row,) = doc["metrics"]
    assert row["coincidence_factor_hourly"] == pytest.approx(2.7 / 3.6, rel=1e-6)
    assert row["coincidence_factor_15min"] == pytest.approx(2.1 / 3.0, rel=1e-6)
    assert row["peak_15min_kw"] == pytest.approx(8.4, rel=1e-6)


def test_qa_l2_1_multifamily_counts_as_one_building(hand):
    """One 10-unit building alone: coincidence 1 (if counted as 10 buildings it would be 0.1)."""
    ds, _ = hand
    _, doc = _run(ds, _cfg(ds, {"mf": _fixed(1)}, runs=1))
    (row,) = doc["metrics"]
    assert row["peak_kw"] == pytest.approx(4.5, rel=1e-6)
    assert row["peak_15min_kw"] == pytest.approx(12.0, rel=1e-6)
    assert row["coincidence_factor_hourly"] == pytest.approx(1.0, rel=1e-9)
    assert row["coincidence_factor_15min"] == pytest.approx(1.0, rel=1e-9)


def test_qa_l2_1_all_zero_neighbourhood_is_null_not_nan(hand):
    ds, _ = hand
    _, doc = _run(ds, _cfg(ds, {"off": _fixed(2, "comstock")}, runs=2), allow_nan=True)
    json.dumps({"metrics": doc["metrics"], "results": doc["results"]}, allow_nan=False)  # the 1.3 parts are clean
    assert doc["metrics"], "an all-zero neighbourhood is feasible under default constraints"
    for row in doc["metrics"]:
        assert row["peak_15min_kw"] == 0.0
        for k in NEW[1:]:
            assert row[k] is None, k
    sc = doc["results"]["scalars"]
    for k in NEW[1:]:
        assert sc[k] is None, k


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_qa_l2_1_temporal_shift_peaks_after_shift(hand, seed):
    """Random composition and shifts up to 6 h; every figure recomputed from the shifted hand arrays."""
    ds, role = hand
    raw = _cfg(
        ds,
        {
            "a": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
            "b": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
            "mf": {"min_fraction": 0.0, "max_fraction": 0.4, "source": "resstock"},
            "off": {"min_fraction": 0.0, "max_fraction": 0.4, "source": "comstock"},
        },
        runs=6,
        shift=6,
    )
    raw["rng"] = {"composition_seed": seed, "archetype_seed": seed + 10, "perturbation_seed": seed + 20}
    res, doc = _run(ds, raw)
    shifted = 0
    for r, row in zip(res.ensemble.runs, doc["metrics"], strict=True):
        assert row["run_index"] == r.run_index
        shifted += sum(1 for log in r.perturbation_logs if log.get("shift_hours", 0))
        exp = _expected(_buildings(r, role))
        np.testing.assert_allclose(r.total_profile.to_numpy(), exp["hourly"], rtol=1e-6)  # my model == the engine
        _check_row(row, exp)
        assert row["peak_15min_kw"] >= row["peak_kw"] * (1 - 1e-12)
    assert shifted > 0


# ---- scalars ----------------------------------------------------------------------------------------------------


def _np_stats(v: np.ndarray) -> dict:
    p10, p50, p90 = np.percentile(v, [10, 50, 90])
    return {"mean": v.mean(), "std": v.std(ddof=1) if len(v) > 1 else 0.0, "p10": p10, "p50": p50, "p90": p90,
            "min": v.min(), "max": v.max(), "n": len(v)}  # fmt: skip


def test_qa_l2_1_scalars_are_numpy_stats_of_rows_and_diversity_is_mean_of_reciprocals(hand):
    ds, _ = hand
    raw = _cfg(
        ds,
        {"a": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
         "b": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
         "mf": {"min_fraction": 0.0, "max_fraction": 0.4, "source": "resstock"}},
        runs=10,
        shift=3,
    )  # fmt: skip
    _, doc = _run(ds, raw)
    rows, sc = doc["metrics"], doc["results"]["scalars"]
    # the existing scalars follow the same recipe (sanity check of _np_stats)
    for k, v in _np_stats(np.array([r["peak_kw"] for r in rows])).items():
        assert sc["peak_kw"][k] == pytest.approx(v, rel=1e-12)
    for key in NEW:
        vals = np.array([r[key] for r in rows], dtype=float)
        for k, v in _np_stats(vals).items():
            assert sc[key][k] == pytest.approx(v, rel=1e-12, abs=1e-15), (key, k)
    cf = np.array([r["coincidence_factor_hourly"] for r in rows])
    assert sc["diversity_factor_hourly"]["mean"] == pytest.approx(np.mean(1 / cf), rel=1e-12)


# ---- representative cases and composition summary ---------------------------------------------------------------


def test_qa_l2_1_representative_cases_ties_pick_first_accepted_run(hand):
    """Every variation is identical (one building per category, fixed counts): each rule picks the first run."""
    ds, _ = hand
    raw = _cfg(ds, {"a": _fixed(1), "b": _fixed(2)}, runs=4)
    _, doc = _run(ds, raw)
    first = doc["metrics"][0]["run_index"]
    for name, case in doc["results"]["representative_cases"].items():
        assert case["run_index"] == first, name


def test_qa_l2_1_composition_summary_hand(hand):
    ds, _ = hand
    raw = _cfg(
        ds,
        {"a": _fixed(2), "b": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
         "off": {"min_fraction": 0.0, "max_fraction": 0.05, "source": "comstock"}},
        runs=5,
    )  # fmt: skip
    raw["composition"]["total_buildings"] = 6
    res, doc = _run(ds, raw)
    cs = doc["results"]["composition_summary"]["by_building_type"]
    assert set(cs) == {"a", "b", "off"}  # a type that may sample zero buildings is still listed
    for cat in ("a", "b", "off"):
        counts = [sum(s.category == cat for s in r.selections) for r in res.ensemble.runs]
        assert cs[cat]["min"] == min(counts) and cs[cat]["max"] == max(counts), cat
        assert cs[cat]["mean"] == pytest.approx(np.mean(counts)), cat
    assert cs["a"]["requested"] == {"rule": "fixed_count", "count": 2}
    snap = doc["config_snapshot"]["composition"]["categories"]["off"]
    assert cs["off"]["requested"]["max_fraction"] == snap["max_fraction"]
    assert cs["off"]["source"] == "comstock"


# Was a strict expected failure (cv_peak was NaN for an all-zero neighbourhood); fixed in the L2-1 fix pass.
def test_qa_l2_1_preexisting_all_zero_document_is_strict_json(hand):
    ds, _ = hand
    _run(ds, _cfg(ds, {"off": _fixed(2, "comstock")}, runs=2))
