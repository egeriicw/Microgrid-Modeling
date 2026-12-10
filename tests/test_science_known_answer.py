"""Scientific tests (PRD section 8): known-answer neighbourhoods, uncertainty and convergence (story L2-7).

Every building in the dataset below is rewritten with a hand-made 15-minute load whose numbers are exact in float32
(multiples of 1/8 kWh), so every expected figure can be worked out on paper. The expected values in these tests come
from that arithmetic (written in each docstring) or from a few lines of numpy on the hand arrays and on the engine's
record of WHAT it sampled (building ids, recorded time shifts); never from the engine's own aggregation or results
code.

Hand buildings (kWh per 15-minute interval; kW = 4 x kWh per quarter = kWh per hour):

* FLAT   0.25 every quarter: 1 kW constant, 8,760 kWh a year.
* STEP   0.25 every quarter, except the last quarter of hour 100 (5 Jan 2018 04:45) = 2.25 kWh. Hour 100 = 3 kWh
  (3 kW); that quarter = 9 kW. Annual 8,762 kWh.
* MFU    0.125 per unit every quarter, in a multifamily building of 4 units: the engine multiplies one unit by the
  unit count (D7, accepted method), so the building is 0.5 kWh per quarter = 2 kW, 17,520 kWh a year.
* OFFICE 0.5 every quarter (2 kW), except hour 200 (9 Jan 2018 08:00), where every quarter is 1.0 (4 kW). Annual
  17,522 kWh.
* LO / HI 0.25 / 0.5 every quarter (1 kW / 2 kW): a two-valued pool.
"""

from __future__ import annotations

import copy
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader, run
from tests.fixtures.synthetic_data import COMSTOCK_KWH_COL, RESSTOCK_KWH_COL, build_synthetic_dataset

N_Q = 35040  # 15-minute intervals in 2018
N_H = 8760
WINTER_DAYS = 31 + 28 + 31  # Jan, Feb, Dec 2018
SFD, SFA, MF24 = "Single-Family Detached", "Single-Family Attached", "Multi-Family with 2 - 4 Units"
MF_UNITS = 4
STEP_HOUR, OFFICE_HOUR = 100, 200


def _const(kwh_per_quarter: float) -> np.ndarray:
    return np.full(N_Q, kwh_per_quarter, dtype=np.float64)


def _step() -> np.ndarray:
    a = _const(0.25)
    a[4 * STEP_HOUR + 3] = 2.25
    return a


def _office() -> np.ndarray:
    a = _const(0.5)
    a[4 * OFFICE_HOUR : 4 * OFFICE_HOUR + 4] = 1.0
    return a


#: role -> 15-minute kWh as written to the file (per unit for MFU)
HAND: dict[str, np.ndarray] = {
    "FLAT": _const(0.25),
    "STEP": _step(),
    "MFU": _const(0.125),
    "OFFICE": _office(),
    "LO": _const(0.25),
    "HI": _const(0.5),
}


@pytest.fixture(scope="module")
def hand(tmp_path_factory: pytest.TempPathFactory):
    root = tmp_path_factory.mktemp("l2-7-science-hand")
    ds = build_synthetic_dataset(
        root,
        resstock_by_height={SFD: 2, SFA: 1, MF24: 1},
        comstock_by_type={"SmallOffice": 1, "MediumOffice": 2, "RetailStandalone": 1},
    )
    res_chars = pd.read_excel(ds.resstock_chars, sheet_name="building_characteristics")
    good = res_chars[res_chars["bldg_id"].isin(ds.resstock_ids)]
    role: dict[int, str] = {}
    for _, r in good.iterrows():
        role[int(r["bldg_id"])] = {SFD: "FLAT", SFA: "STEP", MF24: "MFU"}[r["in.geometry_building_type_height"]]
    mf_id = next(b for b, x in role.items() if x == "MFU")
    res_chars.loc[res_chars["bldg_id"] == mf_id, "in.geometry_building_number_units_mf"] = float(MF_UNITS)
    res_chars.to_excel(ds.resstock_chars, sheet_name="building_characteristics", index=False)
    com_chars = pd.read_excel(ds.comstock_chars, sheet_name="building_characteristics")
    medium = com_chars.loc[com_chars["in.comstock_building_type"] == "MediumOffice", "bldg_id"].tolist()
    for _, r in com_chars.iterrows():
        t = r["in.comstock_building_type"]
        role[int(r["bldg_id"])] = {"SmallOffice": "OFFICE", "RetailStandalone": "FLAT"}.get(t, "")
    role[int(medium[0])], role[int(medium[1])] = "LO", "HI"
    for bid, x in role.items():
        src, col = ("comstock", COMSTOCK_KWH_COL) if bid in ds.comstock_ids else ("resstock", RESSTOCK_KWH_COL)
        path = Path(ds.data_dirs[src]) / "upgrade=0" / "state=DC" / f"{bid}-0.parquet"
        df = pd.read_parquet(path)
        df[col] = HAND[x].astype("float32")
        df.to_parquet(path, index=False)
    loader.clear_cache()
    return ds, role


def _cfg(ds, cats: dict, *, runs: int = 3, shift: int = 0, seeds: tuple[int, int, int] = (11, 12, 13)) -> dict:
    fixed_total = sum(c.get("fixed_count", 0) for c in cats.values())
    return {
        "scenario": {"name": "l2-7-hand"},
        "rng": dict(zip(("composition_seed", "archetype_seed", "perturbation_seed"), seeds, strict=True)),
        "data": ds.data,
        "composition": {"total_buildings": fixed_total or 6, "method": "dirichlet", "categories": cats},
        "archetype_filters": {
            "resstock": {
                "sfd": {"building_type_heights": [SFD]},
                "sfa": {"building_type_heights": [SFA]},
                "mf": {"building_type_heights": [MF24]},
            },
            "comstock": {
                "office": {"building_types": ["SmallOffice"]},
                "pair": {"building_types": ["MediumOffice"]},
                "retail": {"building_types": ["RetailStandalone"]},
            },
        },
        "ensemble": {"mode": "fixed", "max_runs": runs},
        "perturbation": {"enabled": shift > 0, "max_temporal_shift_hours": max(shift, 1)},
    }


def _fixed(n: int, src: str = "resstock") -> dict:
    return {"fixed_count": n, "source": src}


def _ranged(lo: float, hi: float, src: str = "resstock") -> dict:
    return {"min_fraction": lo, "max_fraction": hi, "source": src}


def _run(raw: dict):
    loader.clear_cache()
    res = run.run_scenario(copy.deepcopy(raw))
    return res, json.loads(json.dumps(res.to_dict(), allow_nan=False))


def _building_quarters(r, role) -> list[np.ndarray]:
    """My model of each sampled building's 15-minute kWh: hand array, x unit count for MFU, rolled by its shift."""
    out = []
    for sel, log in zip(r.selections, r.perturbation_logs, strict=True):
        x = role[int(sel.bldg_id)]
        a = HAND[x] * (MF_UNITS if x == "MFU" else 1)
        out.append(np.roll(a, 4 * int(log.get("shift_hours", 0))))
    return out


# =================================================================================================================
# 2. Known answers
# =================================================================================================================

KNOWN_CATS = {"sfd": _fixed(3), "sfa": _fixed(1), "mf": _fixed(1), "office": _fixed(2, "comstock")}
# Base 3 x 1 + 1 + 2 + 2 x 2 = 10 kW. Hour 100: STEP 3 kW instead of 1 -> 12. Hour 200: offices 4 instead of 2 each
# -> 14 = hourly peak. Quarter 403 (hour 100, last quarter): 2.5 + 2 = 4.5 kWh -> 18 kW = 15-minute peak.
KA_ANNUAL = 3 * 8760 + 8762 + 17520 + 2 * 17522  # 87,606 kWh
KA_RES, KA_COM = 3 * 8760 + 8762 + 17520, 2 * 17522
KA_PEAK, KA_PEAK_15 = 14.0, 18.0
KA_CF_H = 14.0 / (3 * 1 + 3 + 2 + 2 * 4)  # 14 / 16: sum of each building's own hourly peak
KA_CF_Q = 4.5 / (3 * 0.25 + 2.25 + 0.5 + 2 * 1.0)  # 4.5 / 5.5 kWh: the same in 15-minute kWh


def test_science_known_answer_perturbations_off(hand):
    """Fixed counts, every run identical: each figure equals the paper value above."""
    ds, _ = hand
    _, doc = _run(_cfg(ds, KNOWN_CATS, runs=3))
    assert len(doc["metrics"]) == 3
    for row in doc["metrics"]:
        assert row["annual_energy_kwh"] == pytest.approx(KA_ANNUAL, rel=1e-12)
        assert row["peak_kw"] == pytest.approx(KA_PEAK, rel=1e-12)
        assert row["load_factor"] == pytest.approx(KA_ANNUAL / (KA_PEAK * N_H), rel=1e-12)
        assert row["peak_15min_kw"] == pytest.approx(KA_PEAK_15, rel=1e-12)
        assert row["coincidence_factor_hourly"] == pytest.approx(KA_CF_H, rel=1e-12)
        assert row["coincidence_factor_15min"] == pytest.approx(KA_CF_Q, rel=1e-12)
        assert row["diversity_factor_hourly"] == pytest.approx(1 / KA_CF_H, rel=1e-12)
    out = doc["results"]
    sc = out["scalars"]
    assert sc["annual_energy_residential_kwh"]["mean"] == pytest.approx(KA_RES, rel=1e-12)
    assert sc["annual_energy_commercial_kwh"]["mean"] == pytest.approx(KA_COM, rel=1e-12)
    bt = out["by_building_type"]
    assert bt["sfd"]["mean_annual_energy_kwh"] == pytest.approx(3 * 8760, rel=1e-12)
    assert bt["sfa"]["mean_annual_energy_kwh"] == pytest.approx(8762, rel=1e-12)
    assert bt["mf"]["mean_annual_energy_kwh"] == pytest.approx(17520, rel=1e-12)  # one 4-unit building (D7)
    assert bt["office"]["mean_annual_energy_kwh"] == pytest.approx(2 * 17522, rel=1e-12)

    hourly = np.array(out["envelopes"]["hourly"]["total"]["mean_kw"])
    expected_h = np.full(N_H, 10.0)
    expected_h[STEP_HOUR], expected_h[OFFICE_HOUR] = 12.0, 14.0
    np.testing.assert_allclose(hourly, expected_h, rtol=1e-12)
    quarter = np.array(out["envelopes"]["15min"]["total"]["mean_kw"])
    expected_q = np.full(N_Q, 10.0)
    expected_q[4 * STEP_HOUR + 3] = 18.0
    expected_q[4 * OFFICE_HOUR : 4 * OFFICE_HOUR + 4] = 14.0
    np.testing.assert_allclose(quarter, expected_q, rtol=1e-12)

    ldc = np.array(out["load_duration"]["hourly"]["total"]["mean_kw"])
    assert ldc[:3].tolist() == pytest.approx([14.0, 12.0, 10.0], rel=1e-12)
    assert ldc[-1] == pytest.approx(10.0, rel=1e-12)

    winter = out["seasonal_daily"]["profiles"]["total"]["winter"]["mean_kw"]
    # hour 100 = 5 Jan 04:00 and hour 200 = 9 Jan 08:00: one winter day each lifts that hour of day
    assert winter[4] == pytest.approx(10.0 + 2.0 / WINTER_DAYS, rel=1e-12)
    assert winter[8] == pytest.approx(10.0 + 4.0 / WINTER_DAYS, rel=1e-12)
    assert winter[0] == pytest.approx(10.0, rel=1e-12)
    assert out["seasonal_daily"]["profiles"]["total"]["summer"]["mean_kw"] == pytest.approx([10.0] * 24, rel=1e-12)


@pytest.mark.parametrize("seeds", [(1, 2, 3), (4, 5, 6), (7, 8, 9)])
def test_science_known_answer_single_step_building_moves_by_its_shift(hand, seeds):
    """One STEP building, one run, shifts of up to 5 h: the hourly peak sits at hour 100 + s, the 15-minute peak at
    quarter 403 + 4 s, and annual energy, peak and 15-minute peak are unchanged (3 kW, 9 kW, 8,762 kWh)."""
    ds, _ = hand
    res, doc = _run(_cfg(ds, {"sfa": _fixed(1)}, runs=1, shift=5, seeds=seeds))
    (r,) = res.ensemble.runs
    s = int(r.perturbation_logs[0].get("shift_hours", 0))
    assert -5 <= s <= 5
    (row,) = doc["metrics"]
    assert row["annual_energy_kwh"] == pytest.approx(8762, rel=1e-12)
    assert row["peak_kw"] == pytest.approx(3.0, rel=1e-12)
    assert row["peak_15min_kw"] == pytest.approx(9.0, rel=1e-12)
    hourly = np.array(doc["results"]["envelopes"]["hourly"]["total"]["mean_kw"])
    quarter = np.array(doc["results"]["envelopes"]["15min"]["total"]["mean_kw"])
    assert int(np.argmax(hourly)) == STEP_HOUR + s
    assert int(np.argmax(quarter)) == 4 * STEP_HOUR + 3 + 4 * s


def test_science_known_answer_perturbations_on(hand):
    """Same neighbourhood with shifts of up to 6 h. Energy is a permutation invariant: exactly 87,606 kWh in every
    run. Peak, 15-minute peak, load factor and both coincidence factors are recomputed from the hand arrays rolled by
    each building's recorded shift; the hourly total of every run is the 4-quarter sum of my own 15-minute total."""
    ds, role = hand
    res, doc = _run(_cfg(ds, KNOWN_CATS, runs=8, shift=6))
    shifted = 0
    for r, row in zip(res.ensemble.runs, doc["metrics"], strict=True):
        shifted += sum(1 for log in r.perturbation_logs if log.get("shift_hours", 0))
        q = np.vstack(_building_quarters(r, role))
        h = q.reshape(len(q), -1, 4).sum(axis=2)
        tot_q, tot_h = q.sum(axis=0), h.sum(axis=0)
        assert row["annual_energy_kwh"] == pytest.approx(KA_ANNUAL, rel=1e-12)
        assert row["peak_kw"] == pytest.approx(tot_h.max(), rel=1e-12)
        assert row["load_factor"] == pytest.approx(KA_ANNUAL / (tot_h.max() * N_H), rel=1e-12)
        assert row["peak_15min_kw"] == pytest.approx(4 * tot_q.max(), rel=1e-12)
        assert row["coincidence_factor_hourly"] == pytest.approx(tot_h.max() / h.max(axis=1).sum(), rel=1e-12)
        assert row["coincidence_factor_15min"] == pytest.approx(tot_q.max() / q.max(axis=1).sum(), rel=1e-12)
        np.testing.assert_allclose(r.total_profile.to_numpy(dtype=float), tot_h, rtol=1e-12)
    assert shifted > 0, "no building was shifted; the test would not exercise perturbation"


def test_science_known_answer_flat_neighbourhood_is_immune_to_shifts(hand):
    """Constant buildings: any circular shift leaves every number as on paper (6 kW flat, load factor 1, both
    coincidence factors 1, 15-minute peak = hourly peak = 6 kW)."""
    ds, _ = hand
    _, doc = _run(_cfg(ds, {"sfd": _fixed(4), "retail": _fixed(2, "comstock")}, runs=4, shift=6))
    for row in doc["metrics"]:
        assert row["peak_kw"] == pytest.approx(6.0, rel=1e-12)
        assert row["peak_15min_kw"] == pytest.approx(6.0, rel=1e-12)
        assert row["annual_energy_kwh"] == pytest.approx(6 * 8760, rel=1e-12)
        assert row["load_factor"] == pytest.approx(1.0, rel=1e-12)
        assert row["coincidence_factor_hourly"] == pytest.approx(1.0, rel=1e-12)
        assert row["coincidence_factor_15min"] == pytest.approx(1.0, rel=1e-12)


# =================================================================================================================
# 3. Convergence and uncertainty
# =================================================================================================================


def test_science_identical_buildings_have_zero_spread(hand):
    """Two categories of identical 1 kW buildings with a random split: the split varies run to run, the total never
    does (6 kW every hour), so P10 = P50 = P90 = mean and the standard deviation is 0."""
    ds, _ = hand
    cats = {"sfd": _ranged(0.0, 1.0), "retail": _ranged(0.0, 1.0, "comstock")}
    _, doc = _run(_cfg(ds, cats, runs=12))
    out = doc["results"]
    by = out["composition_summary"]["by_building_type"]
    assert by["sfd"]["min"] < by["sfd"]["max"], "the split never varied; the test would be trivial"
    for res_key in ("hourly", "15min"):
        env = out["envelopes"][res_key]["total"]
        for k in ("mean_kw", "p10_kw", "p50_kw", "p90_kw"):
            assert np.array(env[k]) == pytest.approx(np.full(len(env[k]), 6.0), rel=1e-12), (res_key, k)
    for key in ("peak_kw", "annual_energy_kwh", "load_factor", "peak_15min_kw"):
        st = out["scalars"][key]
        assert st["std"] == 0.0, key
        assert st["p10"] == st["p50"] == st["p90"] == st["mean"], key
    assert out["scalars"]["annual_energy_kwh"]["mean"] == pytest.approx(6 * 8760, rel=1e-12)
    # the residential share does vary, so its spread is not zero
    assert out["scalars"]["annual_energy_residential_kwh"]["std"] > 0


N_PAIR = 10  # buildings per neighbourhood drawn from the two-valued pool {LO = 1 kW, HI = 2 kW}
K_BIG, K_SMALL = 120, 30
SIGMA_KW = math.sqrt(N_PAIR * 0.25)  # sd of N + Binomial(N, 1/2), in kW


@pytest.fixture(scope="module")
def pair_runs(hand):
    ds, role = hand
    raw = _cfg(ds, {"pair": _fixed(N_PAIR, "comstock")}, runs=K_BIG, seeds=(21, 22, 23))
    big = _run(raw)
    raw["ensemble"]["max_runs"] = K_SMALL
    small = _run(raw)
    return role, big, small


def _pair_totals(res, role) -> np.ndarray:
    """Each run's constant total kW, from the sampled ids only: N_PAIR + number of HI picks."""
    return np.array([N_PAIR + sum(role[int(s.bldg_id)] == "HI" for s in r.selections) for r in res.ensemble.runs])


def test_science_two_valued_pool_percentiles_follow_binomial(pair_runs):
    """Each run is 10 + B kW, B ~ Binomial(10, 1/2), the same every hour.

    Exact part: the document's P10 / P50 / P90 at every hour equal numpy's percentiles of my own per-run totals.
    Statistical part (tolerance justified): the binomial quantiles are 3, 5 and 7 (F(2) = 0.055, F(3) = 0.172;
    F(4) = 0.377, F(5) = 0.623; F(6) = 0.828, F(7) = 0.945), so P10, P50, P90 should be 13, 15, 17 kW. With 120 runs
    a sample percentile can sit between two neighbouring counts (linear interpolation), so the tolerance is one
    building (1 kW); missing by more needs the empirical CDF to be off by over 2.5 standard errors (sqrt(p(1-p)/120)
    = 0.027 at p = 0.1). The mean must be within 3.5 standard errors (3.5 x 1.58 / sqrt(120) = 0.51 kW) of 15, and
    the share of HI picks among 1,200 draws within 4 standard errors (0.058) of one half."""
    role, (res, doc), _ = pair_runs
    totals = _pair_totals(res, role)
    env = doc["results"]["envelopes"]["hourly"]["total"]
    for key, p in (("p10_kw", 10), ("p50_kw", 50), ("p90_kw", 90)):
        got = np.array(env[key])
        assert got == pytest.approx(np.full(N_H, np.percentile(totals, p)), rel=1e-12), key
    for key, expected in (("p10_kw", 13.0), ("p50_kw", 15.0), ("p90_kw", 17.0)):
        assert abs(env[key][0] - expected) <= 1.0, (key, env[key][0])
    assert abs(env["mean_kw"][0] - 15.0) <= 3.5 * SIGMA_KW / math.sqrt(K_BIG)
    share_hi = (totals - N_PAIR).sum() / (N_PAIR * K_BIG)
    assert abs(share_hi - 0.5) <= 4 * math.sqrt(0.25 / (N_PAIR * K_BIG))
    # the annual-energy statistics are the same numbers times 8,760 hours
    sc = doc["results"]["scalars"]["annual_energy_kwh"]
    assert sc["mean"] == pytest.approx(N_H * totals.mean(), rel=1e-12)
    assert sc["std"] == pytest.approx(N_H * totals.std(ddof=1), rel=1e-12)


def test_science_more_runs_narrow_the_standard_error_as_one_over_root_n(pair_runs):
    """Standard error of the mean annual energy = sample sd / sqrt(n), from the document's own scalars.

    The true sd is 8,760 x sqrt(10 / 4) = 13,851 kWh. The sample sd's relative standard error is about
    1 / sqrt(2 (n - 1)): 0.13 at 30 runs, 0.065 at 120, so within 3 of those (39 %, 20 %) of the true value; and the
    ratio of the two standard errors, 2 in theory (sqrt(120 / 30)), must lie in 2 x 0.8 / 1.39 .. 2 x 1.2 / 0.61, i.e.
    1.15 .. 3.9, tightened to 1.3 .. 2.7 here because the 30 runs are the first 30 of the 120 (shared draws)."""
    _, (_, big), (_, small) = pair_runs
    true_sd = N_H * SIGMA_KW
    se = {}
    for doc, k, tol in ((small, K_SMALL, 0.39), (big, K_BIG, 0.20)):
        st = doc["results"]["scalars"]["annual_energy_kwh"]
        assert st["n"] == k
        assert abs(st["std"] / true_sd - 1.0) <= tol, (k, st["std"])
        se[k] = st["std"] / math.sqrt(st["n"])
    assert 1.3 <= se[K_SMALL] / se[K_BIG] <= 2.7


def test_science_fewer_runs_are_a_prefix_of_more_runs(pair_runs):
    """Run streams depend only on (seed, run index): 30 runs are exactly the first 30 of 120 with the same seeds."""
    _, (_, big), (_, small) = pair_runs
    assert small["metrics"] == big["metrics"][:K_SMALL]


def test_science_adaptive_standard_error_follows_its_formula_and_shrinks(hand):
    """prd_default checks on the two-valued pool (epsilon tiny, so it never stops early). Each check's rel_se_p50
    must equal 1.2533 x s / (sqrt(K) x median), recomputed from my own per-run totals (constant over the hours, so
    the L2 norms cancel). And rel_se_p50 x sqrt(K) must stay near its theoretical value 1.2533 x 1.581 / 15 = 0.132,
    so rel_se_p50 itself falls as 1 / sqrt(K). Tolerance at each check: 3 relative standard errors of a sample sd,
    3 / sqrt(2 (K - 1)), plus 7 % for a median one building (1 kW of 15) off: 85 % at K = 10, 34 % at K = 60."""
    ds, role = hand
    raw = _cfg(ds, {"pair": _fixed(N_PAIR, "comstock")}, runs=60, seeds=(31, 32, 33))
    raw["ensemble"] = {"mode": "adaptive", "min_runs": 10, "max_runs": 60, "check_every": 10}
    raw["convergence"] = {"rule": "prd_default", "epsilon": 1e-12, "se_target": 1e-9, "consecutive_checks": 1}
    res, doc = _run(raw)
    totals = _pair_totals(res, role)
    checks = doc["convergence"]["checks"]
    assert [c["n_feasible"] for c in checks] == [10, 20, 30, 40, 50, 60]
    theory = math.sqrt(math.pi / 2) * SIGMA_KW / 15.0
    for c in checks:
        k = c["n_feasible"]
        t = totals[:k]
        expected = math.sqrt(math.pi / 2) * t.std(ddof=1) / (math.sqrt(k) * np.median(t))
        assert c["rel_se_p50"] == pytest.approx(expected, rel=1e-9)
        tol = 3 / math.sqrt(2 * (k - 1)) + 1 / 15
        assert abs(c["rel_se_p50"] * math.sqrt(k) / theory - 1.0) <= tol, (k, c["rel_se_p50"])
    assert doc["converged"] is False


def test_science_adaptive_prd_default_stops_no_earlier_than_its_rule(hand):
    """Identical runs pass every check that can pass. The first check (at min_runs = 5) has nothing to compare with,
    so the earliest stop is min_runs + check_every x consecutive_checks = 5 + 5 x 3 = 20 runs, and it stops exactly
    there."""
    ds, _ = hand
    raw = _cfg(ds, {"sfd": _fixed(2)}, runs=50)
    raw["ensemble"] = {"mode": "adaptive", "min_runs": 5, "max_runs": 50, "check_every": 5}
    raw["convergence"] = {"rule": "prd_default", "epsilon": 0.01, "se_target": 0.02, "consecutive_checks": 3}
    _, doc = _run(raw)
    assert doc["converged"] is True
    assert doc["n_attempted"] == 20
    checks = doc["convergence"]["checks"]
    assert [c["n_feasible"] for c in checks] == [5, 10, 15, 20]
    assert [c["passed"] for c in checks] == [False, True, True, True]
    assert [c["converged"] for c in checks] == [False, False, False, True]


def test_science_adaptive_legacy_window_stops_no_earlier_than_its_rule(hand):
    """Legacy rule: needs at least lookback_window + min_stable_window = 3 + 4 = 7 feasible runs; identical runs
    then pass at once, so with a check after every run it stops at exactly 7."""
    ds, _ = hand
    raw = _cfg(ds, {"sfd": _fixed(2)}, runs=30)
    raw["ensemble"] = {"mode": "adaptive", "min_runs": 2, "max_runs": 30, "check_every": 1}
    raw["convergence"] = {"rule": "legacy_window", "lookback_window": 3, "min_stable_window": 4, "epsilon": 0.01}
    _, doc = _run(raw)
    assert doc["converged"] is True
    assert doc["n_attempted"] == 7


def test_science_adaptive_varying_pool_never_stops_before_rule_allows(hand):
    """Varying runs and a loose rule: whatever the data, no check may claim convergence before consecutive_checks
    passes in a row, and the stop is never before min_runs + check_every x consecutive_checks."""
    ds, _ = hand
    raw = _cfg(ds, {"pair": _fixed(N_PAIR, "comstock")}, runs=60, seeds=(41, 42, 43))
    raw["ensemble"] = {"mode": "adaptive", "min_runs": 4, "max_runs": 60, "check_every": 4}
    raw["convergence"] = {"rule": "prd_default", "epsilon": 0.5, "se_target": 0.5, "consecutive_checks": 2}
    _, doc = _run(raw)
    checks = doc["convergence"]["checks"]
    run_ = 0
    for c in checks:
        run_ = run_ + 1 if c["passed"] else 0
        assert c["consecutive_passes"] == run_
        assert c["converged"] == (run_ >= 2)
    assert doc["converged"] is True
    assert doc["n_attempted"] >= 4 + 4 * 2
    assert checks[-1]["converged"] and not any(c["converged"] for c in checks[:-1])
