"""Review of S1-5b: behaviour that was right but not pinned. Synthetic data only."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.stock import TOTAL, summarize
from tests.stock.helpers import AREA, ELEC, GAS, figure, stock
from tests.stock.test_strata import REGION, SIZE, THREE, TYPE, USE, alone, many, model, run

FUEL = "heating_fuel"


def _literal(table, by, resamples, seed):
    """Written from the description in docs/reference/stock-ranges.md, not from the code: draw models by name within a
    pool, then fill every allocation (tract, type, size) with its own floor area at what the drawn models have per ft2.
    """
    t = table.assign(
        pool=[tuple(map(str, k)) for k in zip(table[REGION], table[TYPE], table[SIZE], strict=True)],
        count=table["weight"],
        area=table["weight"] * table[AREA],
        kwh=table["weight"] * table[ELEC],
        gas=table["weight"] * table[GAS],
    )
    columns = ["count", "area", "kwh", "gas"]
    pools = {pool: rows.groupby(["model_id", by])[columns].sum().reset_index() for pool, rows in t.groupby("pool")}
    allocations = {pool: rows.groupby("location_tract")["area"].sum() for pool, rows in t.groupby("pool")}
    groups = sorted(t[by].unique())
    rng, out = np.random.default_rng(seed), np.zeros((resamples, len(groups) + 1, 4))
    sizes = np.concatenate([[len(pools[p])] * len(pools[p]) for p in sorted(pools)])
    for r in range(resamples):
        picks = rng.integers(0, sizes)
        for pool in sorted(pools):
            models = pools[pool].sort_values("model_id")
            drawn, picks = models.iloc[picks[: len(models)]], picks[len(models) :]
            for g, group in enumerate(groups):
                per_ft2 = drawn.loc[drawn[by] == group, columns].sum().to_numpy() / drawn["area"].sum()
                for floor_area in allocations[pool]:
                    out[r, g] += floor_area * per_ft2
        out[r, -1] = out[r, :-1].sum(axis=0)
    return [*groups, TOTAL], out


@pytest.mark.parametrize("by", [USE, FUEL])
def test_every_figure_equals_a_literal_reading_of_the_method(by):
    """Also by heating fuel, which cuts across the pools, and for counts, shares, means and a second fuel."""
    t = many(7)
    t[GAS] = t[ELEC] * np.where(t[FUEL] == "natural_gas", 1.5, 0.1)
    s = summarize(t, [by], [ELEC, GAS, AREA], resamples=200, seed=5, min_models=1)
    groups, x = _literal(t, by, 200, 5)
    for g, group in enumerate(groups):
        count, area, kwh, gas = x[:, g].T
        for name, measure, values in (
            ("count", None, count),
            ("share_of_count", None, count / x[:, -1, 0]),
            ("total", ELEC, kwh),
            ("total", GAS, gas),
            ("total", AREA, area),
            ("mean", ELEC, kwh / count),
            ("per_floor_area", GAS, gas / area),
        ):
            row = figure(s, name, measure, **{by: group})
            assert (row["low"], row["high"]) == pytest.approx(tuple(np.percentile(values, [5, 95]))), (group, name)


def _nrel(rng, pools, slots, per_pool=12):
    """NREL's process as its weighting code describes it: ``per_pool`` models are simulated for each pool, each building
    of the stock (its floor area is given) is filled by three draws from its pool, each worth a third of the area."""
    sizes = np.exp(rng.normal(0, 0.6, (len(pools), per_pool)))
    use = np.exp(rng.normal(-0.125, 0.5, (len(pools), per_pool)))
    pick = rng.integers(0, per_pool, len(slots))
    pool, area = slots["pool"].to_numpy(), slots["area"].to_numpy()
    size = sizes[pool, pick] * 10000
    rows = pd.DataFrame(
        {
            "model_id": (pool * 1000 + pick).astype(str),
            "weight": area / size,
            AREA: size,
            ELEC: size * use[pool, pick] * pools["mean"].to_numpy()[pool],
            SIZE: pools["size"].to_numpy()[pool],
            FUEL: pools["fuel"].to_numpy()[pool],
            "location_tract": slots["tract"].to_numpy(),
        }
    )
    same = ["model_id", "location_tract"]
    first = {c: "first" for c in rows.columns if c not in [*same, "weight"]}
    return stock(rows.groupby(same, as_index=False).agg(first | {"weight": "sum"}), "comstock")


def test_the_range_of_an_energy_total_holds_the_truth_when_nrel_s_process_is_simulated():
    """Nominal 90%. On simulations built from the real files the whole-stock electricity range held it in 89 to 96%.
    Chance alone moves 150 repeats by about 5 points."""
    rng = np.random.default_rng(3)
    pools = pd.DataFrame(
        [(s, f, 8.0 + 2 * s + 3 * (f == "electricity")) for s in range(6) for f in ("electricity", "natural_gas")]
    )
    pools.columns = ["size", "fuel", "mean"]
    buildings = pd.DataFrame({"pool": rng.integers(0, 12, 400), "area": rng.lognormal(10, 1, 400) / 3})
    slots = buildings.loc[buildings.index.repeat(3)].reset_index(drop=True)
    slots["tract"] = np.repeat([f"24001{i % 40:06d}" for i in range(400)], 3)
    truth = (slots["area"] * pools["mean"].to_numpy()[slots["pool"]]).sum()
    held = 0
    for _ in range(150):
        row = figure(summarize(_nrel(rng, pools, slots), measures=[ELEC], resamples=300), "total", ELEC)
        held += row["low"] <= truth <= row["high"]
    assert 0.82 <= held / 150 <= 0.99


def test_several_buildings_in_one_allocation_do_not_widen_or_narrow_the_range():
    """Most allocations hold several sets of equal areas, because NREL fills each building separately. Only what a model
    stands for in all counts, not how its rows are cut."""
    whole = [model(n, 90, s, i, location_tract="24001000100") for n, s, i in (("a", 10, 1), ("b", 20, 2), ("c", 40, 6))]
    cut = [
        model(n, area, s, i, location_tract=f"24001{k:06d}")
        for n, s, i in (("a", 10, 1), ("b", 20, 2), ("c", 40, 6))
        for k, area in enumerate((10, 80))
    ]
    a, b = figure(run(whole), "total", ELEC), figure(run(cut), "total", ELEC)
    assert (a["low"], a["high"]) == pytest.approx((b["low"], b["high"]))


def test_a_stratum_without_floor_area_but_with_buildings_gives_no_range_rather_than_a_wrong_one():
    lost = {"model_id": "z", "weight": 2.0, AREA: 0.0, ELEC: 5.0, SIZE: 9}
    s = run([*THREE, lost])
    assert figure(s, "total", ELEC)["range"] == "undefined in some resamples"
    assert figure(s, "total", ELEC)["value"] == pytest.approx(910)
    assert figure(s, "total", AREA)["low"] == pytest.approx(300)


def test_strata_of_two_models_are_too_narrow_by_a_known_amount():
    """n models drawn n times spread by sqrt((n - 1) / n) of what they should. Two: 29% too narrow. Not marked today."""
    rng, ratios = np.random.default_rng(8), {2: [], 20: []}
    for n, seen in ratios.items():
        for _ in range(60):
            rows = [model(f"{s}-{i}", 100, 10, 5 + rng.normal(), **{SIZE: s}) for s in range(40 // n) for i in range(n)]
            row = figure(run(rows, resamples=300), "total", ELEC)
            seen.append((row["high"] - row["low"]) ** 2)
    ratio = np.sqrt(np.mean(ratios[2]) / np.mean(ratios[20]))
    assert ratio == pytest.approx(np.sqrt((1 / 2) / (19 / 20)), abs=0.08)


def test_a_single_model_allocation_in_a_larger_stratum_still_varies():
    """What counts is the pool, not how many models an allocation happens to have."""
    rows = [model(str(i), 100, 10, i + 1, location_tract=f"24001{i:06d}") for i in range(10)]
    row = figure(run(rows), "total", ELEC)
    assert row["low"] < row["value"] < row["high"] and row["single_model_share"] == 0
    assert figure(run([alone(100)]), "total", ELEC)["single_model_share"] == 1
