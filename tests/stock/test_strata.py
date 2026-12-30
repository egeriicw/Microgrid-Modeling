"""Ranges where NREL allocated floor area in advance (ComStock), against answers worked out by hand or by listing every
possible draw. Synthetic data only."""

from __future__ import annotations

import itertools
import json
import os
import subprocess
import sys
from collections import Counter

import numpy as np
import pandas as pd
import pytest

from microgrid.stock import MISSING, TOTAL, StockError, StockTable, format_summary, summarize, write_summary
from microgrid.stock.design import SAMPLE_DESIGNS
from tests.stock.helpers import AREA, ELEC, GAS, SAMPLE_FIELDS, figure, stock
from tests.stock.test_output import homes, line, provenance

USE = "building_use"
REGION, SIZE = SAMPLE_FIELDS
TYPE = "in.comstock_building_type"
FIXED = "fixed by NREL's allocation (no sampling range)"
NO_ALLOCATION = "no range: floor area or NREL's sampling fields are missing in some rows"


def model(name, area, size, intensity, **columns):
    """A row that stands for ``area`` ft2 in all, filled with buildings of ``size`` ft2 using ``intensity`` kWh/ft2."""
    return {"model_id": name, "weight": area / size, AREA: float(size), ELEC: float(size * intensity)} | columns


def run(rows, by=(), measures=(ELEC, AREA), **options):
    table = rows if isinstance(rows, pd.DataFrame) else stock(rows, "comstock")
    return summarize(table, list(by), list(measures), **({"min_models": 1, "resamples": 5000} | options))


def every_draw(rows):
    """Count, electricity, both per building and per ft2, for each of the equally likely draws of one allocation."""
    w, a, e = (np.array([r[k] * (1 if k == "weight" else r["weight"]) for r in rows]) for k in ("weight", AREA, ELEC))
    out = []
    for drawn in itertools.product(range(len(rows)), repeat=len(rows)):
        i = list(drawn)
        held = a.sum() / a[i].sum()  # the drawn models share the allocation's floor area
        count, energy = w[i].sum() * held, e[i].sum() * held
        out.append((count, energy, energy / count, energy / a.sum()))
    return np.array(out)


def ends(values):
    """The values at 5% and 95% of the exact distribution."""
    seen = sorted(Counter(np.round(values, 9)).items())
    share = np.cumsum([n for _, n in seen]) / len(values)
    return seen[int(np.searchsorted(share, 0.05))][0], seen[int(np.searchsorted(share, 0.95))][0]


# --- known answers ------------------------------------------------------------------------------------------------------

THREE = [model("a", 100, 10, 1), model("b", 100, 20, 2), model("c", 100, 40, 6)]


def test_one_allocation_of_three_models_by_hand():
    """300 ft2, of which each drawn model fills a third. All three being the first model has chance 1/27 = 3.7%, below
    5%, so the low end is the next value: a, a, b with 100 * (1 + 1 + 2) kWh. The high end is b, c, c."""
    s = run(THREE)
    row = figure(s, "total", ELEC)
    assert (row["value"], row["low"], row["high"]) == pytest.approx((900, 400, 1400))
    # Buildings: a third of the area is 10 of a, 5 of b or 2.5 of c.
    row = figure(s, "count")
    assert (row["value"], row["low"], row["high"]) == pytest.approx((17.5, 10, 25))
    row = figure(s, "total", AREA)
    assert row["low"] == row["value"] == row["high"] == pytest.approx(300)


@pytest.mark.parametrize("areas", [(100, 100, 100), (300, 100, 50), (100, 200, 700)])
def test_one_allocation_against_every_possible_draw(areas):
    """Also where a model holds more of the area than another, as when it was chosen for several tracts."""
    rows = [model(n, a, s, i) for n, a, s, i in zip("abc", areas, (10, 20, 40), (1, 2, 6), strict=True)]
    s, draws = run(rows, resamples=20000), every_draw(rows)
    for name, measure, column in (
        ("count", None, 0),
        ("total", ELEC, 1),
        ("mean", ELEC, 2),
        ("per_floor_area", ELEC, 3),
    ):
        row = figure(s, name, measure)
        assert (row["low"], row["high"]) == pytest.approx(ends(draws[:, column])), name


@pytest.mark.parametrize("field, other", [(REGION, 10), (SIZE, 3), (TYPE, "Warehouse")])
def test_groups_of_nrel_s_allocation_do_not_exchange_models(field, other):
    """Within each group every model uses the same per ft2, so nothing can vary. It would if models crossed over."""
    rows = [model(f"a{i}", 50 + i, 10 + i, 1) for i in range(6)]
    rows += [model(f"b{i}", 500 + i, 90 + i, 10, **{field: other}) for i in range(6)]
    row = figure(run(rows), "total", ELEC)
    assert row["low"] == row["value"] == row["high"]
    mixed = figure(run([r | {field: other} for r in rows]), "total", ELEC)
    assert (mixed["high"] - mixed["low"]) / mixed["value"] > 0.05


def test_the_floor_area_of_every_whole_group_is_fixed_and_a_fuel_s_is_not():
    """Building use follows from NREL's building type. Heating fuel belongs to the model that was drawn."""
    s = run(many(1), by=(USE,))
    area = s.table[(s.table["figure"] == "total") & (s.table["measure"] == AREA)]
    assert len(area) == 3 and (area["low"] == area["value"]).all() and (area["high"] == area["value"]).all()
    s = run(many(1), by=("heating_fuel",))
    fuel = figure(s, "total", AREA, heating_fuel="electricity")
    whole = figure(s, "total", AREA, heating_fuel=TOTAL)
    assert fuel["low"] < fuel["value"] < fuel["high"] and whole["low"] == whole["high"]


def many(seed, models=60, rows=600):
    """Models used in several tracts, in four groups of NREL's allocation; model properties are the same in every row."""
    rng = np.random.default_rng(seed)
    kind = np.arange(models) % 4
    own = pd.DataFrame(
        {
            "model_id": [str(m) for m in range(models)],
            TYPE: np.array(["SmallOffice", "SmallOffice", "Warehouse", "Warehouse"])[kind],
            SIZE: np.array([1, 2, 1, 2])[kind],
            USE: np.array(["office", "office", "warehouse", "warehouse"])[kind],
            "heating_fuel": np.array(["electricity", "natural_gas"])[rng.integers(0, 2, models)],
            AREA: rng.uniform(5, 50, models) * 1000,
            ELEC: 0.0,
        }
    )
    own[ELEC] = own[AREA] * rng.lognormal(2, 0.6, models)
    t = own.iloc[rng.integers(0, models, rows)].assign(
        location_tract=[f"24001{n:06d}" for n in rng.integers(0, 40, rows)]
    )
    t = t.drop_duplicates(["model_id", "location_tract"])
    # The floor area of an allocation is shared equally by its models.
    cell = [t["location_tract"], t[TYPE], t[SIZE]]
    allocated = pd.Series(rng.lognormal(11, 1, len(t)), index=t.index).groupby(cell).transform("first")
    allocated /= t.groupby(cell)["model_id"].transform("size")
    return stock(t.assign(weight=allocated / t[AREA]).reset_index(drop=True), "comstock")


@pytest.mark.parametrize("seed", range(3))
def test_ranges_equal_a_plain_resampling_that_fills_every_allocation(seed):
    """The slow, obvious way. Models are drawn by name within a group. Every single allocation (tract, building type and
    size) keeps its floor area, and uses it at the mean intensity of the drawn models, weighted by their floor area."""
    t, resamples = many(seed), 200
    s = run(t, by=(USE,), resamples=resamples, seed=seed)
    t = t.assign(area=t["weight"] * t[AREA], kwh=t["weight"] * t[ELEC])
    group = [REGION, TYPE, SIZE]
    models = t.groupby([*group, "model_id"])[["weight", "area", "kwh"]].sum()
    pools = [models.loc[key] for key in sorted(models.index.droplevel(-1).unique(), key=lambda k: tuple(map(str, k)))]
    cells = t.groupby([*group, "location_tract"])["area"].sum()
    keys = sorted(models.index.droplevel(-1).unique(), key=lambda k: tuple(map(str, k)))
    rng, seen = np.random.default_rng(seed), {"office": [], "warehouse": []}
    for _ in range(resamples):
        drawn = rng.integers(0, np.repeat([len(p) for p in pools], [len(p) for p in pools]))
        energy = {"office": 0.0, "warehouse": 0.0}
        start = 0
        for key, pool in zip(keys, pools, strict=True):
            chosen = pool.sort_index().iloc[drawn[start : start + len(pool)]]
            start += len(pool)
            intensity = chosen["kwh"].sum() / chosen["area"].sum()
            for area in cells.loc[key]:
                energy["office" if key[1] == "SmallOffice" else "warehouse"] += area * intensity
        for use, kwh in energy.items():
            seen[use].append(kwh)
    for use, values in seen.items():
        row = figure(s, "total", ELEC, building_use=use)
        assert (row["low"], row["high"]) == pytest.approx(tuple(np.percentile(values, [5, 95])))


def test_ranges_of_totals_are_narrower_and_per_floor_area_about_as_wide_as_with_whole_models():
    com, res = (run(many(5).assign(product=p), by=(USE,), measures=[ELEC]) for p in ("comstock", "resstock"))

    def width(s, name):
        row = figure(s, name, ELEC, building_use="office")
        return (row["high"] - row["low"]) / row["value"]

    assert width(com, "total") < 0.8 * width(res, "total")
    assert width(com, "per_floor_area") == pytest.approx(width(res, "per_floor_area"), rel=0.25)
    assert width(com, "per_floor_area") == pytest.approx(width(com, "total"))


# --- single models ------------------------------------------------------------------------------------------------------


def alone(area, name="z"):
    """The only model of its group."""
    return model(name, area, 25, 3, **{SIZE: 9})


def test_a_group_of_one_model_adds_no_variation():
    with_it, without = run([*THREE, alone(1000)]), run(THREE)
    a, b = figure(with_it, "total", ELEC), figure(without, "total", ELEC)
    assert (a["low"], a["high"]) == pytest.approx((400 + 3000, 1400 + 3000))
    assert a["high"] - a["low"] == pytest.approx(b["high"] - b["low"])


def test_the_share_that_rests_on_single_models_is_reported_per_figure_and_in_a_note():
    """The single model counts whole and the group of three by a third: (100 + 300 / 3) of 400 ft2, and so on."""
    s = run([*THREE, alone(100)])  # 100 of 400 ft2; 300 of 1200 kWh; 4 of 21.5 buildings
    for name, measure, share in (
        ("total", AREA, 0.5),
        ("total", ELEC, 0.5),
        ("count", None, (4 + 17.5 / 3) / 21.5),
        ("mean", ELEC, 0.5),  # the larger of the two parts of a division
        ("share_of_count", None, (4 + 17.5 / 3) / 21.5),
    ):
        assert figure(s, name, measure)["single_model_share"] == pytest.approx(share), name
    (note,) = [n for n in s.notes if "single model" in n]
    assert note == (
        "25% of floor area and 25% of electricity comes from groups with a single model. The ranges leave out its "
        "variation, so they are somewhat too narrow."
    )
    assert not [n for n in run(THREE).notes if "single model" in n]


FOUR = [*THREE, model("d", 100, 20, 3)]  # a group too large to count as small


@pytest.mark.parametrize("area, limit, marked", [(40, 0.1, False), (50, 0.1, True), (50, 0.2, False), (150, 0.2, True)])
def test_a_figure_above_the_limit_is_marked_and_keeps_its_range(area, limit, marked):
    s = run([*FOUR, alone(area)], max_single_model_share=limit)
    row = figure(s, "total", ELEC)
    assert bool(row["range_too_narrow"]) is marked and row["low"] < row["high"]
    assert not figure(s, "total", AREA)["range_too_narrow"]  # fixed by the allocation, so nothing is missing
    withheld = run([*FOUR, alone(area)], max_single_model_share=limit, min_models=30)
    assert not withheld.table["range_too_narrow"].any()
    text = format_summary(s, provenance("comstock", 5))
    assert ("too narrow: about" in line(text, f"{ELEC}: total", "(all)")) is marked


def test_the_mark_is_per_group():
    rows = [r | {USE: "office"} for r in FOUR] + [alone(50) | {USE: "retail"}]
    s = run(rows, by=(USE,), max_single_model_share=0.2)
    marks = [figure(s, "total", ELEC, building_use=u)["range_too_narrow"] for u in ("office", "retail", TOTAL)]
    assert marks == [False, True, False]


@pytest.mark.parametrize("wrong", [-0.1, 1.1, float("nan"), "0.1", True, None])
def test_a_limit_that_is_no_share_is_refused(wrong):
    with pytest.raises(StockError, match="max_single_model_share"):
        run(THREE, max_single_model_share=wrong)


# --- reproducibility ----------------------------------------------------------------------------------------------------


def test_seed_and_order_of_rows():
    t = many(2)
    a, b, c = run(t, by=(USE,), resamples=300), run(t, by=(USE,), resamples=300), run(t, resamples=300, seed=1)
    pd.testing.assert_frame_equal(a.table, b.table, check_exact=True)
    assert figure(a, "total", ELEC, building_use=TOTAL)["low"] != figure(c, "total", ELEC)["low"]
    d = run(t.sample(frac=1, random_state=0), by=(USE,), resamples=300)
    pd.testing.assert_frame_equal(a.table, d.table, rtol=1e-12)


def test_the_grouping_does_not_change_the_range_of_the_whole():
    t = many(3)
    plain = figure(run(t, resamples=300), "total", ELEC)
    for by in ((USE,), ("heating_fuel",), (USE, "heating_fuel")):
        row = figure(run(t, by=by, resamples=300), "total", ELEC, **dict.fromkeys(by, TOTAL))
        assert (row["low"], row["high"]) == pytest.approx((plain["low"], plain["high"]))


def test_the_number_of_threads_changes_nothing():
    code = (
        "from tests.stock.test_strata import USE, many, run\n"
        "print(run(many(4), by=(USE,), resamples=300).table.to_csv(index=False))"
    )
    out = []
    for threads in ("1", "4"):
        env = os.environ | dict.fromkeys(
            ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS", "VECLIB_MAXIMUM_THREADS"), threads
        )
        out.append(subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True, env=env))
    assert out[0].stdout == out[1].stdout and "office" in out[0].stdout


def test_the_draws_do_not_change_unnoticed():
    row = figure(run(THREE, resamples=2000, seed=5), "mean", ELEC)
    assert (row["low"], row["high"]) == pytest.approx((400 / 25, 1400 / 10))
    row = figure(run(evenly("comstock"), measures=[ELEC], resamples=500, seed=3), "total", ELEC)
    assert (row["low"], row["high"]) == pytest.approx(PINNED_COMSTOCK, rel=1e-12)


PINNED_COMSTOCK = (7144.012641271591, 9578.32873444249)


def evenly(product):
    """Numbers that a computer holds exactly, so that nothing but the method can change a sum."""
    uses = ("single_family_detached", "multifamily_5_plus", "mobile_home")
    rows = [
        {"model_id": str(i * 37 % 101), "weight": (i * 7 % 11 + 1) / 4, USE: uses[i % 3]}
        | {AREA: float(i * 13 % 29 + 1) * 8, ELEC: float(i * i % 97)}
        for i in range(120)
    ]
    return stock(rows, product)


# Printed by the code before this method was added (commit 782f53e).
RESSTOCK_BEFORE = {
    ("single_family_detached", "count"): (48.0, 77.75),
    ("single_family_detached", "share_of_count"): (0.27080598071308504, 0.4199580715938804),
    ("single_family_detached", "total"): (2052.35, 3666.1499999999996),
    ("single_family_detached", "mean"): (36.46846153846154, 53.23094800420168),
    ("single_family_detached", "per_floor_area"): (0.29700042800648324, 0.5068334740458862),
    (TOTAL, "count"): (162.0, 197.7625),
    (TOTAL, "total"): (7125.4625, 9437.025),
    (TOTAL, "mean"): (40.42770394968849, 51.06565050158531),
    (TOTAL, "per_floor_area"): (0.3392863146500566, 0.4548978312330208),
}


def test_resstock_ranges_are_what_they_were():
    s = summarize(evenly("resstock"), [USE], [ELEC], resamples=500, seed=3, min_models=1)
    for (use, name), expected in RESSTOCK_BEFORE.items():
        row = figure(s, name, None if "count" in name else ELEC, building_use=use)
        assert (row["low"], row["high"]) == pytest.approx(expected, rel=1e-14), (use, name)
    assert s.table["single_model_share"].isna().all() and not s.table["range_too_narrow"].any()
    assert s.method["name"] == "whole models" and "strata" not in s.method
    assert not any("single model" in n for n in s.notes)


# --- subsets ------------------------------------------------------------------------------------------------------------


def test_a_subset_forms_its_own_groups_and_says_that_models_are_regional():
    t = stock(
        [*(r | {"location_county": "24001"} for r in THREE), alone(100) | {"location_county": "24003"}], "comstock"
    )
    t = pd.concat([t, t.assign(location_county="24005")], ignore_index=True)
    whole = StockTable(t, provenance("comstock", len(t)), ())
    regional = SAMPLE_DESIGNS["comstock"].regional_note
    assert "not simulated for local weather or construction" in regional
    part = summarize(whole.in_counties(["24001"]), measures=[ELEC], min_models=1, resamples=5000)
    assert regional in part.notes and regional in summarize(whole).notes
    row = figure(part, "total", ELEC)
    assert (row["value"], row["low"], row["high"]) == pytest.approx((900, 400, 1400))
    assert (part.method["strata"], part.method["single_model_strata"]) == (1, 0)
    lonely = summarize(whole.in_counties(["24003"]), measures=[ELEC], min_models=1)
    assert figure(lonely, "total", ELEC)["single_model_share"] == 1
    homes_table = StockTable(stock(homes()), provenance(), ())
    assert regional not in summarize(homes_table.subset(homes_table.table[USE] == "office", "only offices")).notes


# --- what is shown and recorded -----------------------------------------------------------------------------------------


def test_few_models_still_get_no_range_and_the_old_wording_is_gone():
    s = run(many(1), by=(USE,), min_models=30)
    assert set(s.table["range"]) == {"sampling only"}
    s = run(many(1), by=(USE,), min_models=31)
    assert set(s.table.loc[s.table[USE] != TOTAL, "range"]) == {"too few models"}
    assert not any("under review" in n for n in s.notes)


def test_a_heavy_model_still_marks_the_figure():
    s = run([model(str(i), 1e6 if i == 0 else 1, 10, 1 + i) for i in range(40)])
    assert figure(s, "total", ELEC)["carried_by_few_models"]


def test_fixed_floor_area_is_printed_as_such():
    text = format_summary(run(many(1), by=(USE,)), provenance("comstock", len(many(1))))
    for group in ("office", "warehouse", "(all)"):
        assert FIXED in line(text, f"{AREA}: total", group)
        assert " to " in line(text, "count", group) and " to " in line(text, f"{ELEC}: total", group)
    assert "fills it with models of the same region, building type and size" in text


def test_a_count_of_buildings_of_one_size_is_fixed_too():
    text = format_summary(run([model(str(i), 5 + i, 10, i) for i in range(20)]), provenance("comstock", 20))
    assert FIXED in line(text, "count", "(all)")


def test_the_method_and_its_parameters_are_recorded(tmp_path):
    s = run([*THREE, alone(100)], resamples=400, max_single_model_share=0.3)
    method = s.method
    assert method["name"] == "models within strata, floor area held fixed"
    assert method["strata_fields"] == [REGION, TYPE, SIZE]
    assert method["allocation_fields"] == ["location_tract", TYPE, SIZE]
    assert (method["resampled"], method["held_fixed"]) == ("model_id", "floor_area")
    assert (method["strata"], method["single_model_strata"], method["max_single_model_share"]) == (2, 1, 0.3)
    assert method["single_model_share"][AREA] == pytest.approx(0.5)
    assert method["one_model_strata_share"][AREA] == pytest.approx(0.25)
    write_summary(s, provenance("comstock", 4), tmp_path / "o.json")
    assert json.loads((tmp_path / "o.json").read_text())["method"] == method


# --- tables that do not fit the method ----------------------------------------------------------------------------------


@pytest.mark.parametrize("without", [AREA, REGION, TYPE, SIZE])
def test_without_floor_area_or_the_allocation_there_are_figures_but_no_ranges(without):
    s = run(stock(THREE, "comstock").drop(columns=without), measures=[ELEC])
    assert set(s.table["range"]) == {NO_ALLOCATION} and s.table["low"].isna().all()
    assert figure(s, "total", ELEC)["value"] == pytest.approx(900)
    assert any(without in n and "no ranges" in n for n in s.notes)


def test_a_gap_in_floor_area_gives_no_ranges_and_a_gap_in_the_allocation_is_refused():
    s = run([THREE[0], THREE[1] | {AREA: None}], measures=[ELEC])
    assert set(s.table["range"]) == {NO_ALLOCATION}
    with pytest.raises(StockError, match="in.size_bin_id: 1 row"):
        run([THREE[0] | {SIZE: 1}, THREE[1] | {SIZE: None}])


def test_a_model_in_two_groups_of_the_allocation_is_refused():
    with pytest.raises(StockError, match="1 model.*more than one"):
        run([THREE[0], THREE[1], THREE[0] | {SIZE: 3}])


def test_a_group_whose_drawn_models_have_no_floor_area_has_no_range():
    rows = [model("a", 100, 10, 1), {"model_id": "b", "weight": 1.0, AREA: 0.0, ELEC: 5.0}]
    assert figure(run(rows), "total", ELEC)["range"] == "undefined in some resamples"


def test_rows_of_no_weight_do_not_spoil_the_others():
    row = figure(run([*THREE, alone(0)]), "total", ELEC)
    assert (row["low"], row["high"]) == pytest.approx((400, 1400))


def test_missing_groups_and_a_second_fuel_are_held_too():
    t = many(6)
    t[GAS] = t[ELEC] * 0.5
    t.loc[t[USE] == "office", USE] = None
    s = run(t, by=(USE,), measures=(ELEC, GAS), resamples=300)
    e, g = (figure(s, "total", m, building_use=MISSING) for m in (ELEC, GAS))
    assert (g["low"], g["high"]) == pytest.approx((e["low"] / 2, e["high"] / 2))
