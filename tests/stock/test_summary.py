"""Weighted summaries and their ranges, against figures worked out by hand."""

from __future__ import annotations

import math

import numpy as np
import pandas as pd
import pytest

from microgrid.stock import MISSING, TOTAL, StockError, summarize
from tests.stock.helpers import AREA, ELEC, GAS, figure, stock

HOMES = [
    {"model_id": "1", "weight": 10.0, "building_use": "single_family_detached", AREA: 1000.0, ELEC: 5000.0},
    {"model_id": "2", "weight": 20.0, "building_use": "single_family_detached", AREA: 2000.0, ELEC: 8000.0},
    {"model_id": "3", "weight": 30.0, "building_use": "multifamily_5_plus", AREA: 500.0, ELEC: 3000.0},
    {"model_id": "4", "weight": 40.0, "building_use": None, AREA: 800.0, ELEC: 1000.0},
]
USE = "building_use"


def run(rows=HOMES, by=(USE,), measures=(ELEC,), product="resstock", **options):
    options = {"min_models": 1, "resamples": 200} | options
    table = rows if isinstance(rows, pd.DataFrame) else stock(rows, product)
    return summarize(table, by=list(by), measures=list(measures), **options)


# --- figures ------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "group, count, share, total, mean, per_area",
    [
        # 10 + 20 homes; 10*5000 + 20*8000 kWh; over 30 homes; over 10*1000 + 20*2000 ft2
        ("single_family_detached", 30.0, 0.3, 210_000.0, 7000.0, 4.2),
        ("multifamily_5_plus", 30.0, 0.3, 90_000.0, 3000.0, 6.0),
        (MISSING, 40.0, 0.4, 40_000.0, 1000.0, 1.25),
        (TOTAL, 100.0, 1.0, 340_000.0, 3400.0, 340_000 / 97_000),
    ],
)
def test_figures_by_hand(group, count, share, total, mean, per_area):
    s = run()
    g = {USE: group}
    assert figure(s, "count", **g)["value"] == pytest.approx(count)
    assert figure(s, "share_of_count", **g)["value"] == pytest.approx(share)
    assert figure(s, "total", ELEC, **g)["value"] == pytest.approx(total)
    assert figure(s, "mean", ELEC, **g)["value"] == pytest.approx(mean)
    assert figure(s, "per_floor_area", ELEC, **g)["value"] == pytest.approx(per_area)


def test_units_state_the_basis():
    s = run()
    assert s.basis == "dwelling units"
    assert set(s.table["unit"]) == {
        "dwelling units",
        "share of dwelling units",
        "kWh",
        "kWh per dwelling unit",
        "kWh per ft2",
    }
    shops = [{"model_id": "1", "weight": 2.0, USE: "office", AREA: 10.0, ELEC: 1.0}]
    s = run(shops, product="comstock")
    assert s.basis == "buildings" and "kWh per building" in set(s.table["unit"])


def test_groups_come_in_the_ontology_s_order_with_missing_and_total_last():
    s = run()
    assert list(dict.fromkeys(s.table[USE])) == ["single_family_detached", "multifamily_5_plus", MISSING, TOTAL]


def test_two_groupings_cross():
    rows = [r | {"heating_fuel": f} for r, f in zip(HOMES, ["electricity", "natural_gas", None, None], strict=True)]
    s = run(rows, by=(USE, "heating_fuel"))
    assert figure(s, "count", building_use="single_family_detached", heating_fuel="natural_gas")["value"] == 20
    assert figure(s, "count", building_use=MISSING, heating_fuel=MISSING)["value"] == 40
    assert figure(s, "count", building_use=TOTAL, heating_fuel=TOTAL)["value"] == 100
    assert (s.table["figure"] == "count").sum() == 5


def test_no_grouping_gives_the_total_once():
    s = run(by=())
    assert figure(s, "total", ELEC)["value"] == pytest.approx(340_000)


def test_no_measure_gives_counts_and_shares():
    assert set(run(measures=()).table["figure"]) == {"count", "share_of_count"}


def test_floor_area_is_a_measure_without_a_figure_per_floor_area():
    s = run(measures=(AREA,))
    assert figure(s, "total", AREA, building_use=TOTAL)["value"] == pytest.approx(97_000)
    assert "per_floor_area" not in set(s.table["figure"])
    assert any("representative" in n for n in s.notes)


def test_without_floor_area_there_is_no_figure_per_floor_area():
    s = run([{k: v for k, v in r.items() if k != AREA} for r in HOMES])
    assert "per_floor_area" not in set(s.table["figure"])
    gap = [HOMES[0], HOMES[1] | {AREA: None}]
    s = run(gap)
    assert "per_floor_area" not in set(s.table["figure"])
    assert any("1 row" in n and "floor_area" in n for n in s.notes)


def test_a_figure_that_divides_by_zero_is_left_empty():
    rows = [HOMES[0] | {AREA: 0.0}, HOMES[2]]
    row = figure(run(rows), "per_floor_area", ELEC, building_use="single_family_detached")
    assert pd.isna(row["value"]) and pd.isna(row["low"]) and "undefined" in row["range"]


def test_rows_models_and_estimates_are_counted():
    rows = [
        {"model_id": m, "weight": 1.0, USE: u, AREA: 1.0, ELEC: 1.0}
        for m, u in [("1", "office"), ("1", "office"), ("2", "office"), ("3", "retail")]
    ]
    t = stock(rows, "comstock")
    t[f"{ELEC}__estimated"] = [True, False, False, True]
    t[f"{AREA}__estimated"] = [True, True, False, False]
    t["stories__estimated"] = True  # not used here, so it does not count
    s = run(t)
    office, total = figure(s, "count", building_use="office"), figure(s, "count", building_use=TOTAL)
    assert (office["rows"], office["models"], office["estimated_rows"]) == (3, 2, 2)
    assert (total["rows"], total["models"], total["estimated_rows"]) == (4, 3, 3)


def test_a_model_in_two_groups_is_one_model_in_the_total():
    rows = [{"model_id": "1", "weight": 1.0, USE: use} for use in ("office", "retail")]
    s = run(rows, measures=(), product="comstock")
    assert [figure(s, "count", building_use=u)["models"] for u in ("office", "retail", TOTAL)] == [1, 1, 1]


def test_absent_flags_count_as_not_estimated():
    assert set(run().table["estimated_rows"]) == {0}


def test_effective_models_shows_when_few_models_carry_a_figure():
    rows = [{"model_id": str(i), "weight": 1.0, USE: "office", ELEC: 0.0} for i in range(10)]
    rows[0] = rows[0] | {ELEC: 5.0}
    s = run(rows, product="comstock")
    assert figure(s, "count", building_use="office")["effective_models"] == pytest.approx(10)
    assert figure(s, "total", ELEC, building_use="office")["effective_models"] == pytest.approx(1)


# --- ranges -------------------------------------------------------------------------------------------------------------


def test_two_models_have_a_known_range():
    """Each resample holds model b 0, 1 or 2 times, with chances 1/4, 1/2 and 1/4: the ends are 0 and 2 times."""
    rows = [{"model_id": m, "weight": 1.0, USE: "office", ELEC: v} for m, v in (("a", 0.0), ("b", 10.0))]
    row = figure(run(rows, by=(), product="comstock"), "total", ELEC)
    assert (row["value"], row["low"], row["high"]) == (10.0, 0.0, 20.0)


def test_ranges_resample_models_not_rows():
    """100 models of 25 rows each, half of them using 1 kWh. The total is 25 times a count of 100 fair draws, whose 5th
    and 95th percentiles are 42 and 58. Resampling the 2,500 rows would give 1,209 to 1,291 instead."""
    rows = [
        {"model_id": str(m), "weight": 1.0, USE: "office", ELEC: float(m % 2)} for m in range(100) for _ in range(25)
    ]
    row = figure(run(rows, by=(), product="comstock", resamples=2000), "total", ELEC)
    assert row["value"] == 1250
    assert row["low"] == pytest.approx(42 * 25, abs=25) and row["high"] == pytest.approx(58 * 25, abs=25)


def test_repeating_every_row_changes_no_relative_range():
    rng = np.random.default_rng(3)
    rows = [{"model_id": str(i), "weight": 1.0, USE: "office", ELEC: float(rng.lognormal())} for i in range(50)]
    once, often = (figure(run(r, by=(), product="comstock"), "mean", ELEC) for r in (rows, rows * 12))
    assert (once["low"], once["high"]) == pytest.approx((often["low"], often["high"]))


def test_one_model_has_a_range_of_no_width_which_the_default_withholds():
    rows = [{"model_id": "1", "weight": w, USE: "office", ELEC: 7.0} for w in (1.0, 2.0)]
    row = figure(run(rows, by=(), product="comstock"), "total", ELEC)
    assert row["low"] == row["value"] == row["high"] == 21
    row = figure(summarize(stock(rows, "comstock"), measures=[ELEC]), "total", ELEC)
    assert row["value"] == 21 and pd.isna(row["low"]) and pd.isna(row["high"])
    assert row["range"] == "too few models"


def test_too_few_models_marks_the_group_and_only_that():
    rows = [{"model_id": str(i), "weight": 1.0, USE: "office" if i < 5 else "retail", ELEC: 1.0} for i in range(11)]
    t = run(rows, product="comstock", min_models=6).table
    marked = t["range"] == "too few models"
    assert set(t.loc[marked, USE]) == {"office"} and set(t.loc[~marked, USE]) == {"retail", TOTAL}
    assert t.loc[marked, "low"].isna().all() and t.loc[~marked, "low"].notna().all()
    assert t["value"].notna().all()


def test_every_range_says_what_it_covers():
    s = run()
    assert set(s.table["range"]) <= {"sampling only", "too few models", "undefined in some resamples"}
    assert any("sampling only" in n for n in s.notes)


def test_a_range_of_no_width_from_equal_weights_is_explained():
    rows = [r | {"weight": 253.9} for r in HOMES]
    s = run(rows)
    row = figure(s, "count", building_use=TOTAL)
    assert row["low"] == pytest.approx(row["high"])
    assert any("same weight" in n for n in s.notes)
    assert not any("same weight" in n for n in run().notes)


def test_rounding_never_puts_a_fixed_count_outside_its_own_range():
    uses = ("office", "retail", "school")
    rows = [{"model_id": str(i), "weight": 253.90367272727272, USE: uses[i % 3]} for i in range(9940)]
    row = figure(run(rows, measures=(), product="comstock", resamples=20), "count", building_use=TOTAL)
    assert row["low"] == row["value"] == row["high"]


def test_the_order_of_the_rows_does_not_matter():
    t = random_stock(2)
    a, b = run(t).table, run(t.sample(frac=1, random_state=0)).table
    pd.testing.assert_frame_equal(a, b, rtol=1e-9)


def random_stock(seed, models=40, rows=160):
    rng = np.random.default_rng(seed)
    uses = np.array(["office", "retail", "school", None], dtype=object)
    return stock(
        {
            "model_id": [str(m) for m in rng.integers(0, models, rows)],
            "weight": rng.lognormal(0, 1, rows),
            USE: uses[rng.integers(0, 4, rows)],
            "vintage": np.array(["1970s", "1980s", None], dtype=object)[rng.integers(0, 3, rows)],
            AREA: rng.lognormal(5, 1, rows),
            ELEC: rng.lognormal(3, 1, rows),
            GAS: rng.lognormal(3, 2, rows) * (rng.random(rows) < 0.3),
        },
        "comstock",
    )


@pytest.mark.parametrize("seed", range(3))
def test_ranges_equal_a_plain_resampling_of_the_rows_of_drawn_models(seed):
    """The slow, obvious way: draw model names, put all their rows together, and recompute every figure."""
    t, resamples = random_stock(seed), 60
    s = run(t, resamples=resamples, seed=seed)
    names = sorted(t["model_id"].unique())
    rows_of = {m: t[t["model_id"] == m] for m in names}
    rng = np.random.default_rng(seed)
    seen: dict[str, list[float]] = {k: [] for k in ("count", "share", "total", "mean", "per_area")}
    for _ in range(resamples):
        drawn = pd.concat([rows_of[names[i]] for i in rng.integers(0, len(names), len(names))])
        office = drawn[drawn[USE] == "office"]
        count, energy = office["weight"].sum(), (office["weight"] * office[ELEC]).sum()
        seen["count"].append(count)
        seen["share"].append(count / drawn["weight"].sum())
        seen["total"].append(energy)
        seen["mean"].append(energy / count)
        seen["per_area"].append(energy / (office["weight"] * office[AREA]).sum())
    g = {USE: "office"}
    for key, row in {
        "count": figure(s, "count", **g),
        "share": figure(s, "share_of_count", **g),
        "total": figure(s, "total", ELEC, **g),
        "mean": figure(s, "mean", ELEC, **g),
        "per_area": figure(s, "per_floor_area", ELEC, **g),
    }.items():
        assert (row["low"], row["high"]) == pytest.approx(tuple(np.percentile(seen[key], [5, 95]))), key


@pytest.mark.parametrize("seed", range(5))
def test_groups_add_up_to_the_ungrouped_total(seed):
    t = random_stock(seed)
    plain = run(t, by=(), measures=(ELEC, GAS))
    for by in ((USE,), ("vintage",), (USE, "vintage")):
        s = run(t, by=by, measures=(ELEC, GAS))
        groups = s.table[s.table[by[0]] != TOTAL]
        whole = {b: TOTAL for b in by}
        for name, measure in (("count", None), ("total", ELEC), ("total", GAS)):
            same = groups["measure"].isna() if measure is None else groups["measure"] == measure
            added = groups.loc[(groups["figure"] == name) & same, "value"].sum()
            total, ungrouped = figure(s, name, measure, **whole), figure(plain, name, measure)
            assert added == pytest.approx(total["value"]) == pytest.approx(ungrouped["value"])
            # The same seed draws the same models, whatever the grouping.
            assert (total["low"], total["high"]) == pytest.approx((ungrouped["low"], ungrouped["high"]))
        assert groups.loc[groups["figure"] == "count", "rows"].sum() == len(t)
        assert groups.loc[groups["figure"] == "share_of_count", "value"].sum() == pytest.approx(1)


def test_shares_in_every_resample_add_up_to_one():
    """With two groups, one share's low end is one minus the other's high end only if both come from one resample."""
    rng = np.random.default_rng(0)
    rows = [
        {"model_id": str(i), "weight": float(rng.lognormal()), USE: ("office", "retail")[i % 3 == 0]} for i in range(60)
    ]
    s = run(rows, measures=(), product="comstock", resamples=501)
    office, retail = (figure(s, "share_of_count", building_use=u) for u in ("office", "retail"))
    assert office["low"] + retail["high"] == pytest.approx(1) == pytest.approx(office["high"] + retail["low"])
    total = figure(s, "share_of_count", building_use=TOTAL)
    assert (total["low"], total["value"], total["high"]) == pytest.approx((1, 1, 1))


# --- reproducibility ----------------------------------------------------------------------------------------------------


def test_the_same_seed_gives_identical_numbers_and_another_does_not():
    t = random_stock(1)
    pd.testing.assert_frame_equal(run(t, seed=5).table, run(t, seed=5).table, check_exact=True)
    assert not run(t, seed=5).table["low"].equals(run(t, seed=6).table["low"])


def test_the_default_seed_is_documented_and_reported():
    from microgrid.stock import DEFAULT_MIN_MODELS, DEFAULT_RESAMPLES, DEFAULT_SEED

    s = summarize(random_stock(1), by=[USE])
    assert (s.method["seed"], s.method["resamples"], s.method["min_models"]) == (
        DEFAULT_SEED,
        DEFAULT_RESAMPLES,
        DEFAULT_MIN_MODELS,
    )
    assert DEFAULT_RESAMPLES == 2000
    assert s.method["percentiles"] == [5, 95] and s.method["resampled"] == "model_id"


def test_the_draws_do_not_change_unnoticed():
    """Published ranges rest on numpy's random stream, which numpy may change between versions."""
    row = figure(run(random_stock(1), by=(), seed=5, resamples=2000), "total", ELEC)
    assert (row["low"], row["high"]) == pytest.approx(PINNED, rel=1e-9)


PINNED = (5000.82802134246, 12035.895374450238)


# --- refusals -----------------------------------------------------------------------------------------------------------


def refused(match, rows=HOMES, **options):
    with pytest.raises(StockError, match=match):
        run(rows, **options)


def test_products_that_count_different_things_are_never_added():
    mixed = pd.concat([stock(HOMES), stock(HOMES, "comstock")], ignore_index=True)
    refused("dwelling units.*buildings|buildings.*dwelling units", mixed)


def test_two_releases_or_weather_years_are_never_added():
    refused("release", pd.concat([stock(HOMES), stock(HOMES).assign(release="2026_release_1")]))
    refused("weather", pd.concat([stock(HOMES), stock(HOMES).assign(weather="tmy3")]))


def test_a_table_that_does_not_say_where_it_is_from_is_refused():
    refused("product", stock(HOMES).drop(columns="product"))
    refused("product", stock(HOMES).assign(product=[None, *["resstock"] * 3]))
    refused("parcels", stock(HOMES).assign(product="parcels"))


@pytest.mark.parametrize(
    "options, match",
    [
        ({"by": ("floor_area",)}, "floor_area.*category"),
        ({"by": ("location_county",)}, "category"),
        ({"by": ("colour",)}, "colour"),
        ({"by": ("vintage",)}, "vintage.*not in the table"),
        ({"by": (USE, USE)}, "twice"),
        ({"measures": (ELEC, ELEC)}, "twice"),
        ({"measures": (GAS,)}, "natural_gas.*not in the table"),
        ({"measures": ("weight",)}, "weight"),
        ({"measures": ("stories",)}, "stories.*number"),
        ({"measures": (USE,)}, "number"),
        ({"resamples": 0}, "resamples"),
        ({"min_models": 0}, "min_models"),
        ({"seed": -1}, "seed"),
        ({"seed": 1.5}, "seed"),
        ({"seed": True}, "seed"),
    ],
)
def test_a_wrong_request_is_refused(options, match):
    refused(match, [r | {"stories": 2} for r in HOMES], **options)


@pytest.mark.parametrize(
    "change, match",
    [
        ({"weight": None}, "weight.*1 row"),
        ({"weight": -1.0}, "weight"),
        ({"weight": math.inf}, "weight"),
        ({"model_id": None}, "model_id.*1 row"),
        ({ELEC: None}, "electricity.*1 row"),
        ({ELEC: -5.0}, "electricity"),
        ({USE: "Office"}, "Office"),
    ],
)
def test_a_table_that_cannot_be_summed_is_refused(change, match):
    refused(match, [*HOMES[:3], HOMES[3] | change])


def test_an_empty_table_and_weights_of_zero_are_refused():
    refused("no rows", stock(HOMES).iloc[:0])
    refused("weight", [r | {"weight": 0.0} for r in HOMES])


def test_the_table_is_not_changed():
    t = stock(HOMES)
    before = t.copy(deep=True)
    run(t)
    pd.testing.assert_frame_equal(t, before)
