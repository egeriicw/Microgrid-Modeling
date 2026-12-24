"""Ranges of part of a ComStock table, and what the reader is told about ranges that are too wide or too narrow (review
of S1-5b). Synthetic data only."""

from __future__ import annotations

import json
from dataclasses import replace

import numpy as np
import pandas as pd
import pytest

from microgrid.stock import MISSING, TOTAL, StockError, StockTable, format_summary, summarize, write_summary
from microgrid.stock.design import SAMPLE_DESIGNS
from tests.stock.helpers import AREA, ELEC, GAS, figure, stock
from tests.stock.test_output import homes, line, provenance
from tests.stock.test_strata import FIXED, SIZE, THREE, TYPE, USE, alone, many, model, run

FUEL, SYSTEM = "heating_fuel", "heating_system"
OPTIONS = {"measures": [ELEC, AREA], "min_models": 1, "resamples": 300}
UNKNOWN = "no range: it is not known whether rows were left out by place or by a property of the models"
TOO_WIDE = (
    "Ranges by heating fuel or heating system are too wide, often by 1.5 to 3 times: NREL set the chance of each fuel by "
    "county, and this method does not know that."
)
REGIONAL = (
    "Models come from a region that can be larger than this place, and many were simulated elsewhere. They are weighted "
    "to this place's floor area, not simulated for local weather or construction."
)


def whole(seed=1):
    """Tracts in two counties. A model's vintage is the same in all its rows."""
    t = many(seed)
    code = t["location_tract"].astype(int) % 2
    vintage = np.where(t["model_id"].astype(int) % 3 == 0, "1970s", "1990s")
    county = np.where(code == 0, "24001", "24003")
    return StockTable(t.assign(vintage=vintage, location_county=county), provenance("comstock", len(t)), ())


def of(stock_table, column, value, **options):
    return stock_table.subset(stock_table.table[column] == value, f"only {column} {value}", **options)


def same_figures(alone_table, group_table, name="total", measures=(ELEC, AREA)):
    for measure in measures:
        a, b = figure(alone_table, name, measure), group_table(name, measure)
        assert (a["value"], a["low"], a["high"]) == pytest.approx((b["value"], b["low"], b["high"])), (name, measure)


# --- by a property of the model -----------------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", [None, "model"])
@pytest.mark.parametrize("column, value", [("vintage", "1970s"), (FUEL, "electricity"), (USE, "office")])
def test_a_subset_by_a_property_of_the_model_is_the_group_of_a_breakdown(column, value, kind):
    stock_table = whole()
    part = summarize(of(stock_table, column, value, kind=kind), **OPTIONS)
    broken_down = summarize(stock_table, [column], **OPTIONS)

    def group(name, measure):
        return figure(broken_down, name, measure, **{column: value})

    same_figures(part, group)
    same_figures(part, group, "mean")
    same_figures(part, group, "per_floor_area", (ELEC,))
    row, count = figure(part, "count"), group("count", None)
    for key in ("value", "low", "high", "rows", "models", "effective_models", "single_model_share"):
        assert row[key] == pytest.approx(count[key]), key
    assert part.method["rows"] == count["rows"] and part.method["models"] == count["models"]
    fixed = FIXED in line(format_summary(part, provenance("comstock")), f"{AREA}: total", "(all)")
    assert fixed is (column == USE)  # NREL set the floor area by building type, not by vintage or fuel


def test_places_and_models_can_be_chosen_in_either_order_and_in_steps():
    stock_table = whole()
    county = stock_table.in_counties(["24001"])
    broken_down = summarize(county, ["vintage", FUEL], **OPTIONS)
    a = of(of(county, "vintage", "1970s"), FUEL, "electricity")
    b = of(of(stock_table, "vintage", "1970s"), FUEL, "electricity").in_counties(["24001"])
    for part in (a, b):
        same_figures(
            summarize(part, **OPTIONS),
            lambda name, measure: figure(broken_down, name, measure, vintage="1970s", heating_fuel="electricity"),
        )
    assert len(b.provenance.filters) == 3


def test_a_breakdown_of_a_subset_has_the_ranges_of_a_crossed_breakdown():
    stock_table = whole()
    part = summarize(of(stock_table, "vintage", "1970s"), [USE], **OPTIONS)
    crossed = summarize(stock_table, [USE, "vintage"], **OPTIONS)
    for use in ("office", "warehouse"):
        a = figure(part, "total", ELEC, building_use=use)
        b = figure(crossed, "total", ELEC, building_use=use, vintage="1970s")
        assert (a["low"], a["high"]) == pytest.approx((b["low"], b["high"]))


# --- by place -----------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", [None, "place"])
def test_a_subset_by_place_forms_its_groups_within_the_place(kind):
    stock_table = whole()
    by_method = summarize(stock_table.in_counties(["24001"]), **OPTIONS)
    by_mask = summarize(of(stock_table, "location_county", "24001", kind=kind), **OPTIONS)
    rows = stock_table.table[stock_table.table["location_county"] == "24001"]
    plain = summarize(rows, **OPTIONS)
    for other in (by_mask, plain):
        pd.testing.assert_frame_equal(by_method.table, other.table)
    tracts = sorted(set(stock_table.table["location_tract"]))[:9]
    part = stock_table.subset(stock_table.table["location_tract"].isin(tracts), "nine tracts", kind=kind)
    assert figure(summarize(part, **OPTIONS), "total", AREA)["range"] == "sampling only"
    assert FIXED in format_summary(summarize(part, **OPTIONS), part.provenance)


# --- neither, or not known ----------------------------------------------------------------------------------------------


def withheld(part):
    s = summarize(part, **OPTIONS)
    assert set(s.table["range"]) == {UNKNOWN} and s.table["low"].isna().all() and s.table["value"].notna().all()
    text = format_summary(s, part.provenance)
    assert UNKNOWN in text and FIXED not in text
    (note,) = [n for n in s.notes if "one step for the place" in n]
    return note


def test_a_mask_that_follows_neither_places_nor_models_gets_no_range():
    t = whole()
    both = (t.table["vintage"] == "1970s") & (t.table["location_county"] == "24001")
    withheld(t.subset(both, "1970s in one county"))
    first = np.arange(len(t.table)) < 100
    withheld(t.subset(first, "the first hundred rows"))


def test_a_mask_that_could_be_either_gets_no_range_unless_the_caller_says():
    """Every model is in one tract only, and every tract has one model."""
    rows = [model(str(i), 100, 10, i + 1, location_tract=f"24001{i:06d}", vintage="1970s") for i in range(40)]
    t = StockTable(stock(rows, "comstock"), provenance("comstock", 40), ())
    mask = np.arange(40) < 20
    withheld(t.subset(mask, "half"))
    assert FIXED in format_summary(summarize(t.subset(mask, "half", kind="place"), **OPTIONS), t.provenance)
    assert FIXED not in format_summary(summarize(t.subset(mask, "half", kind="model"), **OPTIONS), t.provenance)


def test_once_unknown_always_unknown():
    t = whole()
    part = t.subset(np.arange(len(t.table)) < 300, "the first rows")
    withheld(part.in_counties(["24001"]))
    withheld(of(part, "vintage", "1970s", kind="model"))


def test_a_place_by_mask_after_models_were_left_out_gets_no_range():
    """Which tracts of the place had other models only can no longer be told from the mask."""
    part = of(whole(), "vintage", "1970s")
    withheld(of(part, "location_county", "24001", kind="place"))


def test_a_mask_that_leaves_out_nothing_changes_no_range():
    t = whole()
    part = t.subset([True] * len(t.table), "everything")
    assert part.provenance.filters == ("everything",)
    pd.testing.assert_frame_equal(summarize(part, **OPTIONS).table, summarize(t, **OPTIONS).table)


@pytest.mark.parametrize(
    "column, value, kind, match",
    [
        ("vintage", "1970s", "place", "not by place"),
        ("location_county", "24001", "model", "not by a property of the models"),
        ("vintage", "1970s", "vintage", "kind"),
    ],
)
def test_a_kind_that_does_not_fit_the_mask_is_refused(column, value, kind, match):
    with pytest.raises(StockError, match=match):
        of(whole(), column, value, kind=kind)


def test_a_subset_whose_rows_were_changed_afterwards_is_refused():
    part = of(whole(), "vintage", "1970s")
    with pytest.raises(StockError, match="StockTable.subset"):
        summarize(replace(part, table=part.table.iloc[:50]), **OPTIONS)


def test_homes_are_resampled_as_before_whatever_the_kind():
    t = StockTable(stock(homes()), provenance(), ())
    keep = t.table[USE] == "office"
    a = summarize(t.subset(keep, "only offices"), measures=[ELEC])
    b = summarize(t.table[keep], measures=[ELEC])
    pd.testing.assert_frame_equal(a.table, b.table)


def test_a_plain_table_with_rows_left_out_warns_about_its_ranges():
    t = whole()
    s = summarize(t.table[t.table["vintage"] == "1970s"], **OPTIONS)
    assert "ranges may be too narrow" in format_summary(s, t.provenance)


# --- notes --------------------------------------------------------------------------------------------------------------


def test_the_notes_of_every_comstock_summary_use_the_words_of_the_review():
    t = whole()
    for part in (t, t.in_counties(["24001"])):
        notes = summarize(part, **OPTIONS).notes
        assert REGIONAL in notes
        assert (
            "ComStock: NREL starts from the floor area of the buildings in each census tract and fills it with models of "
            "the same region, building type and size. So floor area does not depend on which models were drawn and has "
            "no sampling range; it can still be wrong. The number of buildings does depend on it: the same floor area is "
            "many small buildings or a few large ones."
        ) in notes
        (counts,) = [n for n in notes if "too narrow for some building types" in n]
        assert "number of buildings" in counts and "per building" in counts and "66%" in counts
        assert "stratum" not in " ".join(notes) and "strata" not in " ".join(notes)
    assert not {REGIONAL} & set(summarize(stock(homes())).notes)


@pytest.mark.parametrize("by", [[FUEL], [SYSTEM], [USE, FUEL]])
def test_a_breakdown_by_fuel_or_system_is_marked_too_wide_in_print_and_files(tmp_path, by):
    t = whole()
    table = t.table.assign(heating_system=np.where(t.table[FUEL] == "electricity", "heat_pump", "boiler"))
    s = summarize(replace(t, table=table), by, **OPTIONS)
    assert TOO_WIDE in s.notes and TOO_WIDE in format_summary(s, t.provenance)
    marked = s.table["range_too_wide"]
    assert not marked[s.table[by[0]] == TOTAL].any()
    varies = s.table["low"] < s.table["high"]
    assert (marked == (varies & (s.table[by[0]] != TOTAL))).all() and marked.any()
    write_summary(s, t.provenance, tmp_path / "o.csv")
    write_summary(s, t.provenance, tmp_path / "o.json")
    assert list(pd.read_csv(tmp_path / "o.csv", comment="#")["range_too_wide"]) == list(marked)
    doc = json.loads((tmp_path / "o.json").read_text())
    assert TOO_WIDE in doc["notes"] and doc["figures"][0]["range_too_wide"] is True


def test_only_the_concepts_the_design_names_are_marked_too_wide(monkeypatch):
    t = whole()
    for by in ([], [USE], ["vintage"]):
        s = summarize(t, by, **OPTIONS)
        assert TOO_WIDE not in s.notes and not s.table["range_too_wide"].any()
    design = replace(SAMPLE_DESIGNS["comstock"], too_wide_by=("vintage",))
    monkeypatch.setitem(SAMPLE_DESIGNS, "comstock", design)
    assert summarize(t, ["vintage"], **OPTIONS).table["range_too_wide"].any()
    assert not summarize(t, [FUEL], **OPTIONS).table["range_too_wide"].any()
    homes_by_fuel = summarize(stock(homes(**{FUEL: "electricity"})), [FUEL], [ELEC])
    assert TOO_WIDE not in homes_by_fuel.notes and not homes_by_fuel.table["range_too_wide"].any()


def test_a_subset_by_fuel_is_too_wide_like_the_breakdown():
    t = whole()
    s = summarize(of(of(t, FUEL, "electricity"), "vintage", "1970s"), **OPTIONS)
    assert TOO_WIDE in s.notes and figure(s, "total", ELEC)["range_too_wide"]
    s = summarize(of(t, "vintage", "1970s"), **OPTIONS)
    assert TOO_WIDE not in s.notes and not s.table["range_too_wide"].any()


# --- groups of one, two and three models ----------------------------------------------------------------------------------


def group_of(n, area, size):
    """``n`` models that share ``area`` ft2 and are the only ones of their size."""
    return [model(f"{size}-{i}", area / n, 10, i + 1, **{SIZE: size}) for i in range(n)]


@pytest.mark.parametrize("n, part", [(1, 1), (2, 1 / 2), (3, 1 / 3), (4, 0)])
def test_the_share_left_out_counts_groups_of_one_two_and_three_models(n, part):
    s = run([*group_of(20, 600, 1), *group_of(n, 400, 2)], resamples=200)
    row = figure(s, "total", AREA)
    assert row["single_model_share"] == pytest.approx(0.4 * part)
    assert s.method["single_model_share"][AREA] == pytest.approx(0.4 * part)
    assert s.method["one_model_strata_share"][AREA] == pytest.approx(0.4 if n == 1 else 0)
    assert s.method["share_left_out_by_models_in_stratum"] == {"1": 1.0, "2": 0.5, "3": pytest.approx(1 / 3)}


@pytest.mark.parametrize("area, marked", [(290, False), (310, True)])
def test_groups_of_three_mark_a_figure_when_they_hold_more_than_three_tenths(area, marked):
    s = run([*group_of(20, 1000 - area, 1), *group_of(3, area, 2)], measures=[AREA, ELEC], resamples=200)
    row = figure(s, "count")  # every model has the same size, so counts follow floor area
    assert row["single_model_share"] == pytest.approx(area / 3000) and bool(row["range_too_narrow"]) is marked


def test_groups_are_counted_in_the_whole_table_and_not_in_a_subset_by_model():
    t = StockTable(
        stock(
            [r | {"vintage": "1970s" if i == 0 else "1990s"} for i, r in enumerate(group_of(20, 100, 1))], "comstock"
        ),
        provenance("comstock", 20),
        (),
    )
    assert figure(summarize(of(t, "vintage", "1970s", kind="model"), **OPTIONS), "count")["single_model_share"] == 0


def test_the_note_on_single_models_appears_only_when_something_rests_on_them():
    def said(rows):
        t = stock(rows, "comstock").assign(**{GAS: 1.0})
        return [n for n in run(t, measures=[ELEC, GAS]).notes if "single model" in n]

    assert said(THREE) == []
    (note,) = said([*THREE, alone(100)])
    assert note.startswith("25% of floor area, 25% of electricity and ") and " of natural gas comes from groups" in note
    assert note.endswith("The ranges leave out its variation, so they are somewhat too narrow.")


# --- figures of zero ------------------------------------------------------------------------------------------------------


def test_a_figure_of_zero_is_not_carried_by_few_models():
    rows = [model(str(i), 100, 10 + i, 1, **{USE: "office" if i % 2 else "retail"}) for i in range(80)]
    rows = [r | {GAS: 0.0 if r[USE] == "office" else 5.0} for r in rows]
    s = run(rows, by=[USE], measures=[GAS], resamples=200)
    for name in ("total", "share_of_total", "mean", "per_floor_area"):
        row = figure(s, name, GAS, building_use="office")
        assert row["value"] == 0 and not row["carried_by_few_models"], name
    rows[0][GAS] = 1e9  # one heavy model still marks what is not zero
    assert figure(run(rows, by=[USE], measures=[GAS], resamples=200), "total", GAS, building_use="retail")[
        "carried_by_few_models"
    ]


# --- shares of a total ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("product", ["comstock", "resstock"])
def test_a_share_of_a_total_is_divided_inside_each_resample(product):
    """With two groups, one share's low end is one minus the other's high end only if both come from one resample."""
    t = many(4).assign(product=product)
    s = run(t, by=[USE], measures=[ELEC, AREA], resamples=501)
    for measure in (ELEC, AREA):
        office, other = (figure(s, "share_of_total", measure, building_use=u) for u in ("office", "warehouse"))
        everything = figure(s, "share_of_total", measure, building_use=TOTAL)
        totals = [figure(s, "total", measure, building_use=u)["value"] for u in ("office", TOTAL)]
        assert office["value"] == pytest.approx(totals[0] / totals[1])
        assert office["low"] + other["high"] == pytest.approx(1) == pytest.approx(office["high"] + other["low"])
        assert (everything["low"], everything["value"], everything["high"]) == pytest.approx((1, 1, 1))
    assert set(s.table.loc[s.table["figure"] == "share_of_total", "unit"]) == {"share of kWh", "share of ft2"}


def test_the_share_of_floor_area_is_fixed_by_building_use_and_said_so_and_varies_by_vintage():
    t = whole()
    text = format_summary(summarize(t, [USE], **OPTIONS), t.provenance)
    assert FIXED in line(text, f"{AREA}: share of total", "office")
    assert " to " in line(text, f"{ELEC}: share of total", "office")
    assert line(text, f"{AREA}: share of total", "(all)").split()[:2] == ["(all)", "1"]
    assert FIXED not in line(text, f"{AREA}: share of total", "(all)")  # always 1
    row = figure(summarize(t, ["vintage"], **OPTIONS), "share_of_total", AREA, vintage="1970s")
    assert row["low"] < row["value"] < row["high"]


def test_a_share_of_nothing_is_undefined():
    s = run([r | {GAS: 0.0, USE: "office"} for r in THREE], by=[USE], measures=[GAS])
    row = figure(s, "share_of_total", GAS, building_use="office")
    assert pd.isna(row["value"]) and pd.isna(row["low"]) and not row["carried_by_few_models"]


def test_the_share_of_missing_values_counts_too():
    t = many(6)
    t.loc[t[TYPE] == "Warehouse", USE] = None
    s = run(t, by=[USE], resamples=200)
    shares = [figure(s, "share_of_total", AREA, building_use=u)["value"] for u in ("office", MISSING)]
    assert sum(shares) == pytest.approx(1)
