"""Summaries by county, place, census microdata area and tract (S1-9). Synthetic data only."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.stock import MISSING, TOTAL, StockError, StockTable, format_summary, summarize
from tests.stock.helpers import AREA, ELEC, figure, stock
from tests.stock.test_output import line, provenance
from tests.stock.test_strata import FIXED, USE, many, model, run
from tests.stock.test_subsets import of, whole

COUNTY, PLACE, PUMA, TRACT = (f"location_{x}" for x in ("county", "place", "puma", "tract"))
OPTIONS = {"measures": [ELEC, AREA], "min_models": 1, "resamples": 2000}
FIGURES = [("count", None), ("total", ELEC), ("mean", ELEC), ("per_floor_area", ELEC), ("total", AREA), ("mean", AREA)]


def homes_in(counties, **columns):
    rows = [
        {"model_id": str(i), "weight": 2.0, AREA: 1000.0 + i, ELEC: 100.0 * (i + 1), COUNTY: c}
        for i, c in enumerate(counties)
    ]
    return stock(rows).assign(**columns)


# --- figures and labels -------------------------------------------------------------------------------------------------


def test_the_label_is_the_code_in_order_with_its_leading_zero():
    s = summarize(homes_in(["24003", "09001", "24003"]), [COUNTY], [ELEC], min_models=1, resamples=200)
    assert list(dict.fromkeys(s.table[COUNTY])) == ["09001", "24003", TOTAL]
    assert figure(s, "total", ELEC, **{COUNTY: "24003"})["value"] == 2 * (100 + 300)
    assert figure(s, "share_of_total", ELEC, **{COUNTY: "09001"})["value"] == pytest.approx(200 / 600)


def test_homes_outside_every_named_place_are_a_group_of_their_own():
    t = homes_in(["39035"] * 3).assign(**{PLACE: pd.array(["Cleveland, OH", None, "Akron, OH"], dtype="string")})
    s = summarize(t, [PLACE], [ELEC], min_models=1, resamples=200)
    assert list(dict.fromkeys(s.table[PLACE])) == ["Akron, OH", "Cleveland, OH", MISSING, TOTAL]
    assert figure(s, "total", ELEC, **{PLACE: MISSING})["value"] == 400


def test_places_can_be_crossed_with_categories():
    s = summarize(whole(), [COUNTY, USE], **OPTIONS)
    t = whole().table
    for county in ("24001", "24003"):
        rows = t[(t[COUNTY] == county) & (t[USE] == "office")]
        row = figure(s, "total", ELEC, **{COUNTY: county, USE: "office"})
        assert row["value"] == pytest.approx((rows[ELEC] * rows["weight"]).sum())
        assert row["models"] == rows["model_id"].nunique()


@pytest.mark.parametrize("bad, match", [("", "location_county"), (24003, "location_county")])
def test_a_code_that_is_not_one_is_refused(bad, match):
    t = homes_in(["24001", "24003"])
    t[COUNTY] = pd.Series(["24001", bad], dtype=object)
    with pytest.raises(StockError, match=match):
        summarize(t, [COUNTY], [ELEC], min_models=1, resamples=200)


@pytest.mark.parametrize("key", ["model_id", "stories", "weight"])
def test_other_concepts_that_are_not_categories_are_still_refused(key):
    with pytest.raises(StockError, match=f"{key}.*category or location"):
        summarize(homes_in(["24001"]).assign(stories=2), [key], [ELEC])


# --- ranges: homes ------------------------------------------------------------------------------------------------------


def test_homes_are_resampled_as_for_any_breakdown():
    """Whole models: a county's range is that of a category with the same rows."""
    counties = np.random.default_rng(1).choice(["24001", "24003"], 80)
    t = homes_in(counties, **{USE: np.where(counties == "24001", "office", "retail")})
    by_county, by_use = (summarize(t, [key], **OPTIONS).table for key in (COUNTY, USE))
    pd.testing.assert_frame_equal(by_county.drop(columns=COUNTY), by_use.drop(columns=USE))


def test_the_rule_for_few_models_applies():
    s = summarize(homes_in(["24001"] * 29 + ["24003"] * 30), [COUNTY], [ELEC], resamples=200)
    assert figure(s, "total", ELEC, **{COUNTY: "24001"})["range"] == "too few models"
    assert figure(s, "total", ELEC, **{COUNTY: "24003"})["range"] == "sampling only"


# --- ranges: commercial buildings ---------------------------------------------------------------------------------------


@pytest.mark.parametrize("county", ["24001", "24003"])
def test_a_county_has_the_figures_of_the_county_alone_and_its_ranges_but_for_the_draws(county):
    stock_table = whole()
    group = summarize(stock_table, [COUNTY], **OPTIONS)
    alone = summarize(stock_table.in_counties([county]), **OPTIONS)
    for name, measure in FIGURES:
        a, b = figure(group, name, measure, **{COUNTY: county}), figure(alone, name, measure)
        assert a["value"] == pytest.approx(b["value"], rel=1e-12)
        for key in ("rows", "models", "effective_models", "single_model_share", "range_too_narrow"):
            assert a[key] == pytest.approx(b[key]), (name, key)
        width = b["high"] - b["low"]
        assert abs(a["low"] - b["low"]) <= 0.1 * width and abs(a["high"] - b["high"]) <= 0.1 * width


def test_floor_area_is_held_in_every_place():
    text = format_summary(s := summarize(whole(), [COUNTY], **OPTIONS), provenance("comstock"))
    for county in ("24001", "24003"):
        for name in ("total", "share_of_total"):
            row = figure(s, name, AREA, **{COUNTY: county})
            assert row["low"] == row["value"] == row["high"]
        assert FIXED in line(text, f"{AREA}: total", county)
    assert figure(s, "total", ELEC, **{COUNTY: "24001"})["low"] < figure(s, "total", ELEC, **{COUNTY: "24001"})["high"]


def test_one_place_is_the_same_as_no_breakdown():
    t = many(2).assign(**{COUNTY: "24001"})
    by, plain = run(t, [COUNTY], resamples=300), run(t, resamples=300)
    group = by.table[by.table[COUNTY] == "24001"].drop(columns=COUNTY).reset_index(drop=True)
    pd.testing.assert_frame_equal(group, plain.table)


def test_the_total_of_all_is_that_of_a_summary_without_places():
    stock_table = whole()
    by, plain = summarize(stock_table, [COUNTY], **OPTIONS), summarize(stock_table, **OPTIONS)
    last = by.table[by.table[COUNTY] == TOTAL].drop(columns=COUNTY).reset_index(drop=True)
    pd.testing.assert_frame_equal(last, plain.table)
    assert {k: v for k, v in by.method.items() if k != "strata_within"} == plain.method
    assert by.method["strata_within"] == [COUNTY] and "strata_within" not in plain.method
    assert any("within each place" in note for note in by.notes) and not any("each place" in n for n in plain.notes)


def test_the_share_left_out_is_that_of_the_pools_in_the_place():
    """Two models of one pool in two counties: alone in its county, each leaves out all of its variation."""
    t = stock([model("a", 100, 10, 1, **{COUNTY: "24001"}), model("b", 100, 10, 2, **{COUNTY: "24003"})], "comstock")
    s = run(t, [COUNTY], resamples=300)
    assert figure(s, "total", ELEC, **{COUNTY: "24001"})["single_model_share"] == 1
    assert figure(s, "total", ELEC, **{COUNTY: TOTAL})["single_model_share"] == 0.5


def test_a_subset_by_a_property_keeps_its_pools_within_each_place():
    """The 1970s in one county are the same, whether the vintage is chosen or broken down."""
    stock_table = whole()
    part = of(stock_table, "vintage", "1970s")
    a = figure(summarize(part, [COUNTY], **OPTIONS), "total", ELEC, **{COUNTY: "24001"})
    crossed = summarize(stock_table, [COUNTY, "vintage"], **OPTIONS)
    b = figure(crossed, "total", ELEC, **{COUNTY: "24001", "vintage": "1970s"})
    assert (a["value"], a["low"], a["high"]) == pytest.approx((b["value"], b["low"], b["high"]))


def test_tracts_and_microdata_areas_work_for_commercial_buildings_and_places_do_not():
    t = StockTable(many(1).assign(**{PUMA: "2401004"}), provenance("comstock"), ())
    for key in (TRACT, PUMA):
        assert figure(summarize(t, [key], **OPTIONS), "count", **{key: TOTAL})["value"] > 0
    with pytest.raises(StockError, match="location_place is not in the table"):
        summarize(t, [PLACE], **OPTIONS)


def test_without_nrel_s_fields_a_breakdown_by_place_has_figures_but_no_ranges():
    t = whole().table.drop(columns="in.size_bin_id")
    s = summarize(t, [COUNTY], **OPTIONS)
    assert s.table["low"].isna().all() and s.table["value"].notna().all()


# --- notes on ranges by place (final review of stage 1, D2) -----------------------------------------------------------------


def test_homes_by_place_point_to_the_narrower_range_and_other_breakdowns_do_not():
    homes = homes_in(["24001", "24003"] * 30)
    (note,) = [n for n in summarize(homes, [COUNTY], [ELEC], resamples=200).notes if "wider than for the place" in n]
    assert "counts and totals" in note and "--county" in note
    assert not any("wider than" in n for n in summarize(homes, [], [ELEC], resamples=200).notes)


def test_commercial_shares_by_county_have_a_note_on_their_width():
    def notes(by):
        return [n for n in summarize(whole(), by, [ELEC], min_models=1, resamples=200).notes if "twice too wide" in n]

    assert "s1-final-round-review.md" in notes([COUNTY])[0]
    assert notes([]) == notes(["location_tract"]) == notes(["building_use"]) == []
