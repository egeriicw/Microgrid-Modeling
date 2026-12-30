"""Review of S1-5b: defects. These tests fail on the code reviewed (merge c17fd0b). Synthetic data only."""

from __future__ import annotations

import numpy as np

from microgrid.stock import StockTable, format_summary, summarize
from tests.stock.helpers import AREA, ELEC, figure
from tests.stock.test_output import provenance
from tests.stock.test_strata import FIXED, many


def _whole(seed=1):
    table = many(seed)
    vintage = np.where(table["model_id"].astype(int) % 3 == 0, "1970s", "1990s")
    return StockTable(table.assign(vintage=vintage), provenance("comstock", len(table)), ())


def _relative_width(row):
    return (row["high"] - row["low"]) / row["value"]


def test_a_subset_by_a_property_of_the_model_does_not_claim_a_fixed_floor_area():
    """NREL fixed the floor area of a tract, type and size, not of a vintage: a vintage comes with the drawn model.
    ``subset`` drops the other vintages before the strata are formed, so the area of the 1970s is held as if allocated.
    DC, electricity of buildings from before 1960: plus or minus 24% with by=["vintage"], 7% as a subset."""
    whole = _whole()
    part = whole.subset(whole.table["vintage"] == "1970s", "only buildings of the 1970s")
    summary = summarize(part, measures=[ELEC, AREA], min_models=1, resamples=500)
    assert FIXED not in format_summary(summary, part.provenance)


def test_a_group_has_the_same_range_as_a_subset_and_in_a_breakdown():
    whole = _whole()
    options = {"measures": [ELEC, AREA], "min_models": 1, "resamples": 2000}
    broken_down = figure(summarize(whole, ["vintage"], **options), "total", ELEC, vintage="1970s")
    part = whole.subset(whole.table["vintage"] == "1970s", "only buildings of the 1970s")
    alone = figure(summarize(part, **options), "total", ELEC)
    if alone["range"] == "sampling only":  # withholding the range would also do
        assert 0.8 < _relative_width(alone) / _relative_width(broken_down) < 1.25


def test_a_whole_state_also_says_that_models_are_regional():
    """Share of ComStock floor area whose model was simulated in the state itself: DC 41%, VA 48%, OH 49%, PA 69%. The
    note is printed for a county only."""
    whole = _whole()
    text = format_summary(summarize(whole, measures=[ELEC], resamples=200), whole.provenance)
    assert "not simulated for local weather or construction" in text


def test_a_breakdown_by_heating_fuel_warns_that_its_ranges_are_too_wide():
    """docs/reference/stock-ranges.md says so under "Known limits"; the reader of the printed figures is not told."""
    whole = _whole()
    text = format_summary(summarize(whole, ["heating_fuel"], [ELEC, AREA], resamples=200), whole.provenance)
    assert "too wide" in text
