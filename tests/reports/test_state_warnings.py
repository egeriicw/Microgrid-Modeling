"""A state's totals beside the utility sales are marked for a problem elsewhere in the state (review D8, S1-16)."""

from __future__ import annotations

import dataclasses

import pytest

from microgrid.reference import data_warnings
from microgrid.reports import build_stock_report
from microgrid.reports.site import build_site
from tests.reports.site_helpers import read_page
from tests.reports.test_stock_report import FAST, cells, section
from tests.reports.test_utility_sales import bare as bare  # the fixtures
from tests.reports.test_utility_sales import root as root
from tests.reports.test_utility_sales import sales_table

STATE = "[state warning]"


@pytest.fixture
def one_county(monkeypatch):
    """The register has one warning, on Allegany County, whose homes are all in Cumberland."""
    any_one = data_warnings.load_warnings()[0]
    made = dataclasses.replace(any_one, id="allegany", state="MD", county="24001", measures=("annual_energy",))
    monkeypatch.setattr(data_warnings, "_shipped", lambda: (made,))


def marked(report):
    """The rows of the sales table with the text of NREL's total, the sales and the share."""
    return [[c["text"] for c in row[2:5]] for row in sales_table(report)["rows"]]


def test_a_place_outside_the_county_has_the_mark_on_the_state_totals_only(root, one_county):
    report = build_stock_report(root, place="montgomery", **FAST)
    assert report.data["warnings"] == [] and "No warning is on file for the data of Montgomery" in report.markdown
    for row, (total, sold, share) in zip(sales_table(report)["rows"], marked(report), strict=True):
        expected = row[0] == "Commercial buildings"
        assert total.endswith(STATE) is share.endswith(STATE) is expected and "[" not in sold
    assert sum(STATE in cell["text"] for _, cell in cells(report)) == 4
    (note,) = [n for n in sales_table(report)["notes"] if STATE in n]
    assert "all of Maryland" in note and "Cumberland, MD (census county 24001)" in note
    assert "does not concern the figures of Montgomery County, MD itself" in note
    key = next(b["items"] for b in section(report, 2)["blocks"] if b["type"] == "list")
    assert key[-1].startswith("[state warning]: the figure is a total for the whole state")
    assert [w["id"] for w in report.data["utility_sales"]["state_warnings"]] == ["allegany"]


def test_the_county_itself_and_the_state_have_the_number_of_the_warning_and_the_same_reason(root, one_county):
    places = root / "outside" / "places.yaml"
    if "allegany" not in places.read_text():
        places.write_text(
            places.read_text() + '  - {key: allegany, name: "Allegany County, MD", counties: ["24001"]}\n'
        )
    for where in ({"place": "allegany"}, {"state": "MD"}):
        report = build_stock_report(root, **where, **FAST)
        assert STATE not in report.markdown
        assert [t.endswith("[warning 1]") for t, _, _ in marked(report)].count(True) == 2
        (note,) = [n for n in sales_table(report)["notes"] if "[warning 1]" in n]
        assert "because they include Cumberland, MD" in note and "does not concern" not in note


def test_a_warning_on_the_whole_state_needs_no_such_note(root):
    report = build_stock_report(root, place="montgomery", **FAST)  # the shipped warning on Maryland
    assert STATE not in report.markdown and "They are marked because" not in report.markdown


def test_the_site_explains_the_mark(root, one_county, tmp_path):
    build_site(root, tmp_path / "s", places=["montgomery"], **FAST)
    page = read_page(tmp_path / "s/place-montgomery.html")
    buttons = [b for b in page.all("button") if b.attrs.get("data-tip") == "mark-state-warning"]
    assert len(buttons) >= 4 and "whole state" in page.one("li", id="mark-state-warning").text
