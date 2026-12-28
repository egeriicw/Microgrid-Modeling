"""Section 2 of the stock report: the model's state totals beside what utilities sold."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from microgrid.reference import ReferenceDataError, commercial_coverage, utility_sales
from microgrid.reports import build_stock_report, wording
from microgrid.stock import build_stock_table
from tests.reference.helpers import write_power, write_seds
from tests.reports.helpers import write_data
from tests.reports.test_stock_report import DAY, section

FAST = {"census_vintage": 2019, "resamples": 200, "date": DAY}
MEASURES = {"electricity": "annual_energy.electricity.total", "natural_gas": "annual_energy.natural_gas.total"}
PRODUCTS = {"residential": ("resstock", "2025_release_1"), "commercial": ("comstock", "2025_release_3")}


@pytest.fixture(scope="module")
def bare(tmp_path_factory):
    folder = tmp_path_factory.mktemp("bare") / "data"
    write_data(folder)
    return folder


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    folder = tmp_path_factory.mktemp("sales") / "data"
    write_data(folder)
    write_power(folder)
    write_seds(folder)
    return folder


@pytest.fixture(scope="module")
def reports(root):
    return {
        "state": build_stock_report(root, state="MD", **FAST),
        "scaled": build_stock_report(root, state="MD", scale_homes_to_census=True, **FAST),
        "city": build_stock_report(root, place="bethesda", **FAST),
    }


def sales_table(report):
    found = [b for b in section(report, 2)["blocks"] if b["type"] == "table"]
    assert len(found) == 1
    return found[0]


def section_2(report):
    return report.markdown.split("## 2.")[1].split("## 3.")[0]


@pytest.mark.parametrize("kind", ["state", "scaled", "city"])
def test_the_table_is_the_whole_states_model_total_over_sales(root, reports, kind):
    """Also for a city, whose own totals are smaller, and in a report scaled to the census, whose totals are not NREL's."""
    report = reports[kind]
    sales, expected = utility_sales("MD", 2018, root), commercial_coverage()
    rows = report.data["utility_sales"]["rows"]
    assert [(r["sector"], r["fuel"]) for r in rows] == [(s.sector, s.fuel) for s in sales.sales]
    for row, shown in zip(rows, sales_table(report)["rows"], strict=True):
        sector, fuel = row["sector"], row["fuel"]
        stock = build_stock_table(*PRODUCTS[sector], "amy2018", "MD", root).table
        total = float((stock["weight"] * stock[MEASURES[fuel]]).sum())
        assert row["model_kwh"] == pytest.approx(total)
        assert row["sales_kwh"] == sales.kwh(sector, fuel)
        assert row["model_over_sales"] == row["model_kwh"] / row["sales_kwh"]
        benchmark = expected[fuel].expected_share if sector == "commercial" else None
        assert row["expected_model_over_sales"] == benchmark
        names = ["model_kwh", "sales_kwh", "model_over_sales", "expected_model_over_sales"]
        for name, cell in zip(names, shown[2:], strict=True):
            if row[name] is None:
                assert cell == "none"
            else:
                assert cell["value"] == row[name]
                assert cell["source"] == {"part": "utility_sales", "row": rows.index(row), "figure": name}
        warned = " [warning 1]" if sector == "commercial" else ""  # Maryland's, about its commercial totals
        assert shown[4]["text"] == f"{100 * row['model_over_sales']:,.0f}%{warned}"
        assert shown[2]["text"].endswith(warned) and "warning" not in shown[3]["text"]
        assert shown[5] == "none" or shown[5]["text"] == {"electricity": "about 68%", "natural_gas": "about 48%"}[fuel]


def test_the_state_total_is_the_one_in_the_rest_of_the_report(reports):
    data = reports["state"].data
    for row, part in zip(data["utility_sales"]["rows"], ["homes", "homes", "commercial", "commercial"], strict=True):
        figures = data["summaries"][part]["all"]["figures"]
        own = next(f for f in figures if (f["figure"], f["measure"]) == ("total", MEASURES[row["fuel"]]))
        assert row["model_kwh"] == own["value"]


def test_the_seed_and_the_repeats_do_not_change_the_comparison(root, reports):
    other = build_stock_report(root, place="bethesda", **FAST | {"resamples": 300}, seed=9)
    assert other.data["utility_sales"] == reports["city"].data["utility_sales"]


def test_what_the_table_says_about_itself(reports):
    for kind in ("state", "city", "scaled"):
        table, text = sales_table(reports[kind]), section_2(reports[kind])
        assert table["title"] == "Maryland (whole state): NREL's totals and what utilities sold, 2018"
        assert "only calculation" in text and "about 15%" in text
        assert "In all five, homes use more electricity" in text and wording.OUTSIDE_CHECKS in text
        assert "unavailable" not in text
    none = "No such comparison exists for Bethesda, MD"
    assert none in section_2(reports["city"]) and "No such comparison exists" not in section_2(reports["state"])
    assert "before any scaling" in section_2(reports["scaled"])
    assert "before any scaling" not in section_2(reports["state"])


def test_a_place_that_is_the_whole_state_has_a_comparison(root, tmp_path):
    import shutil

    other = tmp_path / "data"
    shutil.copytree(root, other)
    path = other / "outside" / "places.yaml"
    path.write_text(path.read_text().replace('counties: ["24031"]}', 'counties: ["24031", "24001"]}', 1))
    report = build_stock_report(other, place="montgomery", **FAST)
    assert "No such comparison exists" not in report.markdown
    assert "Montgomery County, MD covers all of Maryland" in section_2(report)


def test_the_json_carries_the_figures_and_their_files(reports):
    for report in reports.values():
        data = report.data["utility_sales"]
        assert (data["state"], data["state_name"], data["year"]) == ("MD", "Maryland", 2018)
        assert data["unavailable"] is None
        assert {s["path"] for s in data["sources"]} == {
            "outside/eia/sales_annual_a.xlsx",
            "outside/eia/Complete_SEDS.csv",
        }
        assert all(len(s["sha256"]) == 64 for s in data["sources"])
        assert {b["fuel"]: b["expected_share"] for b in data["benchmarks"]} == {
            "electricity": 0.68,
            "natural_gas": 0.48,
        }
        json.dumps(report.data, allow_nan=False)
        assert "Complete_SEDS.csv" in report.markdown.split("## 7.")[1]


@pytest.mark.parametrize("where", [{"state": "MD"}, {"place": "bethesda"}])
def test_without_the_files_the_wording_stays_and_says_so(bare, where):
    report = build_stock_report(bare, **where, **FAST)
    text = section_2(report)
    assert wording.GAP_CHECKED.format(state="Maryland") in text
    assert "The sales figures are unavailable for this report" in text and "sales_annual_a.xlsx" in text
    assert str(bare) not in report.markdown
    assert not [b for b in section(report, 2)["blocks"] if b["type"] == "table"]
    data = report.data["utility_sales"]
    assert data["rows"] == [] and "sales_annual_a.xlsx" in data["unavailable"]
    assert "Utility sales" not in report.markdown.split("## 7.")[1]


def test_a_damaged_file_stops_the_report(root, tmp_path):
    import shutil

    other = tmp_path / "data"
    shutil.copytree(root, other)
    write_seds(other, {("NGCCB", "MD"): 51.0})
    with pytest.raises(ReferenceDataError, match="NGCCB"):
        build_stock_report(other, state="MD", **FAST)


def test_a_state_that_was_not_examined(root, monkeypatch):
    monkeypatch.setattr(wording, "CHECKED_STATES", ("VA",))
    text = section_2(build_stock_report(root, state="MD", **FAST))
    assert "has not examined" in text and "In all five" not in text and "Maryland (whole state): NREL" in text
    assert "Homes use 12 to 22% more electricity" in text and "The gaps for Maryland may differ" in text


def test_the_gaps_in_other_states_are_those_of_the_outside_checks():
    """Each lowest and highest gap, worked out from the table in section 1 of the document."""
    document = Path(__file__).parents[2] / wording.OUTSIDE_CHECKS
    rows = [line.strip("| ").split(" | ") for line in document.read_text().split("## 2.")[0].splitlines()]
    ratios = {r[0]: [float(x) for x in r[1:5]] for r in rows if r[0] in wording.CHECKED_STATES}
    assert sorted(ratios) == sorted(wording.CHECKED_STATES)
    off = [sorted(round(100 * (r - 1)) for r in column) for column in zip(*ratios.values(), strict=True)]
    home_kwh, home_gas, shop_kwh, shop_gas = ((o[0], o[-1]) for o in off)
    for text in (wording.GAP_NOT_CHECKED, wording.GAP_TABLE_NOT_CHECKED):
        assert "Homes use {} to {}% more electricity".format(*home_kwh) in text
        assert f"from {-home_gas[0]}% too low to {home_gas[1]}% too high" in text
        assert f"use {-shop_kwh[1]} to {-shop_kwh[0]}% less electricity" in text
        assert f"{-shop_gas[1]} to {-shop_gas[0]}% less gas" in text


def test_the_title_has_the_states_full_name(reports):
    report = reports["state"]
    assert report.markdown.startswith("# Building stock report: Maryland (whole state)\n")
    assert report.data["place"] == {
        "key": None,
        "name": "Maryland (whole state)",
        "state": "MD",
        "counties": [],
        "census_place": None,
    }
    assert "MD (whole state)" not in report.markdown
