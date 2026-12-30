"""What the review of S1-7 asked for (docs/validation/s1-7-report-review.md): flags, other fuels, names and wording."""

from __future__ import annotations

import dataclasses
import json
import shutil

import pandas as pd
import pytest

from microgrid.ontology import load_ontology
from microgrid.reference import data_warnings
from microgrid.reports import ReportError, build_stock_report, wording
from microgrid.reports.stock_report import FUELS, RELEASES
from microgrid.stock import build_stock_table
from tests.reports.helpers import write_data
from tests.reports.test_stock_report import FAST, cells, section
from tests.stock.helpers import record

ENERGY, AREA = "annual_energy.electricity.total", "floor_area"
MORE_PLACES = """
  - {key: other-form, name: "City of Bethesda", census_place: "2407125", tract_file: outside/bethesda.csv}
  - {key: misspelt, name: "Bethesday, MD", census_place: "2407125", tract_file: outside/bethesda.csv}
  - {key: wrong-tracts, name: "Cumberland, MD", census_place: "2407125", tract_file: outside/bethesda.csv}
  - {key: wrong-county, name: "Cumberland, MD", counties: ["24031"]}
  - {key: right-county, name: "Cumberland, MD", counties: ["24001"]}
  - {key: two-counties, name: "Frostburg, MD", census_place: "2407125", tract_file: outside/two.csv}
  - {key: one-of-two, name: "Frostburg, MD", census_place: "2407125", tract_file: outside/bethesda.csv}
"""


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    folder = tmp_path_factory.mktemp("fixes") / "data"
    write_data(folder)
    places = folder / "outside" / "places.yaml"
    places.write_text(places.read_text().rstrip() + MORE_PLACES)
    two = (folder / "outside" / "bethesda.csv").read_text() + "24001000100,1,1\n"
    (folder / "outside" / "two.csv").write_text(two)
    return folder


@pytest.fixture(scope="module")
def frostburg(root, tmp_path_factory):
    """The same data, but with a city that has homes in both counties."""
    folder = tmp_path_factory.mktemp("two") / "data"
    shutil.copytree(root, folder)
    (homes,) = (folder / "oedi").rglob("MD_upgrade0.parquet")
    df = pd.read_parquet(homes)
    df.loc[[45, 46, 70, 71], "in.city"] = "MD, Frostburg"
    df.to_parquet(homes, index=False)
    record(folder)
    return folder


@pytest.fixture(scope="module")
def city(root):
    return build_stock_report(root, place="bethesda", **FAST)


@pytest.fixture(scope="module")
def scaled(root):
    return build_stock_report(root, place="bethesda", scale_homes_to_census=True, **FAST)


def with_register(root, monkeypatch, *scopes):
    """The county's report when the register has one warning per scope."""
    any_one = data_warnings.load_warnings()[0]
    blank = {"product": "comstock", "state": "MD", "county": None, "building_use": None, "measures": None}
    blank |= {"ratios": None}
    register = tuple(
        dataclasses.replace(any_one, id=f"w{i}", text=f"Problem {i}.", **blank | scope)
        for i, scope in enumerate(scopes, 1)
    )
    monkeypatch.setattr(data_warnings, "_shipped", lambda: register)
    return build_stock_report(root, place="montgomery", **FAST)


def flags(report):
    """(part, by, group, figure, measure) -> the warnings the cell is marked with, checked against its text."""
    out = {}
    for _, cell in cells(report):
        numbers = cell.get("data_warnings", [])
        assert ("[warning" in cell["text"]) is bool(numbers)
        s = cell["source"]
        out[s["part"], s.get("by"), s.get("group"), s["figure"], s.get("measure")] = numbers
    return out


# --- D1 -------------------------------------------------------------------------------------------------------------


def test_a_warning_without_limits_marks_every_figure_of_its_product_and_no_other(root, monkeypatch):
    marked = flags(with_register(root, monkeypatch, {}))
    for (part, _, group, figure, measure), numbers in marked.items():
        by_definition = figure.startswith("share") and group == "(all)"
        assert numbers == ([1] if part == "commercial" and not by_definition else []), (part, group, figure, measure)
    assert sum(map(bool, marked.values())) > 50


def test_marks_follow_the_measure_and_the_building_use(root, monkeypatch):
    report = with_register(
        root,
        monkeypatch,
        {"product": "resstock", "measures": ("weight",)},  # homes come first in the report
        {"measures": ("weight",)},
        {"building_use": "warehouse", "measures": ("floor_area",)},
        {"building_use": "warehouse", "measures": ("annual_energy.natural_gas.total",)},
    )
    marked = flags(report)
    use, whole = ("commercial", "building_use"), ("commercial", None, None)
    assert marked[(*use, "warehouse", "count", None)] == marked[(*use, "office", "count", None)] == [2]
    assert marked[(*use, "warehouse", "total", AREA)] == [3]
    assert marked[(*use, "office", "total", AREA)] == []
    assert marked[(*use, "office", "share_of_total", AREA)] == [3]  # warehouses are in what it is a share of
    assert marked[(*use, "(all)", "total", AREA)] == marked[(*whole, "total", AREA)] == [3]
    assert marked[(*use, "warehouse", "per_floor_area", ENERGY)] == [3]
    assert marked[(*use, "warehouse", "total", ENERGY)] == marked[(*whole, "total", ENERGY)] == []
    assert marked[("commercial", "vintage", "before_1960", "total", AREA)] == [3]  # some may be warehouses
    assert marked[("commercial", "fuels", None, "total", "annual_energy.all_fuels.total")] == [4]  # gas is in it
    assert marked[("homes", None, None, "mean", ENERGY)] == [1]  # divided by the count
    assert marked[("homes", None, None, "total", ENERGY)] == []
    assert marked[("census", None, None, "nrel_count", None)] == [1]
    assert marked[("census", None, None, "total", None)] == []
    first = section(report, 1)["blocks"][-1]
    assert first["rows"][2][1]["text"].endswith(" [warning 3]")
    assert wording.WARNED_HEADLINE in first["notes"]


def test_a_warning_about_totals_marks_no_ratio(root, monkeypatch):
    every = {"measures": ("weight", AREA, "annual_energy"), "ratios": ()}
    marked = flags(with_register(root, monkeypatch, every))
    assert {k[3] for k, n in marked.items() if n} == {"count", "total", "share_of_total"}


def test_a_warning_about_the_amount_of_one_use_marks_the_ratios_of_mixes_only(root, monkeypatch):
    scope = {"building_use": "warehouse", "measures": (AREA, "annual_energy"), "ratios": ()}
    marked = flags(with_register(root, monkeypatch, scope))
    use = ("commercial", "building_use")
    assert marked[(*use, "warehouse", "total", ENERGY)] == [1]
    assert marked[(*use, "warehouse", "per_floor_area", ENERGY)] == []
    assert marked[(*use, "office", "per_floor_area", ENERGY)] == []
    assert marked[(*use, "(all)", "per_floor_area", ENERGY)] == [1]
    assert marked[("commercial", None, None, "per_floor_area", ENERGY)] == [1]
    assert marked[("commercial", "vintage", "before_1960", "per_floor_area", ENERGY)] == [1]


def test_the_numbers_are_those_of_section_2(root, monkeypatch):
    report = with_register(root, monkeypatch, {"product": "resstock"}, {"measures": (AREA,)}, {})
    in_section = {n: json.dumps(section(report, n)) for n in (2, 3, 4)}
    assert all(f"WARNING {i}: Problem {i}." in in_section[2] for i in (1, 2, 3))
    assert "WARNING 1: Problem 1." in in_section[3] and "Problem 2" not in in_section[3]
    assert "Problem 1" not in in_section[4] and "WARNING 3: Problem 3." in in_section[4]
    assert "[warnings 2, 3]" in in_section[4]


def test_a_place_without_warnings_has_no_marks(root, monkeypatch):
    monkeypatch.setattr(data_warnings, "_shipped", lambda: ())
    report = build_stock_report(root, place="bethesda", **FAST)
    assert "[warning" not in json.dumps(report.data) and "WARNING" not in report.markdown
    assert wording.AREA_LEADS.strip() in report.markdown and wording.COMPARE_BY_AREA in report.markdown


def test_floor_area_is_not_called_more_reliable_where_a_warning_is_about_it(root, monkeypatch, city):
    assert "is the more reliable" not in city.markdown and "read both with care" in city.markdown
    assert wording.COMPARE_BY_AREA not in city.markdown
    count_only = with_register(root, monkeypatch, {"measures": ("weight",)})
    assert "is the more reliable" in count_only.markdown and "read both with care" not in count_only.markdown


# --- D2 -------------------------------------------------------------------------------------------------------------


def test_every_fuel_that_nrel_totals_is_in_the_report():
    family = load_ontology().families[0]
    for part, (product, _) in RELEASES.items():
        given = {m.key for m in family.members if m.key.endswith(".total") and getattr(m.links, product)}
        assert {f"annual_energy.{fuel}.total" for fuel in FUELS[part]} == given


@pytest.mark.parametrize("part, number", [("homes", 3), ("commercial", 4)])
def test_the_total_of_every_fuel_is_the_weighted_sum_of_the_rows(root, part, number):
    report = build_stock_report(root, state="MD", **FAST)
    table = next(b for b in section(report, number)["blocks"] if "by fuel" in b.get("title", ""))
    stock = build_stock_table(*RELEASES[part], "amy2018", "MD", root).table
    assert len(table["rows"]) == len(FUELS[part])
    for fuel, (_, cell) in zip(FUELS[part], table["rows"], strict=True):
        expected = float((stock["weight"] * stock[f"annual_energy.{fuel}.total"]).sum())
        assert cell["value"] == pytest.approx(expected) and cell["unit"] == "GWh"
    assert [row[0] for row in table["rows"]][:3] == ["Electricity", "Gas", "Fuel oil"]


def test_tables_of_two_fuels_say_that_there_are_others(city):
    assert wording.ONE_FUEL in section(city, 1)["blocks"][-1]["notes"]
    tables = [b for n in (3, 4) for b in section(city, n)["blocks"] if b["type"] == "table"]
    two = [b for b in tables if "Electricity, GWh" in str((b["columns"], b["rows"]))]
    assert len(two) == 11 and all(wording.TWO_FUELS in b["notes"] for b in two)
    text = json.dumps(section(city, 3))
    assert "no energy for wood" in text and "NREL's own total" in text


# --- D3 -------------------------------------------------------------------------------------------------------------


def test_the_headline_has_nrels_count_and_its_own_energy_per_home(city, scaled):
    homes, electricity, *_ = section(city, 1)["blocks"][-1]["rows"]
    assert (homes[1]["value"], homes[2]["value"]) == (9000, 40 * 252.5) and homes[2]["text"] == "10,100 homes"
    own = next(
        f for f in city.data["summaries"]["homes"]["all"]["figures"] if (f["figure"], f["measure"]) == ("mean", ENERGY)
    )
    assert electricity[2]["value"] == own["value"] and electricity[2]["text"].endswith(") kWh per home")
    assert "NREL's count of homes (10,100)" in json.dumps(section(city, 1))
    after = section(scaled, 1)["blocks"][-1]
    assert after["rows"][1][2] == electricity[2] and "Do not divide" not in json.dumps(after)


# --- D4 -------------------------------------------------------------------------------------------------------------


def test_a_name_in_another_form_gives_the_city_and_says_so(root, city):
    report = build_stock_report(root, place="other-form", **FAST)
    assert report.data["census"]["total"] == 9000 and report.data["census"]["place_total"] is None
    for part, summaries in city.data["summaries"].items():
        for by, summary in summaries.items():
            assert report.data["summaries"][part][by]["figures"] == summary["figures"]
    for number in (1, 2, 3, 5):
        assert "City of Bethesda" in (text := json.dumps(section(report, number))) and "Bethesda, MD" in text
        assert "only in form" in text


def test_a_misspelt_name_falls_back_and_names_the_likely_cause(root):
    report = build_stock_report(root, place="misspelt", **FAST)
    assert report.data["selection"]["homes"]["rows"] == 60
    text = json.dumps(section(report, 1))
    assert "is not written as NREL writes it" in text and "closest names NREL has in Maryland: Bethesda, MD" in text


@pytest.mark.parametrize(
    "key, words",
    [
        ("wrong-tracts", ["Cumberland, MD", "24001", "24031", "tract list outside/bethesda.csv", "do not belong"]),
        ("wrong-county", ["Cumberland, MD", "24001", "24031", "counties", "do not belong", "Cumberland County"]),
    ],
)
def test_a_name_and_an_area_that_do_not_belong_together_are_refused(root, key, words):
    with pytest.raises(ReportError) as refused:
        build_stock_report(root, place=key, **FAST)
    assert all(w in str(refused.value) for w in [*words, "outside/places.yaml"])


def test_a_label_that_fits_two_cities_says_nothing_about_a_place_of_counties(root, tmp_path):
    folder = tmp_path / "data"
    shutil.copytree(root, folder)
    (homes,) = (folder / "oedi").rglob("MD_upgrade0.parquet")
    df = pd.read_parquet(homes)
    df.loc[[70, 71], "in.city"] = ["MD, St. Leonard", "MD, St Leonard"]
    df.to_parquet(homes, index=False)
    record(folder)
    places = folder / "outside" / "places.yaml"
    places.write_text(places.read_text() + '  - {key: label, name: "ST LEONARD", counties: ["24031"]}\n')
    assert build_stock_report(folder, place="label", **FAST).data["selection"]["homes"]["rows"] == 60


def test_a_place_of_counties_may_have_the_name_of_a_city_in_them(root):
    report = build_stock_report(root, place="right-county", **FAST)
    assert report.data["selection"]["homes"]["rows"] == 20 and report.data["selection"]["homes"]["cautions"] == []


def test_a_city_in_two_counties_is_reported(frostburg):
    both = build_stock_report(frostburg, place="two-counties", **FAST).data["selection"]
    assert (both["homes"]["rows"], both["homes"]["cautions"]) == (4, [])
    one = build_stock_report(frostburg, place="one-of-two", **FAST).data["selection"]["homes"]
    (caution,) = one["cautions"]
    assert one["rows"] == 4 and "in census county 24001" in caution and "The city may lie in both" in caution


# --- wording --------------------------------------------------------------------------------------------------------


def test_nothing_is_said_to_programmers(city):
    text = city.markdown
    assert "annual_energy" not in text and "70% and 26% of their floor area." in text  # the rest of the definition


def test_the_other_changes_of_wording(city):
    for words in (
        "The ratio of the two home counts has three digits.",
        "DC has 315,176 homes in 2015-2019 and 344,306 in 2017-2021.",
        "one therm is about 29.3 kWh",
        "a building of two to four homes",
        "it is not known how far it could move; the reason is in the table.",
    ):
        assert words in city.markdown, words
