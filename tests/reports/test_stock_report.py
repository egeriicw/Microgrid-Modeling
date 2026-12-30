from __future__ import annotations

import datetime
import json
import re

import pytest

from microgrid.reference import ReferenceDataError, warnings_for
from microgrid.reports import ReportError, build_stock_report
from microgrid.reports.figures import round_together
from microgrid.stock import StockError, build_stock_table, format_summary, summarize
from tests.reports.helpers import write_data

DAY = datetime.date(2026, 12, 24)
FAST = {"census_vintage": 2019, "resamples": 200, "date": DAY}
HEADINGS = [
    "# Building stock report: ",
    "## 1. Summary",
    "## 2. Read this first",
    "## 3. Homes",
    "## 4. Commercial buildings",
    "## 5. How the place was selected",
    "## 6. Figures without a range, and marked figures",
    "## 7. Where the figures come from",
]
E_TOTAL, G_TOTAL = "annual_energy.electricity.total", "annual_energy.natural_gas.total"


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    folder = tmp_path_factory.mktemp("reports") / "data"
    write_data(folder)
    return folder


@pytest.fixture(scope="module")
def reports(root):
    return {
        "city": build_stock_report(root, place="bethesda", **FAST),
        "county": build_stock_report(root, place="montgomery", **FAST),
        "state": build_stock_report(root, state="MD", **FAST),
        "scaled": build_stock_report(root, place="bethesda", scale_homes_to_census=True, **FAST),
        "fallback": build_stock_report(root, place="nowhere", **FAST),
    }


KINDS = ["city", "county", "state", "scaled", "fallback"]


def section(report, number):
    return next(s for s in report.data["sections"] if s["title"].startswith(f"{number}."))


def cells(report):
    """Every figure cell, with the title of its table."""
    for s in report.data["sections"]:
        for block in s["blocks"]:
            if block["type"] == "table":
                for row in block["rows"]:
                    yield from ((block, c) for c in row if isinstance(c, dict))


def summary_row(report, source):
    part = report.data["summaries"][source["part"]][source["by"] or "all"]
    found = [
        f
        for f in part["figures"]
        if (f["figure"], f["measure"]) == (source["figure"], source["measure"])
        and (source["by"] in (None, "fuels") or f[source["by"]] == source["group"])
    ]
    assert len(found) == 1, source
    return found[0]


# --- structure ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", KINDS)
def test_the_sections_come_in_order(reports, kind):
    lines = [x for x in reports[kind].markdown.splitlines() if re.match(r"##? ", x)]
    assert len(lines) == len(HEADINGS)
    assert all(line.startswith(h) for line, h in zip(lines, HEADINGS, strict=True))


def test_the_tables_cover_every_grouping_asked_for(reports):
    titles = [b["title"] for n in (3, 4) for b in section(reports["city"], n)["blocks"] if b["type"] == "table"]
    for part, names in {
        "Homes": ("building use", "construction period", "main heating fuel", "main heating system", "tenure"),
        "Commercial buildings": ("building use", "construction period", "main heating fuel", "main heating system"),
    }.items():
        assert [t for t in titles if t.startswith(part + " by")] == [f"{part} by {n}" for n in names]


def test_floor_area_comes_before_the_building_count(reports):
    tables = [b for b in section(reports["city"], 4)["blocks"] if b["type"] == "table"]
    for t in tables[2:]:  # after all together, and energy by fuel
        assert t["columns"][1:4] == ["Floor area, million ft2", "Share of floor area", "Buildings"]
    assert tables[0]["rows"][0][0].startswith("Floor area") and "count" in reports["city"].markdown


# --- every figure comes from a summary or the census -----------------------------------------------------------------


@pytest.mark.parametrize("kind", ["city", "county", "state", "fallback"])
def test_every_figure_cell_is_a_figure_of_a_summary_or_the_census(reports, kind):
    report, seen = reports[kind], 0
    for _, cell in cells(report):
        if "source" not in cell:
            continue
        seen += 1
        source = cell["source"]
        if source["part"] == "census":
            assert cell["value"] == report.data["census"][source["figure"]]
            continue
        if source["part"] == "utility_sales":
            assert cell["value"] == report.data["utility_sales"]["rows"][source["row"]][source["figure"]]
            continue
        row = summary_row(report, source)
        assert (cell["value"], cell["low"], cell["high"]) == (row["value"], row["low"], row["high"])
    assert seen > 100


def test_the_summaries_in_the_report_are_the_stock_packages_own(root, reports):
    stock = build_stock_table("comstock", "2025_release_3", "amy2018", "MD", root).in_counties(["24031"])
    own = summarize(stock, by=["heating_fuel"], measures=["floor_area", E_TOTAL, G_TOTAL], resamples=200)
    got = reports["county"].data["summaries"]["commercial"]["heating_fuel"]
    rows = own.table.astype(object)
    assert got["figures"] == rows.where(rows.notna(), None).to_dict(orient="records")
    assert got["notes"] == list(own.notes) and got["method"] == own.method


@pytest.mark.parametrize("kind", KINDS)
def test_every_number_in_the_markdown_is_in_the_json(reports, kind):
    report = reports[kind]
    shown = json.dumps(report.data["sections"], ensure_ascii=False) + report.data["title"]
    for number in re.findall(r"\d[\d,.]*\d|\d", report.markdown):
        assert number in shown, number
    json.dumps(report.data, allow_nan=False)


@pytest.mark.parametrize("kind", KINDS)
def test_a_cell_shows_its_own_values_rounded(reports, kind):
    for _, cell in cells(reports[kind]):
        if cell.get("low") is None or "fixed" in cell["text"] or cell["text"] == "100%":
            continue
        value, low, high = (float(x) for x in re.findall(r"[\d.]+", cell["text"].split("[")[0].replace(",", "")))
        unit = {"GWh": 1e-6, "million ft2": 1e-6, "%": 100}.get(cell["unit"], 1)
        width = (cell["high"] - cell["low"]) * unit
        for shown, true in ((value, cell["value"]), (low, cell["low"]), (high, cell["high"])):
            assert shown == pytest.approx(true * unit, abs=max(width, abs(cell["value"]) * unit * 0.011) + 1e-9)


# --- rounding ----------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "values, shown",
    [
        ((6157.578968,), ("6,160",)),
        ((6157.578968, 5946.97, 6381.1), ("6,160", "5,950", "6,380")),
        ((15.465706, 10.376614, 21.633827), ("15", "10", "22")),  # a wide range: fewer digits
        ((0.075221, 0.020296, 0.153885), ("0.08", "0.02", "0.15")),
        ((37.33, 35.02, 39.56), ("37.3", "35.0", "39.6")),
        ((13.71, 13.71, 13.71), ("13.7", "13.7", "13.7")),
        ((0.4, 0.0, 59.0), ("0.4", "0.0", "59.0")),  # never rounded away to nothing
        ((0.0, 0.0, 0.0), ("0", "0", "0")),
        ((999.6,), ("1,000",)),
    ],
)
def test_figures_are_rounded_together(values, shown):
    assert round_together(*values) == shown


def test_a_figure_without_a_range_gets_fewer_digits():
    assert round_together(0.6912, digits=2) == ("0.69",) and round_together(1234.0, digits=2) == ("1,200",)


# --- warnings and cautions -------------------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["city", "county", "state"])
def test_the_warnings_of_the_place_appear_in_full(reports, kind):
    expected = [w for p in ("resstock", "comstock") for w in warnings_for(p, "MD")]
    assert expected and [w["id"] for w in reports[kind].data["warnings"]] == [w.id for w in expected]
    text = reports[kind].markdown.split("## 2.")[1].split("## 3.")[0]
    assert all(w.text in text for w in expected)
    for w in (*warnings_for("comstock", "VA"), *warnings_for("comstock", "PA")):
        assert w.text not in reports[kind].markdown


def test_a_county_warning_appears_only_for_its_county(root, monkeypatch):
    import microgrid.reports.stock_report as module

    asked = []
    monkeypatch.setattr(
        module, "warnings_for", lambda product, state, county=None: asked.append((product, county)) or []
    )
    report = build_stock_report(root, place="bethesda", **FAST)
    # The city's county, from its tracts; then the state, for the state's totals beside the utility sales.
    assert asked == [("resstock", "24031"), ("comstock", "24031"), ("resstock", None), ("comstock", None)]
    assert report.data["warnings"] == [] and "No warning is on file" in report.markdown
    asked.clear()
    build_stock_report(root, state="MD", **FAST)
    assert asked == [("resstock", None), ("comstock", None)]


def test_what_a_range_means_and_the_gap_to_utility_sales_are_stated(reports):
    text = reports["city"].markdown.split("## 2.")[1].split("## 3.")[0]
    for words in ("not metered", "2018", "does not say how accurate", "s1-6-outside-checks.md", "Completeness was not"):
        assert words in text, words


# --- census and scaling ---------------------------------------------------------------------------------------------


def test_the_census_count_leads_beside_nrels(reports):
    census = reports["city"].data["census"]
    assert (census["total"], census["period"]) == (9000, "2015-2019")
    assert census["nrel_count"] == 40 * 252.5
    assert census["ratio"] == 9000 / (40 * 252.5)
    text = reports["city"].markdown.split("## 3.")[1]
    assert text.index("9,000") < text.index("10,100") and "2015-2019" in text and "0.891" in text


def test_the_vintage_has_no_default_and_must_be_on_disk(root):
    with pytest.raises(TypeError, match="census_vintage"):
        build_stock_report(root, state="MD")
    with pytest.raises(ReferenceDataError, match="2021"):
        build_stock_report(root, state="MD", **FAST | {"census_vintage": 2021})


def test_scaling_is_off_by_default_and_labelled_on_every_affected_table(reports):
    plain, scaled = reports["city"], reports["scaled"]
    assert plain.data["options"]["scale_homes_to_census"] is False
    assert "not rescaled" in plain.markdown and "SCALED" not in plain.markdown
    factor = scaled.data["census"]["ratio"]
    changed = 0
    for (table, a), (after, b) in zip(cells(plain), cells(scaled), strict=True):
        source = a.get("source", {})
        affected = source.get("part") == "homes" and source["figure"] == "total"
        if affected:
            changed += 1
            for end in ("value", "low", "high"):
                assert b[end] == (None if a[end] is None else a[end] * factor)
            assert b["scaled_by"] == factor
            assert any("SCALED" in n for n in after["notes"]), after["title"]
        else:
            assert a == b, table["title"]
    assert changed > 20
    assert scaled.data["summaries"] == plain.data["summaries"]  # the full figures stay NREL's


# --- withheld and marked ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize("kind", KINDS)
def test_the_list_of_withheld_and_marked_figures_is_complete(reports, kind):
    report = reports[kind]
    expected = set()
    for _, cell in cells(report):
        if cell.get("source", {}).get("part") not in ("homes", "commercial"):
            continue
        s = cell["source"]
        row = summary_row(report, s)
        where = (s["part"], s["by"], s["group"], s["figure"], s["measure"])
        if row["range"] != "sampling only":
            expected.add((*where, "no range"))
        if row["carried_by_few_models"]:
            expected.add((*where, "few models"))
        if row["range_too_narrow"]:
            expected.add((*where, "too narrow"))
    listed = {
        (w["part"], w["by"], w["group"], f["figure"], f["measure"], w["kind"])
        for w in report.data["withheld"]
        for f in w["figures"]
    }
    assert listed == expected and expected
    rows = next(b for b in section(report, 6)["blocks"] if b["type"] == "table")["rows"]
    assert len(rows) == len(report.data["withheld"])


def test_marks_use_the_words_of_the_stock_summary(root, reports):
    report = reports["county"]
    stock = build_stock_table("comstock", "2025_release_3", "amy2018", "MD", root).in_counties(["24031"])
    for by in (None, "building_use", "heating_fuel"):
        summary = summarize(stock, by=[by] if by else [], measures=["floor_area", E_TOTAL, G_TOTAL], resamples=200)
        printed = format_summary(summary, stock.provenance)
        entries = [w for w in report.data["withheld"] if (w["part"], w["by"]) == ("commercial", by)]
        assert entries and all(w["reason"] in printed for w in entries), by
    kinds = {w["kind"] for w in report.data["withheld"]}
    assert kinds == {"no range", "few models", "too narrow"}
    warehouse = next(
        c
        for _, c in cells(report)
        if c.get("source", {}).get("group") == "warehouse" and c["source"]["figure"] == "total"
    )
    assert warehouse["text"].endswith(" (no range) [warning 1]")  # Maryland's, about everything commercial
    assert warehouse["text"].split()[0] == round_together(warehouse["value"] / 1e6, digits=2)[0]


def test_a_floor_area_that_cannot_vary_is_called_fixed(reports):
    total = next(c for _, c in cells(reports["county"]) if c.get("source", {}).get("measure") == "floor_area")
    assert "(fixed)" in total["text"]


# --- selection ----------------------------------------------------------------------------------------------------


def test_a_city_is_selected_by_name_and_by_tract(reports):
    selection = reports["city"].data["selection"]
    assert selection["homes"]["rows"] == 40 and selection["homes"]["models"] == 40
    match = selection["commercial"]["tract_match"]
    assert match == {"both": 41, "only_2010": 40, "only_2020": 40, "neither": 75, "missing": 0}
    assert selection["commercial"]["rows"] == 121
    text = reports["city"].markdown.split("## 5.")[1].split("## 6.")[0]
    assert all(words in text for words in ("Bethesda, MD", "both censuses", "41", "Models come from a region"))


def test_a_county_and_a_state(reports):
    county, state = reports["county"].data["selection"], reports["state"].data["selection"]
    assert (county["homes"]["rows"], county["commercial"]["rows"]) == (60, 161)
    assert "24031" in county["homes"]["how"] and "tract_match" not in county["commercial"]
    assert (state["homes"]["rows"], state["commercial"]["rows"]) == (80, 196)
    note = "Models come from a region that can be larger than this place, and many were simulated elsewhere."
    assert all(note in reports[kind].markdown.split("## 5.")[1].split("## 6.")[0] for kind in KINDS)


def test_the_share_of_floor_area_is_in_every_commercial_table(reports):
    tables = [b for b in section(reports["county"], 4)["blocks"] if b["type"] == "table"]
    assert not any("Share" in row[0] for row in tables[0]["rows"])  # of all buildings together it is always 100%
    for t in tables[2:]:  # after all together, and energy by fuel
        shares = [row[2] for row in t["rows"]]
        assert {(c["source"]["figure"], c["source"]["measure"]) for c in shares} == {("share_of_total", "floor_area")}
        assert shares[-1]["text"] == "100%" and shares[-1]["marks"] == []
        assert sum(c["value"] for c in shares[:-1]) == pytest.approx(1)
        assert all("%" in c["text"] for c in shares)
    by_use = [row[2] for row in tables[2]["rows"]]
    assert any("(fixed)" in c["text"] for c in by_use[:-1])


def test_tables_by_heating_fuel_and_system_say_that_their_ranges_are_too_wide(reports):
    for t in (b for b in section(reports["county"], 4)["blocks"] if b["type"] == "table"):
        said = any("too wide, often by 1.5 to 3 times" in n for n in t["notes"])
        assert said is ("heating" in t["title"]), t["title"]
    for t in (b for b in section(reports["county"], 3)["blocks"] if b["type"] == "table"):
        assert not any("too wide" in n for n in t["notes"])


def test_a_city_that_resstock_does_not_name_falls_back_to_its_county(reports):
    report = reports["fallback"]
    assert report.data["selection"]["homes"]["rows"] == 60
    assert report.data["census"]["total"] == 13000  # like with like: the county's homes, not the city's
    assert report.data["census"]["place_total"] == 9000
    for number in (1, 2, 3, 5):
        text = json.dumps(section(report, number))
        assert "CAUTION" in text and "24031" in text, number
    assert "CAUTION" not in reports["city"].markdown


def test_a_tract_list_with_none_of_the_counties_the_citys_homes_are_in_is_refused(root, tmp_path):
    import shutil

    other = tmp_path / "data"
    shutil.copytree(root, other)
    path = other / "outside" / "bethesda.csv"
    path.write_text(path.read_text().replace("24031700101,1,1", "24001000100,1,1\n24031700101,0,0"))
    text = path.read_text().replace("24031700102,1,\n24031700103,,1\n", "")
    path.write_text(text)
    with pytest.raises(ReportError, match="do not belong together.*24031.*bethesda.csv.*24001"):
        build_stock_report(other, place="bethesda", **FAST)


@pytest.mark.parametrize(
    "asked, error, match",
    [
        ({}, ReportError, "place or a state"),
        ({"place": "bethesda", "state": "MD"}, ReportError, "place or a state"),
        ({"place": "atlantis"}, ReportError, "atlantis.*bethesda"),
        ({"place": "across"}, ReportError, "more than one state"),
        ({"state": "VA"}, StockError, "VA"),
        ({"state": "Maryland"}, ReportError, "Maryland"),
    ],
)
def test_a_wrong_request_is_refused(root, asked, error, match):
    with pytest.raises(error, match=match):
        build_stock_report(root, **asked, **FAST)


# --- provenance and repeatability -------------------------------------------------------------------------------------


def test_provenance_is_stated(reports):
    text = reports["city"].markdown.split("## 7.")[1]
    for words in ("2025_release_1", "2025_release_3", "amy2018", "20261224", "whole models", "models within strata"):
        assert words in text, words
    assert text.index("models within strata") < text.index("A stratum (plural strata) is the pool")
    assert "acsdt5y2019-b25001.dat" in text
    provenance = reports["city"].data["provenance"]
    assert all(len(f["sha256"]) == 64 for p in ("homes", "commercial") for f in provenance[p]["files"])
    assert all(len(f["sha256"]) == 64 for f in provenance["census"]["files"])


def test_the_same_seed_gives_the_same_report_but_for_the_date(root, reports):
    again = build_stock_report(root, place="bethesda", **FAST)
    assert again.markdown == reports["city"].markdown
    assert json.dumps(again.data) == json.dumps(reports["city"].data)
    later = build_stock_report(root, place="bethesda", **FAST | {"date": datetime.date(2027, 1, 5)})
    differ = [
        (a, b)
        for a, b in zip(reports["city"].markdown.splitlines(), later.markdown.splitlines(), strict=True)
        if a != b
    ]
    assert len(differ) == 1 and "2027-01-05" in differ[0][1]
    other = build_stock_report(root, place="bethesda", **FAST, seed=5)
    assert other.markdown != reports["city"].markdown


def test_outside_text_cannot_break_the_markdown(root, tmp_path):
    import shutil

    other = tmp_path / "data"
    shutil.copytree(root, other)
    path = other / "outside" / "places.yaml"
    path.write_text(path.read_text().replace("Montgomery County, MD", "A | B <i>C*"))
    report = build_stock_report(other, place="montgomery", **FAST)
    assert report.markdown.splitlines()[0] == r"# Building stock report: A \| B \<i>C\*"
    assert "<data root>" not in report.markdown.replace(r"\<data root>", "")
