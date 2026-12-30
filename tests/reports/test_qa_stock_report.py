"""Independent review of story S1-7. Findings: docs/validation/s1-7-report-review.md.

The first group fails until the defect named D1 to D6 there is mended. The rest covers what had no test. The expected
figures are added up here from the rows as written, not with ``microgrid.stock``.
"""

from __future__ import annotations

import dataclasses
import datetime
import json
import shutil

import pandas as pd
import pytest

from microgrid.reference import ReferenceDataError, data_warnings
from microgrid.reports import build_stock_report
from microgrid.reports.__main__ import main
from microgrid.stock import StockError
from tests.reports.helpers import ALLEGANY, ELEC, GAS, MONTGOMERY, write_data
from tests.stock.helpers import state_folder

FAST = {"census_vintage": 2019, "resamples": 200, "date": datetime.date(2026, 12, 24)}
E_TOTAL, G_TOTAL = "annual_energy.electricity.total", "annual_energy.natural_gas.total"
MORE_PLACES = """
  - {key: both, name: "Montgomery and Allegany, MD", counties: ["24031", "24001"]}
  - {key: misspelt, name: "City of Bethesda", census_place: "2407125", tract_file: outside/bethesda.csv}
  - {key: elsewhere, name: "Bethesda, MD", census_place: "2407125", tract_file: outside/elsewhere.csv}
"""


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    folder = tmp_path_factory.mktemp("qa") / "data"
    write_data(folder)
    places = folder / "outside" / "places.yaml"
    places.write_text(places.read_text().rstrip() + MORE_PLACES)
    (folder / "outside" / "elsewhere.csv").write_text("tract_geoid,land_share_2010,land_share_2020\n24031999999,1,1\n")
    return folder


@pytest.fixture(scope="module")
def city(root):
    return build_stock_report(root, place="bethesda", **FAST)


def section(report, number):
    return report.markdown.split(f"\n## {number}. ")[1].split("\n## ")[0]


def value(report, part, figure, measure):
    rows = report.data["summaries"][part]["all"]["figures"]
    return next(r["value"] for r in rows if (r["figure"], r["measure"]) == (figure, measure))


def raw(root, product):
    files = sorted(state_folder(root, product).rglob("*.parquet"))
    return pd.concat([pd.read_parquet(f, partitioning=None) for f in files], ignore_index=True)


# --- defects: these fail until they are mended ----------------------------------------------------------------------


@pytest.mark.parametrize("number", [1, 4])
def test_d1_a_warning_stands_where_the_figures_it_is_about_are(city, number):
    """The Maryland totals are "low, and we do not know why". Someone who reads the headline or section 4 must see it."""
    assert "WARNING" in section(city, 2)
    assert "WARNING" in section(city, number)


def test_d2_the_report_says_that_other_fuels_are_left_out(city):
    """It promises "the energy they use in a year" and gives electricity and gas only."""
    text = (section(city, 1) + section(city, 2)).lower().split("words used in this report")[0]
    assert all(words in text for words in ("fuel oil", "propane", "district"))


def test_d3_the_headline_says_which_count_of_homes_its_electricity_is_for(city):
    """Census homes stand above electricity for NREL's homes; one divided by the other is not the energy per home."""
    assert "NREL's count of homes" in section(city, 1)


def test_d4_a_name_that_is_not_as_nrel_writes_it_is_not_reported_as_a_city_nrel_does_not_name(root):
    """NREL names "Bethesda, MD". The entry says "City of Bethesda", so the name as looked up must be in question."""
    report = build_stock_report(root, place="misspelt", **FAST)
    assert "CAUTION" in section(report, 1)
    assert "places.yaml" in section(report, 1)


def test_d5_the_note_on_counts_stands_with_the_building_counts(city):
    """The range of a building count can be far too narrow. The table that shows it must say so."""
    blocks = next(s for s in city.data["sections"] if s["title"].startswith("4."))["blocks"]
    table = next(b for b in blocks if b.get("title") == "Commercial buildings by building use")
    assert any("too narrow" in note for note in table["notes"])


def test_d6_no_note_is_about_something_the_report_does_not_show(city):
    assert "Models carrying the figure" not in city.markdown  # no such column
    assert "floor_area" not in section(city, 3)  # no floor area of homes


# --- coverage: figures against the rows themselves ------------------------------------------------------------------


@pytest.mark.parametrize("place, counties", [("both", (MONTGOMERY, ALLEGANY)), ("montgomery", (MONTGOMERY,))])
def test_a_place_of_counties_counts_each_row_once(root, place, counties):
    report = build_stock_report(root, place=place, **FAST)
    homes, shops = raw(root, "resstock"), raw(root, "comstock")
    homes = homes[homes["in.county_and_puma"].str[:8].isin(counties)]
    shops = shops[shops["in.nhgis_county_gisjoin"].isin(counties)]
    for part, rows in (("homes", homes), ("commercial", shops)):
        assert report.data["selection"][part]["rows"] == len(rows)
        assert value(report, part, "count", None) == pytest.approx(rows["weight"].sum(), rel=1e-12)
        for field, measure in ((ELEC, E_TOTAL), (GAS, G_TOTAL)):
            assert value(report, part, "total", measure) == pytest.approx((rows["weight"] * rows[field]).sum())
    assert report.data["census"]["total"] == (20000 if place == "both" else 13000)


def test_a_citys_commercial_rows_are_those_of_either_census_once(root, city):
    shops = raw(root, "comstock")
    shops = shops[shops["in.nhgis_tract_gisjoin"].str[-6:].isin(["700101", "700102", "700103"])]
    assert city.data["selection"]["commercial"]["rows"] == len(shops)
    assert value(city, "commercial", "total", E_TOTAL) == pytest.approx((shops["weight"] * shops[ELEC]).sum())
    match = city.data["selection"]["commercial"]["tract_match"]
    assert sum(match.values()) == city.data["selection"]["commercial"]["rows_of_state"]


def test_scaling_in_a_city_that_falls_back_uses_the_countys_homes(root):
    plain = build_stock_report(root, place="nowhere", **FAST)
    scaled = build_stock_report(root, place="nowhere", scale_homes_to_census=True, **FAST)
    ratio = 13000 / value(plain, "homes", "count", None)  # the county's census count, not the city's
    cells = [r[1] for r in scaled.data["sections"][0]["blocks"][-1]["rows"]]
    before = [r[1] for r in plain.data["sections"][0]["blocks"][-1]["rows"]]
    assert cells[1]["value"] == pytest.approx(before[1]["value"] * ratio)
    assert (cells[0], cells[2], cells[3]) == (before[0], before[2], before[3])


# --- coverage: warnings by county ------------------------------------------------------------------------------------


def test_a_warning_about_one_county_appears_for_it_and_its_state_only(root, monkeypatch):
    richmond = next(w for w in data_warnings.load_warnings() if w.county == "51760")
    here = dataclasses.replace(richmond, state="MD", county="24001")
    monkeypatch.setattr(data_warnings, "_shipped", lambda: (here,))
    for asked, expected in (
        ({"state": "MD"}, True),
        ({"place": "both"}, True),
        ({"place": "montgomery"}, False),
        ({"place": "bethesda"}, False),
    ):
        report = build_stock_report(root, **asked, **FAST)
        assert (here.text in section(report, 2)) is expected, asked
        assert ("No warning is on file" in report.markdown) is not expected


# --- coverage: refusals ---------------------------------------------------------------------------------------------


def test_a_tract_list_that_matches_no_building_is_refused(root):
    with pytest.raises(StockError, match="no rows are left.*Bethesda"):
        build_stock_report(root, place="elsewhere", **FAST)


@pytest.mark.parametrize(
    "gone, where, match",
    [
        ("outside/places.yaml", ("--place", "bethesda"), "places.yaml"),
        ("outside/bethesda.csv", ("--place", "bethesda"), "bethesda.csv"),
        ("outside/census/acsdt5y2019-b25001.dat", ("--state", "MD"), "b25001.dat"),
    ],
)
def test_a_missing_file_is_named_and_nothing_is_written(root, tmp_path, capsys, gone, where, match):
    other, out = tmp_path / "data", tmp_path / "out"
    shutil.copytree(root, other)
    (other / gone).unlink()
    out.mkdir()
    asked = [*where, "--census-vintage", "2015-2019", "--data-root", str(other), "--out", str(out / "r.md")]
    assert main(["stock", *asked]) == 2
    err = capsys.readouterr().err
    assert err.startswith("error: ") and err.count("\n") == 1 and match in err
    assert not list(out.iterdir())


def test_a_state_needs_no_places_file(root, tmp_path):
    other = tmp_path / "data"
    shutil.copytree(root, other)
    (other / "outside" / "places.yaml").unlink()
    assert build_stock_report(other, state="MD", **FAST).data["census"]["total"] == 20000


@pytest.mark.parametrize("product", ["resstock", "comstock"])
def test_a_product_that_was_not_downloaded_stops_the_report(root, tmp_path, product):
    other = tmp_path / "data"
    shutil.copytree(root, other)
    shutil.rmtree(state_folder(other, product))
    with pytest.raises(StockError, match=f"{product}.*missing"):
        build_stock_report(other, state="MD", **FAST)


def test_a_vintage_that_is_not_on_disk_is_never_replaced_by_another(root):
    with pytest.raises(ReferenceDataError, match="2022.*acsdt5y2022-b25001"):
        build_stock_report(root, place="bethesda", **FAST | {"census_vintage": 2022})


def test_the_data_folder_is_left_as_it_was(root):
    before = {p: (p.stat().st_mtime_ns, p.stat().st_size) for p in root.rglob("*")}
    build_stock_report(root, place="bethesda", **FAST)
    assert {p: (p.stat().st_mtime_ns, p.stat().st_size) for p in root.rglob("*")} == before


def test_the_json_is_plain_json(city):
    assert json.loads(json.dumps(city.data, allow_nan=False))["title"] == "Building stock report: Bethesda, MD"
