"""A place's name and its area must belong together (review D1, S1-16). Made-up data."""

from __future__ import annotations

import shutil

import pandas as pd
import pytest

from microgrid.reports import ReportError, build_stock_report
from tests.reports.helpers import write_data
from tests.reports.test_stock_report import FAST, section
from tests.stock.helpers import record

PLACES = {
    "abroad": '"Cleveland, OH", counties: ["24031"]',
    "abroad-reversed": '"OH, Cleveland", counties: ["24031"]',
    "abroad-spelled": '"Cleveland, Ohio", counties: ["24031"]',
    "county-abroad": '"Montgomery County, OH", counties: ["24031"]',
    "tracts-abroad": '"Bethesda, OH", census_place: "2407125", tract_file: outside/bethesda.csv',
    "stated-abroad": '"Cleveland, OH", counties: ["24031"], whole_counties: true',
    "elsewhere": '"Cumberland, MD", counties: ["24031"], whole_counties: true',
    "elsewhere-with-county": '"Cumberland, Montgomery County, MD", counties: ["24031"]',
    "town": '"Gaithersburg, MD", counties: ["24031"]',
    "town-bare": '"Gaithersburg", counties: ["24031"]',
    "stated": '"Gaithersburg, MD", counties: ["24031"], whole_counties: true',
    "city-in-county": '"Bethesda, MD", counties: ["24031"]',
    "several": '"The hills", counties: ["24031", "24001"]',
    "state": '"Maryland", counties: ["24031", "24001"]',
    "county": '"Montgomery County, Maryland", counties: ["24031"]',
}


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    folder = tmp_path_factory.mktemp("fit") / "data"
    write_data(folder)
    places = folder / "outside" / "places.yaml"
    more = [f"  - {{key: {key}, name: {rest}}}" for key, rest in PLACES.items()]
    places.write_text("\n".join([places.read_text().rstrip(), *more]) + "\n")
    return folder


def report(root, place):
    return build_stock_report(root, place=place, **FAST)


@pytest.mark.parametrize(
    ("place", "words"),
    [
        ("abroad", ["place in OH", "in MD", "24031"]),
        ("abroad-reversed", ["place in OH"]),
        ("abroad-spelled", ["place in OH"]),
        ("county-abroad", ["place in OH"]),
        ("tracts-abroad", ["place in OH", "2407125"]),
        ("stated-abroad", ["place in OH"]),
        ("elsewhere", ["do not belong together", "24001"]),
        ("elsewhere-with-county", ["do not belong together", "24001"]),
        ("town", ["Gaithersburg County, MD", "whole_counties: true", "tract_file"]),
        ("town-bare", ["whole_counties: true"]),
    ],
)
def test_a_name_that_does_not_fit_its_area_is_refused(root, place, words):
    with pytest.raises(ReportError) as refused:
        report(root, place)
    assert all(w in str(refused.value) for w in [*words, "outside/places.yaml"]), refused.value


@pytest.mark.parametrize(
    ("place", "words"),
    [
        ("stated", "is defined as the whole of its counties, so every figure is for all of census county 24031."),
        ("city-in-county", "not for the city alone. 67% of the homes NREL has there are in Bethesda, MD."),
        ("several", "is not the name of a city or town in ResStock"),
    ],
)
def test_a_name_that_could_mislead_has_a_caution_in_every_section_with_figures(root, place, words):
    made = report(root, place)
    for number in (1, 2, 3, 4, 5):
        found = [b["text"] for b in section(made, number)["blocks"] if b["type"] == "text"]
        assert sum(t.startswith("CAUTION") and words in t for t in found) == 1, number


@pytest.mark.parametrize("place", ["state", "county"])
def test_a_name_that_says_what_the_area_is_has_none(root, place):
    assert "CAUTION" not in report(root, place).markdown


def test_a_city_with_only_a_small_part_of_its_counties_is_refused(root, tmp_path):
    folder = tmp_path / "data"
    shutil.copytree(root, folder)
    (homes,) = (folder / "oedi").rglob("MD_upgrade0.parquet")
    df = pd.read_parquet(homes)
    df.loc[[45, 70, 71], "in.city"] = "MD, Frostburg"  # one home in Montgomery, two in Allegany
    df.to_parquet(homes, index=False)
    record(folder)
    places = folder / "outside" / "places.yaml"
    places.write_text(places.read_text() + '  - {key: part, name: "Frostburg, MD", counties: ["24031"]}\n')
    with pytest.raises(ReportError, match="mostly in census county 24001, 24031"):
        report(folder, "part")
