from __future__ import annotations

import re
from pathlib import Path

import pytest

from microgrid.reference import (
    MissingFileError,
    Place,
    ReferenceDataError,
    close_place_names,
    find_place_name,
    load_places,
    tracts_for,
)
from tests.reference.helpers import PAIRS, write_city, write_places, write_relationship

DOC = Path(__file__).parents[2] / "docs/reference/reference-data.md"


def test_load_places(tmp_path):
    write_places(tmp_path)
    places = load_places(tmp_path)
    assert list(places) == ["city", "county", "two"]
    assert places["two"] == Place("two", "Two Counties", counties=("39035", "39001"))
    assert places["city"] == Place("city", "City, OH", census_place="3916000", tract_file="outside/city.csv")


def test_city_tracts_come_from_its_file_half_inside_or_more(tmp_path):
    write_places(tmp_path)
    write_city(tmp_path)
    got = tracts_for(load_places(tmp_path)["city"], tmp_path)
    assert got.in_2010 == {"39035000100", "39035000200"}
    assert got.in_2020 == {"39035000100", "39035000201"}


def test_county_tracts_come_from_the_relationship_file(tmp_path):
    write_places(tmp_path)
    write_relationship(tmp_path, PAIRS)
    places = load_places(tmp_path)
    got = tracts_for(places["county"], tmp_path)
    assert got.in_2010 == {"39035000100", "39035000200"}
    assert got.in_2020 == {"39035000100", "39035000201", "39035000202"}
    assert "39001000900" in tracts_for(places["two"], tmp_path).in_2010
    with pytest.raises(ReferenceDataError, match="39999"):
        tracts_for(Place("x", "X", counties=("39035", "39999")), tmp_path)


def test_missing_files_are_named(tmp_path):
    with pytest.raises(MissingFileError, match="places.yaml"):
        load_places(tmp_path)
    write_places(tmp_path)
    with pytest.raises(MissingFileError, match="city.csv"):
        tracts_for(load_places(tmp_path)["city"], tmp_path)


def test_a_definitions_file_elsewhere(tmp_path):
    (tmp_path / "mine.yaml").write_text('version: 1\nplaces: [{key: dc, name: DC, counties: ["11001"]}]')
    assert load_places(tmp_path, tmp_path / "mine.yaml")["dc"].counties == ("11001",)


@pytest.mark.parametrize(
    ("entry", "message"),
    [
        ('{key: a, name: A, counties: ["39035"], colour: red}', "colour"),
        ("{key: a, name: A}", "counties"),
        ('{key: a, name: A, counties: ["39035"], census_place: "3916000", tract_file: t.csv}', "not both"),
        ('{key: a, name: A, census_place: "3916000"}', "tract_file"),
        ('{key: a, name: A, counties: ["39035"], tract_file: t.csv}', "tract_file"),
        ("{key: a, name: A, counties: [39035]}", "quotes"),
        ("{key: a, name: A, counties: []}", "counties"),
        ('{key: a, name: A, counties: ["39035", "39035"]}', "twice"),
        ('{key: a, name: A, counties: ["99035"]}', "99035"),
        ('{key: a, name: A, census_place: "16000", tract_file: t.csv}', "seven digits"),
        ('{key: a, name: A, census_place: "3916000", tract_file: ../t.csv}', "data root"),
        ('{key: a, name: A, census_place: "3916000", tract_file: /etc/t.csv}', "data root"),
        ('{key: "A b", name: A, counties: ["39035"]}', "key"),
        ('{key: a, name: " ", counties: ["39035"]}', "name"),
        ('{key: a, key: b, name: A, counties: ["39035"]}', "written twice"),
        ('{key: a, name: A, counties: ["39035"]}, {key: a, name: B, counties: ["39035"]}', "'a'"),
    ],
)
def test_bad_definitions_are_refused(tmp_path, entry, message):
    write_places(tmp_path, f"version: 1\nplaces: [{entry}]\n")
    with pytest.raises(ReferenceDataError, match=re.escape(message)):
        load_places(tmp_path)


@pytest.mark.parametrize(
    "text",
    ["", "[]", "version: 2\nplaces: []", "version: 1", "version: 1\nplaces: []", "a: [", "version: 1\nplaces: {}"],
)
def test_bad_files_are_refused(tmp_path, text):
    write_places(tmp_path, text)
    with pytest.raises(ReferenceDataError, match="places.yaml"):
        load_places(tmp_path)


HEAD = "tract_geoid,land_share_2010,land_share_2020\n"


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("tract_geoid,land_share_2010\n39035000100,1\n", "land_share_2020"),
        (HEAD + "39035000100,1,1\n39035000100,1,1\n", "twice"),
        (HEAD + "G3900350000100,1,1\n", "eleven digits"),
        (HEAD + "42101000100,1,1\n", "42101000100"),
        (HEAD + "39035000100,,\n", "39035000100"),
        (HEAD + "39035000100,1.2,1\n", "between 0 and 1"),
        (HEAD + "39035000100,yes,1\n", "between 0 and 1"),
        (HEAD + "39035000100,1,0.1\n", "2020"),
    ],
)
def test_bad_tract_lists_are_refused(tmp_path, text, message):
    write_places(tmp_path)
    write_city(tmp_path, text)
    with pytest.raises(ReferenceDataError, match=message):
        tracts_for(load_places(tmp_path)["city"], tmp_path)


def test_the_example_in_the_documentation_loads(tmp_path):
    example = re.search(r"```yaml\n(# outside/places\.yaml\n.*?)```", DOC.read_text(), re.S)
    assert example
    write_places(tmp_path, example.group(1))
    places = load_places(tmp_path)
    assert {p.counties for p in places.values() if p.counties} == {
        ("11001",),
        ("42101",),
        ("51760",),
        ("51510",),
        ("39035",),
    }
    assert places["cleveland"].tract_file == "outside/cleveland_tracts.csv"


# --- a city's name as NREL writes it ---------------------------------------------------------------------------------

OHIO = ["Cleveland, OH", "Cleveland Heights, OH", "Grove City, OH", "Delaware, OH", "Newark, OH", "Parma, OH"]


@pytest.mark.parametrize(
    "written",
    ["Cleveland, OH", "cleveland, oh", "CLEVELAND,OH", " Cleveland  ,  OH ", "Cleveland", "Cleveland OH"]
    + ["Cleveland, Ohio", "OH, Cleveland", "City of Cleveland", "City of Cleveland, OH", "Cleveland city, Ohio"],
)
def test_a_name_that_differs_only_in_form_is_found(written):
    assert find_place_name(written, "OH", OHIO) == "Cleveland, OH"


@pytest.mark.parametrize(
    "written, state, known, found",
    [
        ("Grove City", "OH", OHIO, "Grove City, OH"),  # its "City" is part of the name
        ("Grove City city, Ohio", "OH", OHIO, "Grove City, OH"),
        ("Cleveland-Heights", "OH", OHIO, "Cleveland Heights, OH"),
        ("St Louis, MO", "MO", ["St. Louis, MO"], "St. Louis, MO"),
        ("Washington, D.C.", "DC", ["Washington, DC"], "Washington, DC"),
        ("New York", "NY", ["New York, NY"], "New York, NY"),
    ],
)
def test_more_differences_in_form(written, state, known, found):
    assert find_place_name(written, state, known) == found


@pytest.mark.parametrize(
    "written", ["Grove, OH", "East Cleveland, OH", "Clevland, OH", "Cleveland, TN", "Delaware County, OH", "Ohio", ""]
)
def test_another_place_or_a_misspelling_is_never_matched(written):
    assert find_place_name(written, "OH", OHIO) is None


def test_a_name_that_fits_two_is_refused_with_both():
    with pytest.raises(ReferenceDataError, match=r"St Paul, MN.*St\. Paul, MN"):
        find_place_name("st paul", "MN", ["St. Paul, MN", "St Paul, MN"])


def test_close_names_are_listed_the_closest_first():
    assert close_place_names("Clevland", "OH", OHIO)[0] == "Cleveland, OH"
    assert close_place_names("Zzyzx, OH", "OH", OHIO) == []


@pytest.mark.parametrize(
    ("written", "first"),
    [
        ("Cleveland, Cuyahoga County, OH", "Cleveland, OH"),
        ("Cleveland (Cuyahoga County)", "Cleveland, OH"),
        ("Cuyahoga County, Cleveland, Ohio", "Cleveland, OH"),
        ("Cleveland Heights, Cuyahoga County", "Cleveland Heights, OH"),
        ("Grove City, Franklin County, OH", "Grove City, OH"),
        ("City of Cleveland, Cuyahoga County, OH", "Cleveland, OH"),
    ],
)
def test_a_name_with_its_county_suggests_the_city_first_and_never_matches(written, first):
    known = [*OHIO, "Cleveland Heights, OH", "Grove City, OH", "Columbus, OH"]
    close = close_place_names(written, "OH", known)
    assert close[0] == first and len(close) == len(set(close)) <= 5
    assert find_place_name(written, "OH", known) is None
