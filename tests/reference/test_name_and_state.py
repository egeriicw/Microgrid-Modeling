"""What a place's name says: the state it gives, and the part that can be a city's (S1-16)."""

from __future__ import annotations

import pytest

from microgrid.reference import ReferenceDataError, city_in_name, load_places, state_in_name


@pytest.mark.parametrize(
    ("name", "state"),
    [
        ("Cleveland, OH", "OH"),
        ("Cleveland, Ohio", "OH"),
        ("OH, Cleveland", "OH"),
        ("Cleveland OH", "OH"),
        ("Washington, D.C.", "DC"),
        ("Washington, Allegheny County, PA", "PA"),
        ("New York, New York", "NY"),
        ("Cuyahoga County Ohio", "OH"),
        ("Port Washington", None),
        ("Kansas City", None),
        ("Indiana, Indiana County", None),
        ("Montgomery and Allegany", None),
        ("Ohio", None),
        ("Working in", None),
    ],
)
def test_the_state_a_name_gives(name, state):
    assert state_in_name(name) == state


@pytest.mark.parametrize(
    ("name", "city"),
    [
        ("Cleveland, OH", "Cleveland"),
        ("OH, Cleveland", "Cleveland"),
        ("Cleveland, Cuyahoga County, OH", "Cleveland"),
        ("Cleveland (Cuyahoga County), Ohio", "Cleveland"),
        ("St. Mary's, OH", "St. Mary's"),
        ("Cañon City, OH", "Cañon City"),
        ("Cuyahoga County, OH", None),
        ("Cuyahoga and Lorain Counties", None),
        ("Ohio", None),
        ("Service area <3>", None),
    ],
)
def test_the_part_of_a_name_that_can_be_a_citys(name, city):
    assert city_in_name(name, "OH") == city


ENTRY = 'version: 1\nplaces: [{key: a, name: "Fairfax, VA", %s}]'


def test_a_place_can_state_that_it_is_the_whole_of_its_counties(tmp_path):
    path = tmp_path / "p.yaml"
    path.write_text(ENTRY % 'counties: ["51059"], whole_counties: true')
    assert load_places(tmp_path, path)["a"].whole_counties is True
    path.write_text(ENTRY % 'counties: ["51059"]')
    assert load_places(tmp_path, path)["a"].whole_counties is False


@pytest.mark.parametrize(
    "keys",
    [
        'counties: ["51059"], whole_counties: false',
        'counties: ["51059"], whole_counties: "yes"',
        'census_place: "5126496", tract_file: t.csv, whole_counties: true',
    ],
)
def test_a_statement_that_says_nothing_is_refused(tmp_path, keys):
    (tmp_path / "p.yaml").write_text(ENTRY % keys)
    with pytest.raises(ReferenceDataError, match="whole_counties"):
        load_places(tmp_path, tmp_path / "p.yaml")
