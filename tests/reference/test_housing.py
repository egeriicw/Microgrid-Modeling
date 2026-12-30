from __future__ import annotations

import hashlib

import pytest

from microgrid.reference import MissingFileError, ReferenceDataError, housing_units, load_places
from tests.reference.helpers import write_lookup, write_places, write_sequence, write_table

OH, CITY, A, B = "0400000US39", "1600000US3916000", "0500000US39035", "0500000US39001"


OTHERS = {"B25024": [8, 5, 3], "B25034": [8, 1, 7]}


def _full(root, vintage=2019):
    write_table(root, vintage, "B25001", {OH: [100], CITY: [20], A: [60], B: [40]})
    write_table(root, vintage, "B25002", {OH: [100, 90, 10], CITY: [20, 15, 5], A: [60, 50, 10], B: [40, 40, 0]})
    write_table(root, vintage, "B25024", {OH: [100, 70, 30], CITY: [20, 5, 15], A: [60, 40, 20], B: [40, 30, 10]})
    write_lookup(root, vintage)


@pytest.mark.parametrize(("place", "total", "occupied"), [("OH", 100, 90), ("39035", 60, 50), ("3916000", 20, 15)])
def test_state_county_and_census_place(tmp_path, place, total, occupied):
    _full(tmp_path)
    got = housing_units(place, tmp_path, vintage=2019)
    assert (got.total, got.occupied, got.vintage, got.period) == (total, occupied, 2019, "2015-2019")


def test_breakdowns_use_the_census_labels(tmp_path):
    _full(tmp_path)
    got = housing_units("39035", tmp_path, vintage=2019)
    assert got.units_in_structure == {"1, detached": 40, "2": 20}
    assert got.year_built is None and got.heating_fuel is None
    assert any("acsdt5y2019-b25034.dat" in m for m in got.missing)
    assert any("20195oh" in m and "B25040" in m for m in got.missing)


def test_provenance_names_every_file_with_its_checksum(tmp_path):
    _full(tmp_path)
    sources = {(s.table, s.path): s.sha256 for s in housing_units("OH", tmp_path, vintage=2019).sources}
    path = "outside/census/acsdt5y2019-b25001.dat"
    assert sources["B25001", path] == hashlib.sha256((tmp_path / path).read_bytes()).hexdigest()
    assert ("B25024", "outside/census/acs2019_5yr_seq_lookup.txt") in sources  # the labels come from it


def test_a_place_of_several_counties_is_their_sum(tmp_path):
    _full(tmp_path)
    write_places(tmp_path)
    places = load_places(tmp_path)
    got = housing_units(places["two"], tmp_path, vintage=2019)
    assert (got.place, got.total, got.occupied) == ("Two Counties", 100, 90)
    assert got.units_in_structure == {"1, detached": 70, "2": 30}
    assert housing_units(places["city"], tmp_path, vintage=2019).total == 20


def test_older_by_state_files(tmp_path):
    tables = OTHERS | {"B25001": [8], "B25002": [8, 6, 2], "B25040": [6, 4, 2]}
    write_sequence(tmp_path, 2016, "oh", {"05000US39035": tables})
    got = housing_units("39035", tmp_path, vintage=2016)
    assert (got.total, got.occupied, got.heating_fuel) == (8, 6, {"Utility gas": 4, "Electricity": 2})
    assert {s.path.rsplit("/", 1)[1] for s in got.sources if s.table == "B25001"} == {
        "20165oh0007000.zip",
        "g20165oh.csv",
        "acs2016_5yr_seq_lookup.txt",
    }


def test_only_the_total_is_on_disk(tmp_path):
    write_table(tmp_path, 2021, "B25001", {OH: [110]})
    got = housing_units("OH", tmp_path, vintage=2021)
    assert got.total == 110 and got.occupied is None
    assert any("acsdt5y2021-b25002.dat" in m and "https://" in m for m in got.missing)


def test_refuses_what_is_not_on_disk(tmp_path):
    _full(tmp_path)
    with pytest.raises(MissingFileError, match=r"acsdt5y2020-b25001\.dat"):
        housing_units("OH", tmp_path, vintage=2020)
    with pytest.raises(ReferenceDataError, match="0500000US39999.*acsdt5y2019-b25001.dat"):
        housing_units("39999", tmp_path, vintage=2019)
    write_sequence(tmp_path, 2016, "oh", {OH: {"B25001": [1]}})
    with pytest.raises(MissingFileError, match="20165pa0007000.zip"):
        housing_units("PA", tmp_path, vintage=2016)


@pytest.mark.parametrize("place", ["Ohio", "ZZ", "390", "99035", "9916000", "cleveland", "oh", "٣٩٠٣٥"])
def test_refuses_a_code_it_cannot_read(tmp_path, place):
    with pytest.raises(ReferenceDataError, match="place"):
        housing_units(place, tmp_path, vintage=2019)


@pytest.mark.parametrize(
    ("occupancy", "message"),
    [
        ([60, 50, 11], "do not add up"),
        ([61, 50, 11], "B25001"),
        ([60, -666666666, 10], "not a count"),
        ([60, "", 10], "B25002|b25002"),
    ],
)
def test_refuses_figures_that_contradict_each_other(tmp_path, occupancy, message):
    _full(tmp_path)
    write_table(tmp_path, 2019, "B25002", {A: occupancy})
    with pytest.raises(ReferenceDataError, match=message):
        housing_units("39035", tmp_path, vintage=2019)


def test_heating_fuel_must_total_the_occupied_homes(tmp_path):
    tables = OTHERS | {"B25001": [8], "B25002": [8, 6, 2], "B25040": [7, 4, 3]}
    write_sequence(tmp_path, 2016, "oh", {"05000US39035": tables})
    with pytest.raises(ReferenceDataError, match="B25040"):
        housing_units("39035", tmp_path, vintage=2016)


def test_labels_that_do_not_fit_the_table_are_refused(tmp_path):
    _full(tmp_path)
    lookup = write_lookup(tmp_path, 2019)
    lookup.write_text("\n".join(line for line in lookup.read_text().splitlines() if '"2"' not in line))
    with pytest.raises(ReferenceDataError, match="labels"):
        housing_units("OH", tmp_path, vintage=2019)
