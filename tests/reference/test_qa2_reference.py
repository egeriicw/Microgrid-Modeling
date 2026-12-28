"""Second review of S1-7's fixes: the register of warnings, place names. Tests marked DEFECT fail until fixed."""

from __future__ import annotations

import pytest

from microgrid.reference import close_place_names, find_place_name, load_warnings

OHIO = ["Cleveland, OH", "Cleveland Heights, OH", "Columbus, OH", "Grove City, OH", "Hamilton, OH", "Parma, OH"]


def test_a_doubt_about_comstocks_floor_area_is_also_one_about_its_energy() -> None:
    """DEFECT: ComStock's energy is floor area times energy per square foot. Richmond's floor area is marked (815 ft2 a
    resident, middle value 185), its electricity is not, though that is 11,700 kWh a resident against 4,600 in Virginia.
    """
    energy = "annual_energy.electricity.total"
    area = [w for w in load_warnings() if w.product == "comstock" and w.touches(measure="floor_area")]
    assert len(area) == 3
    assert [w.id for w in area if not w.touches(measure=energy)] == []


def test_the_closest_names_have_the_city_itself_when_the_county_was_written_too() -> None:
    """DEFECT: for this name the report offers only Cleveland Heights, another city."""
    assert "Cleveland, OH" in close_place_names("Cleveland, Cuyahoga County, OH", "OH", OHIO)


@pytest.mark.parametrize(
    "written",
    [
        "Cleveland, TN",
        "Cleveland, Tennessee",
        "East Cleveland",
        "Cleveland Hts, OH",
        "Clevland, OH",
        "Hamilton Township",
    ]
    + ["Union City, OH", "Ohio", "", "Cleveland, OH, USA", "Hamilton County, OH", "Grove, OH", "Heights, OH"],
)
def test_nothing_but_the_same_name_matches(written) -> None:
    assert find_place_name(written, "OH", OHIO) is None


@pytest.mark.parametrize(
    "written", ["Cleveland\u00a0, OH", "CLEVELAND,OH", "city of cleveland, ohio", "Cleveland city"]
)
def test_other_forms_of_the_same_name_match(written) -> None:
    assert find_place_name(written, "OH", OHIO) == "Cleveland, OH"
