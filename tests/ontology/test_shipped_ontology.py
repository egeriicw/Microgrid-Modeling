"""Contract for the shipped ontology version 1 (docs/stage-1-design.md section 4)."""

from __future__ import annotations

import tomllib
from collections import Counter
from pathlib import Path

import pytest

from microgrid.ontology import load_ontology

REPO = Path(__file__).resolve().parents[2]
ONT = load_ontology()

EXPECTED = {
    "model_id": "text",
    "sector": "category",
    "building_use": "category",
    "floor_area": "number",
    "dwelling_units": "integer",
    "stories": "integer",
    "year_built": "integer",
    "vintage": "category",
    "heating_fuel": "category",
    "heating_system": "category",
    "cooling_system": "category",
    "water_heating_fuel": "category",
    "tenure": "category",
    "location_state": "code",
    "location_county": "code",
    "location_puma": "code",
    "location_tract": "code",
    "location_place": "text",
    "weight": "number",
}


def test_concepts_and_types():
    assert {c.key: c.dtype for c in ONT.concepts} == EXPECTED
    assert ONT.concept("floor_area").unit == "ft2"


@pytest.mark.parametrize("key", ["heating_fuel", "water_heating_fuel"])
def test_fuel_values_are_shared(key):
    base = {"electricity", "natural_gas", "fuel_oil", "propane", "wood", "district_heating", "other", "none"}
    extra = {"solar_thermal"} if key == "water_heating_fuel" else set()
    assert set(ONT.concept(key).allowed_values) == base | extra


def test_annual_energy_is_in_kwh_for_every_fuel():
    fam = ONT.families[0]
    assert (fam.key, fam.unit, dict(fam.source_units)) == (
        "annual_energy",
        "kWh",
        {"resstock": "kwh", "comstock": "kwh"},
    )
    assert all(c.unit == "kWh" and c.dtype == "number" for c in fam.members)
    assert ONT.concept("annual_energy.all_fuels.total").links.resstock == (
        "out.site_energy.total.energy_consumption..kwh",
    )


def test_every_energy_concept_has_a_source_and_no_field_is_counted_twice():
    fam = ONT.families[0]
    for product in ("resstock", "comstock"):
        used = Counter(f for c in fam.members for f in getattr(c.links, product))
        assert max(used.values()) == 1
        assert all(f.startswith("out.") and f.endswith(".energy_consumption..kwh") for f in used)
    assert all(c.links.resstock or c.links.comstock for c in fam.members)


def test_no_unverified_bedes_terms():
    assert all(c.links.bedes == () for c in (*ONT.concepts, *ONT.families[0].members))


def test_yaml_is_packaged():
    data = tomllib.loads((REPO / "pyproject.toml").read_text())["tool"]["setuptools"]["package-data"]
    assert data["microgrid.ontology"] == ["*.yaml"]


# --- snapshot: changing a value or a link must be a deliberate edit here too -----------------------------------------

VALUES = {
    "building_use": """single_family_detached single_family_attached multifamily_2_to_4 multifamily_5_plus mobile_home
        office retail grocery school warehouse health_care lodging food_service other""",
    "vintage": "before_1960 1960s 1970s 1980s 1990s 2000_or_later",
    "heating_system": "heat_pump furnace boiler electric_resistance district_heating other none",
    "cooling_system": "central_ac room_ac heat_pump chiller district_cooling other none",
    "tenure": "owner renter vacant unknown",
}

# concept -> (ResStock fields, relation, basis), (ComStock fields, relation, basis)
UNIT, BUILDING, NO_LINK = "dwelling_unit", "building", ("", None, None)
LINKS = {
    "model_id": (("bldg_id", None, UNIT), ("bldg_id", None, BUILDING)),
    "sector": (NO_LINK, NO_LINK),
    "building_use": (("in.geometry_building_type_recs", None, BUILDING), ("in.comstock_building_type", None, BUILDING)),
    "floor_area": (("in.sqft..ft2", None, UNIT), ("in.sqft..ft2", None, BUILDING)),
    "dwelling_units": (
        ("in.geometry_building_number_units_mf in.geometry_building_number_units_sfa", "first_present", BUILDING),
        NO_LINK,
    ),
    "stories": (
        ("in.geometry_stories", None, BUILDING),
        ("in.number_of_stories in.number_stories", "first_present", BUILDING),
    ),
    "year_built": (NO_LINK, ("in.year_built", None, BUILDING)),
    "vintage": (("in.vintage", None, BUILDING), ("in.vintage", None, BUILDING)),
    "heating_fuel": (("in.heating_fuel", None, UNIT), ("in.heating_fuel", None, BUILDING)),
    "heating_system": (
        ("in.hvac_shared_efficiencies in.hvac_heating_efficiency", "first_present", UNIT),
        ("in.hvac_heat_type", None, BUILDING),
    ),
    "cooling_system": (
        ("in.hvac_shared_efficiencies in.hvac_cooling_efficiency", "first_present", UNIT),
        ("in.hvac_system_type", None, BUILDING),
    ),
    "water_heating_fuel": (("in.water_heater_fuel", None, UNIT), ("in.service_water_heating_fuel", None, BUILDING)),
    "tenure": (("in.tenure", None, UNIT), NO_LINK),
    "location_state": (("in.state", None, BUILDING), ("in.state", None, BUILDING)),
    "location_county": (("in.county_and_puma", "split", BUILDING), ("in.nhgis_county_gisjoin", None, BUILDING)),
    "location_puma": (("in.county_and_puma", "split", BUILDING), ("in.nhgis_puma_gisjoin", None, BUILDING)),
    "location_tract": (NO_LINK, ("in.nhgis_tract_gisjoin", None, BUILDING)),
    "location_place": (("in.city", None, BUILDING), NO_LINK),
    "weight": (("weight", None, UNIT), ("weight", None, BUILDING)),
}


@pytest.mark.parametrize("key", VALUES)
def test_allowed_values_snapshot(key):
    assert ONT.concept(key).allowed_values == tuple(VALUES[key].split())


def test_links_snapshot():
    def side(c, product):
        fields = " ".join(getattr(c.links, product))
        return fields, getattr(c.links, f"{product}_relation"), dict(c.basis).get(product)

    assert {c.key: (side(c, "resstock"), side(c, "comstock")) for c in ONT.concepts} == LINKS


def test_annual_energy_basis():
    assert dict(ONT.families[0].basis) == {"resstock": UNIT, "comstock": BUILDING}


@pytest.mark.parametrize("fuel", ["electricity", "natural_gas", "fuel_oil", "propane"])
def test_space_heating_includes_heat_pump_backup(fuel):
    links = ONT.concept(f"annual_energy.{fuel}.heating").links
    assert links.resstock_relation == "sum"
    assert links.resstock == tuple(f"out.{fuel}.{u}.energy_consumption..kwh" for u in ("heating", "heating_hp_bkup"))
    assert links.comstock_relation is None


def test_definitions_say_where_the_name_misleads():
    heat = {k: " ".join(v.split()) for k, v in ONT.concept("heating_system").definitions}
    for words in ("fuel boiler", "29%", "56%", "11%", "70%", "26%"):
        assert words in heat["heat_pump"]
    for words in ("electric reheat", "71%", "9.7%", "7.2%"):
        assert words in heat["furnace"]


def test_equipment_is_defined_by_how_heat_is_made():
    heat = dict(ONT.concept("heating_system").definitions)
    assert "electric furnace" in heat["electric_resistance"].lower()
    assert "fuel" in heat["furnace"].lower() and "fuel" in heat["boiler"].lower()
    assert set(dict(ONT.concept("cooling_system").definitions)) >= {"central_ac", "room_ac", "chiller"}


@pytest.mark.parametrize(
    ("key", "words"),
    [
        ("annual_energy.all_fuels.total", ["ResStock", "wood", "understated"]),
        ("location_tract", ["unverified"]),
        (
            "location_place",
            [
                "Cleveland, OH",
                "In another census Place",
                "Not in a census Place",
                "missing",
                "ComStock",
                "list of tracts",
            ],
        ),
        ("stories", ["15_25", "over_25", "20", "30", "placeholder"]),
        ("tenure", ["Not Available", "vacant"]),
        ("model_id", ["ComStock", "tract", "independent"]),
        ("floor_area", ["representative", "27", "17", "every row is an estimate"]),
        ("dwelling_units", ["band", "unverified"]),
        ("heating_system", ["never says none", "not modelled"]),
        ("cooling_system", ["never says none", "not modelled"]),
        ("water_heating_fuel", ["warehouse", "zero", "21%", "42%", "wood", "backup"]),
    ],
)
def test_traps_are_described(key, words):
    text = ONT.concept(key).description
    assert [w for w in words if w not in text] == []
