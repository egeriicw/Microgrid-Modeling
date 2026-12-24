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
