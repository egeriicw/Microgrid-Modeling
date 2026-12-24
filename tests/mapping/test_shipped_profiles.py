"""The shipped ResStock and ComStock profiles. Tables here are synthetic: real field names, a few real value strings."""

from __future__ import annotations

import tomllib
from pathlib import Path

import pandas as pd
import pytest

from microgrid.mapping import MappingError, import_table
from microgrid.mapping.shipped import load_shipped_profile, shipped_profiles
from microgrid.ontology import load_ontology

ONT = load_ontology()
RESSTOCK, COMSTOCK = "resstock_2025_release_1", "comstock_2025_release_3"
PRODUCTS = {RESSTOCK: "resstock", COMSTOCK: "comstock"}
KWH = ".energy_consumption..kwh"
MONTHS = "jan feb mar apr may jun jul aug sep oct nov dec".split()


def links(concept, name):
    return getattr(concept.links, PRODUCTS[name])


def linked(name):
    """Every concept the ontology links to the product, except the plain constant ``sector``."""
    return [c for c in (*ONT.concepts, *ONT.families[0].members) if links(c, name)]


def energy_fields(name):
    return [f for c in ONT.families[0].members for f in links(c, name)]


RES_ROW = {
    "bldg_id": 7,
    "weight": 252.5,
    "in.sqft..ft2": 1207.0,
    "in.geometry_stories": "2",
    "in.geometry_building_number_units_mf": "None",
    "in.geometry_building_number_units_sfa": "None",
    "in.geometry_building_type_recs": "Single-Family Detached",
    "in.vintage": "<1940",
    "in.heating_fuel": "Natural Gas",
    "in.hvac_shared_efficiencies": "None",
    "in.hvac_heating_efficiency": "Fuel Furnace, 80% AFUE",
    "in.hvac_cooling_efficiency": "AC, SEER 13",
    "in.water_heater_fuel": "Natural Gas",
    "in.tenure": "Owner",
    "in.state": "MD",
    "in.county_and_puma": "G2400310, G24001004",
    "in.city": "MD, Bethesda",
    # Not read by the profile; scripts/check_nrel_profiles.py compares with them.
    "in.hvac_heating_type_and_fuel": "Natural Gas Fuel Furnace",
    "in.hvac_cooling_type": "Central AC",
    "in.hvac_has_shared_system": "None",
    "in.vacancy_status": "Occupied",
}
COM_ROW = {
    "bldg_id": 12,
    "weight": 0.5,
    "in.sqft..ft2": 17500.0,
    "in.number_stories": "3",
    "in.year_built": "1946",
    "in.comstock_building_type": "SmallOffice",
    "in.vintage": "1946 to 1959",
    "in.heating_fuel": "NaturalGas",
    "in.hvac_heat_type": "Furnace",
    "in.hvac_system_type": "PSZ-AC with gas coil",
    "in.service_water_heating_fuel": "Electricity",
    "in.state": "MD",
    "in.as_simulated_state_name": "Ohio",
    "in.hvac_cool_type": "DX",  # not read by the profile, and nor is the next; the check script compares with them
    "in.hvac_combined_type": "Central Single-zone RTU_Furnace_DX",
    "in.nhgis_county_gisjoin": "G2400310",
    "in.nhgis_puma_gisjoin": "G24001004",
    "in.nhgis_tract_gisjoin": "G2400310700101",
    **{f"out.electricity.total.{m}{KWH}": 1.0 for m in MONTHS},
}


def table(name, *changes):
    """One row per dict of changes to a complete, valid row."""
    base = {RESSTOCK: RES_ROW, COMSTOCK: COM_ROW}[name] | {f: 0.0 for f in energy_fields(name)}
    assert all(set(c) <= set(base) for c in changes)
    return pd.DataFrame([base | c for c in changes or [{}]])


def run(name, *changes):
    return import_table(table(name, *changes), load_shipped_profile(name), ONT).table


# --- shipping -----------------------------------------------------------------------------------------------------------


def test_both_profiles_are_listed_and_load():
    assert shipped_profiles() == (COMSTOCK, RESSTOCK)
    for name in shipped_profiles():
        profile = load_shipped_profile(name)
        assert (profile.name, dict(profile.source)["product"]) == (name, PRODUCTS[name])


@pytest.mark.parametrize("name", ["resstock", "", "../profiles/" + RESSTOCK, RESSTOCK + ".yaml"])
def test_an_unknown_profile_is_refused_with_the_known_names(name):
    with pytest.raises(MappingError, match=RESSTOCK):
        load_shipped_profile(name)


def test_profiles_are_packaged():
    data = tomllib.loads((Path(__file__).parents[2] / "pyproject.toml").read_text())["tool"]["setuptools"]
    assert data["package-data"]["microgrid.mapping"] == ["profiles/*.yaml"]


# --- coverage -----------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", PRODUCTS)
def test_every_linked_concept_is_mapped_from_its_linked_fields(name):
    profile = load_shipped_profile(name)
    used = {r.concept: set(r.inputs) for r in profile.rules}
    used |= {concept: {field} for p in profile.patterns for field, (concept, _, _) in p.targets}
    assert used.pop("sector") == set()
    expected = {c.key: set(links(c, name)) for c in linked(name)}
    if name == COMSTOCK:  # the other linked field holds the same numbers and hides which rows are bands
        expected["stories"] = {"in.number_stories"}
    assert used == expected


@pytest.mark.parametrize("name", PRODUCTS)
def test_anything_unexpected_stops_the_import(name):
    profile = load_shipped_profile(name)
    assert profile.unmapped_values == "fail"
    assert [(p.unmapped_fields, p.absent_pairs) for p in profile.patterns] == [("fail", "fail")]
    with pytest.raises(MappingError, match="steam"):
        import_table(table(name).assign(**{f"out.steam.heating{KWH}": 1.0}), profile, ONT)
    with pytest.raises(MappingError, match="out.propane.total"):
        import_table(table(name).drop(columns=f"out.propane.total{KWH}"), profile, ONT)
    with pytest.raises(MappingError, match="Peat"):
        run(name, {"in.heating_fuel": "Peat"})


# Every value NREL's enumeration dictionaries give for the linked category fields, whichever state it occurs in, and the
# allowed value it must become. Written out a second time here so that a change of meaning is always deliberate.
# Not here because they must stop the import: "Shared Heating" and "Shared Cooling" (tested below).
FUELS = {
    "electricity": "Electricity",
    "natural_gas": "NaturalGas",
    "fuel_oil": "FuelOil",
    "propane": "Propane",
    "district_heating": "DistrictHeating",
}
EXPECTED = {
    (RESSTOCK, "building_use"): {
        "single_family_detached": "Single-Family Detached",
        "single_family_attached": "Single-Family Attached",
        "multifamily_2_to_4": "Multi-Family with 2 - 4 Units",
        "multifamily_5_plus": "Multi-Family with 5+ Units",
        "mobile_home": "Mobile Home",
    },
    (RESSTOCK, "vintage"): {
        "before_1960": "<1940|1940s|1950s",
        "1960s": "1960s",
        "1970s": "1970s",
        "1980s": "1980s",
        "1990s": "1990s",
        "2000_or_later": "2000s|2010s",
    },
    (RESSTOCK, "heating_fuel"): {
        "electricity": "Electricity",
        "natural_gas": "Natural Gas",
        "fuel_oil": "Fuel Oil",
        "propane": "Propane",
        "wood": "Wood",
        "other": "Other Fuel",
        "none": "None",
    },
    (RESSTOCK, "water_heating_fuel"): {
        "electricity": "Electricity",
        "natural_gas": "Natural Gas",
        "fuel_oil": "Fuel Oil",
        "propane": "Propane",
        "wood": "Wood",
        "solar_thermal": "Solar Thermal",
        "other": "Other Fuel",
    },
    (RESSTOCK, "tenure"): {"owner": "Owner", "renter": "Renter", "vacant": "Not Available"},
    (RESSTOCK, "heating_system"): {
        "heat_pump": "ASHP, SEER 10, 6.2 HSPF|ASHP, SEER 13, 7.7 HSPF|ASHP, SEER 15, 8.5 HSPF|MSHP, SEER 14.5, 8.2 HSPF"
        "|MSHP, SEER 29.3, 14 HSPF",
        "furnace": "Fuel Furnace, 60% AFUE|Fuel Furnace, 76% AFUE|Fuel Furnace, 80% AFUE|Fuel Furnace, 92.5% AFUE"
        "|Fuel Wall/Floor Furnace, 60% AFUE|Fuel Wall/Floor Furnace, 68% AFUE",
        "boiler": "Boiler Baseboards Heating Only, Fuel|Fan Coil Heating and Cooling, Fuel|Fuel Boiler, 76% AFUE"
        "|Fuel Boiler, 80% AFUE|Fuel Boiler, 90% AFUE",
        "electric_resistance": "Boiler Baseboards Heating Only, Electricity|Fan Coil Heating and Cooling, Electricity"
        "|Electric Baseboard, 100% Efficiency|Electric Boiler, 100% AFUE|Electric Furnace, 100% AFUE"
        "|Electric Wall Furnace, 100% AFUE",
        "none": "None",
    },
    (RESSTOCK, "cooling_system"): {
        "central_ac": "AC, SEER 8|AC, SEER 10|AC, SEER 13|AC, SEER 15",
        "room_ac": "Room AC, EER 8.5|Room AC, EER 9.8|Room AC, EER 10.7|Room AC, EER 12.0",
        "heat_pump": "Ducted Heat Pump|Non-Ducted Heat Pump",
        "chiller": "Fan Coil Cooling Only|Fan Coil Heating and Cooling, Electricity|Fan Coil Heating and Cooling, Fuel",
        "none": "None",
    },
    (COMSTOCK, "building_use"): {
        "office": "SmallOffice|MediumOffice|LargeOffice",
        "retail": "RetailStandalone|RetailStripmall",
        "grocery": "Grocery",
        "school": "PrimarySchool|SecondarySchool",
        "warehouse": "Warehouse",
        "health_care": "Hospital|Outpatient",
        "lodging": "SmallHotel|LargeHotel",
        "food_service": "FullServiceRestaurant|QuickServiceRestaurant",
    },
    (COMSTOCK, "vintage"): {
        "before_1960": "Before 1946|1946 to 1959",
        "1960s": "1960 to 1969",
        "1970s": "1970 to 1979",
        "1980s": "1980 to 1989",
        "1990s": "1990 to 1999",
        "2000_or_later": "2000 to 2012|2013 to 2018",
    },
    (COMSTOCK, "heating_fuel"): FUELS,
    (COMSTOCK, "water_heating_fuel"): FUELS,
    (COMSTOCK, "heating_system"): {
        "heat_pump": "ASHP|WSHP|GSHP",
        "furnace": "Furnace",
        "boiler": "Boiler|Boiler ",
        "electric_resistance": "Electric Resistance",
        "district_heating": "District",
    },
    (COMSTOCK, "cooling_system"): {
        "central_ac": "PSZ-AC with electric coil|PSZ-AC with gas coil|PSZ-AC with gas boiler"
        "|PSZ-AC with district hot water|PVAV with PFP boxes|PVAV with gas boiler reheat"
        "|PVAV with gas heat with electric reheat|PVAV with district hot water reheat"
        "|Residential AC with residential forced air furnace",
        "room_ac": "PTAC with electric coil|PTAC with gas boiler|PTAC with gas coil",
        "heat_pump": "PSZ-HP|PTHP|DOAS with water source heat pumps cooling tower with boiler"
        "|DOAS with water source heat pumps with ground source heat pump",
        "chiller": "DOAS with fan coil air-cooled chiller with boiler|DOAS with fan coil chiller with baseboard electric"
        "|DOAS with fan coil chiller with boiler|DOAS with fan coil chiller with district hot water"
        "|VAV air-cooled chiller with PFP boxes|VAV air-cooled chiller with gas boiler reheat"
        "|VAV air-cooled chiller with district hot water reheat|VAV chiller with PFP boxes"
        "|VAV chiller with gas boiler reheat|VAV chiller with district hot water reheat",
        "district_cooling": "DOAS with fan coil district chilled water with baseboard electric"
        "|DOAS with fan coil district chilled water with district hot water"
        "|VAV district chilled water with district hot water reheat",
    },
}


def test_value_tables_hold_exactly_the_values_nrel_lists_and_mean_what_was_decided():
    tables = {
        (name, r.concept): dict(r.values) for name in PRODUCTS for r in load_shipped_profile(name).rules if r.values
    }
    assert tables == {
        key: {source: target for target, sources in by_target.items() for source in sources.split("|")}
        for key, by_target in EXPECTED.items()
    }


# --- the whole energy family --------------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", PRODUCTS)
def test_every_energy_concept_is_the_sum_of_its_linked_fields(name):
    fields = energy_fields(name)
    assert len(fields) == len(set(fields)) > 30
    amounts = {f: 2.0**i for i, f in enumerate(fields)}  # powers of two, so any mix-up changes the sum
    out = run(name, amounts)
    for c in ONT.families[0].members:
        if links(c, name):
            assert out[c.key].tolist() == [sum(amounts[f] for f in links(c, name))], c.key
        else:
            assert c.key not in out


def test_resstock_heating_includes_heat_pump_backup():
    row = {
        f"out.electricity.heating{KWH}": 1000.0,
        f"out.electricity.heating_hp_bkup{KWH}": 250.0,
        f"out.electricity.heating_hp_bkup_fa{KWH}": 8.0,
        f"out.propane.heating{KWH}": 0.0,
        f"out.propane.heating_hp_bkup{KWH}": 40.0,
    }
    out = run(RESSTOCK, row).iloc[0]
    assert out["annual_energy.electricity.heating"] == 1250
    assert out["annual_energy.electricity.heating_hp_backup_fans_pumps"] == 8
    assert out["annual_energy.propane.heating"] == 40
    assert out["annual_energy.natural_gas.heating"] == 0


# --- ResStock ----------------------------------------------------------------------------------------------------------


def test_resstock_plain_concepts():
    out = run(RESSTOCK).iloc[0]
    expected = {
        "model_id": "7",
        "sector": "residential",
        "weight": 252.5,
        "floor_area": 1207,
        "stories": 2,
        "building_use": "single_family_detached",
        "vintage": "before_1960",
        "heating_fuel": "natural_gas",
        "heating_system": "furnace",
        "cooling_system": "central_ac",
        "water_heating_fuel": "natural_gas",
        "tenure": "owner",
        "location_state": "MD",
        "location_county": "24031",
        "location_puma": "2401004",
        "location_place": "Bethesda, MD",
    }
    assert {k: out[k] for k in expected} == expected


def test_dwelling_units():
    mf, sfa = "in.geometry_building_number_units_mf", "in.geometry_building_number_units_sfa"
    out = run(RESSTOCK, {mf: "67"}, {sfa: "8"}, {})
    assert out["dwelling_units"].tolist() == [67, 8, 1]
    assert not out["dwelling_units__estimated"].any()  # one home in a detached house is a fact, not a guess


def test_shared_systems_come_before_the_homes_own_equipment():
    shared, heat, cool = (f"in.hvac_{x}" for x in ("shared_efficiencies", "heating_efficiency", "cooling_efficiency"))
    rows = {
        ("Boiler Baseboards Heating Only, Fuel", "Shared Heating", "Room AC, EER 10.7"): ("boiler", "room_ac"),
        ("Boiler Baseboards Heating Only, Electricity", "Shared Heating", "None"): ("electric_resistance", "none"),
        ("Fan Coil Heating and Cooling, Fuel", "Shared Heating", "Shared Cooling"): ("boiler", "chiller"),
        ("Fan Coil Heating and Cooling, Electricity", "Shared Heating", "Shared Cooling"): (
            "electric_resistance",
            "chiller",
        ),
        ("Fan Coil Cooling Only", "Electric Furnace, 100% AFUE", "Shared Cooling"): ("electric_resistance", "chiller"),
        ("Fan Coil Cooling Only", "None", "Shared Cooling"): ("none", "chiller"),
        ("None", "MSHP, SEER 14.5, 8.2 HSPF", "Non-Ducted Heat Pump"): ("heat_pump", "heat_pump"),
        ("None", "Electric Boiler, 100% AFUE", "AC, SEER 8"): ("electric_resistance", "central_ac"),
    }
    out = run(RESSTOCK, *({shared: s, heat: h, cool: c} for s, h, c in rows))
    assert list(zip(out["heating_system"], out["cooling_system"], strict=True)) == list(rows.values())


@pytest.mark.parametrize(
    ("field", "value"),
    [("in.hvac_heating_efficiency", "Shared Heating"), ("in.hvac_cooling_efficiency", "Shared Cooling")],
)
def test_a_shared_system_the_shared_field_does_not_describe_stops_the_import(field, value):
    with pytest.raises(MappingError, match=value):
        run(RESSTOCK, {field: value})


def test_not_available_tenure_is_vacant():
    tenures = [{"in.tenure": t} for t in ("Renter", "Not Available")]
    assert run(RESSTOCK, *tenures)["tenure"].tolist() == ["renter", "vacant"]


def test_a_county_and_puma_in_another_form_stops_the_import():
    with pytest.raises(MappingError, match="G2400310 G24001004"):
        run(RESSTOCK, {"in.county_and_puma": "G2400310 G24001004"})


def test_a_home_outside_the_named_places_has_no_place():
    cities = ("OH, Cleveland", "In another census Place", "Not in a census Place")
    result = import_table(table(RESSTOCK, *({"in.city": c} for c in cities)), load_shipped_profile(RESSTOCK), ONT)
    place = result.table["location_place"]
    assert place[0] == "Cleveland, OH" and place.isna().tolist() == [False, True, True]
    counts = next(c for c in result.report.concepts if c.concept == "location_place")
    assert (counts.missing, counts.removed_by_missing_tokens, counts.filled_by_default) == (2, 2, 0)


def test_a_new_way_to_say_no_place_stops_the_import():
    with pytest.raises(MappingError, match="Somewhere else"):
        run(RESSTOCK, {"in.city": "Somewhere else"})


# --- ComStock ----------------------------------------------------------------------------------------------------------


def test_comstock_plain_concepts():
    out = run(COMSTOCK).iloc[0]
    expected = {
        "model_id": "12",
        "sector": "commercial",
        "weight": 0.5,
        "floor_area": 17500,
        "stories": 3,
        "year_built": 1946,
        "building_use": "office",
        "vintage": "before_1960",
        "heating_fuel": "natural_gas",
        "heating_system": "furnace",
        "cooling_system": "central_ac",
        "water_heating_fuel": "electricity",
        "location_state": "MD",
        "location_county": "24031",
        "location_puma": "2401004",
        "location_tract": "24031700101",
    }
    assert {k: out[k] for k in expected} == expected
    assert not {"dwelling_units", "tenure", "location_place"} & set(out.index)


def test_story_bands_are_estimates():
    out = run(COMSTOCK, *({"in.number_stories": s} for s in ("14", "15_25", "over_25")))
    assert out["stories"].tolist() == [14, 20, 30]
    assert out["stories__estimated"].tolist() == [False, True, True]


def test_comstock_systems():
    rows = {
        ("Boiler ", "VAV chiller with gas boiler reheat"): ("boiler", "chiller"),
        ("Boiler", "PTAC with gas boiler"): ("boiler", "room_ac"),
        ("District", "VAV district chilled water with district hot water reheat"): (
            "district_heating",
            "district_cooling",
        ),
        ("District", "PSZ-AC with district hot water"): ("district_heating", "central_ac"),
        ("ASHP", "PTHP"): ("heat_pump", "heat_pump"),
        ("Electric Resistance", "PVAV with PFP boxes"): ("electric_resistance", "central_ac"),
    }
    out = run(COMSTOCK, *({"in.hvac_heat_type": h, "in.hvac_system_type": s} for h, s in rows))
    assert list(zip(out["heating_system"], out["cooling_system"], strict=True)) == list(rows.values())
