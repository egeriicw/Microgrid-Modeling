"""The shipped ontology against what the real NREL tables hold (independent QA review of S1-1).

The literals were read from ResStock 2025 Release 1 and ComStock 2025 Release 3 (AMY2018, baseline, full metadata), DC and
MD, not from the dictionaries, which differ from the data in places. No file outside the repo is read here.
"""

from __future__ import annotations

import re

import pytest

from microgrid.ontology import load_ontology

ONT = load_ontology()

# (concept, product) -> {allowed value: real source values that belong under it}
REAL = {
    ("building_use", "resstock"): {
        "single_family_detached": ["Single-Family Detached"],
        "single_family_attached": ["Single-Family Attached"],
        "multifamily_2_to_4": ["Multi-Family with 2 - 4 Units"],
        "multifamily_5_plus": ["Multi-Family with 5+ Units"],
        "mobile_home": ["Mobile Home"],
    },
    ("building_use", "comstock"): {
        "office": ["SmallOffice", "MediumOffice", "LargeOffice"],
        "retail": ["RetailStripmall", "RetailStandalone"],
        "grocery": ["Grocery"],  # the enumeration dictionary leaves this one out
        "school": ["PrimarySchool", "SecondarySchool"],
        "warehouse": ["Warehouse"],
        "health_care": ["Hospital", "Outpatient"],
        "lodging": ["SmallHotel", "LargeHotel"],
        "food_service": ["FullServiceRestaurant", "QuickServiceRestaurant"],
    },
    ("vintage", "resstock"): {
        "before_1960": ["<1940", "1940s", "1950s"],
        "1960s": ["1960s"],
        "1970s": ["1970s"],
        "1980s": ["1980s"],
        "1990s": ["1990s"],
        "2000_or_later": ["2000s", "2010s"],
    },
    ("vintage", "comstock"): {
        "before_1960": ["Before 1946", "1946 to 1959"],
        "1960s": ["1960 to 1969"],
        "1970s": ["1970 to 1979"],
        "1980s": ["1980 to 1989"],
        "1990s": ["1990 to 1999"],
        "2000_or_later": ["2000 to 2012", "2013 to 2018"],
    },
    ("heating_fuel", "resstock"): {
        "electricity": ["Electricity"],
        "natural_gas": ["Natural Gas"],
        "fuel_oil": ["Fuel Oil"],
        "propane": ["Propane"],
        "wood": ["Wood"],
        "other": ["Other Fuel"],
        "none": ["None"],
    },
    ("heating_fuel", "comstock"): {
        "electricity": ["Electricity"],
        "natural_gas": ["NaturalGas"],
        "fuel_oil": ["FuelOil"],
        "propane": ["Propane"],
        "district_heating": ["DistrictHeating"],
    },
    # Not placed: "Shared Heating" (needs in.hvac_shared_efficiencies) and electric furnaces and boilers (ambiguous).
    ("heating_system", "resstock"): {
        "heat_pump": ["ASHP, SEER 15, 8.5 HSPF", "MSHP, SEER 14.5, 8.2 HSPF"],
        "furnace": ["Fuel Furnace, 80% AFUE", "Fuel Wall/Floor Furnace, 68% AFUE"],
        "boiler": ["Fuel Boiler, 80% AFUE"],
        "electric_resistance": ["Electric Baseboard, 100% Efficiency"],
        "none": ["None"],
    },
    ("heating_system", "comstock"): {
        "heat_pump": ["ASHP", "WSHP", "GSHP"],
        "furnace": ["Furnace"],
        "boiler": ["Boiler "],  # the data really has the trailing space; the enumeration dictionary does not
        "electric_resistance": ["Electric Resistance"],
        "district_heating": ["District"],
    },
    # Not placed: "Shared Cooling" (needs in.hvac_shared_efficiencies).
    ("cooling_system", "resstock"): {
        "central_ac": ["AC, SEER 13"],
        "room_ac": ["Room AC, EER 10.7"],
        "heat_pump": ["Ducted Heat Pump", "Non-Ducted Heat Pump"],
        "none": ["None"],
    },
    ("cooling_system", "comstock"): {
        "central_ac": [
            "PSZ-AC with gas coil",
            "Residential AC with residential forced air furnace",
            "PVAV with PFP boxes",
        ],
        "room_ac": ["PTAC with electric coil"],
        "heat_pump": ["PSZ-HP", "PTHP", "DOAS with water source heat pumps cooling tower with boiler"],
        "chiller": ["VAV chiller with PFP boxes", "DOAS with fan coil air-cooled chiller with boiler"],
        "district_cooling": ["VAV district chilled water with district hot water reheat"],
    },
    ("water_heating_fuel", "resstock"): {
        "electricity": ["Electricity"],
        "natural_gas": ["Natural Gas"],
        "fuel_oil": ["Fuel Oil"],
        "propane": ["Propane"],
        "wood": ["Wood"],
        "solar_thermal": ["Solar Thermal"],
        "other": ["Other Fuel"],
    },
    ("water_heating_fuel", "comstock"): {
        "electricity": ["Electricity"],
        "natural_gas": ["NaturalGas"],
        "fuel_oil": ["FuelOil"],
        "propane": ["Propane"],
        "district_heating": ["DistrictHeating"],
    },
    ("tenure", "resstock"): {"owner": ["Owner"], "renter": ["Renter"], "unknown": ["Not Available"]},
}

# Fields that exist in every DC and MD file, for the concepts outside the energy family.
FIELDS = {
    "resstock": """
        bldg_id in.geometry_building_type_recs in.sqft..ft2 in.geometry_building_number_units_mf
        in.geometry_building_number_units_sfa in.geometry_stories in.vintage in.heating_fuel in.hvac_heating_efficiency
        in.hvac_cooling_efficiency in.hvac_shared_efficiencies in.water_heater_fuel in.tenure in.state in.county_and_puma in.city
        weight
    """,
    "comstock": """
        bldg_id in.comstock_building_type in.sqft..ft2 in.number_of_stories in.number_stories in.year_built in.vintage
        in.heating_fuel in.hvac_heat_type in.hvac_cool_type in.hvac_system_type in.service_water_heating_fuel in.state
        in.nhgis_county_gisjoin in.nhgis_puma_gisjoin in.nhgis_tract_gisjoin weight
    """,
}

# Every out.<fuel>.<end use>.energy_consumption..kwh column in the real tables.
ENERGY = {
    "resstock": {
        "electricity": """
            ceiling_fan clothes_dryer clothes_washer cooling cooling_fans_pumps dishwasher
            ev_charging freezer heating heating_fans_pumps heating_hp_bkup heating_hp_bkup_fa
            hot_water hot_water_solar_th lighting_exterior lighting_garage lighting_interior
            mech_vent net permanent_spa_heat permanent_spa_pump plug_loads pool_heater pool_pump pv
            range_oven refrigerator television total well_pump
        """,
        "fuel_oil": """
            heating heating_hp_bkup hot_water total
        """,
        "natural_gas": """
            clothes_dryer fireplace grill heating heating_hp_bkup hot_water lighting
            permanent_spa_heat pool_heater range_oven total
        """,
        "propane": """
            clothes_dryer heating heating_hp_bkup hot_water range_oven total
        """,
        "site_energy": """
            net total
        """,
    },
    "comstock": {
        "district_cooling": """
            cooling total
        """,
        "district_heating": """
            heating total water_systems
        """,
        "electricity": """
            cooling exterior_lighting fans heat_recovery heat_rejection heating interior_equipment
            interior_lighting net pumps purchased pv refrigeration total water_systems
        """,
        "fuel_oil": """
            generators heating total water_systems
        """,
        "natural_gas": """
            heating interior_equipment total water_systems
        """,
        "other_fuel": """
            total
        """,
        "propane": """
            generators heating total water_systems
        """,
        "site_energy": """
            net total
        """,
    },
}
UNLINKED = {f"out.{fuel}.heating_hp_bkup.energy_consumption..kwh" for fuel in ("fuel_oil", "natural_gas", "propane")}


def _energy_fields(product: str) -> set[str]:
    return {f"out.{fuel}.{u}.energy_consumption..kwh" for fuel, uses in ENERGY[product].items() for u in uses.split()}


@pytest.mark.parametrize("where", REAL, ids="-".join)
def test_real_values_have_a_place(where):
    concept, product = where
    allowed = set(ONT.concept(concept).allowed_values)
    homeless = {target: values for target, values in REAL[where].items() if target not in allowed}
    assert not homeless
    assert getattr(ONT.concept(concept).links, product)


@pytest.mark.parametrize("product", ["resstock", "comstock"])
def test_linked_fields_exist_in_the_real_tables(product):
    assert {f for c in ONT.concepts for f in getattr(c.links, product)} <= set(FIELDS[product].split())


@pytest.mark.parametrize("product", ["resstock", "comstock"])
def test_energy_links_cover_every_real_annual_column(product):
    linked = {f for c in ONT.families[0].members for f in getattr(c.links, product)}
    assert linked <= _energy_fields(product)
    # The three left out are zero in every DC and MD row.
    assert _energy_fields(product) - linked <= UNLINKED


@pytest.mark.parametrize(
    ("key", "resstock", "comstock"),
    [
        ("weight", ("weight",), ("weight",)),
        ("floor_area", ("in.sqft..ft2",), ("in.sqft..ft2",)),
        ("building_use", ("in.geometry_building_type_recs",), ("in.comstock_building_type",)),
        ("annual_energy.electricity.water_heating",
         ("out.electricity.hot_water.energy_consumption..kwh",),
         ("out.electricity.water_systems.energy_consumption..kwh",)),
    ],
)  # fmt: skip
def test_key_links_point_at_the_right_field(key, resstock, comstock):
    links = ONT.concept(key).links
    assert (links.resstock, links.comstock) == (resstock, comstock)


# --- facts in the data that the shipped file must tell whoever writes a mapping profile -------------------------------


def test_electric_heating_is_not_presented_as_the_same_thing_in_both_products():
    """ResStock reports heat pump backup outside heating (23% of heat pump homes' heating); ComStock has it inside.

    Any of these fixes passes: count backup in the shared key, stop sharing the key, or say so in the description.
    """
    links = ONT.concept("annual_energy.electricity.heating").links
    counted = any("heating_hp_bkup." in f for f in links.resstock)
    shared = bool(links.resstock and links.comstock)
    assert counted or not shared or "backup" in ONT.families[0].description.lower()


@pytest.mark.parametrize(
    ("text", "must_mention"),
    [
        # All 134 ResStock rows heated by wood or other fuel (DC and MD) have zero heating energy in every column, all_fuels included.
        (ONT.families[0].description, "wood"),
        # in.number_stories has two bands, 15_25 (224 rows) and over_25; only the second is described.
        (ONT.concept("stories").description, "15_25"),
        # An electric furnace is a furnace in ResStock's wording and Electric Resistance in ComStock's.
        (ONT.concept("heating_system").description, "electric furnace"),
        # ComStock's DC rows hold 225 tract codes, 12 of them beside their own split parts: it looks like two census years.
        (ONT.concept("location_tract").description, r"2010|2020|census year"),
    ],
    ids=["all_fuels_without_wood", "stories_band", "electric_furnace", "tract_census_year"],
)
def test_trap_in_the_data_is_described(text, must_mention):
    assert re.search(must_mention, text, re.IGNORECASE)
