"""Independent review of the shipped NREL profiles (S1-4). Synthetic tables with real field names and value strings."""

from __future__ import annotations

from pathlib import Path

import pytest

import scripts.check_nrel_profiles as check
from microgrid.mapping import MappingError, import_table, load_profile
from microgrid.mapping import shipped as shipped_module
from microgrid.mapping.shipped import load_shipped_profile
from tests.mapping.test_shipped_profiles import COMSTOCK, KWH, ONT, PRODUCTS, RESSTOCK, run, table
from tests.test_check_nrel_profiles import HOME, SHOP, write

COUNTY, SIMULATED = "in.nhgis_county_gisjoin", "in.as_simulated_nhgis_county_gisjoin"
SHARED, HEAT, COOL = (f"in.hvac_{x}_efficienc{y}" for x, y in (("shared", "ies"), ("heating", "y"), ("cooling", "y")))


# --- defect: fails until the check script compares the imported location with the state asked for ------------------------


def test_the_check_script_notices_a_county_taken_from_where_the_model_was_simulated(tmp_path, monkeypatch, capsys):
    """Most ComStock rows were simulated in another state. A profile that reads that county puts the stock in the wrong
    place, and the script reported ALL CHECKS PASSED for DC and MD.
    """
    write(tmp_path, "resstock", "2025_release_1", {"MD_upgrade0.parquet": table(RESSTOCK, HOME)})
    shops = table(COMSTOCK, SHOP).assign(**{SIMULATED: "G3900010"})  # simulated in Ohio, located in Maryland
    write(tmp_path, "comstock", "2025_release_3", {"county=G2400310/MD_G2400310_upgrade0.parquet": shops})
    for folder in list(tmp_path.rglob("state=XX")):
        folder.rename(folder.with_name("state=MD"))
    arguments = ["--data-root", str(tmp_path), "--state", "MD"]
    assert check.main(arguments) == 0  # the shipped profile is fine

    text = (Path(shipped_module.__file__).with_name("profiles") / f"{COMSTOCK}.yaml").read_text()
    assert text.count(COUNTY) == 1
    broken = tmp_path / "broken.yaml"
    broken.write_text(text.replace(COUNTY, SIMULATED))
    real = check.load_shipped_profile
    monkeypatch.setattr(
        check,
        "load_shipped_profile",
        lambda name, o=None: load_profile(broken, o) if name == COMSTOCK else real(name, o),
    )
    capsys.readouterr()
    assert check.main(arguments) == 1, "the script passed a profile that puts Maryland buildings in Ohio"


# --- coverage gaps: pass now -------------------------------------------------------------------------------------------


def test_no_rule_reads_where_a_model_was_simulated():
    assert not [f for r in load_shipped_profile(COMSTOCK).rules for f in r.inputs if "as_simulated" in f]


@pytest.mark.parametrize(
    ("name", "row", "county", "puma"),
    [
        (RESSTOCK, {"in.state": "AL", "in.county_and_puma": "G0100010, G01002100"}, "01001", "0102100"),
        (
            COMSTOCK,
            {"in.state": "CA", COUNTY: "G0600970", "in.nhgis_puma_gisjoin": "G06009701"}
            | {"in.nhgis_tract_gisjoin": "G0600970153804"},
            "06097",
            "0609701",
        ),
    ],
)
def test_state_codes_below_ten_keep_their_leading_zero(name, row, county, puma):
    out = run(name, row).iloc[0]
    assert (out["location_county"], out["location_puma"]) == (county, puma)
    if name == COMSTOCK:
        assert out["location_tract"] == "06097153804"


def test_a_water_loop_heat_pump_with_a_boiler_stays_recognisable():
    """Its category is heat_pump, but in DC and MD about 90% of its heating energy is the boiler's fuel. The fuel
    concepts are what tells it apart from an electric heat pump, so they must not be smoothed over.
    """
    energy = {f"out.electricity.heating{KWH}": 100.0, f"out.natural_gas.heating{KWH}": 900.0}
    system = "DOAS with water source heat pumps cooling tower with boiler"
    row = {"in.hvac_heat_type": "WSHP", "in.hvac_system_type": system, "in.heating_fuel": "NaturalGas"}
    out = run(COMSTOCK, row | energy).iloc[0]
    assert (out["heating_system"], out["cooling_system"], out["heating_fuel"]) == (
        "heat_pump",
        "heat_pump",
        "natural_gas",
    )
    assert out["annual_energy.electricity.heating"] == 100
    assert out["annual_energy.natural_gas.heating"] == 900


def test_a_missing_backup_part_leaves_heating_missing_and_is_counted():
    df = table(RESSTOCK, {f"out.electricity.heating{KWH}": 500.0})
    df[f"out.electricity.heating_hp_bkup{KWH}"] = float("nan")
    result = import_table(df, load_shipped_profile(RESSTOCK), ONT)
    assert result.table["annual_energy.electricity.heating"].isna().all()  # never 500, which would leave backup out
    counts = {c.concept: c for c in result.report.concepts}["annual_energy.electricity.heating"]
    assert (counts.missing, counts.partly_missing) == (1, 1)


@pytest.mark.parametrize(
    "row",
    [
        {SHARED: "Fan Coil Cooling Only", HEAT: "Shared Heating", COOL: "Shared Cooling"},
        {SHARED: "Boiler Baseboards Heating Only, Fuel", HEAT: "Shared Heating", COOL: "Shared Cooling"},
    ],
)
def test_a_shared_system_that_covers_only_the_other_service_stops_the_import(row):
    with pytest.raises(MappingError, match="Shared"):
        run(RESSTOCK, row)


def test_the_one_unit_default_is_counted_in_the_report():
    report = import_table(table(RESSTOCK, {}, {}), load_shipped_profile(RESSTOCK), ONT).report
    units = next(c for c in report.concepts if c.concept == "dwelling_units")
    assert (units.filled_by_default, units.estimated) == (2, 0)


def test_only_solar_and_net_energy_may_be_negative():
    out = run(RESSTOCK, {f"out.electricity.pv{KWH}": -5.0, f"out.electricity.net{KWH}": -1.0}).iloc[0]
    assert (out["annual_energy.electricity.pv"], out["annual_energy.electricity.net"]) == (-5, -1)
    for name in PRODUCTS:
        with pytest.raises(MappingError, match="outside the allowed range"):
            run(name, {f"out.natural_gas.heating{KWH}": -1.0})
