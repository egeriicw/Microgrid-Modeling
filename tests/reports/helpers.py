"""A made-up data folder: Maryland with two counties and one city. No real data, no network."""

from __future__ import annotations

from tests.mapping.test_shipped_profiles import KWH
from tests.reference.helpers import write_lookup, write_places, write_table
from tests.stock.helpers import county_file, write_release

ELEC, GAS = f"out.electricity.total{KWH}", f"out.natural_gas.total{KWH}"
MONTGOMERY, ALLEGANY = "G2400310", "G2400010"
CENSUS = {"0400000US24": 20000, "0500000US24031": 13000, "0500000US24001": 7000, "1600000US2407125": 9000}
PLACES = """
version: 1
places:
  - {key: bethesda, name: "Bethesda, MD", census_place: "2407125", tract_file: outside/bethesda.csv}
  - {key: nowhere, name: "Nowhere, MD", census_place: "2407125", tract_file: outside/bethesda.csv}
  - {key: montgomery, name: "Montgomery County, MD", counties: ["24031"]}
  - {key: across, name: Two States, counties: ["24031", "11001"]}
"""


def write_data(root):
    root.mkdir(parents=True, exist_ok=True)
    homes = []
    for i in range(80):
        place = (MONTGOMERY, "MD, Bethesda") if i < 40 else (MONTGOMERY, "Not in a census Place")
        place = place if i < 60 else (ALLEGANY, "MD, Cumberland")
        fuel = "Propane" if i % 8 == 0 else "Natural Gas"
        homes.append(
            {"bldg_id": i + 1, "in.county_and_puma": f"{place[0]}, G24001004", "in.city": place[1]}
            | {
                "in.heating_fuel": fuel,
                "in.tenure": "Owner" if i % 3 else "Renter",
                ELEC: 9000.0 + 137 * i,
                GAS: 50.0 * i,
            }
        )
    write_release(root, "resstock", {"MD_upgrade0.parquet": homes})

    def shop(county, tract, i, **changes):
        fields = {"in.nhgis_county_gisjoin": county, "in.nhgis_tract_gisjoin": f"{county}{tract}"}
        return fields | {"bldg_id": 100 + i, "weight": 1.0 + i % 4, ELEC: 200000.0 + 3100 * i, GAS: 700.0 * i} | changes

    tracts = ["700101", "700102", "700103", "709999"]  # the last is outside the city
    first = [shop(MONTGOMERY, tracts[i % 4], i) for i in range(160)]
    # The only warehouse model: far from 30 models, alone in its stratum, and a large part of the electricity.
    first.append(shop(MONTGOMERY, "700101", 900, **{"in.comstock_building_type": "Warehouse", ELEC: 3.0e7}))
    second = [shop(ALLEGANY, "000100", i) for i in range(35)]
    write_release(root, "comstock", {county_file(MONTGOMERY): first, county_file(ALLEGANY): second})

    write_lookup(root, 2019)
    write_table(root, 2019, "B25001", {g: [n] for g, n in CENSUS.items()})
    write_places(root, PLACES)
    (root / "outside" / "bethesda.csv").write_text(
        "tract_geoid,land_share_2010,land_share_2020\n24031700101,1,1\n24031700102,1,\n24031700103,,1\n"
    )
