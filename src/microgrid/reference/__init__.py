"""Outside facts a stock report needs: census home counts, utility sales, places and their tracts, known data problems.

Uses only ``datasets`` and ``ontology`` (see tests/test_architecture.py). Guide: docs/reference/reference-data.md.
"""

from microgrid.reference.coverage import CoverageBenchmark, commercial_coverage
from microgrid.reference.data_warnings import DataWarning, Evidence, load_warnings, warnings_for
from microgrid.reference.errors import MissingFileError, ReferenceDataError
from microgrid.reference.housing import HousingUnits, SourceFile, housing_units
from microgrid.reference.places import (
    Place,
    city_in_name,
    close_place_names,
    find_place_name,
    load_places,
    says_county,
    state_in_name,
    tracts_for,
)
from microgrid.reference.sales import Sale, UtilitySales, utility_sales
from microgrid.reference.states import state_name
from microgrid.reference.tracts import (
    TractLists,
    TractMatch,
    geoid_to_gisjoin_tract,
    gisjoin_tract_to_geoid,
    label_tracts,
    match_tracts,
)

__all__ = [
    "CoverageBenchmark",
    "DataWarning",
    "Evidence",
    "HousingUnits",
    "MissingFileError",
    "Place",
    "ReferenceDataError",
    "Sale",
    "SourceFile",
    "TractLists",
    "TractMatch",
    "UtilitySales",
    "city_in_name",
    "close_place_names",
    "commercial_coverage",
    "find_place_name",
    "geoid_to_gisjoin_tract",
    "gisjoin_tract_to_geoid",
    "housing_units",
    "label_tracts",
    "load_places",
    "load_warnings",
    "match_tracts",
    "says_county",
    "state_in_name",
    "state_name",
    "tracts_for",
    "utility_sales",
    "warnings_for",
]
