"""Outside facts a stock report needs: census home counts, places and their tracts, and known data problems.

Uses only ``datasets`` and ``ontology`` (see tests/test_architecture.py). Guide: docs/reference/reference-data.md.
"""

from microgrid.reference.data_warnings import DataWarning, Evidence, load_warnings, warnings_for
from microgrid.reference.errors import MissingFileError, ReferenceDataError
from microgrid.reference.housing import HousingUnits, SourceFile, housing_units
from microgrid.reference.places import Place, load_places, tracts_for
from microgrid.reference.tracts import (
    TractLists,
    TractMatch,
    geoid_to_gisjoin_tract,
    gisjoin_tract_to_geoid,
    label_tracts,
    match_tracts,
)

__all__ = [
    "DataWarning",
    "Evidence",
    "HousingUnits",
    "MissingFileError",
    "Place",
    "ReferenceDataError",
    "SourceFile",
    "TractLists",
    "TractMatch",
    "geoid_to_gisjoin_tract",
    "gisjoin_tract_to_geoid",
    "housing_units",
    "label_tracts",
    "load_places",
    "load_warnings",
    "match_tracts",
    "tracts_for",
    "warnings_for",
]
