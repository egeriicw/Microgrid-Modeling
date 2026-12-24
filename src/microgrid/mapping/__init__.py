"""Import any building table into the ontology through a mapping profile (docs/stage-1-design.md section 5).

Imports only microgrid.ontology from the rest of the package (see tests/test_architecture.py).
"""

from microgrid.mapping.errors import MappingError
from microgrid.mapping.importer import ImportResult, import_file, import_table
from microgrid.mapping.profile import FamilyPattern, FieldRule, MappingProfile, load_profile, parse_profile
from microgrid.mapping.report import ConceptReport, ImportReport

__all__ = [
    "ConceptReport",
    "FamilyPattern",
    "FieldRule",
    "ImportReport",
    "ImportResult",
    "MappingError",
    "MappingProfile",
    "import_file",
    "import_table",
    "load_profile",
    "parse_profile",
]
