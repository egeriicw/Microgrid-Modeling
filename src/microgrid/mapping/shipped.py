"""The mapping profiles that ship with the package, for public sources whose layout is known.

When importing several files and stacking the results: a ``<concept>__estimated`` column exists only in the results of
files that have an estimated or default-filled row. After stacking, fill the gaps in those columns with false, and treat
a column that no file has as all false. ComStock has one file per county, and many counties have no estimated story
count.

``floor_area`` is a representative value per size band in both NREL products, so it is an estimate in every row. It has
no ``__estimated`` column, and the import report does not say so: a profile has no way to pass a note to the report.
"""

from __future__ import annotations

from pathlib import Path

from microgrid.mapping.errors import MappingError
from microgrid.mapping.profile import MappingProfile, load_profile
from microgrid.ontology import Ontology

_FOLDER = Path(__file__).with_name("profiles")


def shipped_profiles() -> tuple[str, ...]:
    """Names ``load_shipped_profile`` accepts, in alphabetical order."""
    return tuple(sorted(p.stem for p in _FOLDER.glob("*.yaml")))


def load_shipped_profile(name: str, ontology: Ontology | None = None) -> MappingProfile:
    """Load a shipped profile by name, checked against ``ontology`` (the shipped one when None)."""
    known = shipped_profiles()
    if name not in known:
        raise MappingError(f"no shipped mapping profile {name!r}; known: {list(known)}")
    return load_profile(_FOLDER / f"{name}.yaml", ontology)
