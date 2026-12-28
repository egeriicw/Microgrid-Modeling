"""What the columns of the hourly store mean: units, definitions and basis, from the ontology's hourly family.

The store is laid out by ``reduce.py``. ``check_columns`` stops everything if that layout and the ontology ever differ.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from functools import cache
from types import MappingProxyType

from microgrid.ontology import Concept, ConceptFamily, Ontology, load_ontology
from microgrid.profiles.errors import ProfileError

FAMILY = "hourly_energy"
PER_HOUR = " per hour"  # a unit of the family is an energy unit and this


def _family(ontology: Ontology) -> ConceptFamily:
    found = [f for f in ontology.families if f.key == FAMILY]
    if len(found) != 1:
        raise ProfileError(f"the ontology has no concept family {FAMILY}, which says what hourly columns mean")
    return found[0]


@cache  # reading the ontology takes a good part of a second
def hourly_concepts(product: str) -> Mapping[str, tuple[Concept, str]]:
    """Column -> its concept and its definition in full, for the hourly concepts of ``product``, in their order."""
    family = _family(load_ontology())
    return MappingProxyType(
        {
            c.key: (c, " ".join(filter(None, (c.description, family.description))))
            for c in family.members
            if product in dict(c.basis)
        }
    )


def check_columns(columns: Sequence[str], rests: Mapping[str, tuple[str, ...]], product: str) -> None:
    """Refuse unless ``columns`` are the hourly concepts of ``product``. ``rests``: each column that is the rest of a
    fuel's total -> the columns taken off it."""
    concepts = hourly_concepts(product)
    differ = sorted(set(columns) ^ set(concepts))
    if differ:
        raise ProfileError(f"{', '.join(differ)}: not in both the hourly store of {product} and the ontology")
    for column in columns:
        if (listed := concepts[column][0].total_minus) != rests.get(column, ()):
            raise ProfileError(
                f"{column} is the total without {list(rests.get(column, ()))} in the store, but the ontology says "
                f"without {list(listed)}"
            )


def units(columns: Sequence[str], product: str) -> dict[str, str]:
    return {c: str(hourly_concepts(product)[c][0].unit) for c in columns}


def definitions(columns: Sequence[str], product: str) -> dict[str, str]:
    return {c: hourly_concepts(product)[c][1] for c in columns}


def energy_unit(column: str, product: str) -> str:
    """The unit of the energy in one hour, which is what a row of the store holds: ``kWh`` for ``kWh per hour``."""
    unit = str(hourly_concepts(product)[column][0].unit)
    if not unit.endswith(PER_HOUR):
        raise ProfileError(f"the ontology gives {column} the unit {unit!r}, which is not an energy per hour")
    return unit.removesuffix(PER_HOUR)


def basis(columns: Sequence[str], product: str) -> str:
    """What one model stands for."""
    found = {dict(hourly_concepts(product)[c][0].basis)[product] for c in columns}
    if len(found) != 1:
        raise ProfileError(f"the ontology gives the hourly columns of {product} different bases: {sorted(found)}")
    return found.pop()
