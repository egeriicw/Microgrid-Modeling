"""Known problems in the stock data, in plain words, for a report to show beside the figures they affect.

The register is ``warnings.yaml`` in this folder (format: docs/reference/reference-data.md).
"""

from __future__ import annotations

import datetime
import re
from dataclasses import dataclass
from functools import cache
from pathlib import Path, PurePosixPath
from typing import Any

from microgrid.datasets.identity import PRODUCTS
from microgrid.ontology import Ontology, load_ontology
from microgrid.reference.errors import ReferenceDataError
from microgrid.reference.states import STATE_FIPS
from microgrid.reference.strict import identifier, mapping, read_entries, text

SHIPPED = Path(__file__).with_name("warnings.yaml")
WARNINGS_VERSION = 1


@dataclass(frozen=True)
class Evidence:
    document: str  # path in the repository
    section: str  # its heading


@dataclass(frozen=True)
class DataWarning:
    """One known problem. A scope field that is None means the problem is not limited to one value of it."""

    id: str
    product: str
    state: str
    county: str | None
    building_use: str | None
    measure: str | None
    text: str
    evidence: Evidence
    added: datetime.date


def load_warnings(path: Path | None = None) -> tuple[DataWarning, ...]:
    """The shipped register, or the one at ``path``. Anything unexpected in it is refused."""
    ontology = _ontology()
    path = path or SHIPPED
    seen: set[str] = set()
    raw = read_entries(path, WARNINGS_VERSION, "warnings")
    return tuple(_warning(entry, f"{path.name}: warnings[{i}]", ontology, seen) for i, entry in enumerate(raw))


def warnings_for(
    product: str,
    state: str,
    county: str | None = None,
    building_use: str | None = None,
    measure: str | None = None,
    *,
    register: tuple[DataWarning, ...] | None = None,
) -> list[DataWarning]:
    """The warnings that touch what a report covers.

    Leaving an argument out means the report is not limited in that way, so warnings about any part of it are
    returned: a whole-state report gets its counties' warnings. ``measure`` is a number concept (``weight`` is the
    count of buildings), or ``annual_energy`` for all energy.
    """
    _check_scope(product, state, county, building_use, measure, _ontology(), "warnings_for")
    return [
        w
        for w in (_shipped() if register is None else register)
        if (w.product, w.state) == (product, state)
        and (None in (w.county, county) or w.county == county)
        and (None in (w.building_use, building_use) or w.building_use == building_use)
        and (w.measure is None or measure is None or _overlap(w.measure, measure))
    ]


@cache
def _ontology() -> Ontology:
    return load_ontology()


@cache
def _shipped() -> tuple[DataWarning, ...]:
    return load_warnings()


def _overlap(a: str, b: str) -> bool:
    """Same measure, or one is the family the other belongs to."""
    return a == b or a.startswith(b + ".") or b.startswith(a + ".")


def _measures(ontology: Ontology) -> set[str]:
    families = {f.key for f in ontology.families} | {m.key for f in ontology.families for m in f.members}
    return families | {c.key for c in ontology.concepts if c.dtype == "number"}


def _check_scope(
    product: str,
    state: str,
    county: str | None,
    building_use: str | None,
    measure: str | None,
    ontology: Ontology,
    where: str,
) -> None:
    if product not in PRODUCTS:
        raise ReferenceDataError(f"{where}: product must be one of {PRODUCTS}, got {product!r}")
    if state not in STATE_FIPS:
        raise ReferenceDataError(f"{where}: state must be a two-letter abbreviation, got {state!r}")
    if county is not None and not re.fullmatch(STATE_FIPS[state] + "[0-9]{3}", county):
        raise ReferenceDataError(f"{where}: county must be a five-digit code in {state}, got {county!r}")
    uses = ontology.concept("building_use").allowed_values
    if building_use is not None and building_use not in uses:
        raise ReferenceDataError(f"{where}: building_use must be one of {uses}, got {building_use!r}")
    if measure is not None and measure not in _measures(ontology):
        raise ReferenceDataError(f"{where}: measure must be a number concept in the ontology, got {measure!r}")


def _warning(raw: Any, where: str, ontology: Ontology, seen: set[str]) -> DataWarning:
    entry = mapping(raw, where, ("id", "scope", "text", "evidence", "added"))
    name = identifier(entry["id"], f"{where}: id", seen)
    optional = ("county", "building_use", "measure")
    scope = mapping(entry["scope"], f"{where}: scope", ("product", "state"), optional)
    scope = {k: text(v, f"{where}: scope: {k}") for k, v in scope.items()}
    product, state = scope["product"], scope["state"]
    county, use, measure = (scope.get(k) for k in optional)
    _check_scope(product, state, county, use, measure, ontology, f"{where}: scope")
    evidence, added = read_evidence(entry["evidence"], where), read_added(entry["added"], where)
    plain = text(entry["text"], f"{where}: text")
    return DataWarning(name, product, state, county, use, measure, plain, evidence, added)


def read_evidence(raw: Any, where: str) -> Evidence:
    source = mapping(raw, f"{where}: evidence", ("document", "section"))
    document = text(source["document"], f"{where}: evidence: document")
    if PurePosixPath(document).is_absolute() or ".." in PurePosixPath(document).parts:
        raise ReferenceDataError(f"{where}: evidence: document must be a path in the repository, got {document!r}")
    return Evidence(document, text(source["section"], f"{where}: evidence: section"))


def read_added(raw: Any, where: str) -> datetime.date:
    if type(raw) is not datetime.date:
        raise ReferenceDataError(f"{where}: added must be a date such as 2026-12-24, got {raw!r}")
    return raw
