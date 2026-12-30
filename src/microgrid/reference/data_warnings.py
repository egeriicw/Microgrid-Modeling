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
from microgrid.reference.strict import identifier, mapping, read_entries, shorten, text

SHIPPED = Path(__file__).with_name("warnings.yaml")
WARNINGS_VERSION = 1
PER_FLOOR_AREA, PER_BUILDING = "per_floor_area", "per_building"
RATIOS = (PER_FLOOR_AREA, PER_BUILDING)  # figures that divide one measure by another


@dataclass(frozen=True)
class Evidence:
    document: str  # path in the repository
    section: str  # its heading


@dataclass(frozen=True)
class DataWarning:
    """One known problem. A scope field that is None means the problem is not limited to one value of it.

    ``ratios``: which of ``RATIOS`` are doubtful too; None means both, and an empty tuple totals only.
    ``normal_ratios``: pairs of one of them and a measure for which it was compared and found normal.
    """

    id: str
    product: str
    state: str
    county: str | None
    building_use: str | None
    measures: tuple[str, ...] | None
    text: str
    evidence: Evidence
    added: datetime.date
    ratios: tuple[str, ...] | None = None
    normal_ratios: tuple[tuple[str, str], ...] = ()

    def touches(
        self,
        building_use: str | None = None,
        measure: str | None = None,
        ratio: str | None = None,
        ratio_of: str | None = None,
    ) -> bool:
        """Whether a figure on this use and measure is affected. None means the figure is not limited in that way.

        ``ratio``: which of ``RATIOS`` the figure is, or None for a count, a total or a share of one.
        ``ratio_of``: the measure that the ratio divides, where ``measure`` is the one it is divided by.
        """
        if ratio is not None and ratio not in RATIOS:
            raise ReferenceDataError(f"a ratio is one of {RATIOS}, not {shorten(ratio)}")
        return (
            (None in (self.building_use, building_use) or self.building_use == building_use)
            and (self.measures is None or measure is None or any(_overlap(m, measure) for m in self.measures))
            and (ratio is None or self._doubts(ratio, ratio_of or measure, mixed=building_use is None))
        )

    def _doubts(self, ratio: str, measure: str | None, mixed: bool) -> bool:
        """Whether the ratio of ``measure`` is doubtful. Too much of one use in a group of several shifts the group's
        ratio even where the ratio of that use is right."""
        if mixed and self.building_use is not None:
            return True
        return (self.ratios is None or ratio in self.ratios) and (ratio, measure) not in self.normal_ratios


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
        and w.touches(building_use, measure)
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
        raise ReferenceDataError(f"{where}: product must be one of {PRODUCTS}, got {shorten(product)}")
    if state not in STATE_FIPS:
        raise ReferenceDataError(f"{where}: state must be a two-letter abbreviation, got {shorten(state)}")
    if county is not None and not re.fullmatch(STATE_FIPS[state] + "[0-9]{3}", county):
        raise ReferenceDataError(f"{where}: county must be a five-digit code in {state}, got {shorten(county)}")
    uses = ontology.concept("building_use").allowed_values
    if building_use is not None and building_use not in uses:
        raise ReferenceDataError(f"{where}: building_use must be one of {uses}, got {shorten(building_use)}")
    if measure is not None and measure not in _measures(ontology):
        raise ReferenceDataError(f"{where}: measure must be a number concept in the ontology, got {shorten(measure)}")


def _warning(raw: Any, where: str, ontology: Ontology, seen: set[str]) -> DataWarning:
    entry = mapping(raw, where, ("id", "scope", "text", "evidence", "added"))
    name = identifier(entry["id"], f"{where}: id", seen)
    optional = ("county", "building_use", "measure", "ratios", "normal_ratios")
    scope = mapping(entry["scope"], f"{where}: scope", ("product", "state"), optional)
    measures = _read_measures(scope.pop("measure"), f"{where}: scope: measure") if "measure" in scope else None
    ratios = _read_ratios(scope.pop("ratios"), f"{where}: scope: ratios") if "ratios" in scope else None
    normal = _read_normal(scope.pop("normal_ratios", None), ratios, ontology, f"{where}: scope: normal_ratios")
    scope = {k: text(v, f"{where}: scope: {k}") for k, v in scope.items()}
    product, state, county, use = scope["product"], scope["state"], scope.get("county"), scope.get("building_use")
    for measure in measures or (None,):
        _check_scope(product, state, county, use, measure, ontology, f"{where}: scope")
    evidence, added = read_evidence(entry["evidence"], where), read_added(entry["added"], where)
    plain = text(entry["text"], f"{where}: text")
    return DataWarning(name, product, state, county, use, measures, plain, evidence, added, ratios, normal)


def _read_measures(raw: Any, where: str) -> tuple[str, ...]:
    """One measure, or a list of them."""
    if raw == []:
        raise ReferenceDataError(f"{where}: must name at least one measure, or be left out")
    measures = tuple(text(m, where) for m in (raw if isinstance(raw, list) else [raw]))
    if len(set(measures)) < len(measures):
        raise ReferenceDataError(f"{where}: names a measure twice")
    return measures


def _read_ratios(raw: Any, where: str) -> tuple[str, ...]:
    """The word none, or a list of ratios."""
    if raw == "none":
        return ()
    if not isinstance(raw, list) or not raw or any(r not in RATIOS for r in raw):
        raise ReferenceDataError(f"{where}: must be none, or a list with one or both of {RATIOS}, got {shorten(raw)}")
    if len(set(raw)) < len(raw):
        raise ReferenceDataError(f"{where}: names a ratio twice")
    return tuple(raw)


def _read_normal(
    raw: Any, ratios: tuple[str, ...] | None, ontology: Ontology, where: str
) -> tuple[tuple[str, str], ...]:
    """A ratio, and the measures for which it is known to be normal."""
    if raw is None:
        return ()
    if not isinstance(raw, dict) or not raw or any(r not in RATIOS for r in raw):
        raise ReferenceDataError(f"{where}: must have one or both of {RATIOS} as keys, got {shorten(raw)}")
    out = []
    for ratio, measures in raw.items():
        if ratios is not None and ratio not in ratios:
            raise ReferenceDataError(f"{where}: {ratio} is not marked at all by the ratios of this warning")
        for measure in _read_measures(measures, f"{where}: {ratio}"):
            if measure not in _measures(ontology):
                raise ReferenceDataError(f"{where}: must be number concepts in the ontology, got {shorten(measure)}")
            out.append((ratio, measure))
    return tuple(out)


def read_evidence(raw: Any, where: str) -> Evidence:
    source = mapping(raw, f"{where}: evidence", ("document", "section"))
    document = text(source["document"], f"{where}: evidence: document")
    if PurePosixPath(document).is_absolute() or ".." in PurePosixPath(document).parts:
        raise ReferenceDataError(
            f"{where}: evidence: document must be a path in the repository, got {shorten(document)}"
        )
    return Evidence(document, text(source["section"], f"{where}: evidence: section"))


def read_added(raw: Any, where: str) -> datetime.date:
    if type(raw) is not datetime.date:
        raise ReferenceDataError(f"{where}: added must be a date such as 2026-12-24, got {shorten(raw)}")
    return raw
