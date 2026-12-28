"""How much of a state's commercial energy sales ComStock should reach, given the kinds of building it leaves out.

The figures are data, in ``coverage.yaml`` in this folder (format: docs/reference/reference-data.md).
"""

from __future__ import annotations

import datetime
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from microgrid.reference.data_warnings import Evidence, read_added, read_evidence
from microgrid.reference.errors import ReferenceDataError
from microgrid.reference.sales import FUELS
from microgrid.reference.strict import identifier, mapping, read_entries, shorten, text

SHIPPED = Path(__file__).with_name("coverage.yaml")
COVERAGE_VERSION = 1


@dataclass(frozen=True)
class CoverageBenchmark:
    """``expected_share`` is model over sales if the model were exact for the kinds of building it has.

    It is a national average. ``noise`` is its stated uncertainty: a model whose share differs from the expected one by
    less than this fraction of it cannot be told from an exact one.
    """

    id: str
    product: str
    sector: str
    fuel: str
    year: int
    expected_share: float
    noise: float
    text: str  # how it was worked out
    evidence: Evidence
    added: datetime.date


def commercial_coverage(path: Path | None = None) -> dict[str, CoverageBenchmark]:
    """Fuel -> benchmark, from the shipped file or the one at ``path``. Anything unexpected in it is refused."""
    path = path or SHIPPED
    seen: set[str] = set()
    out: dict[str, CoverageBenchmark] = {}
    for i, raw in enumerate(read_entries(path, COVERAGE_VERSION, "benchmarks")):
        where = f"{path.name}: benchmarks[{i}]"
        found = _benchmark(raw, where, seen)
        if found.fuel in out:
            raise ReferenceDataError(f"{where}: {found.fuel} has a benchmark already")
        out[found.fuel] = found
    return out


def _benchmark(raw: Any, where: str, seen: set[str]) -> CoverageBenchmark:
    entry = mapping(raw, where, tuple(CoverageBenchmark.__dataclass_fields__))
    name = identifier(entry["id"], f"{where}: id", seen)
    for key, allowed in (("product", ("comstock",)), ("sector", ("commercial",)), ("fuel", FUELS)):
        if entry[key] not in allowed:
            raise ReferenceDataError(f"{where}: {key} must be one of {allowed}, got {shorten(entry[key])}")
    if type(entry["year"]) is not int:
        raise ReferenceDataError(f"{where}: year must be a year such as 2018, got {shorten(entry['year'])}")
    for key in ("expected_share", "noise"):
        if type(entry[key]) is not float or not 0 < entry[key] < 1:
            raise ReferenceDataError(f"{where}: {key} must be between 0 and 1, such as 0.68, got {shorten(entry[key])}")
    checked: dict[str, Any] = {
        "id": name,
        "text": text(entry["text"], f"{where}: text"),
        "evidence": read_evidence(entry["evidence"], where),
        "added": read_added(entry["added"], where),
    }
    return CoverageBenchmark(**(entry | checked))
