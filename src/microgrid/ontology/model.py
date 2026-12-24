"""Ontology objects and column validation. Building them from YAML is ``loader.py``'s job."""

from __future__ import annotations

import math
import numbers
from collections import Counter
from collections.abc import Callable, Hashable
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

import pandas as pd

DTYPES = ("category", "number", "integer", "code", "text")
_EXAMPLES = 5  # how many bad values a wrong_type message shows


class OntologyError(ValueError):
    """Raised for any invalid ontology content or an unknown concept. Never raised for problems in data."""


@dataclass(frozen=True)
class Problem:
    """One thing wrong with a data column. ``value`` is set only for ``unrecognised_value``."""

    concept: str
    kind: str  # "wrong_type" (one per column) or "unrecognised_value" (one per distinct value)
    count: int  # rows affected
    message: str
    value: Any = None


@dataclass(frozen=True)
class Links:
    """Names under which outside vocabularies carry a concept."""

    resstock: tuple[str, ...] = ()
    comstock: tuple[str, ...] = ()
    bedes: tuple[str, ...] = ()


@dataclass(frozen=True)
class Concept:
    key: str
    label: str
    dtype: str
    unit: str | None
    allowed_values: tuple[str, ...] = ()
    description: str = ""
    links: Links = field(default_factory=Links)

    def validate(self, series: pd.Series) -> list[Problem]:
        """Problems in ``series``, most frequent first. Reports, never raises, whatever the data holds.

        Missing values are not problems here: whether a gap is acceptable is for the import report to judge.
        """
        if not isinstance(series, pd.Series):
            raise TypeError(f"{self.key}: validate needs a pandas Series, got {type(series).__name__}")
        values = list(series[series.notna()].astype(object))
        if self.dtype == "category":
            allowed = set(self.allowed_values)
            bad = _count([v for v in values if not (isinstance(v, str) and v in allowed)])
            return [
                Problem(self.key, "unrecognised_value", n, f"{self.key}: {v!r} is not an allowed value ({n} rows)", v)
                for v, n in bad
            ]
        accepts = _ACCEPTS[self.dtype]
        wrong = [v for v in values if not accepts(v)]
        if not wrong:
            return []
        examples = ", ".join(repr(v) for v, _ in _count(wrong)[:_EXAMPLES])
        message = f"{self.key}: {len(wrong)} rows are not a valid {self.dtype}, for example {examples}"
        return [Problem(self.key, "wrong_type", len(wrong), message)]


@dataclass(frozen=True)
class ConceptFamily:
    """Concepts that share a meaning and differ by fuel and end use, keyed ``<family>.<fuel>.<end_use>``."""

    key: str
    label: str
    dtype: str
    unit: str | None
    source_units: tuple[tuple[str, str], ...]  # (product, unit as published)
    fuels: tuple[tuple[str, str], ...]  # (key, label)
    end_uses: tuple[tuple[str, str], ...]  # (key, label)
    members: tuple[Concept, ...]
    description: str = ""


@dataclass(frozen=True)
class Ontology:
    version: int
    concepts: tuple[Concept, ...]
    families: tuple[ConceptFamily, ...] = ()

    def concept(self, key: str) -> Concept:
        """The concept named ``key``; a family member is named ``annual_energy.<fuel>.<end_use>``."""
        for c in self.concepts:
            if c.key == key:
                return c
        for f in self.families:
            for c in f.members:
                if c.key == key:
                    return c
        known = [c.key for c in self.concepts] + [f"{f.key}.<fuel>.<end_use>" for f in self.families]
        raise OntologyError(f"concept {key!r} is not in the ontology; known: {known}")


def _count(values: list[Any]) -> list[tuple[Any, int]]:
    """Distinct values with counts, most frequent first. Keeps 1 and True apart and copes with unhashable values."""
    first: dict[Hashable, Any] = {}
    counts: Counter[Hashable] = Counter()
    for v in values:
        k = (type(v), repr(v))
        first.setdefault(k, v)
        counts[k] += 1
    return [(first[k], n) for k, n in counts.most_common()]


def _is_number(v: Any) -> bool:
    if isinstance(v, bool):
        return False
    if isinstance(v, Decimal):
        return v.is_finite()
    if isinstance(v, numbers.Rational):  # includes integers of any size
        return True
    return isinstance(v, numbers.Real) and math.isfinite(v)


def _is_integer(v: Any) -> bool:
    # A float holding a whole number counts: pandas stores whole numbers with gaps as floats.
    return _is_number(v) and v == math.floor(v)


def _is_code(v: Any) -> bool:
    # Text only: a code read as a number has already lost its leading zeros.
    return isinstance(v, str) and bool(v.strip())


_ACCEPTS: dict[str, Callable[[Any], bool]] = {
    "number": _is_number,
    "integer": _is_integer,
    "code": _is_code,
    "text": lambda v: isinstance(v, str),
}
