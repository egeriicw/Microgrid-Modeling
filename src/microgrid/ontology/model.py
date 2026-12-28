"""Ontology objects and column validation. Building them from YAML is ``loader.py``'s job."""

from __future__ import annotations

import math
import numbers
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal
from functools import cached_property
from typing import Any

import numpy as np
import pandas as pd

DTYPES = ("category", "number", "integer", "code", "text")
# What one row's value describes: a single home, or the whole building.
BASES = ("dwelling_unit", "building")
# How the fields linked to one concept combine:
#   sum            add them all up
#   first_present  take the first that says something about the concept; "None", a gap, or a value about something else
#                  counts as absent, except in the last field, which always answers
#   split          one field holds this concept beside another; take only this concept's part
RELATIONS = ("sum", "first_present", "split")
_EXAMPLES = 5  # how many bad values a message about a whole column shows


class OntologyError(ValueError):
    """Raised for any invalid ontology content or an unknown concept. Never raised for problems in data."""


@dataclass(frozen=True)
class Problem:
    """One thing wrong with a data column. ``value`` is set only for ``unrecognised_value``."""

    concept: str
    kind: str  # "wrong_type" or "out_of_range" (one per column each), or "unrecognised_value" (one per distinct value)
    count: int  # rows affected
    message: str
    value: Any = None  # the raw value, or a text stand-in when Python cannot print it


@dataclass(frozen=True)
class Links:
    """Names under which outside vocabularies carry a concept. A relation is None when one field is the concept."""

    resstock: tuple[str, ...] = ()
    comstock: tuple[str, ...] = ()
    bedes: tuple[str, ...] = ()
    resstock_relation: str | None = None  # one of RELATIONS
    comstock_relation: str | None = None


@dataclass(frozen=True)
class Concept:
    key: str
    label: str
    dtype: str
    unit: str | None
    allowed_values: tuple[str, ...] = ()
    description: str = ""
    links: Links = field(default_factory=Links)
    definitions: tuple[tuple[str, str], ...] = ()  # (allowed value, meaning), where the name alone is ambiguous
    basis: tuple[tuple[str, str], ...] = ()  # (product, one of BASES) for each linked product
    minimum: float | None = None  # smallest and largest value allowed, in the concept's unit
    maximum: float | None = None
    counterpart: str | None = None  # the concept of the family's counterpart that means the same
    total_minus: tuple[str, ...] = ()  # this is the fuel's total less these concepts, where it has no counterpart

    def validate(self, series: pd.Series) -> list[Problem]:
        """Problems in ``series``, most frequent first. Reports, never raises, whatever the data holds.

        Missing values are not problems here: whether a gap is acceptable is for the import report to judge.
        """
        if not isinstance(series, pd.Series):
            raise TypeError(f"{self.key}: validate needs a pandas Series, got {type(series).__name__}")
        if self._is_clean_number_column(series):
            return []
        bad: dict[str, list[Any]] = {}
        for v in series.astype(object):
            kind = self.problem_kind(v)
            if kind:
                bad.setdefault(kind, []).append(v)
        if self.dtype == "category":
            return [
                Problem(self.key, "unrecognised_value", n, f"{self.key}: {shown} is not an allowed value ({n} rows)", v)
                for v, shown, n in _count(bad.get("unrecognised_value", []))
            ]
        what = {"wrong_type": f"not a valid {self.dtype}", "out_of_range": f"outside the allowed range ({self.range})"}
        problems = []
        for kind, values in sorted(bad.items(), key=lambda kv: -len(kv[1])):
            examples = ", ".join(shown for _, shown, _ in _count(values)[:_EXAMPLES])
            message = f"{self.key}: {len(values)} rows are {what[kind]}, for example {examples}"
            problems.append(Problem(self.key, kind, len(values), message))
        return problems

    def problem_kind(self, value: Any) -> str | None:
        """What is wrong with one value: the ``kind`` of the Problem it would give, or None. Never raises."""
        if _is_missing(value):
            return None
        if self.dtype == "category":
            return None if _holds(lambda v: isinstance(v, str) and v in self._allowed, value) else "unrecognised_value"
        if not _holds(_ACCEPTS[self.dtype], value):
            return "wrong_type"
        return None if _holds(self._in_range, value) else "out_of_range"

    @property
    def range(self) -> str:
        limits = (("minimum", self.minimum), ("maximum", self.maximum))
        return ", ".join(f"{name} {limit}" for name, limit in limits if limit is not None)

    @cached_property
    def _allowed(self) -> frozenset[str]:
        return frozenset(self.allowed_values)

    def _in_range(self, v: Any) -> bool:
        return (self.minimum is None or v >= self.minimum) and (self.maximum is None or v <= self.maximum)

    def _is_clean_number_column(self, series: pd.Series) -> bool:
        """A quick yes for a plain number column with nothing wrong in it. Anything else is looked at value by value."""
        dtype = series.dtype
        if self.dtype not in ("number", "integer") or not isinstance(dtype, np.dtype) or dtype.kind not in "iuf":
            return False
        if not all(_is_exact(limit, dtype) for limit in (self.minimum, self.maximum) if limit is not None):
            return False
        v = series.to_numpy()
        v = v[~np.isnan(v)]
        ok = np.isfinite(v)
        if self.dtype == "integer":
            ok &= v == np.floor(v)
        if self.minimum is not None:
            ok &= v >= self.minimum
        if self.maximum is not None:
            ok &= v <= self.maximum
        return bool(ok.all())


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
    basis: tuple[tuple[str, str], ...] = ()  # (product, one of BASES)
    counterpart: str | None = None  # another family with the same meanings, such as annual_energy for hourly_energy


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


def _count(values: list[Any]) -> list[tuple[Any, str, int]]:
    """(value, how to print it, count) for each distinct value, most frequent first.

    Compares type and printed form, which keeps 1 and True apart and copes with unhashable values. Values of one type
    that cannot be printed are counted together, and a text stand-in replaces the value so a report can be printed.
    """
    first: dict[tuple[type, str], tuple[Any, str]] = {}
    counts: Counter[tuple[type, str]] = Counter()
    for v in values:
        try:
            shown = repr(v)
        except Exception:
            shown = v = f"<{type(v).__name__} that cannot be printed>"
        k = (type(v), shown)
        first.setdefault(k, (v, shown))
        counts[k] += 1
    return [(*first[k], n) for k, n in counts.most_common()]


def _is_exact(limit: float, dtype: np.dtype) -> bool:
    """Whether numpy compares a column of ``dtype`` with ``limit`` as if neither had been rounded."""
    if dtype.kind in "iu":  # against a float limit the column becomes float64, which is exact below 2**53
        return isinstance(limit, int) or abs(limit) < 2**53
    try:
        with np.errstate(over="ignore"):
            return dtype.type(limit).item() == limit
    except OverflowError:
        return False


def _is_missing(v: Any) -> bool:
    if isinstance(v, Decimal):  # pandas compares it with itself, which raises for a signalling NaN
        return v.is_qnan()
    try:
        return pd.isna(v) is True  # a list gives an array: not missing
    except Exception:
        return False


def _holds(test: Callable[[Any], bool], v: Any) -> bool:
    """``test(v)``, where a value so broken that the test itself fails does not pass."""
    try:
        return test(v)
    except Exception:
        return False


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
