"""What an import did: what mapped, what did not, and what was filled."""

from __future__ import annotations

import math
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

import numpy as np

from microgrid.ontology import Problem

UNUSED_NAMES_SHOWN = 50
VALUES_SHOWN = 20  # distinct bad values listed per concept and kind; the rest are counted

_KINDS = {
    "unrecognised_value": "not recognised",
    "wrong_type": "of the wrong type",
    "too_large": "too large to store",
    "out_of_range": "outside the allowed range",
}


@dataclass(frozen=True)
class ConceptReport:
    """Counts for one output column. ``filled_by_default`` and ``estimated`` are included in ``present``."""

    concept: str
    rule: str
    source_fields: tuple[str, ...]
    source_unit: str | None
    unit: str | None
    unit_assumed: bool  # a convertible unit the profile did not state, so taken to be the concept's own
    rows: int
    present: int
    filled_by_default: int
    estimated: int
    removed_by_missing_tokens: int  # source values, so a row with two inputs can count twice
    partly_missing: int  # rows left missing because only some of the inputs had a value

    @property
    def missing(self) -> int:
        return self.rows - self.present

    def to_dict(self) -> dict[str, Any]:
        return {
            "concept": self.concept,
            "rule": self.rule,
            "source_fields": list(self.source_fields),
            "source_unit": self.source_unit,
            "unit": self.unit,
            "unit_assumed": self.unit_assumed,
            "present": self.present,
            "missing": self.missing,
            "filled_by_default": self.filled_by_default,
            "estimated": self.estimated,
            "removed_by_missing_tokens": self.removed_by_missing_tokens,
            "partly_missing": self.partly_missing,
            "share_present": self.present / self.rows if self.rows else None,
            "share_missing": self.missing / self.rows if self.rows else None,
        }


@dataclass(frozen=True)
class ImportReport:
    profile: str
    profile_version: int
    source: tuple[tuple[str, Any], ...]
    ontology_version: int
    rows_in: int
    rows_out: int
    concepts: tuple[ConceptReport, ...]
    problems: tuple[Problem, ...]  # every bad value: one per concept and distinct value; those rows are now missing
    never_seen: tuple[tuple[str, str, Any], ...]  # (concept or pattern, setting, listed value the source never holds)
    notes: tuple[str, ...]  # what the import leaves as it is, where that applies to this table
    absent_pairs: tuple[tuple[str, str], ...]  # (concept, field) a family pattern covers but the source lacks
    unmapped_fields: tuple[str, ...]  # fit a family pattern but are not in its tables
    ignored_fields: tuple[str, ...]  # fit a family pattern and are left out by the profile
    unused_fields: tuple[str, ...]  # every source field no rule used, including the two kinds above

    @property
    def unrecognised(self) -> tuple[Problem, ...]:
        """One per concept and distinct source value."""
        return tuple(p for p in self.problems if p.kind == "unrecognised_value")

    @property
    def type_problems(self) -> tuple[Problem, ...]:
        """One per concept, for values of the wrong type or too large to store. ``problems`` has each value."""
        return tuple(_total(g) for g in _groups(self.problems) if g[0].kind in ("wrong_type", "too_large"))

    @property
    def range_problems(self) -> tuple[Problem, ...]:
        """One per concept, for values below its minimum or above its maximum. ``problems`` has each value."""
        return tuple(_total(g) for g in _groups(self.problems) if g[0].kind == "out_of_range")

    def to_dict(self) -> dict[str, Any]:
        """Plain data that ``json.dumps`` accepts. Long lists are cut and say how much is left out."""
        unrecognised = [g for g in _groups(self.problems) if g[0].kind == "unrecognised_value"]
        return {
            "profile": self.profile,
            "profile_version": self.profile_version,
            "source": dict(self.source),
            "ontology_version": self.ontology_version,
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "concepts": [c.to_dict() for c in self.concepts],
            "unrecognised_values": [
                {"concept": p.concept, "value": _plain(p.value), "count": p.count}
                for g in unrecognised
                for p in g[:VALUES_SHOWN]
            ],
            "unrecognised_values_not_shown": [
                {"concept": g[0].concept, "values": len(g) - VALUES_SHOWN, "rows": _rows(g[VALUES_SHOWN:])}
                for g in unrecognised
                if len(g) > VALUES_SHOWN
            ],
            "type_problems": self._grouped("wrong_type", "too_large"),
            "range_problems": self._grouped("out_of_range"),
            "never_seen": [{"where": w, "setting": s, "value": _plain(v)} for w, s, v in self.never_seen],
            "notes": list(self.notes),
            "absent_pairs": [{"concept": c, "field": f} for c, f in self.absent_pairs],
            "unmapped_fields": list(self.unmapped_fields),
            "ignored_fields": list(self.ignored_fields),
            "unused_field_count": len(self.unused_fields),
            "unused_fields": list(self.unused_fields[:UNUSED_NAMES_SHOWN]),
        }

    def _grouped(self, *kinds: str) -> list[dict[str, Any]]:
        return [
            {
                "concept": g[0].concept,
                "kind": g[0].kind,
                "count": _rows(g),
                "message": _total(g).message,
                "values": [{"value": _plain(p.value), "count": p.count} for p in g[:VALUES_SHOWN]],
                "further_values": max(len(g) - VALUES_SHOWN, 0),
                "further_rows": _rows(g[VALUES_SHOWN:]),
            }
            for g in _groups(self.problems)
            if g[0].kind in kinds
        ]

    def summary(self) -> str:
        source = ", ".join(f"{k} {v}" for k, v in self.source)
        lines = [
            f"Import through {self.profile} version {self.profile_version} ({source}), "
            f"ontology version {self.ontology_version}",
            f"{self.rows_in} rows in, {self.rows_out} rows out",
        ]
        for c in self.concepts:
            share = f" ({c.present / c.rows:.1%})" if c.rows else ""
            line = f"  {c.concept} [{c.rule}]: {c.present} present{share}, {c.missing} missing"
            for n, what in (
                (c.filled_by_default, "filled by default"),
                (c.estimated, "estimated"),
                (c.removed_by_missing_tokens, "removed by missing_tokens"),
                (c.partly_missing, "missing because only some of their source fields have a value"),
            ):
                line += f", {n} {what}" if n else ""
            lines.append(line)
        lines += [f"  {c.concept}: no source unit stated, taken as {c.unit}" for c in self.concepts if c.unit_assumed]
        lines += [f"  {where}: {setting} {value!r} never occurred" for where, setting, value in self.never_seen]
        lines += [f"  Note: {note}" for note in self.notes]
        lines.append(f"Values that could not be used, now missing: {'' if self.problems else 'none'}".rstrip())
        lines += describe(self.problems)
        for title, names in (
            ("Covered by a family pattern but not in the source:", [f"{f} ({c})" for c, f in self.absent_pairs]),
            ("Source fields that fit a family pattern but are not mapped:", self.unmapped_fields),
            ("Source fields that fit a family pattern and are ignored by the profile:", self.ignored_fields),
        ):
            if names:
                lines += [title, *(f"  {name}" for name in names)]
        lines.append(f"{len(self.unused_fields)} source fields not used by any rule")
        return "\n".join(lines)


def describe(problems: Iterable[Problem]) -> list[str]:
    """Lines for a person: a total per concept and kind, then its most frequent values."""
    lines = []
    for g in _groups(problems):
        lines.append(f"  {_total(g).message}")
        lines += [f"    {p.message}" for p in g[:VALUES_SHOWN]]
        rest = g[VALUES_SHOWN:]
        if rest:
            lines.append(f"    and {len(rest)} further distinct values in {_rows(rest)} rows")
    return lines


def _groups(problems: Iterable[Problem]) -> list[list[Problem]]:
    groups: dict[tuple[str, str], list[Problem]] = {}
    for p in problems:
        groups.setdefault((p.concept, p.kind), []).append(p)
    return list(groups.values())


def _rows(problems: list[Problem]) -> int:
    return sum(p.count for p in problems)


def _total(group: list[Problem]) -> Problem:
    concept, kind, n = group[0].concept, group[0].kind, _rows(group)
    return Problem(concept, kind, n, f"{concept}: {n} rows are {_KINDS[kind]}")


def _plain(v: Any) -> Any:
    if isinstance(v, np.generic):
        v = v.item()
    if isinstance(v, int) and v.bit_length() > 1000:
        return f"a whole number of {v.bit_length()} bits"  # Python refuses to print very long ones
    if v is None or isinstance(v, (str, bool, int)) or (isinstance(v, float) and math.isfinite(v)):
        return v
    if isinstance(v, (tuple, list)):
        return [_plain(x) for x in v]
    try:
        return repr(v)
    except Exception:
        return f"<{type(v).__name__} that cannot be printed>"
