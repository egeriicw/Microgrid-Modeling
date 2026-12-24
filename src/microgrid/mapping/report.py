"""What an import did: what mapped, what did not, and what was filled."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

import numpy as np

from microgrid.ontology import Problem

UNUSED_NAMES_SHOWN = 50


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
    unrecognised: tuple[Problem, ...]  # one per concept and distinct source value; those rows are now missing
    type_problems: tuple[Problem, ...]  # one per concept; those rows are now missing
    unmapped_fields: tuple[str, ...]  # fit a family pattern but are not in its tables
    unused_fields: tuple[str, ...]  # every source field no rule used, including unmapped_fields

    def to_dict(self) -> dict[str, Any]:
        """Plain data that ``json.dumps`` accepts. Long lists of unused fields are cut; the count is not."""
        return {
            "profile": self.profile,
            "profile_version": self.profile_version,
            "source": dict(self.source),
            "ontology_version": self.ontology_version,
            "rows_in": self.rows_in,
            "rows_out": self.rows_out,
            "concepts": [c.to_dict() for c in self.concepts],
            "unrecognised_values": [
                {"concept": p.concept, "value": _plain(p.value), "count": p.count} for p in self.unrecognised
            ],
            "type_problems": [
                {"concept": p.concept, "count": p.count, "message": p.message} for p in self.type_problems
            ],
            "unmapped_fields": list(self.unmapped_fields),
            "unused_field_count": len(self.unused_fields),
            "unused_fields": list(self.unused_fields[:UNUSED_NAMES_SHOWN]),
        }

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
            if c.filled_by_default:
                line += f", {c.filled_by_default} filled by default"
            if c.estimated:
                line += f", {c.estimated} estimated"
            lines.append(line)
        lines += [f"  {c.concept}: no source unit stated, taken as {c.unit}" for c in self.concepts if c.unit_assumed]
        for title, problems in (
            ("Unrecognised values, now missing", self.unrecognised),
            ("Values of the wrong type, now missing", self.type_problems),
        ):
            lines.append(f"{title}: {'none' if not problems else ''}".rstrip())
            lines += [f"  {p.message}" for p in problems]
        if self.unmapped_fields:
            lines.append("Source fields that fit a family pattern but are not mapped:")
            lines += [f"  {name}" for name in self.unmapped_fields]
        lines.append(f"{len(self.unused_fields)} source fields not used by any rule")
        return "\n".join(lines)


def _plain(v: Any) -> Any:
    if isinstance(v, np.generic):
        v = v.item()
    if v is None or isinstance(v, (str, bool, int)) or (isinstance(v, float) and math.isfinite(v)):
        return v
    return [_plain(x) for x in v] if isinstance(v, (tuple, list)) else repr(v)
