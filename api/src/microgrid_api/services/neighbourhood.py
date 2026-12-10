"""A short description of a run's neighbourhood, built by the server from the stored snapshot (L2-4 S2), so the web's
runs list needs no detail call per row.

Only registry labels, numbers and a cleaned, length-capped composition name are shown. A category is given a registry
label only when its key is a registry building type with the same data source; any other category (a raw config may
name categories anything) is shown as "Other ResStock building type" / "Other ComStock building type", never by its
client-chosen key. Odd or old snapshots give None instead of failing the list.
"""

from __future__ import annotations

import math
import unicodedata
from typing import Any

from microgrid.community_load.registry import BuildingTypeRegistry
from pydantic import BaseModel

MAX_NAME = 80
MAX_SUMMARY_TYPES = 4
MAX_SUMMARY = 240
# Characters a name may not keep: Unicode format characters (category Cf: every bidi control such as U+061C or U+202E,
# zero-width characters, soft hyphen, tag characters) are removed; control, separator, private-use and unassigned
# characters (Cc, Zl, Zp, Co, Cs, Cn) become spaces.
_DROP = frozenset({"Cf"})
_SPACE = frozenset({"Cc", "Zl", "Zp", "Co", "Cs", "Cn"})
_SOURCES = {"resstock": "ResStock", "comstock": "ComStock"}


class NeighbourhoodType(BaseModel):
    building_type: str | None  # the registry key, or None for a category that is not a registry type
    label: str
    fixed_count: int | None
    min_fraction: float | None
    max_fraction: float | None


class Neighbourhood(BaseModel):
    name: str | None  # cleaned and capped at MAX_NAME characters
    total_buildings: int | None
    building_types: list[NeighbourhoodType]
    summary: str  # e.g. "Corner block: 20 buildings: Small multifamily 5, Office 20–60%, ..."


def clean_name(value: Any) -> str | None:
    if not isinstance(value, str):
        return None
    kept = []
    for ch in value[: MAX_NAME * 8]:  # bounded work on hostile input
        category = unicodedata.category(ch)
        if category in _DROP:
            continue
        kept.append(" " if category in _SPACE else ch)
    text = " ".join("".join(kept).split())
    if not text:
        return None
    return text if len(text) <= MAX_NAME else text[: MAX_NAME - 1].rstrip() + "…"


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        return None
    return float(value)


def _type(key: Any, bounds: Any, registry: BuildingTypeRegistry) -> NeighbourhoodType | None:
    if not isinstance(bounds, dict):
        return None
    source = bounds.get("source")
    if source not in _SOURCES:
        return None
    if isinstance(key, str) and key in registry and registry.get(key).source == source:
        registry_key: str | None = key
        label = registry.get(key).label
    else:
        registry_key, label = None, f"Other {_SOURCES[source]} building type"
    fixed = bounds.get("fixed_count")
    if isinstance(fixed, int) and not isinstance(fixed, bool) and fixed >= 0:
        return NeighbourhoodType(
            building_type=registry_key, label=label, fixed_count=fixed, min_fraction=None, max_fraction=None
        )
    lo, hi = _number(bounds.get("min_fraction", 0.0)), _number(bounds.get("max_fraction", 1.0))
    if lo is None or hi is None:
        return None
    return NeighbourhoodType(
        building_type=registry_key, label=label, fixed_count=None, min_fraction=lo, max_fraction=hi
    )


def _pct(x: float) -> str:
    return f"{round(x * 100, 1):g}"


def _part(t: NeighbourhoodType) -> str:
    if t.fixed_count is not None:
        return f"{t.label} {t.fixed_count}"
    assert t.min_fraction is not None and t.max_fraction is not None
    if t.min_fraction == t.max_fraction:
        return f"{t.label} {_pct(t.min_fraction)}%"
    return f"{t.label} {_pct(t.min_fraction)}–{_pct(t.max_fraction)}%"


def describe(snapshot: Any, registry: BuildingTypeRegistry) -> Neighbourhood | None:
    if not isinstance(snapshot, dict):
        return None
    composition = snapshot.get("composition")
    if not isinstance(composition, dict):
        return None
    categories = composition.get("categories")
    if not isinstance(categories, dict):
        return None
    total = composition.get("total_buildings")
    total = total if isinstance(total, int) and not isinstance(total, bool) and total >= 0 else None
    scenario = snapshot.get("scenario")
    name = clean_name(scenario.get("name")) if isinstance(scenario, dict) else None
    types = [t for key, bounds in categories.items() if (t := _type(key, bounds, registry)) is not None]
    head = f"{total} buildings" if total is not None else "buildings"
    if name:
        head = f"{name}: {head}"
    shown: list[str] = []
    for t in types[:MAX_SUMMARY_TYPES]:  # whole parts only, within MAX_SUMMARY (room kept for "and N more")
        part = _part(t)
        if len(head) + 2 + len(", ".join([*shown, part])) + len(", and 99 more") > MAX_SUMMARY:
            break
        shown.append(part)
    if len(types) > len(shown):
        shown.append(f"and {len(types) - len(shown)} more")
    summary = f"{head}: {', '.join(shown)}" if shown else head
    return Neighbourhood(name=name, total_buildings=total, building_types=types, summary=summary)
