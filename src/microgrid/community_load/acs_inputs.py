"""Turn ACS housing statistics into scenario settings for the load profiler.

Produces a config overlay (composition bounds and a multifamily unit mix) that `extends` a baseline
scenario. Every mapping here is an assumption stated in the code and the overlay comments; none is a
measured fact about the neighborhood.

Keys the overlay emits (the scenario loader must accept all of them):
  extends: <baseline file>
  composition.categories.<building type key>.{min_fraction, max_fraction, source}
  composition.total_buildings            (only when given)
  multifamily.unit_mix.<bedrooms 1..5>   (share, sums to 1)
"""

from __future__ import annotations

import math
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from microgrid.community_load.registry import default_registry
from microgrid.geo.acs import STRUCTURE_VARS, AcsHousingProfile

# ACS units-in-structure bin -> building type key (`building_types.yaml`). ACS has no stories, but the
# multifamily types are split by height, so this is a proxy. Replace with stories from footprints
# (microgrid.geo) when available.
DEFAULT_STRUCTURE_MAP: dict[str, str] = {
    "sf_detached": "sf_detached",
    "sf_attached": "sf_attached",
    "units_2": "mf_small",
    "units_3_4": "mf_small",
    "units_5_9": "mf_small",
    "units_10_19": "mf_small",
    "units_20_49": "mf_mid",
    "units_50_plus": "mf_large",
}
ACS_BINS = frozenset(STRUCTURE_VARS.values())
SOURCES = ("resstock", "comstock")
PLACES = 4  # decimal places written for every fraction
_UNIT = 10**PLACES


@dataclass(frozen=True)
class AcsDerivation:
    shares: dict[str, float]  # category -> share of modeled homes (sums to 1)
    unit_mix: dict[int, float]  # bedrooms -> share (sums to 1)
    unmodeled_units: int  # housing units in bins the structure map leaves out (default: mobile home, other)
    total_units: int


def category_shares(
    profile: AcsHousingProfile,
    structure_map: dict[str, str] | None = None,
) -> tuple[dict[str, float], int]:
    """Share of modeled homes per building type, and the count of units in bins the map leaves out."""
    mapping = DEFAULT_STRUCTURE_MAP if structure_map is None else structure_map
    unknown = sorted(set(mapping) - ACS_BINS)
    if unknown:
        raise ValueError(f"unknown ACS structure bin(s) {', '.join(unknown)}; known: {', '.join(sorted(ACS_BINS))}")
    registry = default_registry()
    not_types = sorted({c for c in mapping.values() if c not in registry})
    if not_types:
        known = ", ".join(t.key for t in registry.types)
        raise ValueError(
            f"structure map names building type(s) the registry does not define: {', '.join(not_types)}; known: {known}"
        )
    counts: dict[str, int] = {}
    for bin_name, cat in mapping.items():
        counts[cat] = counts.get(cat, 0) + profile.structures.get(bin_name, 0)
    modeled = sum(counts.values())
    if modeled == 0:
        raise ValueError(f"{profile.geography}: no housing units in modeled structure types.")
    unmodeled = sum(n for b, n in profile.structures.items() if b not in mapping)
    return {c: n / modeled for c, n in counts.items() if n > 0}, unmodeled


def bedroom_mix(profile: AcsHousingProfile) -> dict[int, float]:
    """Bedroom shares with studios counted as 1-bedroom (ResStock's `in.bedrooms` starts at 1 [verify]).

    Taken from ALL housing in the geography, so it leans toward bigger units than multifamily alone.
    Treat as a starting point and override from PUMS or local data where possible.
    """
    merged = dict(profile.bedrooms)
    merged[1] = merged.get(1, 0) + merged.pop(0, 0)
    total = sum(merged.values())
    if total == 0:
        raise ValueError(f"{profile.geography}: no bedroom counts.")
    return {n: c / total for n, c in sorted(merged.items()) if c > 0}


def derive(profile: AcsHousingProfile, structure_map: dict[str, str] | None = None) -> AcsDerivation:
    shares, unmodeled = category_shares(profile, structure_map)
    return AcsDerivation(shares, bedroom_mix(profile), unmodeled, profile.total_units)


def _largest_remainder(shares: dict[Any, float]) -> dict[Any, int]:
    """Shares (summing to 1) as whole units of 10**-PLACES that sum to exactly 10**PLACES.

    Each share is cut down to the unit below, and the units still missing go to the largest remainders
    (ties: first listed). So the written values add up to exactly 1 at the written precision.
    """
    scaled = {k: v * _UNIT for k, v in shares.items()}
    units = {k: math.floor(v + 1e-9) for k, v in scaled.items()}
    missing = _UNIT - sum(units.values())
    order = sorted(scaled, key=lambda k: -(scaled[k] - units[k]))
    for k in order[: max(0, missing)]:
        units[k] += 1
    return units


def overlay_dict(
    profile: AcsHousingProfile,
    extends: str,
    spread: float = 0.10,
    total_buildings: int | None = None,
    sources: dict[str, str] | None = None,
    structure_map: dict[str, str] | None = None,
    keep_empty: bool = True,
) -> dict[str, Any]:
    """Config overlay: each category's share +/- `spread` as min/max fractions, plus unit_mix.

    Shares are over the residential types the structure map covers. Each share is rounded to PLACES decimals
    by largest remainder (so the shares add to exactly 1); the minimum is then rounded down and the maximum
    up, and both are clamped to [0, 1]. So the minimums never add to more than 1 and the maximums never to
    less than 1. A type with no homes is written with min and max 0
    (so a baseline share cannot survive), or left out when `keep_empty` is False.
    Fixed-count categories (e.g. commercial) in the baseline are left alone. `sources` maps a category in
    the overlay to 'resstock' (default) or 'comstock'.
    """
    if not (isinstance(spread, (int, float)) and math.isfinite(spread) and 0 <= spread <= 1):
        raise ValueError("spread must be between 0 and 1.")
    if total_buildings is not None and (
        not isinstance(total_buildings, int) or isinstance(total_buildings, bool) or total_buildings < 1
    ):
        raise ValueError(f"total_buildings must be a positive int, got {total_buildings!r}.")
    d = derive(profile, structure_map)
    mapped = list(dict.fromkeys((DEFAULT_STRUCTURE_MAP if structure_map is None else structure_map).values()))
    for cat, src in (sources or {}).items():
        if cat not in mapped:
            raise ValueError(f"sources names {cat!r}, which is not a category in this overlay ({', '.join(mapped)}).")
        if src not in SOURCES:
            raise ValueError(f"sources[{cat!r}] must be one of {', '.join(SOURCES)}, got {src!r}.")
    centre = _largest_remainder(d.shares)
    spread_units = spread * _UNIT
    categories: dict[str, dict[str, Any]] = {}
    for cat in mapped:
        if cat in centre:
            lo = max(0, math.floor(centre[cat] - spread_units + 1e-9))
            hi = min(_UNIT, math.ceil(centre[cat] + spread_units - 1e-9))
        elif keep_empty:
            lo = hi = 0
        else:
            continue
        categories[cat] = {
            "min_fraction": round(lo / _UNIT, PLACES),
            "max_fraction": round(hi / _UNIT, PLACES),
            "source": (sources or {}).get(cat, "resstock"),
        }
    composition: dict[str, Any] = {"categories": categories}
    if total_buildings is not None:
        composition["total_buildings"] = total_buildings
    mix = _largest_remainder(d.unit_mix)
    return {
        "extends": extends,
        "composition": composition,
        "multifamily": {"unit_mix": {n: round(u / _UNIT, PLACES) for n, u in mix.items()}},
    }


def _one_line(text: object) -> str:
    """Provenance text made safe for a YAML comment: line breaks and other control characters become spaces."""
    return "".join(" " if unicodedata.category(ch)[0] == "C" or ch in "\u2028\u2029\x85" else ch for ch in str(text))


def write_overlay(
    path: Path | str,
    profile: AcsHousingProfile,
    *,
    extends: str,
    spread: float = 0.10,
    total_buildings: int | None = None,
    sources: dict[str, str] | None = None,
    structure_map: dict[str, str] | None = None,
    overwrite: bool = False,
    keep_empty: bool = True,
) -> Path:
    """Write the overlay YAML with provenance and assumption comments. Refuses to replace a file unless asked."""
    path = Path(path)
    if path.exists() and not overwrite:
        raise FileExistsError(f"{path} already exists; pass overwrite=True to replace it.")
    d = derive(profile, structure_map)
    overlay = overlay_dict(profile, extends, spread, total_buildings, sources, structure_map, keep_empty)
    header = (
        f"# Generated from ACS {profile.year} 5-year estimates, retrieved {_one_line(profile.retrieved)}.\n"
        f"# Geography: {_one_line(profile.geography)} ({profile.n_geographies} area(s)); "
        f"source: {_one_line(profile.source)}\n"
        f"# {d.total_units} housing units; {d.unmodeled_units} are in structure types with no modeled category.\n"
        "# Assumptions: units-in-structure bins stand in for building height (see acs_inputs.py);\n"
        "# the bedroom mix covers ALL housing, not only multifamily; shares count homes, not buildings.\n"
        "# Review before use.\n"
    )
    path.write_text(header + yaml.safe_dump(overlay, sort_keys=False))
    return path
