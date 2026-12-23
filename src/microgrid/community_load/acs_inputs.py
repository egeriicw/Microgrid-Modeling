"""Turn ACS housing statistics into scenario settings for the load profiler.

Produces a config overlay (composition bounds and a multifamily unit mix) that `extends` a
baseline scenario. Every mapping here is an assumption stated in the code and the overlay
comments; none is a measured fact about the neighborhood.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from microgrid.geo.acs import AcsHousingProfile

# ACS units-in-structure bin -> SNLG residential category. ACS has no stories, but SNLG's
# multifamily categories are split by height, so this is a proxy. Replace with stories
# from footprints (microgrid.geo) when available.
DEFAULT_STRUCTURE_MAP: dict[str, str] = {
    "sf_detached": "single_family_detached",
    "sf_attached": "single_family_attached",
    "units_2": "mf_small",
    "units_3_4": "mf_small",
    "units_5_9": "mf_small",
    "units_10_19": "mf_small",
    "units_20_49": "mf_mid",
    "units_50_plus": "mf_large",
}
# Not modeled by SNLG: mobile homes and 'other' (boat, RV, van).
UNMODELED = ("mobile_home", "other")


@dataclass(frozen=True)
class AcsDerivation:
    shares: dict[str, float]            # category -> share of modeled homes (sums to 1)
    unit_mix: dict[int, float]          # bedrooms -> share (sums to 1)
    unmodeled_units: int                # housing units with no SNLG category
    total_units: int


def category_shares(
    profile: AcsHousingProfile,
    structure_map: dict[str, str] | None = None,
) -> tuple[dict[str, float], int]:
    """Share of modeled homes per SNLG category, and the count of units that were left out."""
    mapping = structure_map or DEFAULT_STRUCTURE_MAP
    counts: dict[str, int] = {}
    for bin_name, cat in mapping.items():
        counts[cat] = counts.get(cat, 0) + profile.structures.get(bin_name, 0)
    modeled = sum(counts.values())
    if modeled == 0:
        raise ValueError(f"{profile.geography}: no housing units in modeled structure types.")
    unmodeled = sum(profile.structures.get(b, 0) for b in UNMODELED)
    return {c: n / modeled for c, n in counts.items() if n > 0}, unmodeled


def bedroom_mix(profile: AcsHousingProfile) -> dict[int, float]:
    """Bedroom shares with studios counted as 1-bedroom (ResStock's `in.bedrooms` starts at 1).

    Taken from ALL housing in the geography, so it leans toward bigger units than multifamily
    alone. Treat as a starting point and override from PUMS or local data where possible.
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


def overlay_dict(
    profile: AcsHousingProfile,
    extends: str,
    spread: float = 0.10,
    total_buildings: int | None = None,
    sources: dict[str, str] | None = None,
    structure_map: dict[str, str] | None = None,
) -> dict:
    """Config overlay: each category's share +/- `spread` as min/max fractions, plus unit_mix.

    Shares describe the residential mix only. Fixed-count categories (e.g. commercial) in the
    baseline are left alone. `sources` maps category -> 'resstock' (default for all).
    """
    if not 0 <= spread <= 1:
        raise ValueError("spread must be between 0 and 1.")
    d = derive(profile, structure_map)
    categories = {
        cat: {
            "min_fraction": round(max(0.0, s - spread), 4),
            "max_fraction": round(min(1.0, s + spread), 4),
            "source": (sources or {}).get(cat, "resstock"),
        }
        for cat, s in d.shares.items()
    }
    out: dict = {
        "extends": extends,
        "composition": {"categories": categories},
        "multifamily": {"unit_mix": {n: round(s, 4) for n, s in d.unit_mix.items()}},
    }
    if total_buildings is not None:
        out["composition"]["total_buildings"] = int(total_buildings)
    return out


def write_overlay(path: Path | str, profile: AcsHousingProfile, **kwargs) -> Path:
    """Write the overlay YAML with provenance and assumption comments."""
    import yaml

    d = derive(profile, kwargs.get("structure_map"))
    overlay = overlay_dict(profile, **kwargs)
    header = (
        f"# Generated from ACS {profile.year} 5-year estimates, retrieved {profile.retrieved}.\n"
        f"# Geography: {profile.geography} ({profile.n_geographies} area(s)); source: {profile.source}\n"
        f"# {d.total_units} housing units; {d.unmodeled_units} (mobile homes, other) have no SNLG category.\n"
        "# Assumptions: units-in-structure bins stand in for building height (see acs_inputs.py);\n"
        "# the bedroom mix covers ALL housing, not only multifamily. Review before use.\n"
    )
    path = Path(path)
    path.write_text(header + yaml.safe_dump(overlay, sort_keys=False))
    return path
