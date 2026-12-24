"""Scenario overlay from a concrete neighborhood: its real structure counts become fixed counts."""
from __future__ import annotations

import os
from pathlib import Path

import yaml

from microgrid.community_load.categorize import CategoryRules, category_counts
from microgrid.community_load.synthetic.config import load_config
from microgrid.geo.types import Neighborhood


def overlay_for_neighborhood(
    neighborhood: Neighborhood, base_config: Path | str, extends: str | None = None,
    rules: CategoryRules = CategoryRules(),
) -> tuple[dict, dict[str, int]]:
    """(overlay dict, skipped counts).

    Every category in the base that the neighborhood does not contain is pinned to 0, because an
    overlay is deep-merged onto the base and cannot delete keys. A neighborhood category the base
    has no filters for is an error. Skipped structures have no SNLG archetype, so their load is
    NOT in the study; the counts are reported, never dropped silently.
    """
    base = load_config(base_config)
    counts, skipped = category_counts(neighborhood.structures, rules)
    if not counts:
        raise ValueError(f"Neighborhood '{neighborhood.name}' has no structures SNLG can model.")
    unknown = sorted(set(counts) - set(base.composition.categories))
    if unknown:
        raise ValueError(f"Base scenario has no category definition for: {', '.join(unknown)}")
    cats = {c: {"fixed_count": counts.get(c, 0)} for c in base.composition.categories}
    overlay = {"extends": extends or str(base_config),
               "composition": {"total_buildings": sum(counts.values()), "categories": cats}}
    return overlay, skipped


def write_neighborhood_overlay(
    path: Path | str, neighborhood: Neighborhood, base_config: Path | str, **kw
) -> dict[str, int]:
    """Write the overlay next to its base (`extends` is stored relative to the overlay)."""
    path = Path(path)
    rel = os.path.relpath(Path(base_config).resolve(), path.resolve().parent)
    overlay, skipped = overlay_for_neighborhood(neighborhood, base_config, extends=rel, **kw)
    note = "".join(f"#   skipped {n} x {use} (no SNLG archetype; their load is NOT in the study)\n"
                   for use, n in sorted(skipped.items()))
    path.write_text(
        f"# Generated from neighborhood '{neighborhood.name}' ({neighborhood.n_structures} structures).\n"
        + note + yaml.safe_dump(overlay, sort_keys=False))
    return skipped
