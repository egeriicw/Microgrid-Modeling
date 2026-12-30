"""Composition sampling — Sections 2–3 of the methodology.

Two sampling modes (config-selectable):
  dirichlet      — draw from Dirichlet, project onto [p_min, p_max] ∩ simplex
  uniform_renorm — draw p_i ~ Uniform(p_min, p_max), renormalize

Both produce integer building counts that sum exactly to total_buildings.
"""

from __future__ import annotations

import functools
import logging
from typing import TYPE_CHECKING

import numpy as np

from microgrid.community_load.synthetic._types import (
    ArchetypePool,
    BuildingId,
    BuildingSelection,
    NeighborhoodComposition,
)
from microgrid.community_load.synthetic.config import ScenarioConfig
from microgrid.community_load.synthetic.multifamily import UNITS_COL, draw_donors, parse_unit_count

__all__ = [
    "building_draw_probabilities",
    "parse_unit_count",
    "sample_buildings",
    "sample_composition",
    "scalable_presence",
]

if TYPE_CHECKING:
    import pandas as pd

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _project_simplex_box(
    p: np.ndarray,
    p_min: np.ndarray,
    p_max: np.ndarray,
    max_iter: int = 200,
) -> np.ndarray:
    """Project p onto [p_min, p_max] ∩ {Σp_i = 1}.

    Uses capacity-proportional redistribution: at each step, the deficit
    (1 - Σp) is distributed proportionally to each component's available
    headroom (toward p_max if deficit > 0, toward p_min if deficit < 0).
    This converges for all well-conditioned bounds where sum(p_min) ≤ 1 ≤ sum(p_max).
    """
    p = np.clip(p.astype(float), p_min, p_max)
    for _ in range(max_iter):
        s = p.sum()
        deficit = 1.0 - s
        if abs(deficit) < 1e-12:
            break
        if deficit > 0:
            capacity = p_max - p
        else:
            capacity = p - p_min
        total_capacity = capacity.sum()
        if total_capacity < 1e-14:
            break  # infeasible — bounds don't allow reaching sum=1
        p += deficit * (capacity / total_capacity)
        p = np.clip(p, p_min, p_max)
    return p


def _proportions_to_counts(props: np.ndarray, total: int) -> np.ndarray:
    """Convert float proportions to integer counts summing exactly to total."""
    counts_f = props * total
    counts = np.floor(counts_f).astype(int)
    remainder = total - int(counts.sum())
    if remainder > 0:
        # Distribute remainder to the categories with largest fractional parts
        frac = counts_f - counts
        top = np.argsort(-frac)[:remainder]
        counts[top] += 1
    return counts


# ---------------------------------------------------------------------------
# Sampling strategies
# ---------------------------------------------------------------------------


def _sample_dirichlet(
    categories: list[str],
    p_min: np.ndarray,
    p_max: np.ndarray,
    concentration: float,
    total: int,
    rng: np.random.Generator,
) -> dict[str, int]:
    """Bounded Dirichlet sampling with simplex-box projection."""
    # Centre the Dirichlet prior at the midpoint of each category's bounds
    midpoints = (p_min + p_max) / 2.0
    alpha = np.maximum(concentration * midpoints, 1e-6)
    raw_p = rng.dirichlet(alpha)
    p = _project_simplex_box(raw_p, p_min, p_max)
    counts = _proportions_to_counts(p, total)
    return dict(zip(categories, counts.tolist(), strict=True))


def _sample_uniform_renorm(
    categories: list[str],
    p_min: np.ndarray,
    p_max: np.ndarray,
    total: int,
    rng: np.random.Generator,
) -> dict[str, int]:
    """Uniform draw in [p_min, p_max] per category, renormalized to sum=1."""
    raw_p = rng.uniform(p_min, p_max)
    p = _project_simplex_box(raw_p, p_min, p_max)
    counts = _proportions_to_counts(p, total)
    return dict(zip(categories, counts.tolist(), strict=True))


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def sample_composition(
    pool: ArchetypePool,
    cfg: ScenarioConfig,
    rng: np.random.Generator,
) -> NeighborhoodComposition:
    """Sample a valid integer composition from the archetype pool.

    Handles fixed_count categories (removed from stochastic sampling),
    then applies the configured method (dirichlet or uniform_renorm) to
    the remaining categories.
    """
    comp_cfg = cfg.composition
    all_cats = list(comp_cfg.categories.keys())

    # Separate fixed-count categories from variable ones
    fixed: dict[str, int] = {}
    variable_cats: list[str] = []
    for cat in all_cats:
        cat_cfg = comp_cfg.categories[cat]
        if cat_cfg.fixed_count is not None:
            fixed[cat] = cat_cfg.fixed_count
        else:
            variable_cats.append(cat)

    fixed_total = sum(fixed.values())
    variable_total = comp_cfg.total_buildings - fixed_total

    counts: dict[str, int] = dict(fixed)

    if variable_cats and variable_total > 0:
        p_min = np.array([comp_cfg.categories[c].min_fraction for c in variable_cats])
        p_max = np.array([comp_cfg.categories[c].max_fraction for c in variable_cats])

        if comp_cfg.method == "dirichlet":
            var_counts = _sample_dirichlet(
                variable_cats, p_min, p_max, comp_cfg.dirichlet_concentration, variable_total, rng
            )
        else:
            var_counts = _sample_uniform_renorm(variable_cats, p_min, p_max, variable_total, rng)
        counts.update(var_counts)
    elif variable_cats:
        # variable_total == 0: all buildings are fixed-count
        for cat in variable_cats:
            counts[cat] = 0

    total = sum(counts.values())
    proportions = {cat: (cnt / total if total > 0 else 0.0) for cat, cnt in counts.items()}

    return NeighborhoodComposition(counts=counts, proportions=proportions)


def _is_multifamily(resstock_chars: pd.DataFrame, bldg_id: BuildingId) -> bool:
    from microgrid.community_load.synthetic.archetype import MF_BUILDING_TYPES

    t = resstock_chars.loc[resstock_chars["bldg_id"] == bldg_id, "in.geometry_building_type_height"].values
    return len(t) > 0 and t[0] in MF_BUILDING_TYPES


@functools.lru_cache(maxsize=None)
def _warn_missing_units(bldg_id: BuildingId) -> None:
    """Warn once per building per process: a multifamily row with no unit count is modelled as one unit."""
    logger.warning(
        "Multifamily building %s has no in.geometry_building_number_units_mf; treating it as a single unit, "
        "which understates its load.",
        bldg_id,
    )


def building_draw_probabilities(pool_ids: list[BuildingId], chars: pd.DataFrame) -> np.ndarray:
    """P(anchor = row) so each real building is equally likely, not each apartment (``anchor_weighting: building``).

    A ResStock row stands for ``weight`` real dwellings in a building of N units, i.e. ``weight / N`` buildings.
    Rows with no unit count (single-family, or the text ``'None'``) count as N = 1. Ported from the
    methodology-plan branch, except that a missing ``weight`` column or a missing, non-finite or non-positive
    weight fails loudly here (the source branch counted it as 1).
    """
    import pandas as pd

    if "weight" not in chars.columns:
        raise ValueError(
            "multifamily.anchor_weighting 'building' needs a 'weight' column in the ResStock characteristics table"
        )
    rows = chars.drop_duplicates("bldg_id").set_index("bldg_id")
    missing = [b for b in pool_ids if b not in rows.index]
    if missing:
        raise ValueError(f"anchor_weighting 'building': building(s) {missing[:5]} not in the characteristics table")
    idx = rows.loc[list(pool_ids)]
    n = np.array(
        [
            max(1.0, u) if (u := parse_unit_count(v, b)) is not None else 1.0
            for b, v in zip(idx.index, idx[UNITS_COL] if UNITS_COL in idx else [None] * len(idx), strict=True)
        ]
    )
    w = pd.to_numeric(idx["weight"], errors="coerce").to_numpy(dtype=float)
    bad = ~(np.isfinite(w) & (w > 0))
    if bad.any():
        raise ValueError(
            f"anchor_weighting 'building': building {idx.index[int(np.argmax(bad))]} has weight "
            f"{idx['weight'].iloc[int(np.argmax(bad))]!r}; every weight must be a positive number"
        )
    p = w / n
    return p / p.sum()


def scalable_presence(cfg: ScenarioConfig, pool: ArchetypePool) -> tuple[frozenset[str], frozenset[str]]:
    """``(possible, certain)``: the products ("resstock", "comstock") of which a variation can contain, and of which
    every variation contains, a building whose end uses can be scaled (any but a sampled multifamily one). From the
    config and the filtered pool only: no random number is drawn, so the answer is the same for every seed.

    A category can have buildings when its fixed count is above 0, or when it is ranged with ``max_fraction`` above 0
    and the fixed counts leave buildings to share. Certain: a category made only of such buildings has a fixed count,
    or ``min_fraction`` x the buildings to share is at least 1, or every ranged category that can have buildings is one
    of that product. A reachable category with an empty pool counts as possible: drawing from it reports the empty pool
    itself.
    """
    cats = cfg.composition.categories
    to_share = cfg.composition.total_buildings - sum(c.fixed_count or 0 for c in cats.values())
    reachable = {
        n: c
        for n, c in cats.items()
        if (c.fixed_count or 0) > 0 or (c.fixed_count is None and c.max_fraction > 0 < to_share)
    }
    ranged = {n for n, c in reachable.items() if c.fixed_count is None}
    possible: set[str] = set()
    certain: set[str] = set()
    for source, by_category in (("resstock", pool.residential), ("comstock", pool.commercial)):
        only: set[str] = set()  # categories of this product with nothing but scalable buildings
        for name in (n for n, c in reachable.items() if c.source == source):
            ids = set(by_category.get(name, []))
            n_sampled = _count_sampled(ids, cfg, pool.resstock_chars) if source == "resstock" else 0
            if not ids or n_sampled < len(ids):
                possible.add(source)
            if ids and n_sampled == 0:
                only.add(name)
        always = any(n not in ranged or int(reachable[n].min_fraction * to_share) >= 1 for n in only)
        if always or (ranged and ranged <= only):
            certain.add(source)
    return frozenset(possible), frozenset(certain)


def _count_sampled(ids: set[BuildingId], cfg: ScenarioConfig, chars: pd.DataFrame) -> int:
    """How many of ``ids`` ``sample_buildings`` would build from donor units (multifamily.mode 'sampled')."""
    from microgrid.community_load.synthetic.archetype import MF_BUILDING_TYPES

    if cfg.multifamily.mode != "sampled":
        return 0
    rows = chars[chars["bldg_id"].isin(ids) & chars["in.geometry_building_type_height"].isin(MF_BUILDING_TYPES)]
    rows = rows.drop_duplicates("bldg_id")
    return sum((parse_unit_count(v, b) or 0) >= 2 for b, v in zip(rows["bldg_id"], rows[UNITS_COL], strict=True))


def sample_buildings(
    composition: NeighborhoodComposition,
    pool: ArchetypePool,
    cfg: ScenarioConfig,
    rng: np.random.Generator,
    resstock_chars: pd.DataFrame | None = None,
    donor_rng: np.random.Generator | None = None,
) -> list[BuildingSelection]:
    """Draw building instances for each category using Layer 2 RNG.

    For each category, samples `count` buildings with replacement from
    the filtered pool. Resolves multifamily unit multipliers. In ``multifamily.mode: sampled`` each multifamily
    building with 2 or more units also gets its distinct donor units, drawn from ``donor_rng`` only (the archetype
    draws, and so the buildings chosen, are the same in both modes).
    """

    selections: list[BuildingSelection] = []
    comp_cfg = cfg.composition

    for cat, count in composition.counts.items():
        if count == 0:
            continue

        cat_cfg = comp_cfg.categories.get(cat)
        source = cat_cfg.source if cat_cfg else "resstock"

        if source == "resstock":
            bldg_pool = pool.residential.get(cat, [])
        else:
            bldg_pool = pool.commercial.get(cat, [])

        if not bldg_pool:
            raise ValueError(
                f"Category '{cat}' has no buildings in the filtered pool. Check archetype_filters in your config."
            )

        if source == "resstock" and cfg.multifamily.anchor_weighting == "building":
            if resstock_chars is None:
                raise ValueError("multifamily.anchor_weighting 'building' needs the ResStock characteristics table")
            probs = building_draw_probabilities(bldg_pool, resstock_chars)
            chosen_ids: list[BuildingId] = rng.choice(bldg_pool, size=count, replace=True, p=probs).tolist()
        else:  # 'dwelling' (default): the uniform draw, exactly as before
            chosen_ids = rng.choice(bldg_pool, size=count, replace=True).tolist()

        for bldg_id in chosen_ids:
            unit_multiplier = 1.0
            if source == "resstock" and resstock_chars is not None:
                match = resstock_chars.loc[resstock_chars["bldg_id"] == bldg_id, UNITS_COL].values
                units = parse_unit_count(match[0], bldg_id) if len(match) > 0 else None
                if units is not None:
                    unit_multiplier = units
                elif _is_multifamily(resstock_chars, bldg_id):
                    _warn_missing_units(bldg_id)

            donors: tuple[BuildingId, ...] = ()
            match_level = 0
            if (
                source == "resstock"
                and cfg.multifamily.mode == "sampled"
                and resstock_chars is not None
                and unit_multiplier >= 2
                and _is_multifamily(resstock_chars, bldg_id)
            ):
                if donor_rng is None:
                    raise ValueError("multifamily.mode='sampled' needs a donor_rng stream.")
                if not float(unit_multiplier).is_integer():
                    raise ValueError(
                        f"multifamily building {bldg_id} has a unit count of {unit_multiplier}, not a whole number; "
                        "sampled mode needs one donor unit per dwelling unit"
                    )
                draw = draw_donors(bldg_id, int(unit_multiplier), bldg_pool, resstock_chars, cfg.multifamily, donor_rng)
                donors, match_level = draw.donor_ids, draw.match_level

            selections.append(
                BuildingSelection(
                    bldg_id=bldg_id,
                    category=cat,
                    source=source,
                    unit_multiplier=unit_multiplier,
                    donor_ids=donors,
                    match_level=match_level,
                )
            )

    return selections
