"""Composition sampling — Sections 2–3 of the methodology.

Two sampling modes (config-selectable):
  dirichlet      — draw from Dirichlet, project onto [p_min, p_max] ∩ simplex
  uniform_renorm — draw p_i ~ Uniform(p_min, p_max), renormalize

Both produce integer building counts that sum exactly to total_buildings.
"""
from __future__ import annotations

import functools
import logging

import numpy as np

from microgrid.community_load.synthetic._types import (
    ArchetypePool, 
    BuildingId, 
    BuildingSelection, 
    NeighborhoodComposition,
)
from microgrid.community_load.synthetic.config import ScenarioConfig
from microgrid.community_load.synthetic.loader import parse_unit_count
from microgrid.community_load.synthetic.multifamily import draw_donors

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
    return dict(zip(categories, counts.tolist()))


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
    return dict(zip(categories, counts.tolist()))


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
                variable_cats, p_min, p_max,
                comp_cfg.dirichlet_concentration, variable_total, rng
            )
        else:
            var_counts = _sample_uniform_renorm(
                variable_cats, p_min, p_max, variable_total, rng
            )
        counts.update(var_counts)
    elif variable_cats:
        # variable_total == 0: all buildings are fixed-count
        for cat in variable_cats:
            counts[cat] = 0

    total = sum(counts.values())
    proportions = {cat: (cnt / total if total > 0 else 0.0) for cat, cnt in counts.items()}

    return NeighborhoodComposition(counts=counts, proportions=proportions)


def _is_multifamily(resstock_chars: "pd.DataFrame", bldg_id: BuildingId) -> bool:
    from microgrid.community_load.synthetic.archetype import MF_BUILDING_TYPES

    t = resstock_chars.loc[
        resstock_chars["bldg_id"] == bldg_id, "in.geometry_building_type_height"
    ].values
    return len(t) > 0 and t[0] in MF_BUILDING_TYPES


@functools.lru_cache(maxsize=None)
def _warn_missing_units(bldg_id: BuildingId) -> None:
    """Warn once per building: a multifamily file with no unit count is modelled as 1 unit."""
    logger.warning(
        "Multifamily building %s has no in.geometry_building_number_units_mf; "
        "treating it as a single unit, which understates its load.", bldg_id,
    )


def building_draw_probabilities(pool_ids: list, chars: "pd.DataFrame") -> "np.ndarray":
    """P(anchor = row) so each real building is equally likely, not each apartment.

    A row stands for `weight` real apartments in a building of N units, i.e. weight / N buildings.
    Rows with no unit count (non-multifamily) count as N = 1; a missing weight counts as 1.
    """
    import pandas as pd

    idx = chars.drop_duplicates("bldg_id").set_index("bldg_id").reindex(pool_ids)
    n = pd.Series([parse_unit_count(v) or 1.0 for v in idx.get("in.geometry_building_number_units_mf", [None] * len(idx))],
                  index=idx.index)
    w = pd.to_numeric(idx["weight"], errors="coerce").fillna(1.0) if "weight" in idx else 1.0
    p = (w / n).to_numpy(dtype=float)
    return p / p.sum()


def sample_buildings(
    composition: NeighborhoodComposition,
    pool: ArchetypePool,
    cfg: ScenarioConfig,
    rng: np.random.Generator,
    resstock_chars: "pd.DataFrame | None" = None,
    donor_rng: np.random.Generator | None = None,
) -> list[BuildingSelection]:
    """Draw building instances for each category using Layer 2 RNG.

    For each category, samples `count` buildings with replacement from
    the filtered pool. Resolves multifamily unit multipliers.
    """
    import pandas as pd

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
                f"Category '{cat}' has no buildings in the filtered pool. "
                "Check archetype_filters in your config."
            )

        probs = None
        if (
            source == "resstock"
            and cfg.multifamily.anchor_weighting == "building"
            and resstock_chars is not None
            and len(bldg_pool) > 1
        ):
            probs = building_draw_probabilities(bldg_pool, resstock_chars)
        chosen_ids: list[BuildingId] = rng.choice(
            bldg_pool, size=count, replace=True, p=probs
        ).tolist()

        for bldg_id in chosen_ids:
            unit_multiplier = 1.0
            if source == "resstock" and resstock_chars is not None:
                match = resstock_chars.loc[
                    resstock_chars["bldg_id"] == bldg_id,
                    "in.geometry_building_number_units_mf",
                ].values
                n_units = parse_unit_count(match[0]) if len(match) > 0 else None
                if n_units is not None:
                    unit_multiplier = n_units
                elif _is_multifamily(resstock_chars, bldg_id):
                    _warn_missing_units(bldg_id)

            donors: tuple[BuildingId, ...] = ()
            match_level = 0
            if (
                source == "resstock"
                and cfg.multifamily.mode == "sampled"
                and unit_multiplier >= 2
                and _is_multifamily(resstock_chars, bldg_id)
            ):
                if donor_rng is None:
                    raise ValueError("multifamily.mode='sampled' needs a donor_rng stream.")
                draw = draw_donors(
                    bldg_id, int(round(unit_multiplier)), bldg_pool,
                    resstock_chars, cfg.multifamily, donor_rng,
                )
                donors, match_level = draw.donor_ids, draw.match_level

            selections.append(BuildingSelection(
                bldg_id=bldg_id,
                category=cat,
                source=source,
                unit_multiplier=unit_multiplier,
                donor_ids=donors,
                match_level=match_level,
            ))

    return selections
