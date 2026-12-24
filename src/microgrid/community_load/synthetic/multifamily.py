"""Multifamily building assembly from distinct ResStock dwelling-unit models.

A ResStock multifamily file is ONE apartment; `in.geometry_building_number_units_mf` only labels
the size of the building it sits in, and no field links apartments into a physical building.
Copying one apartment N times makes every unit peak together. Instead we draw N distinct
apartments that share the building-wide traits of an anchor apartment (height class, heating
type and fuel, vintage), optionally split by a bedroom mix, and the loader sums their profiles.

Pure selection logic only: no file I/O here.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from microgrid.community_load.synthetic._types import BuildingId
from microgrid.community_load.synthetic.config import MultifamilyConfig

BEDROOMS_COL = "in.bedrooms"


@dataclass(frozen=True)
class DonorDraw:
    donor_ids: tuple[BuildingId, ...]
    match_level: int   # worst level used across bedroom groups; 0 strictest, len(match_on) = bedrooms ignored


def split_by_unit_mix(n_units: int, unit_mix: dict[int, float]) -> list[tuple[int | None, int]]:
    """Largest-remainder split of n_units into (bedrooms, count) groups; counts sum to n_units."""
    if not unit_mix:
        return [(None, n_units)]
    keys = sorted(unit_mix)
    exact = np.array([unit_mix[k] for k in keys]) * n_units
    counts = np.floor(exact).astype(int)
    for i in np.argsort(-(exact - counts), kind="stable")[: n_units - int(counts.sum())]:
        counts[i] += 1
    return [(k, int(c)) for k, c in zip(keys, counts) if c > 0]


def _level_mask(units: pd.DataFrame, anchor: pd.Series, keys: list[str]) -> pd.Series:
    mask = pd.Series(True, index=units.index)
    for key in keys:
        value = anchor.get(key)
        if key in units.columns and pd.notna(value):
            mask &= units[key] == value
    return mask


def draw_donors(
    anchor_id: BuildingId,
    n_units: int,
    category_ids: list[BuildingId],
    chars: pd.DataFrame,
    cfg: MultifamilyConfig,
    rng: np.random.Generator,
) -> DonorDraw:
    """Draw n_units distinct apartments matching the anchor's building-wide traits.

    Candidates come from `category_ids` (the scenario's already-filtered pool). For each
    bedroom group the strictest match level with at least cfg.min_pool candidates is used;
    the loosest level (first column only) is accepted if it has any candidate; a group with
    none at all falls back to ignoring bedrooms. Drawing is without replacement across the whole
    building when enough unused apartments exist; repeats occur only once they run out.
    """
    anchor_rows = chars.loc[chars["bldg_id"] == anchor_id]
    if anchor_rows.empty:
        raise ValueError(f"Anchor building {anchor_id} not found in ResStock characteristics.")
    anchor = anchor_rows.iloc[0]
    units = chars.loc[chars["bldg_id"].isin(set(category_ids))]
    if units.empty:
        raise ValueError("No candidate dwelling units in the category pool.")

    n_levels = len(cfg.match_on)
    bedrooms = pd.to_numeric(units[BEDROOMS_COL], errors="coerce") if BEDROOMS_COL in units else None

    chosen: list[BuildingId] = []
    worst = 0
    for beds, count in split_by_unit_mix(n_units, cfg.unit_mix):
        pool, level = None, n_levels
        for lvl in range(n_levels):
            keys = cfg.match_on[: n_levels - lvl]
            mask = _level_mask(units, anchor, keys)
            if beds is not None and bedrooms is not None:
                mask &= bedrooms == beds
            n = int(mask.sum())
            if n >= cfg.min_pool or (lvl == n_levels - 1 and n > 0):
                pool, level = units.loc[mask, "bldg_id"].to_numpy(), lvl
                break
        if pool is None:   # no unit with this bedroom count even at the loosest level
            mask = _level_mask(units, anchor, cfg.match_on[:1])
            pool, level = units.loc[mask, "bldg_id"].to_numpy(), n_levels
            if len(pool) == 0:
                pool = units["bldg_id"].to_numpy()
        worst = max(worst, level)
        # Never repeat an apartment already taken by an earlier group (the bedroom fallback can reach
        # into their pools). Draw from the unused ones; only if they run out, fill the rest with repeats.
        unused = pool[~np.isin(pool, chosen)]
        if len(unused) >= count:
            picks = list(rng.choice(unused, size=count, replace=False))
        else:
            picks = list(rng.permutation(unused))
            used = {int(i): 0 for i in pool}
            for i in chosen + [int(x) for x in picks]:
                if i in used:
                    used[i] += 1
            for _ in range(count - len(picks)):          # spread forced repeats: always pick a least-used one
                low = min(used.values())
                pick = int(rng.choice([i for i, c in used.items() if c == low]))
                used[pick] += 1
                picks.append(pick)
        chosen.extend(int(i) for i in picks)

    return DonorDraw(donor_ids=tuple(chosen), match_level=worst)
