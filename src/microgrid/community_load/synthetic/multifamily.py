"""Multifamily building assembly from distinct ResStock dwelling-unit models (``multifamily.mode: sampled``).

A ResStock multifamily file is ONE apartment; ``in.geometry_building_number_units_mf`` only labels the size of the
building it sits in, and no field links apartments into a physical building. Copying one apartment N times (mode
``copy``, the default) makes every unit peak together. Mode ``sampled`` instead draws N distinct apartments that
share the building-wide traits of an anchor apartment (by default height class, heating type and fuel, vintage),
optionally split by a bedroom mix, and the loader sums their profiles. See docs/multifamily-unit-model.md.

Pure selection logic only: no file I/O here. Ported from the methodology-plan branch with three changes, all so that
nothing is ignored silently: a ``match_on`` column missing from the characteristics table is an error (it used to
be skipped), a ``unit_mix`` without an ``in.bedrooms`` column is an error (it used to be ignored), and an anchor
whose value is missing matches only units whose value is also missing (the column used to be dropped).
"""

from __future__ import annotations

import math
import re
from dataclasses import dataclass

import numpy as np
import pandas as pd

from microgrid.community_load.synthetic._types import BuildingId
from microgrid.community_load.synthetic.config import MultifamilyConfig

BEDROOMS_COL = "in.bedrooms"
UNITS_COL = "in.geometry_building_number_units_mf"
_DIGITS = re.compile(r"[0-9]+")


def _whole_number(value: object, what: str, bldg_id: object, *, missing_text: tuple[str, ...]) -> float | None:
    """A whole number read from a characteristics cell: numbers, or digit text (real ResStock metadata stores
    these columns as text). Missing (NaN/None/empty, or one of ``missing_text`` exactly) gives None; anything else
    raises ValueError naming the building."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    if isinstance(value, str):
        text = value.strip()
        if text == "" or text in missing_text:
            return None
        if _DIGITS.fullmatch(text):
            return float(int(text))
        raise ValueError(f"building {bldg_id}: {what} {value!r} is not a whole number (or missing)")
    if isinstance(value, (bool, np.bool_)) or not isinstance(value, (int, float, np.integer, np.floating)):
        raise ValueError(f"building {bldg_id}: {what} {value!r} is not a number")
    if pd.isna(value):
        return None
    return float(value)


def parse_unit_count(value: object, bldg_id: object) -> float | None:
    """``in.geometry_building_number_units_mf`` as a number, or None when the row has no unit count.

    Real ResStock 2025 metadata stores the column as text with the literal ``'None'`` on rows that are not
    multifamily; ``'None'``, empty text and NaN mean "no unit count". Digit text ("24") and numbers are read;
    any other text fails loudly naming the building. A numeric non-whole count is returned as is (copy mode
    multiplies by it; sampled mode refuses it).
    """
    return _whole_number(value, UNITS_COL, bldg_id, missing_text=("None",))


def _bedrooms(units: pd.DataFrame) -> pd.Series:
    """``in.bedrooms`` as numbers (text '1'..'5' in real metadata); anything not a whole number fails loudly."""
    return pd.Series(
        [
            _whole_number(v, BEDROOMS_COL, b, missing_text=())
            for v, b in zip(units[BEDROOMS_COL], units["bldg_id"], strict=True)
        ],
        index=units.index,
        dtype="float64",
    )


@dataclass(frozen=True)
class DonorDraw:
    donor_ids: tuple[BuildingId, ...]
    # Worst level used across bedroom groups (0 is the only "strictest" level):
    #   k (0 .. len(match_on)-1) = the last k match_on columns dropped, with at least min_pool candidates;
    #   len(match_on)            = the loosest level (first column only) used although below min_pool;
    #   len(match_on) + 1        = a bedroom group had no candidate at all and was drawn ignoring bedrooms.
    match_level: int


def check_donor_columns(chars: pd.DataFrame, cfg: MultifamilyConfig) -> None:
    """Fail loudly if the characteristics table lacks a column sampled mode needs (before any run)."""
    needed = list(cfg.match_on) + ([BEDROOMS_COL] if cfg.unit_mix else [])
    missing = [c for c in needed if c not in chars.columns]
    if missing:
        raise ValueError(
            f"multifamily.mode 'sampled' needs column(s) {missing} in the ResStock characteristics table "
            f"(from multifamily.match_on{' and unit_mix' if cfg.unit_mix else ''}); the table has none of that name"
        )


def split_by_unit_mix(n_units: int, unit_mix: dict[int, float]) -> list[tuple[int | None, int]]:
    """Largest-remainder split of n_units into (bedrooms, count) groups; counts sum to n_units."""
    if not unit_mix:
        return [(None, n_units)]
    keys = sorted(unit_mix)
    exact = np.array([unit_mix[k] for k in keys]) * n_units
    counts = np.floor(exact).astype(int)
    for i in np.argsort(-(exact - counts), kind="stable")[: n_units - int(counts.sum())]:
        counts[i] += 1
    return [(k, int(c)) for k, c in zip(keys, counts, strict=True) if c > 0]


def _level_mask(units: pd.DataFrame, anchor: pd.Series, keys: list[str]) -> pd.Series:
    mask = pd.Series(True, index=units.index)
    for key in keys:
        value = anchor[key]
        mask &= units[key].isna() if pd.isna(value) else units[key] == value
    return mask


def draw_donors(
    anchor_id: BuildingId,
    n_units: int,
    category_ids: list[BuildingId],
    chars: pd.DataFrame,
    cfg: MultifamilyConfig,
    rng: np.random.Generator,
) -> DonorDraw:
    """Draw n_units apartments matching the anchor's building-wide traits.

    Candidates come from ``category_ids`` (the scenario's already-filtered pool). For each bedroom group the
    strictest match level with at least ``cfg.min_pool`` candidates is used; the loosest level (first column only)
    is accepted if it has any candidate; a group with none at all falls back to ignoring bedrooms. Drawing is
    without replacement when the pool is large enough, otherwise with replacement.
    """
    check_donor_columns(chars, cfg)
    anchor_rows = chars.loc[chars["bldg_id"] == anchor_id]
    if anchor_rows.empty:
        raise ValueError(f"Anchor building {anchor_id} not found in ResStock characteristics.")
    anchor = anchor_rows.iloc[0]
    units = chars.loc[chars["bldg_id"].isin(set(category_ids))]
    if units.empty:
        raise ValueError("No candidate dwelling units in the category pool.")

    n_levels = len(cfg.match_on)
    bedrooms = _bedrooms(units) if cfg.unit_mix else None

    chosen: list[BuildingId] = []
    worst = 0
    for beds, count in split_by_unit_mix(n_units, cfg.unit_mix):
        pool: np.ndarray | None = None
        level = n_levels
        for lvl in range(n_levels):
            mask = _level_mask(units, anchor, cfg.match_on[: n_levels - lvl])
            if beds is not None and bedrooms is not None:
                mask &= bedrooms == beds
            n = int(mask.sum())
            if n >= cfg.min_pool:
                pool, level = units.loc[mask, "bldg_id"].to_numpy(), lvl
                break
            if lvl == n_levels - 1 and n > 0:  # loosest level, below min_pool: accepted, and reported as such
                pool, level = units.loc[mask, "bldg_id"].to_numpy(), n_levels
        if pool is None:  # no unit with this bedroom count even at the loosest level
            mask = _level_mask(units, anchor, cfg.match_on[:1])
            pool, level = units.loc[mask, "bldg_id"].to_numpy(), n_levels + 1
            if len(pool) == 0:
                pool = units["bldg_id"].to_numpy()
        worst = max(worst, level)
        # Apartments already taken by an earlier bedroom group of this building are excluded, so donors are
        # distinct whenever enough remain; only when they do not is the group drawn with replacement. With no
        # unit mix nothing is taken yet, so this is exactly the earlier draw.
        free = pool[~np.isin(pool, chosen)] if chosen else pool
        picks = rng.choice(free, size=count, replace=False) if len(free) >= count else rng.choice(pool, size=count)
        chosen.extend(int(i) for i in picks)

    return DonorDraw(donor_ids=tuple(chosen), match_level=worst)
