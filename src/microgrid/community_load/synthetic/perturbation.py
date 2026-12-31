"""Instance-level perturbations — Section 4 of the methodology.

Two structured perturbation types (both off by default):
  1. End-use scaling — a lognormal multiplier (median 1) per building and end-use group, applied to the electric
     end-use columns of that group; the building's total moves by exactly the change (hourly and 15-minute alike)
  2. Temporal shift  — circular roll of ±N hours (exact energy conservation), applied after the scaling

``ensemble`` does the scaling (it needs the building's file) with the helpers here; ``perturb_building`` does the
shift. When config.perturbation.enabled is False, neither happens and the perturbation log is empty.

Keys of a building's perturbation log (``NeighborhoodResult.perturbation_logs``), each present only when it applies:
  end_use_factors                 {group: factor} actually applied
  end_use_groups_without_columns  configured groups this building's file has no column for (left unscaled)
  end_use_factors_skipped         why the building was not scaled at all: one of the SKIP_* reasons
  end_uses_unrecognised           end-use columns the table does not know (left unscaled)
  shift_hours, energy_drift_warning
"""

from __future__ import annotations

import math
from collections.abc import Sequence, Set
from dataclasses import replace

import numpy as np
import pandas as pd

from microgrid.community_load.synthetic._types import NeighborhoodResult, PerturbedProfile
from microgrid.community_load.synthetic.config import PerturbationConfig
from microgrid.community_load.synthetic.end_uses import COLUMN_SPELLING, END_USE_GROUPS
from microgrid.community_load.synthetic.loader import hourly_sum

SKIP_SAMPLED = "sampled_multifamily"
SKIP_NO_GROUP = "no_column_for_any_configured_group"


def active_end_use_groups(cfg: PerturbationConfig) -> list[str]:
    """The configured groups, in the fixed draw order; empty when perturbation or the factors are off."""
    return [g for g in END_USE_GROUPS if g in cfg.end_use_factors] if cfg.enabled else []


def draw_end_use_factors(cfg: PerturbationConfig, rng: np.random.Generator) -> dict[str, float]:
    """One building's multipliers, {group: exp(sigma x z)}, for the active groups.

    Always draws one standard normal ``z`` per group in ``END_USE_GROUPS``, configured or not, so adding a group or
    changing one sigma never changes another group's draw. Called once per sampled building, in selection order,
    including buildings that are then not scaled, so skipping one never moves the next one's draw.
    """
    z = dict(zip(END_USE_GROUPS, rng.standard_normal(len(END_USE_GROUPS)).tolist(), strict=True))
    return {g: math.exp(cfg.end_use_factors[g].sigma * z[g]) for g in active_end_use_groups(cfg)}


def add_end_use_change(profile: PerturbedProfile, change: pd.Series) -> PerturbedProfile:
    """``profile`` plus ``change`` (kWh per source interval), in the hourly and, when there is one, 15-minute series.

    An all-zero change returns the profile as it is, so a building without that use keeps its exact numbers.
    """
    if not change.to_numpy().any():
        return profile
    per_hour = hourly_sum(change)
    if not per_hour.index.equals(profile.hourly_kwh.index):
        raise ValueError(f"building {profile.source}/{profile.bldg_id}: end-use and total time axes differ")

    def plus(series: pd.Series, extra: pd.Series) -> pd.Series:
        return pd.Series(series.to_numpy(dtype="float64") + extra.to_numpy(), index=series.index, name=series.name)

    hourly = plus(profile.hourly_kwh, per_hour)
    return replace(
        profile,
        hourly_kwh=hourly,
        kwh_15min=None if profile.kwh_15min is None else plus(profile.kwh_15min, change),
        perturbed_annual_kwh=float(hourly.sum()),
    )


def check_can_be_scaled(cfg: PerturbationConfig, any_scalable: bool) -> None:
    """Before the first variation: refuse factors that no building of this scenario could ever receive."""
    if active_end_use_groups(cfg) and not any_scalable:
        raise ValueError(
            "perturbation.end_use_factors: no building category of this scenario can be scaled: sampled "
            "multifamily buildings never are, and no other category can have a building. Remove end_use_factors, use "
            "multifamily.mode 'copy', or add other homes or commercial buildings"
        )


def groups_not_found(cfg: PerturbationConfig, runs: Sequence[NeighborhoodResult], scalable: Set[str]) -> list[str]:
    """Configured groups that no building in ``runs`` has a column for; empty when that cannot be told.

    ``scalable``: the products ("resstock", "comstock") of which a scalable building can be drawn. Files of one product
    have the same columns, the two products do not, so it cannot be told while one of these products has not been
    drawn at all. Nor when a sampled multifamily building is present: its files are not examined.
    """
    logs = [log for r in runs for log in r.perturbation_logs]
    drawn = {s.source for r in runs for s in r.selections}
    if any(log.get("end_use_factors_skipped") == SKIP_SAMPLED for log in logs) or not logs or not scalable <= drawn:
        return []
    found = {g for log in logs for g in log.get("end_use_factors", {})}
    return [g for g in active_end_use_groups(cfg) if g not in found]


def refuse_groups(groups: list[str], where: str) -> None:
    """Raise for configured groups no building has a column for (they would do nothing, silently)."""
    raise ValueError(
        f"perturbation.end_use_factors: {where} has an electric end-use column for "
        f"{', '.join(groups)}, so the setting would do nothing. Remove the group(s), or use files with "
        f"{COLUMN_SPELLING['resstock']} (homes) or {COLUMN_SPELLING['comstock']} (commercial) columns"
    )


def apply_temporal_shift(profile: pd.Series, shift_hours: int) -> pd.Series:
    """Circularly shift an hourly load profile by shift_hours.

    Positive shift moves load later; negative shift moves it earlier.
    Annual energy is preserved exactly (circular shift = permutation).
    """
    if shift_hours == 0:
        return profile
    shifted = np.roll(profile.to_numpy(), shift_hours)
    return pd.Series(shifted, index=profile.index, name=profile.name)


def perturb_building(
    profile: PerturbedProfile,
    cfg: PerturbationConfig,
    rng: np.random.Generator,
) -> PerturbedProfile:
    """Apply the temporal shift to one building profile and complete its perturbation log.

    When cfg.enabled is False, returns the profile unchanged. ``profile`` may already carry end-use scaling (and its
    log entries); the log keeps them, and the energy drift is measured from ``original_annual_kwh``.
    """
    if not cfg.enabled:
        return profile

    log: dict = dict(profile.perturbation_log)
    hourly = profile.hourly_kwh.copy()
    quarter = None if profile.kwh_15min is None else profile.kwh_15min.copy()

    # --- Temporal shift (applied to hourly profile) ---
    max_shift = cfg.max_temporal_shift_hours
    shift_hours = int(rng.integers(-max_shift, max_shift + 1)) if max_shift > 0 else 0
    if shift_hours != 0:
        hourly = apply_temporal_shift(hourly, shift_hours)
        if quarter is not None:
            quarter = apply_temporal_shift(quarter, 4 * shift_hours)  # same shift on the 15-minute series
        log["shift_hours"] = shift_hours

    perturbed_annual = float(hourly.sum())
    original_annual = profile.original_annual_kwh

    # Warn but do not reject if energy tolerance is breached
    if original_annual > 0:
        drift = abs(perturbed_annual - original_annual) / original_annual
        if drift > cfg.energy_tolerance:
            log["energy_drift_warning"] = f"{drift:.2%} (tolerance {cfg.energy_tolerance:.2%})"

    return PerturbedProfile(
        bldg_id=profile.bldg_id,
        category=profile.category,
        source=profile.source,
        hourly_kwh=hourly,
        original_annual_kwh=original_annual,
        perturbed_annual_kwh=perturbed_annual,
        perturbation_log=log,
        kwh_15min=quarter,
    )
