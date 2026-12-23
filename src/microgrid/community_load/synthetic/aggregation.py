"""Neighborhood aggregation — Section 5 of the methodology.

Deterministic within a realization: L_k,t = Σ L_i,t
Also computes peak, annual energy, load factor, and diversity metrics.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from microgrid.community_load.synthetic._types import PerturbedProfile


def aggregate_profiles(
    profiles: list[PerturbedProfile],
    source_filter: str | None = None,
) -> pd.Series:
    """Sum hourly kWh across all (or filtered) profiles.

    Args:
        profiles: List of per-building PerturbedProfiles.
        source_filter: If given, only include profiles with matching .source.

    Returns:
        Hourly pd.Series with DatetimeIndex.
    """
    if source_filter is not None:
        profiles = [p for p in profiles if p.source == source_filter]

    if not profiles:
        # Return an empty series with a placeholder index
        return pd.Series(dtype=float)

    total = profiles[0].hourly_kwh.copy()
    for p in profiles[1:]:
        total = add_profiles(total, p.hourly_kwh, f"building {p.bldg_id}")

    return total


def add_profiles(a: pd.Series, b: pd.Series, what: str = "profile") -> pd.Series:
    """Add two hourly profiles, refusing to guess when their time indexes differ.

    A union join with zero fill would silently drop or invent hours, e.g. when ResStock
    and ComStock files cover different years.
    """
    if not a.index.equals(b.index):
        raise ValueError(
            f"Cannot add {what}: hourly indexes differ "
            f"({a.index.min()}..{a.index.max()}, n={len(a)} vs "
            f"{b.index.min()}..{b.index.max()}, n={len(b)})."
        )
    return a + b


def compute_metrics(total_profile: pd.Series) -> dict[str, float]:
    """Derive scalar system metrics from an hourly 8760 profile."""
    if total_profile.empty or total_profile.sum() == 0:
        return {
            "peak_kw": 0.0,
            "annual_energy_kwh": 0.0,
            "load_factor": 0.0,
            "coincidence_factor": float("nan"),
            "diversity_factor": float("nan"),
        }

    peak_kw = float(total_profile.max())
    annual_kwh = float(total_profile.sum())
    n_hours = len(total_profile)
    load_factor = annual_kwh / (peak_kw * n_hours) if peak_kw > 0 else 0.0

    return {
        "peak_kw": peak_kw,
        "annual_energy_kwh": annual_kwh,
        "load_factor": load_factor,
    }


def compute_coincidence_factor(
    profiles: list[PerturbedProfile],
    total_profile: pd.Series,
) -> float:
    """Ratio of coincident peak to sum of individual building peaks.

    Values < 1 indicate load diversity (peaks don't all occur simultaneously).
    """
    if not profiles or total_profile.empty:
        return float("nan")
    sum_individual_peaks = sum(float(p.hourly_kwh.max()) for p in profiles)
    if sum_individual_peaks == 0:
        return float("nan")
    return float(total_profile.max()) / sum_individual_peaks
