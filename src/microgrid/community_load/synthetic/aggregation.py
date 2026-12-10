"""Neighborhood aggregation — Section 5 of the methodology.

Deterministic within a realization: L_k,t = Σ L_i,t
Also computes peak, annual energy, load factor, and diversity metrics.
"""

from __future__ import annotations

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

    # Align on the common index (inner join handles any edge-case mismatches)
    total = profiles[0].hourly_kwh.copy()
    for p in profiles[1:]:
        total = total.add(p.hourly_kwh, fill_value=0.0)

    return total


def aggregate_profiles_15min(profiles: list[PerturbedProfile]) -> pd.Series | None:
    """Sum 15-minute kWh across profiles; an empty series if there are none, None if any lacks 15-minute data."""
    if not profiles:
        return pd.Series(dtype=float)
    if any(p.kwh_15min is None for p in profiles):
        return None
    series = [p.kwh_15min for p in profiles if p.kwh_15min is not None]
    total = series[0].copy()
    for s in series[1:]:
        total = total.add(s, fill_value=0.0)
    return total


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


def compute_peak_15min_kw(residential_15min: pd.Series | None, commercial_15min: pd.Series | None) -> float | None:
    """Highest 15-minute average demand of the neighbourhood, in kW.

    The residential and commercial 15-minute series (kWh per 15-minute interval) are added, and the largest
    interval is multiplied by 4 (kWh in a quarter hour -> average kW over it). An empty side counts as zero.
    None when either side has no 15-minute data, or neither side has any interval. Because an hour's kWh is the sum
    of its four quarters, this is not below the hourly peak (``peak_kw``) of the same profile, up to float rounding
    (about 1e-7 relative when the load is flat within the peak hour).
    """
    if residential_15min is None or commercial_15min is None:
        return None
    parts = [s for s in (residential_15min, commercial_15min) if len(s) > 0]
    if not parts:
        return None
    total = parts[0] if len(parts) == 1 else parts[0].add(parts[1], fill_value=0.0)
    return 4.0 * float(total.max())


def coincidence_factor(individual_peaks: list[float], neighbourhood_peak: float) -> float | None:
    """Coincidence factor: the neighbourhood's peak divided by the sum of each building's own peak.

    Both peaks must be on the same basis (hourly or 15-minute). 1.0 means every building peaks at the same time;
    lower values mean the peaks are spread out. The diversity factor is its reciprocal. None when there are no
    buildings or the individual peaks sum to zero (undefined).
    """
    total = float(sum(individual_peaks))
    if not individual_peaks or total == 0.0:
        return None
    return float(neighbourhood_peak) / total


def compute_coincidence_factor_15min(profiles: list[PerturbedProfile]) -> float | None:
    """Coincidence factor on the 15-minute basis (see ``coincidence_factor``); None without 15-minute data.

    Each profile is ONE building: a multifamily building is one sampled unit multiplied by its unit count, so its
    units are assumed to peak together (launch plan D7) and the building enters with one peak.
    """
    total = aggregate_profiles_15min(profiles)
    if total is None or len(total) == 0:
        return None
    peaks = [float(p.kwh_15min.max()) for p in profiles if p.kwh_15min is not None]
    return coincidence_factor(peaks, float(total.max()))


def compute_coincidence_factor(
    profiles: list[PerturbedProfile],
    total_profile: pd.Series,
) -> float:
    """Ratio of coincident peak to sum of individual building peaks (hourly basis).

    This is the standard coincidence factor: the neighbourhood's highest hourly kWh divided by the sum of each
    building's own highest hourly kWh, so between 0 and 1 for non-negative loads; the diversity factor is its
    reciprocal. Each profile is ONE building: a multifamily building is one sampled unit multiplied by its unit
    count, so its units are assumed to peak together (launch plan D7). NaN when undefined.

    Values < 1 indicate load diversity (peaks don't all occur simultaneously).
    """
    if not profiles or total_profile.empty:
        return float("nan")
    sum_individual_peaks = sum(float(p.hourly_kwh.max()) for p in profiles)
    if sum_individual_peaks == 0:
        return float("nan")
    return float(total_profile.max()) / sum_individual_peaks
