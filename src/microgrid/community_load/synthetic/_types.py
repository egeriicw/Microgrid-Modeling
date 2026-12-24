"""Shared dataclasses and type aliases for the SNLG package.

No computation lives here — only data contracts between modules.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, TypeAlias

import pandas as pd

if TYPE_CHECKING:
    from microgrid.community_load.synthetic.convergence import ConvergenceCheck

# ---------------------------------------------------------------------------
# Type aliases
# ---------------------------------------------------------------------------

LoadProfile: TypeAlias = pd.Series  # DatetimeIndex → kWh/h, length 8760
BuildingId: TypeAlias = int


# ---------------------------------------------------------------------------
# Archetype layer
# ---------------------------------------------------------------------------


@dataclass
class ArchetypePool:
    """Output of archetype.py: filtered bldg_id lists keyed by category."""

    residential: dict[str, list[BuildingId]]  # e.g. "mf_small" → [bldg_ids]
    commercial: dict[str, list[BuildingId]]  # e.g. "small_office" → [bldg_ids]
    resstock_chars: pd.DataFrame  # full characteristics table (for metadata lookups)
    comstock_chars: pd.DataFrame
    metadata: dict = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Composition layer
# ---------------------------------------------------------------------------


@dataclass
class NeighborhoodComposition:
    """Sampled integer building counts per category for one run."""

    counts: dict[str, int]  # category → count
    proportions: dict[str, float]  # category → realized proportion


# ---------------------------------------------------------------------------
# Building selection
# ---------------------------------------------------------------------------


@dataclass
class BuildingSelection:
    """One selected building instance, post-composition sampling."""

    bldg_id: BuildingId
    category: str
    source: str  # "resstock" or "comstock"
    unit_multiplier: float  # 1.0 for non-MF; MF unit count otherwise
    # multifamily.mode 'sampled': the distinct ResStock units summed for this building (empty = copy mode / not MF)
    donor_ids: tuple[BuildingId, ...] = ()
    match_level: int = 0  # 0 = strictest donor match; higher = more relaxed (see multifamily.draw_donors)


# ---------------------------------------------------------------------------
# Perturbation layer
# ---------------------------------------------------------------------------


@dataclass
class PerturbedProfile:
    """Hourly load profile for one building instance, post-perturbation."""

    bldg_id: BuildingId
    category: str
    source: str
    hourly_kwh: LoadProfile  # pd.Series, 8760 values
    original_annual_kwh: float
    perturbed_annual_kwh: float
    perturbation_log: dict = field(default_factory=dict)
    # The same profile at the source's 15-minute resolution (kWh per interval), when available. Its sum equals
    # ``hourly_kwh.sum()``; the hourly series is always the one existing numbers are computed from.
    kwh_15min: LoadProfile | None = None
    # How each source file read for this profile was stamped ("start" or "end"), keyed "<source>/<bldg_id>"; every
    # series above is labelled by interval start whatever the file did (loader.align_interval_stamps).
    interval_stamps: dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Neighborhood result (one Monte Carlo run)
# ---------------------------------------------------------------------------


@dataclass
class NeighborhoodResult:
    """Aggregated result of one complete Monte Carlo run."""

    run_index: int
    residential_profile: LoadProfile
    commercial_profile: LoadProfile
    total_profile: LoadProfile
    composition: NeighborhoodComposition
    selections: list[BuildingSelection]
    peak_kw: float
    annual_energy_kwh: float
    load_factor: float
    feasible: bool
    soft_score: float
    perturbation_logs: list[dict] = field(default_factory=list)
    # 15-minute residential / commercial kWh per interval (None when the run has no 15-minute data), and the
    # hourly kWh profile of each composition category ("building type"). Added for the results model (FR-ENG-5/7).
    residential_profile_15min: LoadProfile | None = None
    commercial_profile_15min: LoadProfile | None = None
    category_profiles: dict[str, LoadProfile] = field(default_factory=dict)
    # Reported only (schema 1.3); they never feed back into feasibility, convergence or any other number. None when
    # undefined or not computed (e.g. no 15-minute data, or a run built by hand). See aggregation.py for definitions.
    peak_15min_kw: float | None = None
    coincidence_factor_hourly: float | None = None
    coincidence_factor_15min: float | None = None
    # Stamping found in every source file this run read, keyed "<source>/<bldg_id>" -> "start" | "end" (schema 1.4).
    interval_stamps: dict[str, str] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Ensemble result (all runs)
# ---------------------------------------------------------------------------


@dataclass
class EnsembleResult:
    """Output of ensemble.run_ensemble(): all runs plus derived statistics."""

    runs: list[NeighborhoodResult]
    converged: bool | None  # adaptive: True (stopped on the rule) / False (ran out); fixed mode: None (not checked)
    n_attempted: int
    n_rejected: int
    convergence_history: dict[str, list[float]] = field(default_factory=dict)
    percentile_envelopes: dict[str, LoadProfile] = field(default_factory=dict)
    diversity_metrics: dict[str, float] = field(default_factory=dict)
    representative_cases: dict[str, NeighborhoodResult] = field(default_factory=dict)
    seeds: dict[str, int] = field(default_factory=dict)  # seeds actually used; supply them to replay the run
    convergence_checks: list[ConvergenceCheck] = field(default_factory=list)  # one per adaptive check, in order
