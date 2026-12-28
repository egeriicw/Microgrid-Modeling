"""Ensemble generation and convergence — Sections 7–8 of the methodology.

The main loop:
  for each run:
    1. sample composition  (Layer 1 RNG)
    2. select buildings    (Layer 2 RNG)
    3. load & perturb profiles (loader + perturbation + Layer 3 RNG)
    4. aggregate to neighborhood profile
    5. evaluate feasibility (hard + soft)
    6. append to ensemble

Convergence check (adaptive mode):
  |μ^K - μ^{K-M}| < ε for each tracked metric
"""

from __future__ import annotations

import logging
import math
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd

from microgrid.community_load.synthetic import aggregation, feasibility, perturbation, representative
from microgrid.community_load.synthetic._types import (
    ArchetypePool,
    BuildingSelection,
    EnsembleResult,
    NeighborhoodResult,
    PerturbedProfile,
)
from microgrid.community_load.synthetic.composition import home_presence, sample_buildings, sample_composition
from microgrid.community_load.synthetic.config import ConvergenceConfig, ScenarioConfig, check_runnable
from microgrid.community_load.synthetic.convergence import ConvergenceCheck, ConvergenceTracker
from microgrid.community_load.synthetic.loader import load_and_scale_profile, load_end_use_change
from microgrid.community_load.synthetic.multifamily import check_donor_columns
from microgrid.community_load.synthetic.results import ENERGY_RTOL
from microgrid.community_load.synthetic.rng import (
    RNGBundle,
    derive_run_rng,
    make_rng_bundle,
    resolve_seeds,
    seed_triple,
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Single-run helper
# ---------------------------------------------------------------------------


def _building_type(sel: BuildingSelection, pool: ArchetypePool) -> str:
    """ResStock building type (for multifamily unit scaling); "" for ComStock or an unknown id."""
    if sel.source != "resstock":
        return ""
    btype_match = pool.resstock_chars.loc[
        pool.resstock_chars["bldg_id"] == sel.bldg_id,
        "in.geometry_building_type_height",
    ].values
    return btype_match[0] if len(btype_match) > 0 else ""


def _load_selection(
    sel: BuildingSelection, pool: ArchetypePool, cfg: ScenarioConfig, data_dirs: dict[str, Path]
) -> PerturbedProfile:
    """Load one sampled building, multifamily-scaled, before perturbation."""
    return load_and_scale_profile(
        sel,
        data_dirs,
        cfg,
        resstock_chars=pool.resstock_chars,
        building_type=_building_type(sel, pool),
    )


def _scale_end_uses(
    loaded: PerturbedProfile,
    sel: BuildingSelection,
    pool: ArchetypePool,
    cfg: ScenarioConfig,
    data_dirs: dict[str, Path],
    factors: dict[str, float],
) -> PerturbedProfile:
    """Apply this building's end-use factors and note in its log what was, and was not, scaled.

    A sampled multifamily building is skipped: it is a sum of distinct real apartments, which already differ from
    each other. A commercial building is never scaled, whatever its columns are called; its file is not examined. A
    home file without any electric end-use column is refused.
    """
    if sel.source == "comstock":
        return replace(loaded, perturbation_log={"end_use_factors_skipped": perturbation.SKIP_COMMERCIAL})
    if sel.donor_ids:
        return replace(loaded, perturbation_log={"end_use_factors_skipped": perturbation.SKIP_SAMPLED})
    found = load_end_use_change(sel, data_dirs, cfg, factors, building_type=_building_type(sel, pool))
    if not found.has_end_uses:
        raise ValueError(
            f"{found.path}: no electric end-use column (out.electricity.<end_use>.energy_consumption..kwh), only "
            "totals; perturbation.end_use_factors cannot be applied. Remove end_use_factors or use the full file"
        )
    log: dict = {}
    if found.groups:
        log["end_use_factors"] = {g: factors[g] for g in found.groups}
    else:
        log["end_use_factors_skipped"] = perturbation.SKIP_NO_GROUP
    if absent := [g for g in factors if g not in found.groups]:
        log["end_use_groups_without_columns"] = absent
    if found.unrecognised:
        log["end_uses_unrecognised"] = list(found.unrecognised)
    scaled = loaded if found.change is None else perturbation.add_end_use_change(loaded, found.change)
    return replace(scaled, perturbation_log=log)


def building_profiles(
    run: NeighborhoodResult, pool: ArchetypePool, cfg: ScenarioConfig, data_dirs: dict[str, Path]
) -> list[PerturbedProfile]:
    """Per-building hourly and 15-minute kWh of one run (FR-ENG-13 b), in the order of ``run.selections``.

    Rebuilt from the files with the run's own loading and multifamily scaling (or its donor units in sampled
    mode), then the perturbation recorded in
    ``run.perturbation_logs`` is replayed (no random numbers are drawn), so the buildings sum to the run's totals.
    Use the same ``pool``, ``cfg`` and ``data_dirs`` the run used.
    """
    if len(run.perturbation_logs) != len(run.selections):
        raise ValueError(
            f"run {run.run_index}: {len(run.perturbation_logs)} perturbation logs for {len(run.selections)} "
            "selections; cannot match buildings to their recorded perturbation"
        )
    out: list[PerturbedProfile] = []
    for sel, log in zip(run.selections, run.perturbation_logs, strict=True):
        p = _load_selection(sel, pool, cfg, data_dirs)
        if "end_use_factors" in log:
            p = _scale_end_uses(p, sel, pool, cfg, data_dirs, log["end_use_factors"])
        shift = int(log.get("shift_hours", 0))
        if shift:
            p.hourly_kwh = perturbation.apply_temporal_shift(p.hourly_kwh, shift)
            if p.kwh_15min is not None:
                p.kwh_15min = perturbation.apply_temporal_shift(p.kwh_15min, 4 * shift)
            p.perturbed_annual_kwh = float(p.hourly_kwh.sum())
        p.perturbation_log = dict(log)
        out.append(p)
    _check_buildings_match_run(run, out)
    return out


def _check_buildings_match_run(run: NeighborhoodResult, profiles: list[PerturbedProfile]) -> None:
    """Rebuilt buildings must sum to the run's own totals; otherwise the inputs were not the run's (fail loudly)."""
    if not profiles:
        return
    hint = "; pass the same pool, cfg and data_dirs the run used"
    total_h = aggregation.aggregate_profiles(profiles)
    if not _close(total_h, run.total_profile):
        raise ValueError(
            f"run {run.run_index}: rebuilt building profiles do not sum to the run's hourly total "
            f"(relative tolerance {ENERGY_RTOL:g}){hint}"
        )
    for label, source, expected in (
        ("residential", "resstock", run.residential_profile_15min),
        ("commercial", "comstock", run.commercial_profile_15min),
    ):
        if expected is None:
            continue
        got = aggregation.aggregate_profiles_15min([p for p in profiles if p.source == source])
        if got is None or not _close(got, expected):
            raise ValueError(
                f"run {run.run_index}: rebuilt building profiles do not sum to the run's 15-minute {label} total "
                f"(relative tolerance {ENERGY_RTOL:g}){hint}"
            )


def _close(got: pd.Series, expected: pd.Series) -> bool:
    if len(got) != len(expected) or (len(got) and not got.index.equals(expected.index)):
        return False
    return bool(np.allclose(got.to_numpy(dtype=float), expected.to_numpy(dtype=float), rtol=ENERGY_RTOL, atol=0.0))


def _run_single(
    run_index: int,
    pool: ArchetypePool,
    cfg: ScenarioConfig,
    run_rng: RNGBundle,
    data_dirs: dict[str, Path],
) -> NeighborhoodResult:
    """Execute one complete Monte Carlo run and return a NeighborhoodResult."""

    # --- Layer 1: sample composition ---
    comp = sample_composition(pool, cfg, run_rng.composition)

    # --- Layer 2: select building instances ---
    selections = sample_buildings(
        comp,
        pool,
        cfg,
        run_rng.archetype,
        resstock_chars=pool.resstock_chars,
        donor_rng=run_rng.donor,  # used only in multifamily.mode 'sampled'
    )

    # --- Load profiles + Layer 3 perturbations ---
    profiles: list[PerturbedProfile] = []
    perturbation_logs: list[dict] = []
    interval_stamps: dict[str, str] = {}
    scale_end_uses = bool(perturbation.active_end_use_groups(cfg.perturbation))

    for sel in selections:
        loaded = _load_selection(sel, pool, cfg, data_dirs)
        interval_stamps.update(loaded.interval_stamps)
        if scale_end_uses:
            assert run_rng.end_use is not None, "end-use factors need a bundle from make_rng_bundle/derive_run_rng"
            factors = perturbation.draw_end_use_factors(cfg.perturbation, run_rng.end_use)
            loaded = _scale_end_uses(loaded, sel, pool, cfg, data_dirs, factors)

        perturbed = perturbation.perturb_building(loaded, cfg.perturbation, run_rng.perturbation)
        profiles.append(perturbed)
        perturbation_logs.append(perturbed.perturbation_log)

    # --- Aggregate (Section 5) ---
    res_profiles = [p for p in profiles if p.source == "resstock"]
    com_profiles = [p for p in profiles if p.source == "comstock"]

    residential_hourly = aggregation.aggregate_profiles(res_profiles)
    commercial_hourly = aggregation.aggregate_profiles(com_profiles)

    if residential_hourly.empty and commercial_hourly.empty:
        total_hourly = pd.Series(dtype=float)
    elif residential_hourly.empty:
        total_hourly = commercial_hourly
    elif commercial_hourly.empty:
        total_hourly = residential_hourly
    else:
        total_hourly = aggregation.add_profiles(residential_hourly, commercial_hourly, "residential + commercial")

    metrics = aggregation.compute_metrics(total_hourly)

    # 15-minute and per-category views for the results model; they never feed back into the numbers above.
    res_15 = aggregation.aggregate_profiles_15min(res_profiles)
    com_15 = aggregation.aggregate_profiles_15min(com_profiles)
    category_profiles = {
        cat: aggregation.aggregate_profiles([p for p in profiles if p.category == cat])
        for cat in dict.fromkeys(p.category for p in profiles)
    }
    # Reported-only figures (schema 1.3), from this run's own building profiles while they are in memory (no
    # building profile is kept after the run). Each profile is one building, multifamily units included (D7).
    peak_15min_kw = aggregation.compute_peak_15min_kw(res_15, com_15)
    cf_hourly = aggregation.compute_coincidence_factor(profiles, total_hourly) if profiles else float("nan")
    cf_15min = aggregation.compute_coincidence_factor_15min(profiles)

    # --- Feasibility evaluation (Section 6) ---
    feasible, violations = feasibility.passes_hard_constraints(
        metrics["peak_kw"],
        metrics["annual_energy_kwh"],
        metrics["load_factor"],
        cfg.feasibility,
    )
    soft_score = feasibility.compute_soft_score(
        metrics["peak_kw"],
        metrics["annual_energy_kwh"],
        metrics["load_factor"],
        cfg.feasibility,
    )

    if violations:
        logger.debug("Run %d rejected: %s", run_index, "; ".join(violations))

    return NeighborhoodResult(
        run_index=run_index,
        residential_profile=residential_hourly,
        commercial_profile=commercial_hourly,
        total_profile=total_hourly,
        composition=comp,
        selections=selections,
        peak_kw=metrics["peak_kw"],
        annual_energy_kwh=metrics["annual_energy_kwh"],
        load_factor=metrics["load_factor"],
        feasible=feasible,
        soft_score=soft_score,
        perturbation_logs=perturbation_logs,
        residential_profile_15min=res_15,
        commercial_profile_15min=com_15,
        category_profiles=category_profiles,
        peak_15min_kw=peak_15min_kw,
        coincidence_factor_hourly=cf_hourly if math.isfinite(cf_hourly) else None,
        coincidence_factor_15min=cf_15min,
        interval_stamps=interval_stamps,
    )


# ---------------------------------------------------------------------------
# Convergence check
# ---------------------------------------------------------------------------


def _check_convergence(
    feasible_runs: list[NeighborhoodResult],
    conv_cfg: ConvergenceConfig,
) -> bool:
    """Return True when ensemble statistics have stabilized.

    Criterion: |μ^K - μ^{K-M}| < ε for all tracked metrics,
    evaluated over the last M vs. M before that.
    """
    K = len(feasible_runs)
    M = conv_cfg.lookback_window
    min_needed = M + conv_cfg.min_stable_window

    if K < min_needed:
        return False

    def get_values(attr: str) -> list[float]:
        return [getattr(r, attr) for r in feasible_runs]

    import numpy as np

    for metric in conv_cfg.metrics:
        vals = get_values(metric)
        mu_recent = float(np.mean(vals[-M:]))
        mu_prev = float(np.mean(vals[-2 * M : -M]))
        # Relative change (guard against zero)
        denom = abs(mu_prev) if abs(mu_prev) > 1e-12 else 1.0
        if abs(mu_recent - mu_prev) / denom >= conv_cfg.epsilon:
            return False

    return True


# ---------------------------------------------------------------------------
# Ensemble result construction
# ---------------------------------------------------------------------------


def _build_ensemble_result(
    all_runs: list[NeighborhoodResult],
    converged: bool | None,
    n_attempted: int,
    cfg: ScenarioConfig,
    convergence_checks: list[ConvergenceCheck] | None = None,
) -> EnsembleResult:
    """Compute derived ensemble statistics from raw runs."""
    import numpy as np

    feasible = [r for r in all_runs if r.feasible]
    n_rejected = n_attempted - len(feasible)

    # Convergence history: track metric means after each feasible run
    conv_history: dict[str, list[float]] = {m: [] for m in cfg.convergence.metrics}
    for i, _ in enumerate(feasible, start=1):
        for metric in cfg.convergence.metrics:
            vals = [getattr(r, metric) for r in feasible[:i]]
            conv_history[metric].append(float(np.mean(vals)))

    # Percentile envelopes
    percentile_envelopes: dict[str, pd.Series] = {}
    if feasible and not feasible[0].total_profile.empty:
        stacked = pd.concat([r.total_profile for r in feasible], axis=1)
        for p in cfg.output.percentiles:
            label = f"p{int(p * 100):02d}"
            percentile_envelopes[label] = stacked.quantile(p, axis=1)

    # Diversity metrics
    diversity_metrics: dict[str, float] = {}
    if feasible:
        peaks = np.array([r.peak_kw for r in feasible])
        energies = np.array([r.annual_energy_kwh for r in feasible])
        lfs = np.array([r.load_factor for r in feasible])
        diversity_metrics = {
            "mean_peak_kw": float(peaks.mean()),
            "std_peak_kw": float(peaks.std()),
            "cv_peak": float(peaks.std() / peaks.mean()) if peaks.mean() > 0 else float("nan"),
            "mean_annual_energy_kwh": float(energies.mean()),
            "mean_load_factor": float(lfs.mean()),
        }

    # Representative cases
    # Representative cases: rules and selectors live in one table (representative.CASES), also used for the document
    representative_cases = representative.select_cases(feasible)

    return EnsembleResult(
        runs=feasible,
        converged=converged,
        n_attempted=n_attempted,
        n_rejected=n_rejected,
        convergence_history=conv_history,
        percentile_envelopes=percentile_envelopes,
        diversity_metrics=diversity_metrics,
        representative_cases=representative_cases,
        convergence_checks=list(convergence_checks or []),
    )


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def run_ensemble(
    pool: ArchetypePool,
    cfg: ScenarioConfig,
    data_dirs: dict[str, Path],
    *,
    before_run: Callable[[int, int, int], None] | None = None,
    after_run: Callable[[NeighborhoodResult, int, int], None] | None = None,
    on_check: Callable[[bool, int, int], None] | None = None,
    on_convergence: Callable[[ConvergenceCheck], None] | None = None,
) -> EnsembleResult:
    """Run the full ensemble generation loop.

    Mode 'fixed'   : run exactly cfg.ensemble.max_runs regardless of convergence.
    Mode 'adaptive': run until convergence or cfg.ensemble.max_runs is reached.

    Returns an EnsembleResult containing all feasible runs, convergence
    history, percentile envelopes, and representative cases.

    Optional observer hooks (they never change sampling or numbers; a hook may raise to abort):
      before_run(run_index, n_attempted, n_feasible)   called before each run
      after_run(result, n_attempted, n_feasible)       called after each run, feasible or not
      on_check(converged, n_attempted, n_feasible)     called after each adaptive convergence check
      on_convergence(check)                            the full ConvergenceCheck, called just before on_check
    """
    # A public entry point (sources/snlg_source.py calls it directly): the same validation as config_from_dict,
    # so a ScenarioConfig built or edited in code never reaches sampling with an invalid composition.
    check_runnable(cfg)
    if cfg.multifamily.mode == "sampled":
        check_donor_columns(pool.resstock_chars, cfg.multifamily)  # before any run, not at the first building
    home_possible = home_certain = False
    if perturbation.active_end_use_groups(cfg.perturbation):
        home_possible, home_certain = home_presence(cfg, pool)
        perturbation.check_can_be_scaled(cfg.perturbation, home_possible)
    # Random seeds unless the config fixes them; always recorded in the result so the run can be replayed.
    used = seed_triple(resolve_seeds(cfg.rng))
    root_rng = make_rng_bundle(*used)

    ens_cfg = cfg.ensemble
    all_runs: list[NeighborhoodResult] = []
    feasible_runs: list[NeighborhoodResult] = []
    converged: bool | None = False
    n_attempted = 0
    last_checked = 0  # n_feasible at the latest check: a rejected run adds no information, so no re-check
    checks: list[ConvergenceCheck] = []
    tracker = ConvergenceTracker(cfg.convergence) if cfg.convergence.rule == "prd_default" else None

    for i in range(ens_cfg.max_runs):
        if before_run is not None:
            before_run(i, n_attempted, len(feasible_runs))
        run_rng = derive_run_rng(root_rng, i)
        result = _run_single(i, pool, cfg, run_rng, data_dirs)
        all_runs.append(result)
        n_attempted += 1
        if i == 0 and (missing := perturbation.groups_not_found(cfg.perturbation, result.perturbation_logs)):
            if home_certain:  # decided from the config, not from this draw
                perturbation.refuse_groups(missing, "after the first variation, no home in it")
            logger.warning(
                "perturbation.end_use_factors: no home in the first variation has a column for %s; if none has by the "
                "last variation the run will be refused",
                ", ".join(missing),
            )

        if result.feasible:
            feasible_runs.append(result)
        if after_run is not None:
            after_run(result, n_attempted, len(feasible_runs))

        if ens_cfg.mode == "adaptive":
            n_feasible = len(feasible_runs)
            if n_feasible > last_checked and n_feasible >= ens_cfg.min_runs and n_feasible % ens_cfg.check_every == 0:
                last_checked = n_feasible
                if tracker is not None:
                    check = tracker.check(feasible_runs, n_attempted)
                    is_converged = check.converged
                else:
                    is_converged = _check_convergence(feasible_runs, cfg.convergence)
                    check = ConvergenceCheck(
                        rule="legacy_window",
                        n_attempted=n_attempted,
                        n_feasible=n_feasible,
                        passed=is_converged,
                        consecutive_passes=1 if is_converged else 0,
                        required_passes=1,
                        converged=is_converged,
                        epsilon=cfg.convergence.epsilon,
                    )
                checks.append(check)
                if on_convergence is not None:
                    on_convergence(check)
                if on_check is not None:
                    on_check(is_converged, n_attempted, n_feasible)
                if is_converged:
                    converged = True
                    logger.info(
                        "Ensemble converged after %d attempts (%d feasible).",
                        n_attempted,
                        n_feasible,
                    )
                    break

    # Over every variation tried: a group is refused when homes were examined and none had a column for it.
    all_logs = [log for r in all_runs for log in r.perturbation_logs]
    if missing := perturbation.groups_not_found(cfg.perturbation, all_logs):
        perturbation.refuse_groups(missing, "no home in the run")

    if ens_cfg.mode == "fixed":
        converged = None  # fixed mode never checks convergence: "not checked", not "converged"

    ensemble_result = _build_ensemble_result(all_runs, converged, n_attempted, cfg, checks)
    ensemble_result.seeds = dict(zip(("composition_seed", "archetype_seed", "perturbation_seed"), used, strict=True))
    return ensemble_result
