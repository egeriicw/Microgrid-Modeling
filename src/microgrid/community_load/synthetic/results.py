"""Structured results (FR-ENG-5, FR-ENG-7): everything a chart needs, computed in the engine.

``build_results(ensemble)`` turns the feasible runs of an ``EnsembleResult`` into a ``ResultsModel`` whose
``to_dict()`` is a strictly JSON-serializable document (no NaN/Infinity) described in
``docs/reference/results-schema.md``. The document carries ``schema_version``; any change to its shape bumps it.

Conventions
-----------
* Power is kW, energy is kWh, and every key says which (``mean_kw`` ...). A source value in kWh per 15-minute
  interval is multiplied by 4 to give kW; kWh per hour is already kW.
* Envelopes: ``mean_kw`` is the ensemble mean; ``p10_kw``/``p50_kw``/``p90_kw`` are the 10th/50th/90th percentiles
  across runs at each time step (linear interpolation, ``numpy.percentile`` default).
* Only feasible runs (the ensemble members) are summarized.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

from microgrid.community_load.synthetic import representative
from microgrid.community_load.synthetic._types import EnsembleResult, NeighborhoodResult
from microgrid.community_load.synthetic.config import CompositionConfig, PerturbationConfig
from microgrid.community_load.synthetic.perturbation import active_end_use_groups
from microgrid.community_load.synthetic.temperature import UNITS as TEMPERATURE_UNITS
from microgrid.community_load.synthetic.temperature import not_available

# 1.1: adds ``temperature`` and ``units.temperature`` (FR-ENG-10).
# 1.2: ``converged`` (top level and in ``convergence``) is true, false or null; null means a fixed-count run, where
#      convergence is not checked (it used to read true).
# 1.3: additions only (no existing value changes): per-run ``peak_15min_kw``, coincidence and diversity factors
#      (hourly and 15-minute) in each metrics row and in ``scalars``; ``representative_cases``;
#      ``composition_summary``; ``definitions``; ``time.time_zone``/``time_zone_note``/``interval_stamp_assumed``/
#      ``interval_stamp_note``/``interval_stamp_verified``/``interval_stamp_verified_note``/``year``.
# 1.4: ``multifamily`` (mode, n_buildings_with_donors, max_donor_match_level; in sampled mode also
#      n_buildings_by_match_level and n_buildings_with_repeated_donors); ``time.interval_stamp_detected`` and
#      ``time.interval_stamp_alignment`` (the loader now classifies every source file's stamping and aligns
#      end-stamped files to interval start, launch plan D1, owner-approved), with ``interval_stamp_verified`` now
#      true when every run recorded what it found, and new texts for ``interval_stamp_note`` /
#      ``interval_stamp_verified_note``; in multifamily sampled mode the coincidence-factor ``definitions`` say that
#      a building is the sum of distinct units. ``config_snapshot.multifamily`` appears only in sampled mode.
# 1.5: ``end_use_factors`` (settings, how many buildings were scaled, how many were not and why), present only when
#      ``perturbation.enabled`` is true and ``perturbation.end_use_factors`` names at least one group. A document
#      without it is a 1.4 document with another version number. Load numbers change only when factors are on.
SCHEMA_VERSION = "1.5"
PERCENTILES = (10, 50, 90)
#: 15-minute and hourly energy must agree to this relative tolerance (float32 source data summed in float64).
ENERGY_RTOL = 1e-5
SEASONS: dict[str, list[str]] = {
    "winter": ["Dec", "Jan", "Feb"],
    "spring": ["Mar", "Apr", "May"],
    "summer": ["Jun", "Jul", "Aug"],
    "fall": ["Sep", "Oct", "Nov"],
}
_SEASON_MONTHS = {"winter": (12, 1, 2), "spring": (3, 4, 5), "summer": (6, 7, 8), "fall": (9, 10, 11)}
_TINY = 1e-12
_UNITS = {"power": "kW", "energy": "kWh", "temperature": TEMPERATURE_UNITS}
_NOT_COMPUTED = "temperature was not computed for this result (build_results called without a temperature block)"


def _clean(arr: np.ndarray) -> list[float | None]:
    """A JSON-safe list: non-finite values (only possible for a season with no data) become null."""
    return [float(x) if math.isfinite(x) else None for x in np.asarray(arr, dtype=float).tolist()]


def _envelope(matrix: np.ndarray, axis_scale: float = 1.0) -> dict[str, list[float | None]]:
    """Mean and P10/P50/P90 across runs (rows) of a (runs x steps) matrix, times ``axis_scale``."""
    p10, p50, p90 = np.percentile(matrix, PERCENTILES, axis=0)
    return {
        "mean_kw": _clean(matrix.mean(axis=0) * axis_scale),
        "p10_kw": _clean(p10 * axis_scale),
        "p50_kw": _clean(p50 * axis_scale),
        "p90_kw": _clean(p90 * axis_scale),
    }


def _stats(values: np.ndarray) -> dict[str, float | int]:
    k = len(values)
    p10, p50, p90 = np.percentile(values, PERCENTILES)
    return {
        "mean": float(values.mean()),
        "std": float(values.std(ddof=1)) if k > 1 else 0.0,
        "p10": float(p10),
        "p50": float(p50),
        "p90": float(p90),
        "min": float(values.min()),
        "max": float(values.max()),
        "n": int(k),
    }


def _opt(x: float | None) -> float | None:
    return None if x is None or not math.isfinite(x) else float(x)


def _reciprocal(x: float | None) -> float | None:
    return None if x is None or x == 0.0 else 1.0 / x


def run_metrics_row(r: NeighborhoodResult) -> dict[str, Any]:
    """One variation's scalar figures: the rows of the top-level ``metrics`` list and of ``representative_cases``.

    The first six keys are the pre-1.3 row, unchanged. Added in 1.3 (null when undefined or not computed):

    * ``peak_15min_kw``: the highest 15-minute average demand of the neighbourhood, kW (``peak_kw`` stays the
      highest hourly average; this is not below ``peak_kw``, up to float rounding (about 1e-7 relative when the
      load is flat within the peak hour)).
    * ``coincidence_factor_hourly``: the neighbourhood's highest hourly demand divided by the sum of each sampled
      building's own highest hourly demand (1 = all buildings peak in the same hour). A multifamily building is one
      sampled unit multiplied by its unit count, so it counts as one building whose units peak together (D7).
    * ``diversity_factor_hourly``: the reciprocal of the coincidence factor (1 or more).
    * ``coincidence_factor_15min`` / ``diversity_factor_15min``: the same on 15-minute demand.
    """
    cf_h = _opt(r.coincidence_factor_hourly)
    cf_q = _opt(r.coincidence_factor_15min)
    return {
        "run_index": int(r.run_index),
        "peak_kw": float(r.peak_kw),
        "annual_energy_kwh": float(r.annual_energy_kwh),
        "load_factor": float(r.load_factor),
        "soft_score": float(r.soft_score),
        "feasible": bool(r.feasible),
        "peak_15min_kw": _opt(r.peak_15min_kw),
        "coincidence_factor_hourly": cf_h,
        "diversity_factor_hourly": _reciprocal(cf_h),
        "coincidence_factor_15min": cf_q,
        "diversity_factor_15min": _reciprocal(cf_q),
    }


#: Added scalar keys (1.3); each is the ``_stats`` of the metrics-row value, or null if any variation lacks it.
_ADDED_SCALARS = (
    "peak_15min_kw",
    "coincidence_factor_hourly",
    "diversity_factor_hourly",
    "coincidence_factor_15min",
    "diversity_factor_15min",
)

#: Plain-language definitions written into ``results.definitions`` (1.3), next to the scalars they explain.
_MF_ONE = "a multifamily building counts as one building whose units peak together"
_MF_SAMPLED = (
    "a multifamily building counts as one building, the sum of its distinct sampled dwelling units "
    "(multifamily mode 'sampled')"
)


def definitions(multifamily_mode: str = "copy") -> dict[str, str]:
    """``results.definitions``; the coincidence-factor texts depend on how multifamily buildings were built."""
    mf = _MF_SAMPLED if multifamily_mode == "sampled" else _MF_ONE
    return {
        "peak_15min_kw": "the highest 15-minute average demand of the neighbourhood in kW (the largest kWh in one "
        "15-minute interval times 4); not below peak_kw, which is the highest hourly average",
        "coincidence_factor_hourly": "the neighbourhood's highest hourly demand divided by the sum of each sampled "
        f"building's own highest hourly demand (1 = all buildings peak in the same hour); {mf}",
        "diversity_factor_hourly": "the reciprocal of coincidence_factor_hourly (1 or more)",
        "coincidence_factor_15min": "the neighbourhood's highest 15-minute demand divided by the sum of each "
        f"sampled building's own highest 15-minute demand (1 = all buildings peak in the same 15 minutes); {mf}",
        "diversity_factor_15min": "the reciprocal of coincidence_factor_15min (1 or more)",
        "diversity_factor_statistics": "the scalars of diversity_factor_hourly and diversity_factor_15min summarise "
        "each variation's own reciprocal, so their mean is not 1 / mean coincidence factor",
    }


DEFINITIONS: dict[str, str] = definitions("copy")

_INTERVAL_NOTE = (
    "Every time stamp is the START of its interval: each 15-minute value covers the 15 minutes from its stamp, and "
    "each hourly value is the sum of the four 15-minute values of the clock hour that starts at its stamp. The "
    "loader classifies each source file: a file stamped at interval start is used as it is; a file stamped at "
    "interval end (first stamp 00:15 on 1 January, last stamp 00:00 on the next 1 January, as the real ResStock "
    "files are) has every stamp moved back one interval. A file that fits neither is refused."
)
_ALIGNMENT = (
    "end-stamped source files were relabelled to interval start (each stamp moved back one interval); "
    "start-stamped files are unchanged"
)


def time_conventions(index: pd.DatetimeIndex, detected: dict[str, int] | None = None) -> dict[str, Any]:
    """The ``time`` block's convention keys (1.3, 1.4), stated from what the engine knows about ``index``.

    ``time_zone``: the zone carried by the source time stamps, or null with the note "not stated" when they carry
    none (the engine assumes nothing). ``interval_stamp_assumed``: "start" (every stamp of the results is an
    interval start). ``interval_stamp_detected`` (1.4): how many distinct source files were found stamped at
    interval start and at interval end, or null when the runs did not record it (built by hand);
    ``interval_stamp_verified`` is true exactly when it is not null. ``interval_stamp_alignment`` (1.4): what was
    done to end-stamped files. ``year``: the calendar year of the first hourly stamp.
    """
    tz = index.tz
    verified = detected is not None
    return {
        "time_zone": None if tz is None else str(tz),
        "time_zone_note": "not stated" if tz is None else "as carried by the source time stamps",
        "interval_stamp_assumed": "start",
        "interval_stamp_note": _INTERVAL_NOTE,
        "interval_stamp_verified": verified,
        "interval_stamp_verified_note": (
            "the loader checked every source file's stamps: one full calendar year, stamped at interval start or end"
            if verified
            else "these runs carry no record of the source files' stamping (not built by the engine's loader)"
        ),
        "interval_stamp_detected": None if detected is None else {k: int(detected[k]) for k in ("start", "end")},
        "interval_stamp_alignment": _ALIGNMENT,
        "year": int(index[0].year),
    }


def _detected_stamps(runs: list[NeighborhoodResult]) -> dict[str, int] | None:
    """Distinct source files by stamping across ``runs``; None when any run recorded none."""
    if not runs or any(not r.interval_stamps for r in runs):
        return None
    files: dict[str, str] = {}
    for r in runs:
        files.update(r.interval_stamps)
    kinds = list(files.values())
    return {"start": kinds.count("start"), "end": kinds.count("end")}


def _multifamily_block(runs: list[NeighborhoodResult], mode: str) -> dict[str, Any]:
    """``results.multifamily`` (1.4): which multifamily method ran and how many buildings used donor units."""
    with_donors = [s for r in runs for s in r.selections if s.donor_ids]
    block: dict[str, Any] = {
        "mode": mode,
        "n_buildings_with_donors": len(with_donors),
        "max_donor_match_level": max((s.match_level for s in with_donors), default=None),
    }
    if mode == "sampled":  # donor statistics exist only in sampled mode; copy-mode blocks keep three keys
        levels: dict[str, int] = {}
        for lvl in sorted({s.match_level for s in with_donors}):
            levels[str(lvl)] = sum(s.match_level == lvl for s in with_donors)
        block["n_buildings_by_match_level"] = levels
        block["n_buildings_with_repeated_donors"] = sum(len(set(s.donor_ids)) < len(s.donor_ids) for s in with_donors)
    return block


def _end_use_note(cfg: PerturbationConfig, groups: list[str]) -> str:
    means = ", ".join(f"{g} {math.exp(cfg.end_use_factors[g].sigma ** 2 / 2):.4f}" for g in groups)
    return (
        "Each scaled building's electric end-use columns were multiplied by one random factor per group, constant over "
        "the year, drawn per building and variation from a lognormal distribution with median 1. The mean multiplier "
        f"is exp(sigma^2 / 2): {means}; so average energy rises. The building's total moved by exactly the change. The "
        "sigmas are assumptions, so the spread is a sensitivity assumption, not calibrated uncertainty. The "
        "same sigmas apply to homes and commercial buildings; one factor covers all units of a copied multifamily "
        "building. Counts are over all accepted variations, so a building drawn twice counts twice; a building whose "
        "columns are zero for a group counts as scaled."
    )


def _end_use_block(runs: list[NeighborhoodResult], cfg: PerturbationConfig | None) -> dict[str, Any]:
    """``{"end_use_factors": {...}}`` (1.5) when the factors were on, else ``{}``: the key is then absent."""
    groups = [] if cfg is None else active_end_use_groups(cfg)
    if cfg is None or not groups:
        return {}
    logs = [log for r in runs for log in r.perturbation_logs]
    skipped = [log["end_use_factors_skipped"] for log in logs if "end_use_factors_skipped" in log]
    n_scaled = sum("end_use_factors" in log for log in logs)
    return {
        "end_use_factors": {
            "applied": n_scaled > 0,
            "groups": {
                g: {
                    "sigma": float(cfg.end_use_factors[g].sigma),
                    "n_buildings_scaled": sum(g in log.get("end_use_factors", {}) for log in logs),
                    "n_buildings_without_columns": sum(
                        g in log.get("end_use_groups_without_columns", []) for log in logs
                    ),
                }
                for g in groups
            },
            "n_buildings": len(logs),
            "n_buildings_scaled": n_scaled,
            "n_buildings_not_scaled": {reason: skipped.count(reason) for reason in sorted(set(skipped))},
            "unrecognised_end_uses": sorted({u for log in logs for u in log.get("end_uses_unrecognised", [])}),
            "energy_tolerance": float(cfg.energy_tolerance),
            "n_buildings_beyond_energy_tolerance": sum("energy_drift_warning" in log for log in logs),
            "note": _end_use_note(cfg, groups),
        }
    }


def _representative_cases(ensemble: EnsembleResult) -> dict[str, Any]:
    """Each representative variation the ensemble selected: its rule, metrics, composition and hourly total (kW)."""
    out: dict[str, Any] = {}
    for name, r in ensemble.representative_cases.items():
        out[name] = {
            "rule": representative.RULES.get(name),
            "run_index": int(r.run_index),
            "metrics": run_metrics_row(r),
            "composition": {str(k): int(v) for k, v in r.composition.counts.items()},
            "hourly_total_kw": _clean(r.total_profile.to_numpy(dtype=float)),  # kWh per hour == average kW
        }
    return out


def _composition_summary(runs: list[NeighborhoodResult], composition: CompositionConfig | None) -> dict[str, Any]:
    """Per building type: the requested rule (from the config) and the min / mean / max count actually sampled.

    Counts are the sampled composition of each accepted variation (``NeighborhoodResult.composition.counts``; a
    type absent from a variation counts as 0). Without a config the requested rule and totals are null.
    """
    cats: list[str] = [] if composition is None else list(composition.categories)
    for r in runs:
        cats.extend(c for c in r.composition.counts if c not in cats)
    sampled_sources: dict[str, str] = {}
    for r in runs:
        for sel in r.selections:
            sampled_sources.setdefault(sel.category, sel.source)
    by_type: dict[str, Any] = {}
    for cat in cats:
        spec = None if composition is None else composition.categories.get(cat)
        requested: dict[str, Any] | None
        if spec is None:
            requested = None
        elif spec.fixed_count is not None:
            requested = {"rule": "fixed_count", "count": int(spec.fixed_count)}
        else:
            requested = {
                "rule": "fraction_range",
                "min_fraction": float(spec.min_fraction),
                "max_fraction": float(spec.max_fraction),
            }
        counts = np.array([int(r.composition.counts.get(cat, 0)) for r in runs], dtype=float)
        by_type[cat] = {
            "source": spec.source if spec is not None else sampled_sources.get(cat),
            "requested": requested,
            "min": int(counts.min()),
            "mean": float(counts.mean()),
            "max": int(counts.max()),
        }
    return {
        "total_buildings": None if composition is None else int(composition.total_buildings),
        "method": None if composition is None else str(composition.method),
        "by_building_type": by_type,
    }


def _optional_stats(values: list[float | None]) -> dict[str, float | int] | None:
    if not values or any(v is None for v in values):
        return None
    return _stats(np.array(values, dtype=float))


@dataclass
class ResultsModel:
    """The computed results; ``to_dict()`` is the documented, versioned JSON shape."""

    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return self.data


def _empty(temperature: dict[str, Any], multifamily_mode: str, perturbation: PerturbationConfig | None) -> ResultsModel:
    return ResultsModel(
        {
            "schema_version": SCHEMA_VERSION,
            "units": dict(_UNITS),
            "n_runs": 0,
            "percentiles": list(PERCENTILES),
            "time": None,
            "envelopes": None,
            "by_building_type": {},
            "load_duration": None,
            "seasonal_daily": None,
            "scalars": None,
            "energy_check": {"checked": False, "max_relative_difference": None, "tolerance": ENERGY_RTOL},
            "temperature": temperature,
            "representative_cases": {},
            "composition_summary": None,
            "definitions": definitions(multifamily_mode),
            "multifamily": _multifamily_block([], multifamily_mode),
            **_end_use_block([], perturbation),
        }
    )


def _axis(index: pd.Index, label: str) -> dict[str, Any]:
    if not isinstance(index, pd.DatetimeIndex) or len(index) == 0:
        raise ValueError(f"{label} profile needs a non-empty DatetimeIndex")
    steps: np.ndarray = (
        np.unique(np.diff(index.to_numpy()).astype("timedelta64[s]").astype(np.int64))
        if len(index) > 1
        else np.array([], dtype=np.int64)
    )
    if len(steps) > 1:
        raise ValueError(f"{label} time axis is not evenly spaced")
    step_min = int(steps[0] // 60) if len(steps) else (60 if label == "hourly" else 15)
    return {"start": index[0].isoformat(), "step_minutes": step_min, "count": int(len(index))}


def _stack(series: list[pd.Series], index: pd.Index, label: str) -> np.ndarray:
    """Stack aligned series into a (runs x steps) float matrix; an empty series counts as zeros."""
    rows = []
    for s in series:
        if len(s) == 0:
            rows.append(np.zeros(len(index)))
            continue
        if len(s) != len(index) or not s.index.equals(index):
            raise ValueError(f"{label}: every run must share the same time axis and length ({len(index)} steps)")
        rows.append(s.to_numpy(dtype=float))
    m = np.vstack(rows)
    if not np.isfinite(m).all():
        raise ValueError(f"{label}: profile contains NaN or non-finite values")
    return m


def _seasonal(matrix: np.ndarray, index: pd.DatetimeIndex) -> dict[str, dict[str, list[float | None]]]:
    """Per run, the mean load at each hour of day within each season; then the envelope across runs."""
    months = index.month.to_numpy()
    hours = index.hour.to_numpy()
    out: dict[str, dict[str, list[float | None]]] = {}
    for season, ms in _SEASON_MONTHS.items():
        in_season = np.isin(months, ms)
        per_run = np.full((matrix.shape[0], 24), np.nan)
        for h in range(24):
            mask = in_season & (hours == h)
            if mask.any():
                per_run[:, h] = matrix[:, mask].mean(axis=1)
        if np.isnan(per_run).all():
            out[season] = {k: [None] * 24 for k in ("mean_kw", "p10_kw", "p50_kw", "p90_kw")}
            continue
        with np.errstate(all="ignore"):
            out[season] = _envelope(per_run)
    return out


def _check_temperature(temperature: dict[str, Any], time: dict[str, Any]) -> None:
    """The temperature block must line up with the load time axes it is published next to."""
    if not temperature.get("available"):
        return
    for res in ("hourly", "15min"):
        axis, values = time.get(res), temperature.get(res)
        n_axis = None if axis is None else axis["count"]
        n_values = None if values is None else len(values)
        if n_axis != n_values:
            raise ValueError(f"temperature {res} series has {n_values} values but the load axis has {n_axis}")


def build_results(
    ensemble: EnsembleResult,
    temperature: dict[str, Any] | None = None,
    composition: CompositionConfig | None = None,
    multifamily_mode: str = "copy",
    perturbation: PerturbationConfig | None = None,
) -> ResultsModel:
    """Compute the results document from the feasible runs of ``ensemble`` (see module docstring).

    ``temperature`` is the ``results.temperature`` block (``synthetic.temperature.build_temperature``); without
    it the block says explicitly that temperature was not computed. It never affects any load number.
    ``composition`` (the run's ``cfg.composition``) supplies the requested rules of ``composition_summary``;
    without it they are null. ``multifamily_mode`` (the run's ``cfg.multifamily.mode``) is stated in
    ``multifamily`` and chooses the coincidence-factor definitions. ``perturbation`` (the run's ``cfg.perturbation``)
    adds the ``end_use_factors`` block when factors were on.
    """
    temperature = not_available(_NOT_COMPUTED) if temperature is None else temperature
    runs: list[NeighborhoodResult] = list(ensemble.runs)
    if not runs:
        return _empty(temperature, multifamily_mode, perturbation)

    index = runs[0].total_profile.index
    time: dict[str, Any] = {"hourly": _axis(index, "hourly"), "15min": None}
    total_h = _stack([r.total_profile for r in runs], index, "hourly total")
    res_h = _stack([r.residential_profile for r in runs], index, "hourly residential")
    com_h = _stack([r.commercial_profile for r in runs], index, "hourly commercial")

    env: dict[str, Any] = {
        "hourly": {
            "total": _envelope(total_h),
            "residential": _envelope(res_h),
            "commercial": _envelope(com_h),
        },
        "15min": None,
    }

    # --- 15-minute resolution (only when every run carries it) and the energy conservation check ---
    energy_check: dict[str, Any] = {"checked": False, "max_relative_difference": None, "tolerance": ENERGY_RTOL}
    if all(r.residential_profile_15min is not None and r.commercial_profile_15min is not None for r in runs):
        qi = next(
            (
                s.index
                for r in runs
                for s in (r.residential_profile_15min, r.commercial_profile_15min)
                if s is not None and len(s) > 0
            ),
            None,
        )
        if qi is not None:
            time["15min"] = _axis(qi, "15min")
            res_q = _stack([r.residential_profile_15min for r in runs], qi, "15-minute residential")  # type: ignore[misc]
            com_q = _stack([r.commercial_profile_15min for r in runs], qi, "15-minute commercial")  # type: ignore[misc]
            total_q = res_q + com_q
            e_q = total_q.sum(axis=1)
            e_h = total_h.sum(axis=1)
            rel = np.abs(e_q - e_h) / np.maximum(np.abs(e_h), _TINY)
            worst = float(rel.max())
            if worst > ENERGY_RTOL:
                raise ValueError(
                    f"energy not conserved: 15-minute and hourly annual energy differ by {worst:.3e} "
                    f"(relative, run {runs[int(rel.argmax())].run_index}); tolerance {ENERGY_RTOL:g}"
                )
            energy_check = {"checked": True, "max_relative_difference": worst, "tolerance": ENERGY_RTOL}
            # kWh per 15-minute interval -> kW
            env["15min"] = {
                "total": _envelope(total_q, 4.0),
                "residential": _envelope(res_q, 4.0),
                "commercial": _envelope(com_q, 4.0),
            }

    # --- per building type (composition category), hourly ---
    sources: dict[str, str] = {}
    for r in runs:
        for sel in r.selections:
            sources.setdefault(sel.category, sel.source)
    categories = list(dict.fromkeys(c for r in runs for c in r.category_profiles))
    by_type: dict[str, Any] = {}
    for cat in categories:
        m = _stack([r.category_profiles.get(cat, pd.Series(dtype=float)) for r in runs], index, f"hourly {cat}")
        by_type[cat] = {
            "source": sources.get(cat),
            "mean_annual_energy_kwh": float(m.sum(axis=1).mean()),
            "hourly": _envelope(m),
        }

    # --- load-duration curves (hourly): each run sorted high to low, then the envelope across runs ---
    ldc = {
        name: _envelope(np.sort(mat, axis=1)[:, ::-1])
        for name, mat in (("total", total_h), ("residential", res_h), ("commercial", com_h))
    }

    # --- seasonal average daily profiles by load type ---
    seasonal = {
        "seasons": {k: list(v) for k, v in SEASONS.items()},
        "hours": list(range(24)),
        "profiles": {
            name: _seasonal(mat, index)  # type: ignore[arg-type]
            for name, mat in (("total", total_h), ("residential", res_h), ("commercial", com_h))
        },
    }

    # --- scalar metrics across runs ---
    scalars: dict[str, Any] = {
        "peak_kw": _stats(np.array([r.peak_kw for r in runs], dtype=float)),
        "annual_energy_kwh": _stats(np.array([r.annual_energy_kwh for r in runs], dtype=float)),
        "load_factor": _stats(np.array([r.load_factor for r in runs], dtype=float)),
        "annual_energy_residential_kwh": _stats(res_h.sum(axis=1)),
        "annual_energy_commercial_kwh": _stats(com_h.sum(axis=1)),
    }
    rows = [run_metrics_row(r) for r in runs]
    for key in _ADDED_SCALARS:
        scalars[key] = _optional_stats([row[key] for row in rows])

    _check_temperature(temperature, time)
    time.update(time_conventions(pd.DatetimeIndex(index), _detected_stamps(runs)))
    return ResultsModel(
        {
            "schema_version": SCHEMA_VERSION,
            "units": dict(_UNITS),
            "n_runs": len(runs),
            "percentiles": list(PERCENTILES),
            "time": time,
            "envelopes": env,
            "by_building_type": by_type,
            "load_duration": {"hourly": ldc},
            "seasonal_daily": seasonal,
            "scalars": scalars,
            "energy_check": energy_check,
            "temperature": temperature,
            "representative_cases": _representative_cases(ensemble),
            "composition_summary": _composition_summary(runs, composition),
            "definitions": definitions(multifamily_mode),
            "multifamily": _multifamily_block(runs, multifamily_mode),
            **_end_use_block(runs, perturbation),
        }
    )
