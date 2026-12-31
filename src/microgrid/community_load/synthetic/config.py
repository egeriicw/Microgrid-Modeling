"""Configuration loading and validation (YAML → typed dataclasses).

All scenario parameters live in a YAML file. This module converts that
file into a ScenarioConfig dataclass that every other module receives.
"""

from __future__ import annotations

import difflib
import math
import re
from dataclasses import asdict, dataclass, field, fields
from pathlib import Path
from typing import Any, Literal

from microgrid.community_load.synthetic.attribute_filters import (
    AttributeFilter,
    check_attribute_filter_raw,
    parse_attribute_filters,
)
from microgrid.community_load.synthetic.end_uses import COLUMN_GROUPS_BY_SOURCE, END_USE_GROUPS
from microgrid.community_load.synthetic.strict_yaml import load_yaml_strict

# ---------------------------------------------------------------------------
# Sub-configs
# ---------------------------------------------------------------------------


@dataclass
class RNGConfig:
    composition_seed: int | None = None  # None = draw a fresh random seed (recorded with the run)
    archetype_seed: int | None = None
    perturbation_seed: int | None = None


@dataclass
class CategoryBounds:
    min_fraction: float = 0.0
    max_fraction: float = 1.0
    fixed_count: int | None = None  # overrides fraction-based sampling if set
    source: str = "resstock"  # "resstock" or "comstock"


@dataclass
class CompositionConfig:
    total_buildings: int = 50
    method: Literal["dirichlet", "uniform_renorm"] = "dirichlet"
    dirichlet_concentration: float = 5.0
    categories: dict[str, CategoryBounds] = field(default_factory=dict)


@dataclass
class ResidentialFilterConfig:
    building_type_heights: list[str] = field(default_factory=list)
    hvac_types: list[str] | None = None
    hvac_types_exclude: list[str] | None = None
    max_sqft: float | None = None
    require_no_garage: bool = False
    require_data_complete: bool = True  # keep only buildings whose simulation completed and applies (see archetype.py)
    attributes: list[AttributeFilter] = field(default_factory=list)  # FR-ENG-11; AND-combined, empty = no narrowing


@dataclass
class CommercialFilterConfig:
    building_types: list[str] = field(default_factory=list)
    include_public: bool = False
    attributes: list[AttributeFilter] = field(default_factory=list)  # FR-ENG-11; AND-combined, empty = no narrowing


@dataclass
class ArchetypeFilterConfig:
    resstock: dict[str, ResidentialFilterConfig] = field(default_factory=dict)
    comstock: dict[str, CommercialFilterConfig] = field(default_factory=dict)
    min_pool_size: int = 10  # pool preview warns when a category matches fewer buildings than this (FR-ENG-11 c)


@dataclass
class HardConstraints:
    peak_kw_min: float = 0.0
    peak_kw_max: float = 1e9
    annual_energy_kwh_min: float = 0.0
    annual_energy_kwh_max: float = 1e12
    load_factor_min: float = 0.0
    load_factor_max: float = 1.0


@dataclass
class SoftConstraintBound:
    min: float | None = None
    max: float | None = None


@dataclass
class SoftConstraints:
    weights: dict[str, float] = field(default_factory=dict)
    bounds: dict[str, SoftConstraintBound] = field(default_factory=dict)


@dataclass
class FeasibilityConfig:
    hard: HardConstraints = field(default_factory=HardConstraints)
    soft: SoftConstraints = field(default_factory=SoftConstraints)


#: Largest accepted ``end_use_factors.<group>.sigma``. At 1.0 about 95% of the multipliers lie between 1/7 and 7.
MAX_END_USE_SIGMA = 1.0


@dataclass
class EndUseFactorConfig:
    """Spread of one end-use group's random multiplier: exp(sigma x standard normal), so its median is 1.

    ``sigma`` must be above 0 and at most ``MAX_END_USE_SIGMA``; leave a group out to keep it unscaled."""

    sigma: float = 0.0


@dataclass
class PerturbationConfig:
    enabled: bool = False
    max_temporal_shift_hours: int = 2
    energy_tolerance: float = 0.05
    end_use_factors: dict[str, EndUseFactorConfig] = field(default_factory=dict)


@dataclass
class ConvergenceConfig:
    """Adaptive-stopping criteria (used only when ``ensemble.mode`` is ``adaptive``).

    ``rule="legacy_window"`` (default, unchanged behaviour) uses ``lookback_window``, ``min_stable_window``,
    ``epsilon`` and ``metrics``. ``rule="prd_default"`` is the FR-ENG-6 rule (provisional, owner-approved
    2026-11-06): ``epsilon`` (relative change of the ensemble mean of annual energy, peak kW and the mean hourly
    profile), ``consecutive_checks`` (M) and ``se_target`` (relative standard error of the P50 profile).
    """

    lookback_window: int = 10
    min_stable_window: int = 10
    epsilon: float = 0.01
    metrics: list[str] = field(default_factory=lambda: ["peak_kw", "annual_energy_kwh", "load_factor"])
    rule: str = "legacy_window"
    consecutive_checks: int = 3
    se_target: float = 0.02


@dataclass
class EnsembleConfig:
    mode: Literal["fixed", "adaptive"] = "fixed"
    min_runs: int = 20
    max_runs: int = 50
    check_every: int = 10


@dataclass
class ValidationConfig:
    benchmarks: dict[str, list[float]] = field(default_factory=dict)
    min_cv_peak: float = 0.01


@dataclass
class OutputConfig:
    base_dir: str = "../data/output/scenario_runs"
    per_run_csvs: bool = True
    percentiles: list[float] = field(default_factory=lambda: [0.10, 0.50, 0.90])
    representative_cases: bool = True
    validation_report: bool = True
    preserve_legacy_format: bool = True


@dataclass
class DataConfig:
    upgrade: str = "0"
    state: str = "DC"
    resstock_chars_file: str = "DC_upgrade0.xlsx"
    comstock_chars_file: str = "DC_upgrade0_agg.xlsx"
    resstock_timeseries_dir: str = "../data/input/resstock/timeseries_individual_buildings"
    comstock_timeseries_dir: str = "../data/input/comstock/timeseries_individual_buildings"
    background_dir: str = "../data/background"
    # Dataset ids as plain strings, "product:release:weather:scenario:state" (FR-DATA-8). The engine only carries
    # them; community_load.resolve_dataset_paths turns them into the path fields above and records the load basis.
    dataset_resstock: str | None = None
    dataset_comstock: str | None = None
    resstock_load_basis: str | None = None  # "gross" or "net"; set by the resolver, recorded with the run
    comstock_load_basis: str | None = None
    # Outdoor temperature source (FR-ENG-10). DECLARED, never guessed: where the real NREL data keeps temperature
    # (a timeseries column or a separate weather file) is not confirmed [verify]. "none" = results say explicitly
    # that no temperature is available. See synthetic/temperature.py and docs/reference/results-schema.md.
    temperature_source: str = "none"  # "none" | "timeseries_column" | "weather_file"
    temperature_column: str | None = None  # column in each building parquet, or in the weather file
    temperature_units: str | None = None  # "C" or "F" (results are always in deg C)
    temperature_weather_file: str | None = None  # CSV or parquet path (weather_file only)
    temperature_time_column: str | None = None  # timestamp column in the weather file (weather_file only)


#: Default donor-matching columns for ``multifamily.mode: sampled``, strictest first (building-wide traits).
MF_DEFAULT_MATCH: tuple[str, ...] = (
    "in.geometry_building_type_height",
    "in.hvac_heating_type_and_fuel",
    "in.vintage",
)
MF_DEFAULT_MIN_POOL = 30
MULTIFAMILY_MODES = ("copy", "sampled")
ANCHOR_WEIGHTINGS = ("dwelling", "building")


@dataclass
class MultifamilyConfig:
    """How a multifamily building's load is built from ResStock dwelling-unit models (docs/multifamily-unit-model.md).

    copy     one sampled unit's profile times the building's unit count (every unit peaks together; the default and
             the only method before this option existed)
    sampled  the sum of N distinct ResStock units matched to the building (unit-to-unit diversity)

    ``match_on`` lists columns a donor unit must share with the anchor, strictest first; if fewer than ``min_pool``
    units match, the last column is dropped, and so on (the first column is never dropped). ``unit_mix`` maps
    bedroom count -> fraction of the building's units. ``match_on``, ``min_pool`` and ``unit_mix`` are used only by
    ``sampled``; a copy-mode config that sets them is refused (they would be ignored).

    ``anchor_weighting`` (both modes) is how the anchor row of every ResStock category is drawn: ``dwelling`` (the
    default and the original uniform draw over rows, which are apartments, so large buildings are picked in
    proportion to their unit count) or ``building`` (each row weighted by ``weight / units``, so every real
    building is equally likely). Ported from the methodology-plan branch (48a70b5).
    """

    mode: Literal["copy", "sampled"] = "copy"
    match_on: list[str] = field(default_factory=lambda: list(MF_DEFAULT_MATCH))
    min_pool: int = MF_DEFAULT_MIN_POOL
    unit_mix: dict[int, float] = field(default_factory=dict)
    anchor_weighting: Literal["dwelling", "building"] = "dwelling"


# ---------------------------------------------------------------------------
# Top-level config
# ---------------------------------------------------------------------------


@dataclass
class ScenarioConfig:
    name: str = "unnamed"
    description: str = ""
    rng: RNGConfig = field(default_factory=RNGConfig)
    data: DataConfig = field(default_factory=DataConfig)
    composition: CompositionConfig = field(default_factory=CompositionConfig)
    archetype_filters: ArchetypeFilterConfig = field(default_factory=ArchetypeFilterConfig)
    perturbation: PerturbationConfig = field(default_factory=PerturbationConfig)
    feasibility: FeasibilityConfig = field(default_factory=FeasibilityConfig)
    ensemble: EnsembleConfig = field(default_factory=EnsembleConfig)
    convergence: ConvergenceConfig = field(default_factory=ConvergenceConfig)
    validation: ValidationConfig = field(default_factory=ValidationConfig)
    output: OutputConfig = field(default_factory=OutputConfig)
    multifamily: MultifamilyConfig = field(default_factory=MultifamilyConfig)


# ---------------------------------------------------------------------------
# Loader
# ---------------------------------------------------------------------------


def _deep_merge(base: dict, override: dict) -> dict:
    """Recursively merge override into base (override wins on conflicts)."""
    result = dict(base)
    for key, val in override.items():
        if key in result and isinstance(result[key], dict) and isinstance(val, dict):
            result[key] = _deep_merge(result[key], val)
        else:
            result[key] = val
    return result


def _merge_layer(base: dict, override: dict) -> dict:
    """``_deep_merge``, plus removal of inherited ``perturbation.end_use_factors``: a group set to null is dropped, and
    null or an empty mapping for the whole key drops every inherited group."""
    merged = _deep_merge(base, override)
    pert = override.get("perturbation")
    if not isinstance(pert, dict) or "end_use_factors" not in pert:
        return merged
    new = pert["end_use_factors"]
    if not new:
        merged["perturbation"] = {**merged["perturbation"], "end_use_factors": {}}
        return merged
    inherited = (base.get("perturbation") or {}).get("end_use_factors") or {}
    for group, body in new.items():
        if body is None and group not in inherited:
            raise ValueError(
                f"perturbation.end_use_factors.{group}: null removes an inherited group, but {group} is not inherited"
            )
    kept = {g: v for g, v in merged["perturbation"]["end_use_factors"].items() if v is not None}
    merged["perturbation"] = {**merged["perturbation"], "end_use_factors": kept}
    if not kept:  # nothing left: as if never set, so this file does not clear groups of a sibling it is merged onto
        del merged["perturbation"]["end_use_factors"]
    return merged


def _parse_rng(d: dict) -> RNGConfig:
    return RNGConfig(**d)


def _parse_data(d: dict) -> DataConfig:
    values: dict[str, Any] = {k: (None if v is None else str(v)) for k, v in d.items()}
    return DataConfig(**values)


def _as_count(value: Any) -> Any:
    """A whole float such as 3.0 (YAML or JSON) becomes the int 3; anything else is returned unchanged for
    ``validate_config`` to accept (an int) or refuse by name (a bool, 2.5, text, ...)."""
    if isinstance(value, float) and math.isfinite(value) and value.is_integer():
        return int(value)
    return value


def _count_error(where: str, value: object) -> str | None:
    """The message for a count that is not a whole number (bool is not a count), else None."""
    if isinstance(value, bool) or not isinstance(value, int):
        return f"{where} must be a whole number, got {value!r}"
    return None


def _parse_category_bounds(d: dict) -> CategoryBounds:
    return CategoryBounds(
        min_fraction=float(d.get("min_fraction", 0.0)),
        max_fraction=float(d.get("max_fraction", 1.0)),
        fixed_count=_as_count(d.get("fixed_count")),
        source=d.get("source", "resstock"),
    )


def _parse_composition(d: dict) -> CompositionConfig:
    cats = {name: _parse_category_bounds(bounds) for name, bounds in d.get("categories", {}).items()}
    return CompositionConfig(
        total_buildings=_as_count(d.get("total_buildings", 50)),
        method=d.get("method", "dirichlet"),
        dirichlet_concentration=float(d.get("dirichlet_concentration", 5.0)),
        categories=cats,
    )


def _parse_res_filter(d: dict) -> ResidentialFilterConfig:
    return ResidentialFilterConfig(
        building_type_heights=d.get("building_type_heights", []),
        hvac_types=d.get("hvac_types"),
        hvac_types_exclude=d.get("hvac_types_exclude"),
        max_sqft=d.get("max_sqft"),
        require_no_garage=bool(d.get("require_no_garage", False)),
        require_data_complete=bool(d.get("require_data_complete", True)),
        attributes=parse_attribute_filters(d.get("attributes"), "attributes"),
    )


def _parse_com_filter(d: dict) -> CommercialFilterConfig:
    return CommercialFilterConfig(
        building_types=d.get("building_types", []),
        include_public=bool(d.get("include_public", False)),
        attributes=parse_attribute_filters(d.get("attributes"), "attributes"),
    )


def _parse_archetype_filters(d: dict) -> ArchetypeFilterConfig:
    res = {k: _parse_res_filter(v) for k, v in d.get("resstock", {}).items()}
    com = {k: _parse_com_filter(v) for k, v in d.get("comstock", {}).items()}
    return ArchetypeFilterConfig(resstock=res, comstock=com, min_pool_size=d.get("min_pool_size", 10))


def _parse_feasibility(d: dict) -> FeasibilityConfig:
    hard_raw = d.get("hard", {})
    hard = HardConstraints(
        peak_kw_min=float(hard_raw.get("peak_kw", {}).get("min", 0.0)),
        peak_kw_max=float(hard_raw.get("peak_kw", {}).get("max", 1e9)),
        annual_energy_kwh_min=float(hard_raw.get("annual_energy_kwh", {}).get("min", 0.0)),
        annual_energy_kwh_max=float(hard_raw.get("annual_energy_kwh", {}).get("max", 1e12)),
        load_factor_min=float(hard_raw.get("load_factor", {}).get("min", 0.0)),
        load_factor_max=float(hard_raw.get("load_factor", {}).get("max", 1.0)),
    )
    soft_raw = d.get("soft", {})
    soft = SoftConstraints(
        weights=soft_raw.get("weights", {}),
        bounds={
            k: SoftConstraintBound(min=v.get("min"), max=v.get("max")) for k, v in soft_raw.get("bounds", {}).items()
        },
    )
    return FeasibilityConfig(hard=hard, soft=soft)


def _parse_perturbation(d: dict) -> PerturbationConfig:
    factors = {k: EndUseFactorConfig(sigma=float(v["sigma"])) for k, v in d.get("end_use_factors", {}).items()}
    return PerturbationConfig(
        enabled=bool(d.get("enabled", False)),
        max_temporal_shift_hours=int(d.get("max_temporal_shift_hours", 2)),
        energy_tolerance=float(d.get("energy_tolerance", 0.05)),
        end_use_factors=factors,
    )


def _parse_convergence(d: dict) -> ConvergenceConfig:
    return ConvergenceConfig(
        lookback_window=int(d.get("lookback_window", 10)),
        min_stable_window=int(d.get("min_stable_window", 10)),
        epsilon=float(d.get("epsilon", 0.01)),
        metrics=d.get("metrics", ["peak_kw", "annual_energy_kwh", "load_factor"]),
        rule=d.get("rule", "legacy_window"),
        consecutive_checks=d.get("consecutive_checks", 3),
        se_target=d.get("se_target", 0.02),
    )


def _parse_ensemble(d: dict) -> EnsembleConfig:
    mode = d.get("mode", "fixed")
    return EnsembleConfig(
        mode=mode,
        min_runs=int(d.get("min_runs", 20)),
        # FR-ENG-6: an adaptive run defaults to up to 1,000 runs; the fixed-mode default (50) is unchanged.
        max_runs=int(d.get("max_runs", 1000 if mode == "adaptive" else 50)),
        check_every=int(d.get("check_every", 10)),
    )


def _parse_validation(d: dict) -> ValidationConfig:
    return ValidationConfig(
        benchmarks=d.get("benchmarks", {}),
        min_cv_peak=float(d.get("min_cv_peak", 0.01)),
    )


def _mf_column(name: str) -> str:
    """A ResStock characteristics column; the ``in.`` prefix may be left out in YAML."""
    return name if name.startswith("in.") else f"in.{name}"


def _parse_multifamily(d: dict) -> MultifamilyConfig:
    """Parse ``multifamily`` (already type-checked by ``_check_multifamily_raw``)."""
    return MultifamilyConfig(
        mode=d.get("mode", "copy"),
        match_on=[_mf_column(c) for c in d.get("match_on", MF_DEFAULT_MATCH)],
        min_pool=d.get("min_pool", MF_DEFAULT_MIN_POOL),
        unit_mix={int(k): float(v) for k, v in (d.get("unit_mix") or {}).items()},
        anchor_weighting=d.get("anchor_weighting", "dwelling"),
    )


def _parse_output(d: dict) -> OutputConfig:
    return OutputConfig(
        base_dir=str(d.get("base_dir", "../data/output/scenario_runs")),
        per_run_csvs=bool(d.get("per_run_csvs", True)),
        percentiles=[float(p) for p in d.get("percentiles", [0.10, 0.50, 0.90])],
        representative_cases=bool(d.get("representative_cases", True)),
        validation_report=bool(d.get("validation_report", True)),
        preserve_legacy_format=bool(d.get("preserve_legacy_format", True)),
    )


# ---------------------------------------------------------------------------
# Strict key checking: nothing in a config file is silently ignored
# ---------------------------------------------------------------------------

_METRICS = ("peak_kw", "annual_energy_kwh", "load_factor")

#: Keys that older configs carried but that the engine never applied. They are rejected, with a pointer.
_UNSUPPORTED_KEYS = {
    "arealimit": "not supported; the supported filter is `max_sqft` (floor-area cap)",
    "garage": "not supported; the supported filter is `require_no_garage`",
    "heatpump": "not supported: adoption rates need scenario datasets (planned, FR-ENG-12)",
    "electric_vehicle": "not supported: adoption rates need scenario datasets (planned, FR-ENG-12)",
    "solar_pv": "not supported: adoption rates need scenario datasets (planned, FR-ENG-12)",
}

_TOP_KEYS = {
    "scenario",
    "rng",
    "data",
    "composition",
    "archetype_filters",
    "perturbation",
    "feasibility",
    "ensemble",
    "convergence",
    "validation",
    "output",
    "multifamily",
}
_SECTION_KEYS = {
    "scenario": {"name", "description"},
    "rng": {"composition_seed", "archetype_seed", "perturbation_seed"},
    "data": {f.name for f in fields(DataConfig)},
    "composition": {"total_buildings", "method", "dirichlet_concentration", "categories"},
    "perturbation": {"enabled", "max_temporal_shift_hours", "energy_tolerance", "end_use_factors"},
    "feasibility": {"hard", "soft"},
    "ensemble": {"mode", "min_runs", "max_runs", "check_every"},
    "convergence": {
        "lookback_window",
        "min_stable_window",
        "epsilon",
        "metrics",
        "rule",
        "consecutive_checks",
        "se_target",
    },
    "validation": {"benchmarks", "min_cv_peak"},
    "output": {f.name for f in fields(OutputConfig)},
    "archetype_filters": {"resstock", "comstock", "min_pool_size"},
    "multifamily": {f.name for f in fields(MultifamilyConfig)},
}
_CATEGORY_KEYS = {"min_fraction", "max_fraction", "fixed_count", "source"}
_RES_FILTER_KEYS = {f.name for f in fields(ResidentialFilterConfig)}
_COM_FILTER_KEYS = {f.name for f in fields(CommercialFilterConfig)}
_MIN_MAX = {"min", "max"}


def _check_keys(path: str, value: object, allowed: set[str], errors: list[str]) -> dict | None:
    """Record an error for every key of ``value`` not in ``allowed``; return it if it is a mapping."""
    if not isinstance(value, dict):
        errors.append(f"{path or 'top level'}: expected a mapping, got {type(value).__name__}")
        return None
    for key in value:
        where = f"{path}.{key}" if path else str(key)
        if key in _UNSUPPORTED_KEYS:
            errors.append(f"{where}: {_UNSUPPORTED_KEYS[key]}")
        elif key not in allowed:
            hint = difflib.get_close_matches(str(key), sorted(allowed), n=1)
            suffix = f" (did you mean `{hint[0]}`?)" if hint else ""
            errors.append(f"{where}: unknown key{suffix}")
    return value


def _check_raw_config(raw: dict, *, overlay: bool = False) -> list[str]:
    """Walk the raw YAML mapping and return every unknown/unsupported key as a readable error.

    ``overlay``: this is one file that extends another, where null may remove inherited end-use groups."""
    errors: list[str] = []
    _check_keys("", raw, _TOP_KEYS, errors)
    for section, allowed in _SECTION_KEYS.items():
        if section in raw:
            _check_keys(section, raw[section], allowed, errors)

    comp = raw.get("composition")
    if isinstance(comp, dict) and isinstance(comp.get("categories"), dict):
        for name, bounds in comp["categories"].items():
            _check_keys(f"composition.categories.{name}", bounds, _CATEGORY_KEYS, errors)

    filters = raw.get("archetype_filters")
    if isinstance(filters, dict):
        for kind, allowed in (("resstock", _RES_FILTER_KEYS), ("comstock", _COM_FILTER_KEYS)):
            group = filters.get(kind)
            if isinstance(group, dict):
                for name, body in group.items():
                    where = f"archetype_filters.{kind}.{name}"
                    if _check_keys(where, body, allowed, errors) is None:
                        continue
                    attrs = body.get("attributes")
                    if attrs is None:
                        continue
                    if not isinstance(attrs, list):
                        errors.append(f"{where}.attributes: expected a list of filters, got {type(attrs).__name__}")
                        continue
                    for i, item in enumerate(attrs):
                        check_attribute_filter_raw(item, f"{where}.attributes[{i}]", errors)

    feas = raw.get("feasibility")
    if isinstance(feas, dict):
        hard = feas.get("hard")
        if isinstance(hard, dict):
            for metric, body in hard.items():
                if metric not in _METRICS:
                    errors.append(f"feasibility.hard.{metric}: unknown metric (one of {', '.join(_METRICS)})")
                else:
                    _check_keys(f"feasibility.hard.{metric}", body, _MIN_MAX, errors)
        soft = feas.get("soft")
        if isinstance(soft, dict):
            _check_keys("feasibility.soft", soft, {"weights", "bounds"}, errors)
            bounds = soft.get("bounds")
            if isinstance(bounds, dict):
                for metric, body in bounds.items():
                    _check_keys(f"feasibility.soft.bounds.{metric}", body, _MIN_MAX, errors)

    _check_ensemble_convergence_raw(raw, errors)
    _check_multifamily_raw(raw, errors)

    pert = raw.get("perturbation")
    if isinstance(pert, dict) and "end_use_factors" in pert:
        factors = pert["end_use_factors"]
        if factors is None and overlay:
            return errors  # removes every inherited group (see _merge_layer)
        if not isinstance(factors, dict):
            errors.append(
                f"perturbation.end_use_factors: expected a mapping of group to sigma, got {type(factors).__name__}"
            )
            return errors
        for group, body in factors.items():
            where = f"perturbation.end_use_factors.{group}"
            group_error = _end_use_group_error(group)
            if group_error is not None:
                errors.append(group_error)
            elif body is None:
                if not overlay:
                    errors.append(
                        f"{where}: null removes an inherited group, so it only works in a file that uses `extends`; "
                        "here, remove the group"
                    )
            elif _check_keys(where, body, {"sigma"}, errors) is not None:
                if "sigma" not in body:
                    errors.append(f"{where}.sigma: required; set it, or {_remove_group(group)}")
                elif (sigma_error := _end_use_sigma_error(group, body["sigma"])) is not None:
                    errors.append(sigma_error)
    return errors


def _remove_group(group: object) -> str:
    return f"remove the group to leave it unscaled (in a file that uses `extends`, write `{group}: null`)"


def _end_use_group_error(group: object) -> str | None:
    if group in END_USE_GROUPS:
        return None
    known = {use: g for table in COLUMN_GROUPS_BY_SOURCE.values() for use, g in table.items()}
    if group in known:  # an end-use name where a group name belongs
        owner = known[str(group)]
        suffix = f" (it is part of `{owner}`; use that)" if owner else " (an end use that is never scaled; remove it)"
    else:
        hint = difflib.get_close_matches(str(group), END_USE_GROUPS, n=1)
        suffix = f" (did you mean `{hint[0]}`?)" if hint else ""
    return (
        f"perturbation.end_use_factors.{group}: unknown group{suffix}; rename it to one of "
        f"{', '.join(END_USE_GROUPS)}, or remove it"
    )


def _end_use_sigma_error(group: object, sigma: object) -> str | None:
    if _is_number(sigma, integer=False) and 0 < sigma <= MAX_END_USE_SIGMA:  # type: ignore[operator]
        return None
    return (
        f"perturbation.end_use_factors.{group}.sigma: must be a number above 0 and at most {MAX_END_USE_SIGMA:g}, "
        f"got {sigma!r}; change it, or {_remove_group(group)}"
    )


_LEGACY_ONLY = ("lookback_window", "min_stable_window", "metrics")
_PRD_ONLY = ("consecutive_checks", "se_target")
CONVERGENCE_RULES = ("legacy_window", "prd_default")


def _is_number(v: object, *, integer: bool) -> bool:
    if isinstance(v, bool):
        return False
    return isinstance(v, int) if integer else isinstance(v, (int, float)) and math.isfinite(v)


def _check_ensemble_convergence_raw(raw: dict, errors: list[str]) -> None:
    """Type-check the ensemble and convergence sections (no bool-as-number, no text-as-number) and reject
    criteria that belong to the other rule, so nothing is silently ignored."""
    ens = raw.get("ensemble")
    if isinstance(ens, dict):
        for key in ("min_runs", "max_runs", "check_every"):
            if key in ens and not _is_number(ens[key], integer=True):
                errors.append(f"ensemble.{key}: expected a whole number, got {ens[key]!r}")
            elif key in ens and ens[key] < 1:
                errors.append(f"ensemble.{key} must be at least 1, got {ens[key]}")
    conv = raw.get("convergence")
    if not isinstance(conv, dict):
        return
    for key in ("lookback_window", "min_stable_window", "consecutive_checks"):
        if key in conv and not _is_number(conv[key], integer=True):
            errors.append(f"convergence.{key}: expected a whole number, got {conv[key]!r}")
        elif key in conv and conv[key] < 1:
            errors.append(f"convergence.{key} must be at least 1, got {conv[key]}")
    for key in ("epsilon", "se_target"):
        if key in conv and not _is_number(conv[key], integer=False):
            errors.append(f"convergence.{key}: expected a finite number, got {conv[key]!r}")
        elif key in conv and conv[key] <= 0:
            errors.append(f"convergence.{key} must be positive, got {conv[key]}")
    if "rule" in conv and conv["rule"] not in CONVERGENCE_RULES:
        errors.append(f"convergence.rule: must be one of {', '.join(CONVERGENCE_RULES)}, got {conv['rule']!r}")
    if "metrics" in conv:
        m = conv["metrics"]
        if not isinstance(m, list) or not m or any(x not in _METRICS for x in m):
            errors.append(f"convergence.metrics: expected a non-empty list drawn from {', '.join(_METRICS)}, got {m!r}")
    rule = conv.get("rule", "legacy_window")
    if rule == "prd_default":
        for key in _LEGACY_ONLY:
            if key in conv:
                errors.append(f"convergence.{key}: only used by rule 'legacy_window'; remove it or change the rule")
    elif rule == "legacy_window":
        for key in _PRD_ONLY:
            if key in conv:
                errors.append(f"convergence.{key}: only used by rule 'prd_default'; remove it or change the rule")


_MF_SAMPLED_ONLY = ("match_on", "min_pool", "unit_mix")
_WHOLE = re.compile(r"[0-9]+")


def _check_multifamily_raw(raw: dict, errors: list[str]) -> None:
    """Type-check ``multifamily`` and refuse sampled-only keys in copy mode (they would be silently ignored)."""
    mf = raw.get("multifamily")
    if not isinstance(mf, dict):
        return
    mode = mf.get("mode", "copy")
    if "anchor_weighting" in mf and mf["anchor_weighting"] not in ANCHOR_WEIGHTINGS:
        errors.append(
            f"multifamily.anchor_weighting: must be one of {', '.join(ANCHOR_WEIGHTINGS)}, "
            f"got {mf['anchor_weighting']!r}"
        )
    if mode not in MULTIFAMILY_MODES:
        errors.append(f"multifamily.mode: must be one of {', '.join(MULTIFAMILY_MODES)}, got {mode!r}")
    elif mode == "copy":
        for key in _MF_SAMPLED_ONLY:
            if key in mf:
                errors.append(f"multifamily.{key}: only used by mode 'sampled'; remove it or set mode: sampled")
    if "match_on" in mf:
        m = mf["match_on"]
        if not isinstance(m, list) or not m or any(not isinstance(c, str) or not c.strip() for c in m):
            errors.append(f"multifamily.match_on: expected a non-empty list of column names, got {m!r}")
        elif len({_mf_column(c) for c in m}) != len(m):
            errors.append(f"multifamily.match_on: lists a column twice: {m!r}")
    if "min_pool" in mf and not _is_number(mf["min_pool"], integer=True):
        errors.append(f"multifamily.min_pool: expected a whole number, got {mf['min_pool']!r}")
    if "unit_mix" in mf:
        mix = mf["unit_mix"]
        if not isinstance(mix, dict) or not mix:
            errors.append(f"multifamily.unit_mix: expected a mapping of bedroom count to fraction, got {mix!r}")
            return
        for k, v in mix.items():
            # A whole number, or its digits as text (JSON object keys are always text, e.g. a replayed snapshot).
            if not (_is_number(k, integer=True) or (isinstance(k, str) and _WHOLE.fullmatch(k))):
                errors.append(f"multifamily.unit_mix: bedroom count {k!r} is not a whole number")
            if not _is_number(v, integer=False):
                errors.append(f"multifamily.unit_mix.{k}: fraction must be a finite number, got {v!r}")


def _text(value: object) -> str:
    """A YAML text field may be a string or a list of strings (joined with spaces)."""
    if isinstance(value, list):
        return " ".join(str(v) for v in value)
    return "" if value is None else str(value)


MAX_EXTENDS_DEPTH = 20


def _read_layered(path: Path, stack: tuple[Path, ...] = (), referrer: Path | None = None) -> dict:
    """Read a YAML scenario file, resolving ``extends:`` (a file name or a list of them, relative to this file).

    Parents merge first, in the order listed; this file's keys then deep-merge on top (``_deep_merge``: mappings
    merge key by key; scalars and lists replace the parent's value wholesale). A key cannot be removed by an
    overlay, except end-use groups (``_merge_layer``). A file that extends itself, directly or through others, is
    refused; a file reached twice by different routes (a diamond) is fine. Every file is read with duplicate-key
    checking; the MERGED mapping is then checked strictly by ``config_from_dict`` (unknown keys, counts, ...), so a
    mistake in any layer still fails loudly.
    """
    path = path.resolve()
    if path in stack:
        chain = " -> ".join(p.name for p in (*stack, path))
        raise ValueError(f"Circular 'extends' in scenario config: {chain}")
    if len(stack) > MAX_EXTENDS_DEPTH:
        chain = " -> ".join(p.name for p in stack[:3])
        raise ValueError(
            f"'extends' chain from {stack[0]} is deeper than {MAX_EXTENDS_DEPTH} files ({chain} -> ...); "
            "flatten the layers"
        )
    try:
        text = path.read_text()
    except FileNotFoundError:
        if referrer is None:
            raise
        raise FileNotFoundError(f"scenario config {path} not found (named in 'extends' of {referrer})") from None
    try:
        raw = load_yaml_strict(text)
    except ValueError as exc:
        raise ValueError(f"{path}: {exc}") from None
    raw = {} if raw is None else raw
    if not isinstance(raw, dict):
        raise ValueError(f"{path}: top level: expected a mapping, got {type(raw).__name__}")
    if "extends" not in raw:
        if stack:  # a parent: report its own key and type errors under its own name
            _check_layer(path, raw)
        return raw
    parents = raw.pop("extends")
    if isinstance(parents, str):
        parents = [parents]
    if not isinstance(parents, list) or not parents or any(not isinstance(p, str) or not p.strip() for p in parents):
        raise ValueError(f"{path}: 'extends' must be a file name or a non-empty list of file names, got {parents!r}")
    _check_layer(path, raw, overlay=True)
    merged: dict = {}
    for parent in parents:
        merged = _merge_layer(merged, _read_layered(path.parent / parent, (*stack, path), referrer=path))
    try:
        return _merge_layer(merged, raw)
    except ValueError as exc:
        raise ValueError(f"{path}: {exc}") from None


def _check_layer(path: Path, raw: dict, *, overlay: bool = False) -> None:
    """Key and type errors of one layer, named by that layer's file (cross-section rules are checked on the merge).

    Rules that depend on other keys (convergence rule-specific keys, multifamily copy-only defaults) are skipped
    here because an overlay may legitimately complete them; they are checked on the merged mapping."""
    problems = [p for p in _check_raw_config(raw, overlay=overlay) if "only used by" not in p]
    if problems:
        raise ValueError(f"{path}: invalid configuration:\n" + "\n".join(f"  - {p}" for p in problems))


def load_config(path: Path | str) -> ScenarioConfig:
    """Load a YAML scenario config file (following any ``extends:`` chain) and return a typed ScenarioConfig."""
    path = Path(path)
    raw = _read_layered(path)
    return config_from_dict(raw, source=str(path), default_name=path.stem)


def config_from_dict(raw: object, *, source: str = "<dict>", default_name: str = "unnamed") -> ScenarioConfig:
    """Parse and strictly validate an already-loaded config mapping (same rules as a YAML file).

    ``source`` prefixes error messages (a file path for YAML, ``<dict>`` for in-memory configs).
    """
    problems = _check_raw_config(raw) if isinstance(raw, dict) else ["top level: expected a mapping"]
    if problems:
        raise ValueError(f"{source}: invalid configuration:\n" + "\n".join(f"  - {p}" for p in problems))
    assert isinstance(raw, dict)

    scenario = raw.get("scenario", {})
    cfg = ScenarioConfig(
        name=_text(scenario.get("name")) or default_name,
        description=_text(scenario.get("description")),
    )
    if "rng" in raw:
        cfg.rng = _parse_rng(raw["rng"])
    if "data" in raw:
        cfg.data = _parse_data(raw["data"])
    if "composition" in raw:
        cfg.composition = _parse_composition(raw["composition"])
    if "archetype_filters" in raw:
        cfg.archetype_filters = _parse_archetype_filters(raw["archetype_filters"])
    if "perturbation" in raw:
        cfg.perturbation = _parse_perturbation(raw["perturbation"])
    if "feasibility" in raw:
        cfg.feasibility = _parse_feasibility(raw["feasibility"])
    if "ensemble" in raw:
        cfg.ensemble = _parse_ensemble(raw["ensemble"])
    if "convergence" in raw:
        cfg.convergence = _parse_convergence(raw["convergence"])
    if "validation" in raw:
        cfg.validation = _parse_validation(raw["validation"])
    if "output" in raw:
        cfg.output = _parse_output(raw["output"])
    if "multifamily" in raw:
        cfg.multifamily = _parse_multifamily(raw["multifamily"])

    try:
        validate_config(cfg)
    except ValueError as exc:
        raise ValueError(f"{source}: {exc}") from None
    return cfg


def _filter_to_dict(f: AttributeFilter) -> dict[str, Any]:
    out: dict[str, Any] = {"column": f.column, "op": f.op}
    for key, default in _FILTER_DEFAULTS.items():
        value = getattr(f, key)
        if value != default:
            out[key] = list(value) if isinstance(value, tuple) else value
    return out


_FILTER_DEFAULTS: dict[str, Any] = {
    "value": None,
    "values": None,
    "min": None,
    "max": None,
    "min_inclusive": True,
    "max_inclusive": True,
}


def _convergence_to_dict(c: ConvergenceConfig) -> dict[str, Any]:
    """Only the keys the chosen rule uses, so the snapshot passes the strict key check on replay."""
    if c.rule == "prd_default":
        return {
            "rule": c.rule,
            "epsilon": c.epsilon,
            "consecutive_checks": c.consecutive_checks,
            "se_target": c.se_target,
        }
    return {
        "rule": c.rule,
        "lookback_window": c.lookback_window,
        "min_stable_window": c.min_stable_window,
        "epsilon": c.epsilon,
        "metrics": list(c.metrics),
    }


def config_to_dict(cfg: ScenarioConfig) -> dict[str, Any]:
    """The mapping ``config_from_dict`` accepts for ``cfg``: ``config_from_dict(config_to_dict(c)) == c``.

    Plain data only (str, numbers, bool, None, list, dict), so it can be saved as JSON or YAML. Attribute
    filters omit unset (None / default) fields. The resolver-written ``data.resstock_load_basis`` and
    ``data.comstock_load_basis`` are kept: they are accepted, documented ``data`` keys, so a snapshot
    records which load basis the run used and replays with it.
    """
    h, soft = cfg.feasibility.hard, cfg.feasibility.soft
    af = cfg.archetype_filters

    def res(c: ResidentialFilterConfig) -> dict[str, Any]:
        return {
            "building_type_heights": list(c.building_type_heights),
            "hvac_types": None if c.hvac_types is None else list(c.hvac_types),
            "hvac_types_exclude": None if c.hvac_types_exclude is None else list(c.hvac_types_exclude),
            "max_sqft": c.max_sqft,
            "require_no_garage": c.require_no_garage,
            "require_data_complete": c.require_data_complete,
            "attributes": [_filter_to_dict(f) for f in c.attributes],
        }

    def com(c: CommercialFilterConfig) -> dict[str, Any]:
        return {
            "building_types": list(c.building_types),
            "include_public": c.include_public,
            "attributes": [_filter_to_dict(f) for f in c.attributes],
        }

    return {
        "scenario": {"name": cfg.name, "description": cfg.description},
        "rng": asdict(cfg.rng),
        "data": asdict(cfg.data),
        "composition": {
            "total_buildings": cfg.composition.total_buildings,
            "method": cfg.composition.method,
            "dirichlet_concentration": cfg.composition.dirichlet_concentration,
            "categories": {n: asdict(b) for n, b in cfg.composition.categories.items()},
        },
        "archetype_filters": {
            "resstock": {n: res(c) for n, c in af.resstock.items()},
            "comstock": {n: com(c) for n, c in af.comstock.items()},
            "min_pool_size": af.min_pool_size,
        },
        "perturbation": {
            "enabled": cfg.perturbation.enabled,
            "max_temporal_shift_hours": cfg.perturbation.max_temporal_shift_hours,
            "energy_tolerance": cfg.perturbation.energy_tolerance,
            "end_use_factors": {k: {"sigma": v.sigma} for k, v in cfg.perturbation.end_use_factors.items()},
        },
        "feasibility": {
            "hard": {
                "peak_kw": {"min": h.peak_kw_min, "max": h.peak_kw_max},
                "annual_energy_kwh": {"min": h.annual_energy_kwh_min, "max": h.annual_energy_kwh_max},
                "load_factor": {"min": h.load_factor_min, "max": h.load_factor_max},
            },
            "soft": {
                "weights": dict(soft.weights),
                "bounds": {
                    k: {kk: vv for kk, vv in (("min", b.min), ("max", b.max)) if vv is not None}
                    for k, b in soft.bounds.items()
                },
            },
        },
        "ensemble": asdict(cfg.ensemble),
        "convergence": _convergence_to_dict(cfg.convergence),
        "validation": asdict(cfg.validation),
        "output": asdict(cfg.output),
        # Written only when it differs from the defaults (copy mode, dwelling weighting), the method every earlier
        # snapshot used, so those snapshots stay exactly as they were. validate_config guarantees copy mode
        # carries only default sampled-only settings.
        **({"multifamily": _multifamily_to_dict(cfg.multifamily)} if cfg.multifamily != MultifamilyConfig() else {}),
    }


def _multifamily_to_dict(mf: MultifamilyConfig) -> dict[str, Any]:
    out: dict[str, Any] = {"mode": mf.mode}
    if mf.mode != "copy":
        out["match_on"] = list(mf.match_on)
        out["min_pool"] = mf.min_pool
        if mf.unit_mix:  # an empty mix is written by leaving the key out (the parser refuses an empty mapping)
            out["unit_mix"] = dict(mf.unit_mix)
    if mf.anchor_weighting != "dwelling":
        out["anchor_weighting"] = mf.anchor_weighting
    return out


def split_dataset_id(text: str) -> list[str] | None:
    """The five parts of a dataset id, or None if ``text`` is not a well-formed id.

    Accepted forms (one rule, shared by config validation and ``parse_dataset_id``): exactly five non-empty
    parts separated by ``:`` (``product:release:weather:scenario:state``) or, when the text has no ``:``, by
    ``/`` (the ``str(DatasetId)`` form). No part may carry leading or trailing whitespace or a newline: nothing
    is stripped, so ``" resstock:..."`` and ``"...:DC\\n"`` are rejected rather than quietly repaired.
    """
    parts = text.split(":" if ":" in text else "/")
    if len(parts) != 5 or any(not p or p != p.strip() for p in parts):
        return None
    return parts


TEMPERATURE_SOURCES = ("none", "timeseries_column", "weather_file")
TEMPERATURE_UNITS = ("C", "F")
_TEMPERATURE_FIELDS = {
    # source -> (required fields, fields that must stay unset)
    "none": ((), ("temperature_column", "temperature_units", "temperature_weather_file", "temperature_time_column")),
    "timeseries_column": (
        ("temperature_column", "temperature_units"),
        ("temperature_weather_file", "temperature_time_column"),
    ),
    "weather_file": (
        ("temperature_weather_file", "temperature_time_column", "temperature_column", "temperature_units"),
        (),
    ),
}


def _temperature_errors(data: DataConfig) -> list[str]:
    """A temperature declaration must be complete for its source and carry nothing the source would ignore."""
    src = data.temperature_source
    if src not in TEMPERATURE_SOURCES:
        return [f"data.temperature_source must be one of {', '.join(TEMPERATURE_SOURCES)}, got {src!r}"]
    required, unused = _TEMPERATURE_FIELDS[src]
    errors = [
        f"data.{f} is required when data.temperature_source is {src!r}"
        for f in required
        if not (isinstance(getattr(data, f), str) and getattr(data, f))
    ]
    errors += [
        f"data.{f} is set but data.temperature_source is {src!r}, which does not use it (it would be ignored)"
        for f in unused
        if getattr(data, f) is not None
    ]
    units = data.temperature_units
    if units is not None and units not in TEMPERATURE_UNITS:
        errors.append(f"data.temperature_units must be 'C' or 'F', got {units!r}")
    return errors


def check_runnable(cfg: ScenarioConfig, *, source: str = "<ScenarioConfig>") -> None:
    """What every run entry point calls before it samples anything: ``validate_config`` (the same rules and the same
    message as ``config_from_dict``, prefixed with ``source``), and refuse an empty category list, which the parser
    accepts but which has no buildings to sample. Pure and cheap (no file access), so calling it again on an
    already-validated config is harmless."""
    try:
        validate_config(cfg)
    except ValueError as exc:
        raise ValueError(f"{source}: {exc}") from None
    if not cfg.composition.categories:
        raise ValueError(
            f"{source}: composition.categories is empty: there are no buildings to sample; add at least one category"
        )


def _multifamily_errors(mf: MultifamilyConfig) -> list[str]:
    errors: list[str] = []
    if mf.mode not in MULTIFAMILY_MODES:
        errors.append(f"multifamily.mode must be 'copy' or 'sampled', got {mf.mode!r}")
    if mf.anchor_weighting not in ANCHOR_WEIGHTINGS:
        errors.append(f"multifamily.anchor_weighting must be 'dwelling' or 'building', got {mf.anchor_weighting!r}")
    if not isinstance(mf.match_on, list) or not mf.match_on or any(not isinstance(c, str) for c in mf.match_on):
        errors.append(f"multifamily.match_on must list at least one column, got {mf.match_on!r}")
    elif len(set(mf.match_on)) != len(mf.match_on):
        errors.append(f"multifamily.match_on lists a column twice: {mf.match_on!r}")
    if isinstance(mf.min_pool, bool) or not isinstance(mf.min_pool, int) or mf.min_pool < 1:
        errors.append(f"multifamily.min_pool must be a whole number of at least 1, got {mf.min_pool!r}")
    if mf.unit_mix:
        if any(isinstance(k, bool) or not isinstance(k, int) or k < 0 for k in mf.unit_mix):
            errors.append(
                f"multifamily.unit_mix bedroom counts must be whole numbers of 0 or more, got {list(mf.unit_mix)}"
            )
        values = list(mf.unit_mix.values())
        if any(not (isinstance(v, (int, float)) and math.isfinite(v) and v > 0) for v in values):
            errors.append("multifamily.unit_mix fractions must be positive")
        elif abs(sum(values) - 1.0) > 1e-6:
            errors.append(f"multifamily.unit_mix fractions sum to {sum(values):.4f}, not 1.0")
    if mf.mode == "copy":
        defaults = MultifamilyConfig()
        for key in _MF_SAMPLED_ONLY:
            if getattr(mf, key) != getattr(defaults, key):
                errors.append(f"multifamily.{key} is only used by mode 'sampled'; it would be ignored in mode 'copy'")
    return errors


def validate_config(cfg: ScenarioConfig) -> None:
    """Raise ValueError if any config invariants are violated."""
    errors: list[str] = []

    total_error = _count_error("composition.total_buildings", cfg.composition.total_buildings)
    if total_error is not None:
        errors.append(total_error)
    elif cfg.composition.total_buildings < 1:
        errors.append(f"composition.total_buildings must be at least 1, got {cfg.composition.total_buildings}")
    if cfg.composition.method not in ("dirichlet", "uniform_renorm"):
        errors.append(f"composition.method must be 'dirichlet' or 'uniform_renorm', got {cfg.composition.method!r}")
    if cfg.ensemble.mode not in ("fixed", "adaptive"):
        errors.append(f"ensemble.mode must be 'fixed' or 'adaptive', got {cfg.ensemble.mode!r}")
    if cfg.ensemble.max_runs < 1:
        errors.append(f"ensemble.max_runs must be at least 1, got {cfg.ensemble.max_runs}")
    if cfg.convergence.epsilon <= 0 or cfg.convergence.lookback_window < 1:
        errors.append("convergence.epsilon must be positive and lookback_window at least 1")
    if cfg.convergence.rule not in CONVERGENCE_RULES:
        errors.append(f"convergence.rule must be one of {', '.join(CONVERGENCE_RULES)}, got {cfg.convergence.rule!r}")
    if cfg.convergence.min_stable_window < 1:
        errors.append(f"convergence.min_stable_window must be at least 1, got {cfg.convergence.min_stable_window}")
    if cfg.convergence.consecutive_checks < 1:
        errors.append(f"convergence.consecutive_checks must be at least 1, got {cfg.convergence.consecutive_checks}")
    if not cfg.convergence.se_target > 0:
        errors.append(f"convergence.se_target must be positive, got {cfg.convergence.se_target}")
    if not cfg.convergence.metrics or any(m not in _METRICS for m in cfg.convergence.metrics):
        errors.append(f"convergence.metrics must be a non-empty list drawn from {', '.join(_METRICS)}")
    if cfg.ensemble.check_every < 1:
        errors.append(f"ensemble.check_every must be at least 1, got {cfg.ensemble.check_every}")
    if cfg.ensemble.min_runs < 1:
        errors.append(f"ensemble.min_runs must be at least 1, got {cfg.ensemble.min_runs}")
    if cfg.ensemble.mode == "adaptive" and cfg.ensemble.min_runs > cfg.ensemble.max_runs:
        errors.append(
            f"ensemble.min_runs ({cfg.ensemble.min_runs}) exceeds max_runs ({cfg.ensemble.max_runs}): "
            "an adaptive run could never check convergence"
        )
    bad_pct = [p for p in cfg.output.percentiles if not 0.0 < p < 1.0]
    if bad_pct:
        errors.append(f"output.percentiles must be between 0 and 1 (exclusive), got {bad_pct}")
    mps = cfg.archetype_filters.min_pool_size
    if isinstance(mps, bool) or not isinstance(mps, int) or mps < 0:
        errors.append(f"archetype_filters.min_pool_size must be an integer of 0 or more, got {mps!r}")
    for fld in ("dataset_resstock", "dataset_comstock"):
        value = getattr(cfg.data, fld)
        if value is None:
            continue
        product = fld.removeprefix("dataset_")
        parts = split_dataset_id(value) if isinstance(value, str) else None
        if parts is None:
            errors.append(
                f"data.{fld} must be a dataset id 'product:release:weather:scenario:state' "
                f"(no surrounding whitespace, five non-empty parts), got {value!r}"
            )
        elif parts[0] != product:
            errors.append(f"data.{fld} must start with '{product}:', got {value!r}")
    for fld in ("resstock_load_basis", "comstock_load_basis"):
        if getattr(cfg.data, fld) not in (None, "gross", "net"):
            errors.append(f"data.{fld} must be 'gross' or 'net', got {getattr(cfg.data, fld)!r}")
    errors.extend(_temperature_errors(cfg.data))
    errors.extend(_multifamily_errors(cfg.multifamily))
    for group, factor in cfg.perturbation.end_use_factors.items():
        error = _end_use_group_error(group) or _end_use_sigma_error(group, factor.sigma)
        if error is not None:
            errors.append(error)
    for name, c in cfg.composition.categories.items():
        where = f"composition.categories.{name}"
        if c.source not in ("resstock", "comstock"):
            errors.append(f"{where}.source must be 'resstock' or 'comstock', got {c.source!r}")
        count_error = None if c.fixed_count is None else _count_error(f"{where}.fixed_count", c.fixed_count)
        if count_error is not None:
            errors.append(count_error)
        elif c.fixed_count is not None and c.fixed_count < 0:
            errors.append(f"{where}.fixed_count must be 0 or more, got {c.fixed_count}")
        if c.fixed_count is None and not 0.0 <= c.min_fraction <= c.max_fraction <= 1.0:
            errors.append(
                f"{where}: need 0 <= min_fraction <= max_fraction <= 1, got {c.min_fraction}..{c.max_fraction}"
            )

    # Composition counts (FR-ENG-2): fixed counts are taken first and the ranged categories share the remainder,
    # so the sampled neighbourhood has exactly total_buildings buildings only if the fixed counts do not exceed the
    # total and, with no ranged category, add up to it. Same rule as the API's check_category_counts, except that an
    # empty category list is still accepted here (the default ScenarioConfig has none); the run entry points refuse
    # to run it (check_runnable). Checked only when every count is a whole number (otherwise reported above).
    cats = cfg.composition.categories
    total = cfg.composition.total_buildings
    fixed = {name: c.fixed_count for name, c in cats.items() if c.fixed_count is not None}
    counts_ok = _count_error("", total) is None and all(_count_error("", n) is None for n in fixed.values())
    fixed_sum = sum(fixed.values()) if counts_ok else 0
    listed = ", ".join(f"{name}={n}" for name, n in fixed.items())
    has_ranged = any(c.fixed_count is None for c in cats.values())
    if counts_ok and cats and fixed_sum > total:  # ranged categories would get 0 and the fixed ones oversample
        errors.append(
            f"composition.categories: the fixed counts ({listed}) add up to {fixed_sum}, more than "
            f"composition.total_buildings ({total})"
        )
    elif counts_ok and cats and not has_ranged and fixed_sum != total:
        errors.append(
            f"composition.categories: every category has a fixed count ({listed}) and they add up to {fixed_sum}, "
            f"not composition.total_buildings ({total}); make them add up or give at least one category a fraction "
            "range"
        )

    # Composition bounds feasibility
    # An all-fixed composition has no stochastic bounds to check.
    if any(c.fixed_count is None for c in cats.values()):
        p_min_sum = sum(c.min_fraction for c in cats.values() if c.fixed_count is None)
        p_max_sum = sum(c.max_fraction for c in cats.values() if c.fixed_count is None)
        if p_min_sum > 1.0 + 1e-9:
            errors.append(f"Sum of min_fraction values ({p_min_sum:.4f}) exceeds 1.0 — no feasible composition exists.")
        if p_max_sum < 1.0 - 1e-9:
            errors.append(
                f"Sum of max_fraction values ({p_max_sum:.4f}) is below 1.0 — no feasible composition exists."
            )

    if errors:
        raise ValueError("ScenarioConfig validation failed:\n" + "\n".join(f"  - {e}" for e in errors))
