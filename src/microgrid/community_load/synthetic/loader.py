"""Parquet I/O, multifamily unit scaling, and 15-min → hourly resampling.

All disk access is concentrated here. The lru_cache on load_building_profile
prevents redundant reads when the same building appears in multiple runs.
"""
from __future__ import annotations

import functools
from pathlib import Path

import pandas as pd

from microgrid.community_load.synthetic._types import BuildingId, BuildingSelection, PerturbedProfile
from microgrid.community_load.synthetic.aggregation import add_profiles
from microgrid.community_load.synthetic.archetype import MF_BUILDING_TYPES
from microgrid.community_load.synthetic.config import ScenarioConfig

# ResStock total electricity column name
RESSTOCK_KWH_COL = "out.electricity.total.energy_consumption..kwh"
# ComStock total electricity column name
COMSTOCK_KWH_COL = "out.electricity.total.energy_consumption"


def _no_extension_types_mapper(extension_name):
    """Map unknown extension types to None, using storage type instead."""
    return None


@functools.lru_cache(maxsize=None)
def _load_parquet_cached(path: str) -> pd.DataFrame:
    """Load a parquet file and cache it by path string.

    Handles PyArrow extension type errors by falling back to reading
    with a types_mapper that uses storage types for unknown extensions.
    """
    try:
        return pd.read_parquet(path)
    except Exception as e:
        if "type extension" in str(e) or "ExtensionType" in str(e):
            import pyarrow.parquet as pq
            table = pq.read_table(path, types_mapper=_no_extension_types_mapper)
            return table.to_pandas()
        raise


@functools.lru_cache(maxsize=None)
def _hourly_cached(path: str, elec_col: str) -> pd.Series:
    """Hourly series for one building file, cached. Reads only the two columns it needs and
    keeps the small hourly Series (not the 15-min frame), so hundreds of donor units stay cheap."""
    try:
        df = pd.read_parquet(path, columns=["timestamp", elec_col])
    except Exception as e:
        if "type extension" in str(e) or "ExtensionType" in str(e):
            import pyarrow.parquet as pq
            df = pq.read_table(
                path, columns=["timestamp", elec_col], types_mapper=_no_extension_types_mapper
            ).to_pandas()
        else:
            raise
    return resample_to_hourly(df, elec_col)


def _resolve_parquet_path(
    bldg_id: BuildingId,
    source: str,
    data_dirs: dict[str, Path],
    upgrade: str,
    state: str,
) -> Path:
    base = data_dirs[source] / f"upgrade={upgrade}" / f"state={state}"
    return base / f"{bldg_id}-0.parquet"


def _get_electricity_col(source: str) -> str:
    if source == "resstock":
        return RESSTOCK_KWH_COL
    return COMSTOCK_KWH_COL


def load_building_profile(
    bldg_id: BuildingId,
    source: str,
    data_dirs: dict[str, Path],
    upgrade: str,
    state: str,
) -> pd.DataFrame:
    """Load a single building's 15-min parquet, return as DataFrame.

    Result is cached in-process to avoid re-reading the same file when the
    same building is sampled across multiple runs.
    """
    path = _resolve_parquet_path(bldg_id, source, data_dirs, upgrade, state)
    return _load_parquet_cached(str(path))


def apply_mf_unit_multiplier(
    df: pd.DataFrame,
    unit_count: float,
    building_type: str,
    elec_col: str,
) -> pd.DataFrame:
    """Scale electricity consumption by unit_count for multifamily buildings.

    Only applies when building_type is in the multifamily list. Single-family
    and commercial buildings pass through unchanged (unit_count=1.0).
    """
    if building_type not in MF_BUILDING_TYPES or unit_count <= 1.0:
        return df
    df = df.copy()
    df[elec_col] = df[elec_col] * unit_count
    return df


def resample_to_hourly(df: pd.DataFrame, elec_col: str) -> pd.Series:
    """Resample a sub-hourly kWh timeseries to hourly by summing within each hour.

    ResStock/ComStock stamp each interval at its END (first row 00:15, last row 00:00 of
    the next year). Summing those stamps as-is puts the 00:00 interval in the wrong hour,
    shifts every hour by one interval and yields 8,761 rows. When the first stamp is
    exactly one step after midnight, shift stamps back one step so each interval is
    labelled by its start; a full year then resamples to 8,760 hours with 4 intervals each.
    """
    df = df.copy()
    df.index = pd.to_datetime(df["timestamp"])
    if len(df.index) > 1:
        step = df.index[1] - df.index[0]
        if step < pd.Timedelta(hours=1) and df.index[0] - df.index[0].normalize() == step:
            df.index = df.index - step
    return df.resample("h")[elec_col].sum()


def _get_unit_multiplier(
    selection: BuildingSelection,
    resstock_chars: pd.DataFrame,
) -> float:
    """Look up the multifamily unit count for a building, defaulting to 1.0."""
    if selection.unit_multiplier != 1.0:
        return selection.unit_multiplier  # already resolved by caller

    if selection.source != "resstock":
        return 1.0

    match = resstock_chars.loc[
        resstock_chars["bldg_id"] == selection.bldg_id,
        "in.geometry_building_number_units_mf",
    ].values
    if len(match) > 0 and not pd.isna(match[0]):
        return float(match[0])
    return 1.0


def load_and_scale_profile(
    selection: BuildingSelection,
    data_dirs: dict[str, Path],
    cfg: ScenarioConfig,
    resstock_chars: pd.DataFrame | None = None,
    building_type: str = "",
) -> PerturbedProfile:
    """Load a building parquet, apply MF scaling, resample to hourly.

    Returns a PerturbedProfile with identity perturbation (no shifts,
    no end-use factors). The perturbation module replaces this with
    actual perturbations when enabled.
    """
    elec_col = _get_electricity_col(selection.source)

    if selection.donor_ids:
        # Sampled multifamily building: sum N distinct dwelling units; no unit multiplier.
        hourly = None
        for donor in selection.donor_ids:
            path = _resolve_parquet_path(
                donor, selection.source, data_dirs, cfg.data.upgrade, cfg.data.state
            )
            unit = _hourly_cached(str(path), elec_col)
            hourly = unit if hourly is None else add_profiles(hourly, unit, f"donor unit {donor}")
        hourly = hourly.copy()
    else:
        df = load_building_profile(
            selection.bldg_id,
            selection.source,
            data_dirs,
            cfg.data.upgrade,
            cfg.data.state,
        )
        df = apply_mf_unit_multiplier(df, selection.unit_multiplier, building_type, elec_col)
        hourly = resample_to_hourly(df, elec_col)
    annual_kwh = float(hourly.sum())

    return PerturbedProfile(
        bldg_id=selection.bldg_id,
        category=selection.category,
        source=selection.source,
        hourly_kwh=hourly,
        original_annual_kwh=annual_kwh,
        perturbed_annual_kwh=annual_kwh,
        perturbation_log={},
    )


def load_unit_scaled_15min(
    selection: BuildingSelection,
    data_dirs: dict[str, Path],
    cfg: ScenarioConfig,
    building_type: str,
) -> tuple[pd.DataFrame, float]:
    """Raw 15-minute frame with the total column unit-scaled, and that scale.

    Needed by end-use perturbation: it must change the end-use columns and then move the total
    by (scale x change). The scale is 1.0 for anything that is not a multi-unit multifamily file.
    """
    elec_col = _get_electricity_col(selection.source)
    df = load_building_profile(
        selection.bldg_id, selection.source, data_dirs, cfg.data.upgrade, cfg.data.state
    )
    scale = selection.unit_multiplier if (building_type in MF_BUILDING_TYPES and selection.unit_multiplier > 1.0) else 1.0
    return apply_mf_unit_multiplier(df, selection.unit_multiplier, building_type, elec_col), scale


def clear_cache() -> None:
    """Clear the parquet file cache (useful between test runs)."""
    _load_parquet_cached.cache_clear()
