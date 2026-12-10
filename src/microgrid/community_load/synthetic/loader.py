"""Parquet I/O, multifamily unit scaling, and 15-min -> hourly resampling.

All disk access is concentrated here. Two read paths:

* **Engine path** (``load_and_scale_profile``): reads ONLY the ``timestamp`` column and the source's total
  electricity column, and keeps them in a bounded in-process cache so a building sampled in many runs is read
  from disk once. Real ResStock files are 35,040 rows x about 190 columns; the cache holds two of them.
* **Wide path** (``load_building_profile``): returns the whole table (or the ``columns`` asked for), read from
  disk every time and NOT cached. It exists for callers that need other columns: today the temperature path
  (``temperature._from_buildings`` reads ``timestamp`` and the declared temperature column only, and lists column
  names from the schema via ``building_column_names`` when that column is missing) and tests. Nothing in the
  engine passes a wide table to ``perturbation.apply_end_use_factors`` today; if end-use scaling is ever built it
  must read its end-use columns through this path, explicitly.

Cache bound
-----------
The cache is a least-recently-used cache bounded by the bytes of the arrays it holds (time stamps + values), set
by the environment variable ``MICROGRID_LOADER_CACHE_MB`` (``CACHE_ENV``): a whole number of mebibytes (MiB,
2**20 bytes), ``0`` turns the cache off. Unset means ``DEFAULT_CACHE_MB`` (512). Any other value (empty, negative,
decimal, text) fails loudly with ValueError. The variable is read on every load, so a change takes effect on the
next insert (older entries are evicted to fit). The bound is per process: each worker process has its own cache.
One building costs about 0.4 MB (35,040 x 8-byte time stamps + 35,040 x 4-byte float32 values), so the default
holds about 1,250 buildings. Pandas' own small per-index lookup tables are not counted.

Only read-only numpy arrays are cached, never pandas objects; every profile returned owns fresh value arrays and
a fresh index (its own copy of the time stamps), so no caller can change what the next read returns.
``check_cache_setting()`` validates the variable up front (for a worker's start-up). The cache key is the file
path and column; a file rewritten in place during a process's life is not re-read (call ``clear_cache``).
"""

from __future__ import annotations

import os
import re
import threading
from collections import OrderedDict
from collections.abc import Hashable, Sequence
from dataclasses import dataclass
from datetime import tzinfo
from pathlib import Path

import numpy as np
import pandas as pd

from microgrid.community_load.synthetic._types import BuildingId, BuildingSelection, PerturbedProfile
from microgrid.community_load.synthetic.archetype import MF_BUILDING_TYPES
from microgrid.community_load.synthetic.config import ScenarioConfig

# ResStock total electricity column name
RESSTOCK_KWH_COL = "out.electricity.total.energy_consumption..kwh"
# ComStock total electricity column name
COMSTOCK_KWH_COL = "out.electricity.total.energy_consumption"
TIMESTAMP_COL = "timestamp"

#: Environment variable bounding the engine-path cache, in whole MiB (0 = no cache). See the module docstring.
CACHE_ENV = "MICROGRID_LOADER_CACHE_MB"
#: Default bound in MiB: about 1,250 buildings at two columns each, about 6% of the worker's 8 GB.
DEFAULT_CACHE_MB = 512
_MIB = 2**20
_WHOLE_NUMBER = re.compile(r"[0-9]+")


def _no_extension_types_mapper(extension_name):
    """Map unknown extension types to None, using storage type instead."""
    return None


def _read_parquet(path: str, columns: Sequence[str] | None) -> pd.DataFrame:
    """Read ``columns`` (all when None) of a parquet file. Fails loudly, naming the file, if a column is missing.

    Handles PyArrow extension type errors by falling back to reading with a types_mapper that uses storage
    types for unknown extensions.
    """
    import pyarrow.parquet as pq

    cols = None if columns is None else list(columns)
    if cols is not None:
        names = pq.read_schema(path).names
        missing = [c for c in cols if c not in names]
        if missing:
            raise KeyError(f"column(s) {missing} not found in {path}; the file has {len(names)} columns")
    try:
        return pd.read_parquet(path, columns=cols)
    except Exception as e:
        if "type extension" in str(e) or "ExtensionType" in str(e):
            table = pq.read_table(path, columns=cols, types_mapper=_no_extension_types_mapper)
            return table.to_pandas()
        raise


# --- engine-path cache --------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _Needed:
    """One building's time stamps and one value column, as read-only numpy arrays (no pandas objects are cached).

    ``stamps`` are naive datetime64 values; for time-zone-aware source stamps they are in UTC and ``tz`` holds the
    zone. ``index()`` builds a NEW index (own copy of the stamps) on every call, so no caller ever holds an object
    the cache also holds.
    """

    stamps: np.ndarray
    tz: tzinfo | None
    name: Hashable
    values: np.ndarray
    nbytes: int

    def index(self) -> pd.DatetimeIndex:
        idx = pd.DatetimeIndex(self.stamps, name=self.name, copy=True)
        return idx if self.tz is None else idx.tz_localize("UTC").tz_convert(self.tz)


@dataclass(frozen=True)
class CacheStats:
    entries: int
    bytes: int
    max_bytes: int
    hits: int
    misses: int
    evictions: int


_cache: OrderedDict[tuple[str, str], _Needed] = OrderedDict()
_cache_bytes = 0
_hits = 0
_misses = 0
_evictions = 0
_lock = threading.Lock()


def cache_max_bytes() -> int:
    """The cache bound in bytes, from ``CACHE_ENV`` (default ``DEFAULT_CACHE_MB``). Bad values raise ValueError."""
    raw = os.environ.get(CACHE_ENV)
    if raw is None:
        return DEFAULT_CACHE_MB * _MIB
    text = raw.strip()
    if not _WHOLE_NUMBER.fullmatch(text):
        raise ValueError(
            f"{CACHE_ENV}={raw!r} is not valid: it must be a whole number of MiB, 0 or more (0 turns the building "
            f"cache off). Unset it to use the default of {DEFAULT_CACHE_MB}."
        )
    return int(text) * _MIB


def check_cache_setting() -> int:
    """Validate ``CACHE_ENV`` now (e.g. at worker start-up) and return the bound in bytes.

    Raises the same ValueError a bad value would raise on the first building load.
    """
    return cache_max_bytes()


def cache_stats() -> CacheStats:
    """Current size of the engine-path cache (bytes are the cached arrays' bytes)."""
    with _lock:
        return CacheStats(len(_cache), _cache_bytes, cache_max_bytes(), _hits, _misses, _evictions)


def _read_needed(path: str, column: str) -> _Needed:
    df = _read_parquet(path, [TIMESTAMP_COL, column])
    # pd.Index of the converted column keeps its name ("timestamp"), as the old whole-table loader's index did.
    index = pd.Index(pd.to_datetime(df[TIMESTAMP_COL]))
    if not isinstance(index, pd.DatetimeIndex):
        raise TypeError(f"{path}: column {TIMESTAMP_COL!r} did not convert to date-times")
    tz = index.tz
    naive = index if tz is None else index.tz_convert("UTC").tz_localize(None)
    stamps = np.array(naive.to_numpy(), copy=True)
    stamps.flags.writeable = False
    values = df[column].to_numpy(copy=True)
    values.flags.writeable = False
    return _Needed(stamps=stamps, tz=tz, name=index.name, values=values, nbytes=int(values.nbytes + stamps.nbytes))


def _load_needed_columns(path: str, column: str) -> _Needed:
    """``timestamp`` and ``column`` of one file, through the bounded LRU cache (see the module docstring)."""
    global _cache_bytes, _hits, _misses, _evictions
    max_bytes = cache_max_bytes()  # read first, so a bad setting fails before any I/O
    key = (path, column)
    with _lock:
        hit = _cache.get(key)
        if hit is not None:
            _cache.move_to_end(key)
            _hits += 1
            return hit
        _misses += 1
    entry = _read_needed(path, column)
    with _lock:
        if key in _cache:  # another thread read it meanwhile
            return _cache[key]
        # A bound of 0 keeps nothing at all (even a zero-byte entry); an entry larger than the bound is never kept.
        keep = max_bytes > 0 and entry.nbytes <= max_bytes
        room_needed = max_bytes - entry.nbytes if keep else max_bytes  # also enforces a lowered bound
        while _cache and _cache_bytes > room_needed:
            _, old = _cache.popitem(last=False)  # least recently used first
            _cache_bytes -= old.nbytes
            _evictions += 1
        if keep:
            _cache[key] = entry
            _cache_bytes += entry.nbytes
    return entry


def clear_cache() -> None:
    """Empty the engine-path cache and reset its counters (useful between test runs)."""
    global _cache_bytes, _hits, _misses, _evictions
    with _lock:
        _cache.clear()
        _cache_bytes = _hits = _misses = _evictions = 0


# --- paths and columns --------------------------------------------------------------------------------------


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
    columns: Sequence[str] | None = None,
) -> pd.DataFrame:
    """The wide path: one building's 15-min parquet as a DataFrame, all columns unless ``columns`` is given.

    Read from disk on every call and never cached, so the caller owns the frame and may change it freely. The
    engine's own load numbers do not come from here (see ``load_and_scale_profile``).
    """
    path = _resolve_parquet_path(bldg_id, source, data_dirs, upgrade, state)
    return _read_parquet(str(path), columns)


def building_column_names(
    bldg_id: BuildingId,
    source: str,
    data_dirs: dict[str, Path],
    upgrade: str,
    state: str,
) -> list[str]:
    """Column names of one building's parquet, from the file's schema only (no data is read)."""
    import pyarrow.parquet as pq

    path = _resolve_parquet_path(bldg_id, source, data_dirs, upgrade, state)
    return list(pq.read_schema(str(path)).names)


# --- scaling and resampling (shared by the DataFrame helpers and the engine path) ---------------------------


def _scale_series(s: pd.Series, unit_count: float, building_type: str) -> pd.Series:
    if building_type not in MF_BUILDING_TYPES or unit_count <= 1.0:
        return s
    return s * unit_count


def _hourly_sum(s: pd.Series) -> pd.Series:
    return s.resample("h").sum()


def apply_mf_unit_multiplier(
    df: pd.DataFrame,
    unit_count: float,
    building_type: str,
    elec_col: str,
) -> pd.DataFrame:
    """Scale electricity consumption by unit_count for multifamily buildings.

    Only applies when building_type is in the multifamily list. Single-family
    and commercial buildings pass through unchanged (unit_count=1.0).
    Returns a new frame sharing the unchanged columns (no copy of the whole table).
    """
    if building_type not in MF_BUILDING_TYPES or unit_count <= 1.0:
        return df
    return df.assign(**{elec_col: _scale_series(df[elec_col], unit_count, building_type)})


def resample_to_hourly(df: pd.DataFrame, elec_col: str) -> pd.Series:
    """Resample 15-min timeseries to hourly by summing within each hour (labelled by clock hour)."""
    s = df[elec_col].set_axis(pd.Index(pd.to_datetime(df[TIMESTAMP_COL])))
    return _hourly_sum(s)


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
    """Load a building's total electricity (cached, two columns), apply MF scaling, resample to hourly.

    Returns a PerturbedProfile with identity perturbation (no shifts,
    no end-use factors). The perturbation module replaces this with
    actual perturbations when enabled. The returned series own their values.
    """
    elec_col = _get_electricity_col(selection.source)
    path = _resolve_parquet_path(selection.bldg_id, selection.source, data_dirs, cfg.data.upgrade, cfg.data.state)
    needed = _load_needed_columns(str(path), elec_col)

    index = needed.index()  # a fresh index object with its own copy of the stamps, owned by this profile
    raw = pd.Series(needed.values, index=index, name=elec_col, copy=False)  # read-only values, never returned
    scaled = _scale_series(raw, selection.unit_multiplier, building_type)

    hourly = _hourly_sum(scaled)  # new values and a new index built by resample
    annual_kwh = float(hourly.sum())
    quarter_hourly = pd.Series(scaled.to_numpy(dtype="float64", copy=True), index=index, name=elec_col)

    return PerturbedProfile(
        bldg_id=selection.bldg_id,
        category=selection.category,
        source=selection.source,
        hourly_kwh=hourly,
        original_annual_kwh=annual_kwh,
        perturbed_annual_kwh=annual_kwh,
        perturbation_log={},
        kwh_15min=quarter_hourly,
    )
