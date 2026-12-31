"""Parquet I/O, multifamily unit scaling, and 15-min -> hourly resampling.

All disk access is concentrated here. Three read paths:

* **Engine path** (``load_and_scale_profile``): reads ONLY the ``timestamp`` column and the source's total
  electricity column, and keeps them in a bounded in-process cache so a building sampled in many runs is read
  from disk once. Real ResStock files are 35,040 rows x about 190 columns; the cache holds two of them.
* **Wide path** (``load_building_profile``): returns the whole table (or the ``columns`` asked for), read from
  disk every time and NOT cached. It exists for callers that need other columns: today the temperature path
  (``temperature._from_buildings`` reads ``timestamp`` and the declared temperature column only, and lists column
  names from the schema via ``building_column_names`` when that column is missing) and tests.
* **End-use path** (``load_end_use_change``): only when ``perturbation.end_use_factors`` is on. Reads every
  electric end-use column once (27 of a real ResStock file's 192 columns, 11 of a real ComStock file's 64) to check
  that they add up to the total, and keeps only ONE array per configured group (the sum of its columns, float64,
  about 0.27 MB) in the same cache, under the same bound.

Cache bound
-----------
The cache is a least-recently-used cache bounded by the bytes of the arrays it holds (time stamps + values), set
by the environment variable ``MICROGRID_LOADER_CACHE_MB`` (``CACHE_ENV``): a whole number of mebibytes (MiB,
2**20 bytes), ``0`` turns the cache off. Unset means ``DEFAULT_CACHE_MB`` (512). Any other value (empty, negative,
decimal, text) fails loudly with ValueError. The variable is read on every load, so a change takes effect on the
next insert (older entries are evicted to fit). The bound is per process: each worker process has its own cache.
One building costs about 0.4 MB (35,040 x 8-byte time stamps + 35,040 x 4-byte float32 values), so the default
holds about 1,250 buildings. Pandas' own small per-index lookup tables are not counted. With end-use factors on, a
building costs up to 1.1 MB more (four groups), so the default holds about 350 buildings.

Interval stamps
---------------
Every file read on the engine path must be ONE full calendar year, evenly spaced (a step of at most an hour that
divides the hour), stamped either at interval START (first ``Y-01-01 00:00``, last ``Y-12-31 23:45`` for 15-minute
data) or at interval END (first ``Y-01-01 00:15``, last ``Y+1-01-01 00:00``, as the real ResStock/ComStock files are
believed to be). ``align_interval_stamps`` decides which, per file, and relabels an end-stamped file by interval
start (every stamp moves back one step); a start-stamped file is untouched. A file that fits neither (partial
year, wrong length, gaps, irregular or unsupported step, stamps not on the interval grid) fails loudly; nothing is
coerced. So every profile the engine builds is labelled by interval start, a full year is 8,760 hours (8,784 in a
leap year), and files of both conventions can be mixed in one run. Owner-approved fix of launch plan defect D1.
Only a file whose step is exactly 15 minutes gives a 15-minute series (``PerturbedProfile.kwh_15min``); a file on
any other accepted step (hourly, 30 or 5 minutes) gives the hourly series only and ``kwh_15min = None``, so it can
never feed the 15-minute peak or the 15-minute results (which multiply a 15-minute kWh by 4).
The wide path (``load_building_profile``) returns the file's stamps as they are.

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
from collections.abc import Callable, Hashable, Mapping, Sequence
from dataclasses import dataclass
from datetime import tzinfo
from pathlib import Path
from typing import TypeVar, cast

import numpy as np
import pandas as pd

from microgrid.community_load.synthetic._types import BuildingId, BuildingSelection, PerturbedProfile
from microgrid.community_load.synthetic.archetype import MF_BUILDING_TYPES
from microgrid.community_load.synthetic.config import ScenarioConfig
from microgrid.community_load.synthetic.end_uses import (
    COLUMN_GROUPS_BY_SOURCE,
    COLUMN_SPELLING,
    END_USE_GROUPS,
    end_use_of,
    is_misspelt_end_use,
)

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
    interval_stamp: str = "start"  # what the FILE did ("start" or "end"); ``stamps`` are always interval starts

    def index(self) -> pd.DatetimeIndex:
        idx = pd.DatetimeIndex(self.stamps, name=self.name, copy=True)
        return idx if self.tz is None else idx.tz_localize("UTC").tz_convert(self.tz)


@dataclass(frozen=True)
class _EndUseSums:
    """Per factor group, the sum of one file's electric end-use columns (kWh per interval, file row order, float64,
    read-only). A group the file has no column for is absent. ``unrecognised``: end-use names not in the table."""

    sums: dict[str, np.ndarray]
    has_end_uses: bool  # the file has at least one electric end-use column, of any group or none
    unrecognised: tuple[str, ...]
    nbytes: int


@dataclass(frozen=True)
class CacheStats:
    entries: int
    bytes: int
    max_bytes: int
    hits: int
    misses: int
    evictions: int


_cache: OrderedDict[tuple[str, str], _Needed | _EndUseSums] = OrderedDict()
_cache_bytes = 0
_hits = 0
_misses = 0
_evictions = 0
_lock = threading.Lock()
_Entry = TypeVar("_Entry", _Needed, _EndUseSums)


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


_HOUR = pd.Timedelta(hours=1)


def align_interval_stamps(index: pd.DatetimeIndex, where: str) -> tuple[pd.DatetimeIndex, str]:
    """``(index labelled by interval start, "start" | "end")`` for one file's stamps; ValueError if neither fits.

    The rule (see the module docstring): one full calendar year, evenly spaced, either starting at ``Y-01-01 00:00``
    and ending one step before ``Y+1-01-01 00:00`` (start-stamped, returned unchanged), or starting one step after
    ``Y-01-01 00:00`` and ending at ``Y+1-01-01 00:00`` (end-stamped, every stamp moved back one step). Time-zone-
    aware stamps are judged on their own wall clock; naive stamps are taken as they are (no zone is assumed).
    """
    n = len(index)
    if n < 2:
        raise ValueError(f"{where}: needs at least two time stamps to tell how its intervals are stamped, got {n}")
    if not (index.is_monotonic_increasing and index.is_unique):
        raise ValueError(f"{where}: time stamps must be strictly increasing (no repeats, no reordering)")
    instants = (index if index.tz is None else index.tz_convert("UTC").tz_localize(None)).to_numpy()
    diffs = np.diff(instants)  # timedelta64 in the index's own unit
    if (diffs != diffs[0]).any():
        bad = int(np.argmax(diffs != diffs[0]))
        raise ValueError(
            f"{where}: time stamps are not evenly spaced (step {pd.Timedelta(diffs[0])} at the start, "
            f"{pd.Timedelta(diffs[bad])} after {index[bad]}); the engine does not fill or drop intervals"
        )
    step = pd.Timedelta(diffs[0])
    if step > _HOUR or _HOUR % step != pd.Timedelta(0):
        raise ValueError(
            f"{where}: a step of {step} is not supported; it must divide one hour (15 minutes, 1 hour, ...)"
        )

    def year_bounds(year: int) -> tuple[pd.Timestamp, pd.Timestamp]:
        return pd.Timestamp(f"{year}-01-01", tz=index.tz), pd.Timestamp(f"{year + 1}-01-01", tz=index.tz)

    first, last = index[0], index[-1]
    t0, t1 = year_bounds(first.year)
    if first == t0 and last == t1 - step and n == (t1 - t0) // step:
        return index, "start"
    t0, t1 = year_bounds((first - step).year)
    if first == t0 + step and last == t1 and n == (t1 - t0) // step:
        return (index - step).rename(index.name), "end"
    raise ValueError(
        f"{where}: time stamps fit neither a full calendar year stamped at interval start (first Y-01-01 00:00, "
        f"last one step before the next 1 January) nor one stamped at interval end (first one step after Y-01-01 "
        f"00:00, last the next 1 January 00:00): found {n} rows from {first} to {last}, step {step}. The engine does "
        "not guess or trim; supply one full calendar year"
    )


def _read_needed(path: str, column: str) -> _Needed:
    df = _read_parquet(path, [TIMESTAMP_COL, column])
    # pd.Index of the converted column keeps its name ("timestamp"), as the old whole-table loader's index did.
    raw_index = pd.Index(pd.to_datetime(df[TIMESTAMP_COL]))
    if not isinstance(raw_index, pd.DatetimeIndex):
        raise TypeError(f"{path}: column {TIMESTAMP_COL!r} did not convert to date-times")
    index, kind = align_interval_stamps(raw_index, path)
    tz = index.tz
    naive = index if tz is None else index.tz_convert("UTC").tz_localize(None)
    stamps = np.array(naive.to_numpy(), copy=True)
    stamps.flags.writeable = False
    values = df[column].to_numpy(copy=True)
    values.flags.writeable = False
    return _Needed(
        stamps=stamps,
        tz=tz,
        name=index.name,
        values=values,
        nbytes=int(values.nbytes + stamps.nbytes),
        interval_stamp=kind,
    )


def _load_needed_columns(path: str, column: str) -> _Needed:
    """``timestamp`` and ``column`` of one file, through the bounded LRU cache (see the module docstring)."""
    return _cached((path, column), lambda: _read_needed(path, column))


#: Counted per end-use entry on top of its arrays, so entries of files without any end use cannot pile up uncounted.
_ENTRY_OVERHEAD = 1024


def _load_end_use_sums(path: str, source: str, groups: tuple[str, ...], building: str) -> _EndUseSums:
    """Per-group end-use sums of one file, through the same bounded cache (one entry per file and set of groups)."""
    key = (path, f"{source} end-use groups: {','.join(groups)}")
    return _cached(key, lambda: _read_end_use_sums(path, source, groups, building))


def _read_end_use_sums(path: str, source: str, groups: tuple[str, ...], building: str) -> _EndUseSums:
    """Read ALL electric end uses once, to check them against the total; keep only the sums of ``groups``."""
    import pyarrow.parquet as pq

    where = f"building {building} ({path})"
    table = COLUMN_GROUPS_BY_SOURCE[source]
    names = pq.read_schema(path).names
    uses = [(c, use) for c in names if (use := end_use_of(c, source)) is not None]
    if uses and (odd := [c for c in names if is_misspelt_end_use(c, source)]):
        raise ValueError(
            f"{where}: electric end-use columns mix spellings, so their units are in doubt: {', '.join(odd)} next to "
            f"{COLUMN_SPELLING[source]} columns; end-use factors cannot be applied to it"
        )
    sums: dict[str, np.ndarray] = {}
    if uses:
        df = _read_parquet(path, [c for c, _ in uses])
        used = 0.0
        for column, use in uses:
            values = df[column].to_numpy(dtype="float64")
            group = table.get(use)
            scaled = group in groups
            if not np.isfinite(values).all() or (scaled and (values < 0).any()):
                raise ValueError(
                    f"{where}: end-use column {column!r} has {'negative, ' if scaled else ''}missing or non-finite "
                    "values; end-use factors cannot be applied to it"
                )
            used += float(values.sum())
            if scaled:
                assert group is not None
                sums[group] = sums[group] + values if group in sums else values.copy()
        _check_adds_up(used, _load_needed_columns(path, _get_electricity_col(source)), where)
    for arr in sums.values():
        arr.flags.writeable = False
    return _EndUseSums(
        sums=sums,
        has_end_uses=bool(uses),
        unrecognised=tuple(use for _, use in uses if use not in table),
        nbytes=_ENTRY_OVERHEAD + sum(int(a.nbytes) for a in sums.values()),
    )


#: Largest accepted difference between a file's electric end uses and its total, over the year. In the published
#: annual figures of the DC and MD models it is at most 0.04% (ComStock, 3,501) and 0.08% (ResStock, 11,199).
_ADDS_UP_RTOL = 1e-3


def _check_adds_up(used: float, needed: _Needed, where: str) -> None:
    """Refuse a file whose electric end uses (all of them, scaled or not) do not add up to its total over the year.

    They are then not parts of it in the same unit (ComStock column names state none), or a use is missing. End uses
    that are all zero pass: there is nothing to scale and nothing to judge a unit by.
    """
    total = float(needed.values.sum(dtype="float64"))
    if used == 0 or abs(used - total) <= _ADDS_UP_RTOL * abs(total):
        return
    raise ValueError(
        f"{where}: the electric end uses add up to {'more' if used > total else 'less'} than the electricity total "
        f"over the year ({used:g} vs {total:g}), so they are not all its parts in the same unit; end-use factors "
        "cannot be applied to it"
    )


def _cached(key: tuple[str, str], read: Callable[[], _Entry]) -> _Entry:
    """``read()`` through the bounded LRU cache. A key always maps to one entry type (see its two callers)."""
    global _cache_bytes, _hits, _misses, _evictions
    max_bytes = cache_max_bytes()  # read first, so a bad setting fails before any I/O
    with _lock:
        hit = _cache.get(key)
        if hit is not None:
            _cache.move_to_end(key)
            _hits += 1
            return cast(_Entry, hit)
        _misses += 1
    entry = read()
    with _lock:
        if key in _cache:  # another thread read it meanwhile
            return cast(_Entry, _cache[key])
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


def _is_unit_scaled(unit_count: float, building_type: str) -> bool:
    """True when the building's electricity is one dwelling's multiplied by its unit count (D7)."""
    return building_type in MF_BUILDING_TYPES and not unit_count <= 1.0  # so a NaN count still spoils the load loudly


def _scale_series(s: pd.Series, unit_count: float, building_type: str) -> pd.Series:
    return s * unit_count if _is_unit_scaled(unit_count, building_type) else s


def hourly_sum(s: pd.Series) -> pd.Series:
    """Sum an interval-start-labelled series by clock hour (the engine's one hourly rule)."""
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
    if not _is_unit_scaled(unit_count, building_type):
        return df
    return df.assign(**{elec_col: _scale_series(df[elec_col], unit_count, building_type)})


def resample_to_hourly(df: pd.DataFrame, elec_col: str) -> pd.Series:
    """Resample a full-year sub-hourly frame to hourly sums, after ``align_interval_stamps`` (same rule as the
    engine path: an end-stamped frame is relabelled by interval start; one that fits neither convention raises)."""
    index, _ = align_interval_stamps(pd.DatetimeIndex(pd.to_datetime(df[TIMESTAMP_COL])), "frame")
    s = df[elec_col].set_axis(index)
    return hourly_sum(s)


def _get_unit_multiplier(
    selection: BuildingSelection,
    resstock_chars: pd.DataFrame,
) -> float:
    """Look up the multifamily unit count for a building, defaulting to 1.0."""
    if selection.unit_multiplier != 1.0:
        return selection.unit_multiplier  # already resolved by caller

    if selection.source != "resstock":
        return 1.0

    from microgrid.community_load.synthetic.multifamily import parse_unit_count

    match = resstock_chars.loc[
        resstock_chars["bldg_id"] == selection.bldg_id,
        "in.geometry_building_number_units_mf",
    ].values
    units = parse_unit_count(match[0], selection.bldg_id) if len(match) > 0 else None
    return 1.0 if units is None else units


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
    if selection.donor_ids:
        hourly, quarter_hourly, stamps_found = _sum_donors(selection, data_dirs, cfg, elec_col)
    else:
        path = _resolve_parquet_path(selection.bldg_id, selection.source, data_dirs, cfg.data.upgrade, cfg.data.state)
        needed = _load_needed_columns(str(path), elec_col)

        index = needed.index()  # a fresh index object with its own copy of the stamps, owned by this profile
        raw = pd.Series(needed.values, index=index, name=elec_col, copy=False)  # read-only values, never returned
        scaled = _scale_series(raw, selection.unit_multiplier, building_type)

        hourly = hourly_sum(scaled)  # new values and a new index built by resample
        quarter_hourly = (
            pd.Series(scaled.to_numpy(dtype="float64", copy=True), index=index, name=elec_col)
            if _is_15_minute(needed)
            else None
        )
        stamps_found = {f"{selection.source}/{selection.bldg_id}": needed.interval_stamp}
    annual_kwh = float(hourly.sum())

    return PerturbedProfile(
        bldg_id=selection.bldg_id,
        category=selection.category,
        source=selection.source,
        hourly_kwh=hourly,
        original_annual_kwh=annual_kwh,
        perturbed_annual_kwh=annual_kwh,
        perturbation_log={},
        kwh_15min=quarter_hourly,
        interval_stamps=stamps_found,
    )


@dataclass(frozen=True)
class EndUseChange:
    """What the end-use factors do to one building (``load_end_use_change``)."""

    change: pd.Series | None  # kWh to add per source interval (interval start), unit count included; None = no column
    groups: tuple[str, ...]  # configured groups the file has columns for
    has_end_uses: bool  # the file has at least one electric end-use column of any kind
    unrecognised: tuple[str, ...]  # end-use names the column table does not know (left unscaled)
    path: str


def load_end_use_change(
    selection: BuildingSelection,
    data_dirs: dict[str, Path],
    cfg: ScenarioConfig,
    factors: Mapping[str, float],
    building_type: str = "",
) -> EndUseChange:
    """The change in one building's electricity when each group in ``factors`` is multiplied by its factor.

    Per interval: sum over groups of (factor - 1) x (sum of the group's electric end-use columns), which is the sum
    of (scaled - original) over those columns, times the unit count exactly when ``load_and_scale_profile`` multiplied
    the total by it (never for a commercial building). The product's own column table applies (``end_uses``). Not
    defined for a sampled multifamily building (``donor_ids``), which the engine never scales.
    """
    building = f"{selection.source}/{selection.bldg_id}"
    if selection.donor_ids:
        raise ValueError(f"building {building}: sampled multifamily is never scaled")
    path = str(_resolve_parquet_path(selection.bldg_id, selection.source, data_dirs, cfg.data.upgrade, cfg.data.state))
    entry = _load_end_use_sums(path, selection.source, tuple(g for g in END_USE_GROUPS if g in factors), building)
    change: pd.Series | None = None
    if entry.sums:
        index = _load_needed_columns(path, _get_electricity_col(selection.source)).index()
        values = np.zeros(len(index))
        for group, total in entry.sums.items():
            values += (factors[group] - 1.0) * total
        change = _scale_series(pd.Series(values, index=index), selection.unit_multiplier, building_type)
    return EndUseChange(change, tuple(entry.sums), entry.has_end_uses, entry.unrecognised, path)


def _sum_donors(
    selection: BuildingSelection, data_dirs: dict[str, Path], cfg: ScenarioConfig, elec_col: str
) -> tuple[pd.Series, pd.Series | None, dict[str, str]]:
    """Sampled multifamily building: the sum of its donor units' 15-minute kWh (no unit multiplier), then hourly.

    Every donor goes through the bounded cache; the sum is a new float64 array, so no cached array is touched.
    Donors must share exactly the same (aligned) time stamps; otherwise ValueError (no silent union).
    """
    first: _Needed | None = None
    total: np.ndarray | None = None
    found: dict[str, str] = {}
    for donor in selection.donor_ids:
        path = _resolve_parquet_path(donor, selection.source, data_dirs, cfg.data.upgrade, cfg.data.state)
        unit = _load_needed_columns(str(path), elec_col)
        found[f"{selection.source}/{donor}"] = unit.interval_stamp
        if first is None or total is None:
            first, total = unit, unit.values.astype("float64", copy=True)
            continue
        if unit.tz != first.tz or not np.array_equal(unit.stamps, first.stamps):
            raise ValueError(
                f"Cannot add donor unit {donor} to building {selection.source}/{selection.bldg_id}: time indexes "
                f"differ from donor unit {selection.donor_ids[0]} ({unit.stamps[0]}..{unit.stamps[-1]}, "
                f"n={len(unit.stamps)} vs {first.stamps[0]}..{first.stamps[-1]}, n={len(first.stamps)})"
            )
        total += unit.values
    assert first is not None and total is not None
    summed = pd.Series(total, index=first.index(), name=elec_col)
    hourly = hourly_sum(summed)
    return hourly, (summed if _is_15_minute(first) else None), found


_QUARTER = np.timedelta64(15, "m")


def _is_15_minute(entry: _Needed) -> bool:
    """True when the file's step is exactly 15 minutes (the only step that gives a 15-minute series)."""
    return len(entry.stamps) > 1 and entry.stamps[1] - entry.stamps[0] == _QUARTER
