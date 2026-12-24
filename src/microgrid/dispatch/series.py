"""Checks for the interval load and price series used by dispatch and billing.

Convention (matches the trunk load engine): a series is indexed by naive local-standard timestamps at the START of
each interval, and each value is the AVERAGE kW over that interval. Energy in an interval is therefore
kW x interval_hours, and the demand (kW) of an interval is the value itself. A 15-minute series gives 15-minute demand.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

_HOUR = pd.Timedelta(hours=1)


def interval_hours(index: object, *, interval_hours: float | None = None, what: str = "series") -> float:
    """Validate `index` and return its interval length in hours.

    Refuses: non-DatetimeIndex, empty, time-zone-aware, unsorted or duplicated stamps, irregular spacing, a step that
    does not divide one hour (so no interval straddles a month boundary), and stamps not aligned to the step.
    A single-stamp series needs `interval_hours`; when both are known they must agree.
    """
    if not isinstance(index, pd.DatetimeIndex):
        raise ValueError(f"{what} needs a DatetimeIndex.")
    if len(index) == 0:
        raise ValueError(f"{what} is empty; there is nothing to bill or dispatch.")
    if index.tz is not None:
        raise ValueError(
            f"{what} has time-zone-aware stamps ({index.tz}); pass naive local-standard stamps at interval start, "
            "because time-of-use hours are read from the local clock."
        )
    if not index.is_monotonic_increasing or not index.is_unique:
        raise ValueError(f"{what} stamps must be strictly increasing (sorted, no duplicates).")
    if len(index) == 1:
        if interval_hours is None:
            raise ValueError(f"{what} has one stamp, so its interval cannot be inferred; pass interval_hours.")
        step = pd.Timedelta(hours=float(interval_hours))
    else:
        diffs = np.diff(index.to_numpy())  # timedelta64 in the index's own unit (pandas 3 may use us, not ns)
        if not (diffs == diffs[0]).all():
            raise ValueError(f"{what} must be regular (one constant interval); found gaps or mixed steps.")
        step = pd.Timedelta(diffs[0])
        if interval_hours is not None and not np.isclose(step / _HOUR, float(interval_hours)):
            raise ValueError(f"{what} interval is {step / _HOUR} h but interval_hours={interval_hours} was given.")
    if step <= pd.Timedelta(0) or _HOUR % step != pd.Timedelta(0):
        raise ValueError(f"{what} interval {step} must divide one hour evenly (for example 15 min, 30 min, 1 h).")
    if not (index.floor(step) == index).all():
        raise ValueError(f"{what} stamps must be aligned to the {step} interval (interval-start stamps).")
    return float(step / _HOUR)


def finite_values(s: pd.Series, what: str) -> np.ndarray:
    """The values as float, refusing non-numeric (strings, booleans), NaN and infinity."""
    if not pd.api.types.is_numeric_dtype(s.dtype) or pd.api.types.is_bool_dtype(s.dtype):
        raise ValueError(f"{what} must be numeric (got dtype {s.dtype}).")
    v = s.to_numpy(dtype=float)
    if not np.isfinite(v).all():
        raise ValueError(f"{what} must be finite (found {int((~np.isfinite(v)).sum())} NaN or infinite values).")
    return v


def billing_months(index: pd.DatetimeIndex) -> pd.PeriodIndex:
    """Calendar month (year and month) of each interval, from its start stamp."""
    return index.to_period("M")


def kw_from_interval_kwh(kwh: pd.Series) -> pd.Series:
    """Average kW per interval from energy per interval (kWh), using the step read from the stamps.

    For example the load engine's `kwh_15min` (kWh per 15 minutes) becomes kW = kWh / 0.25. Irregular, unsorted,
    time-zone-aware or non-finite input is refused, as for bills and dispatch.
    """
    dt = interval_hours(kwh.index, what="kwh")
    return pd.Series(finite_values(kwh, "kwh") / dt, index=kwh.index, name=kwh.name)
