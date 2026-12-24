"""Electric bills from an interval (hourly or 15-minute) net-load series.

All rates are inputs. This module ships NO real utility tariff: copy rates from the customer's actual schedule.

Input convention (see `microgrid.dispatch.series`): naive local-standard stamps at interval start; each value is the
average net kW over the interval (negative = export). With interval length dt hours:

  energy   each interval's import kWh (kW x dt) pays that interval's rate; export kWh is credited at `export_rate`,
           or at the interval's own retail rate if `export_rate` is None (net billing). This is NOT monthly net
           metering with banked credits.
  demand   demand_rate ($/kW-month) x the month's highest interval-average import kW. A 15-minute series therefore
           bills 15-minute demand; an hourly series bills hourly demand, which understates a 15-minute peak.
  fixed    fixed_monthly for every calendar month present, including a partial month (listed in `Bill.partial_months`).
  months   calendar months by year and month of each interval's start stamp (leap days fall in February).

Time-of-use windows are lists of clock hours (0-23) of the interval start, so a window may wrap midnight, e.g.
hours=(22, 23, 0, 1). Optional months and a weekdays-only flag; holidays are NOT modelled. Stamps are local STANDARD
time: a utility window defined in daylight-saving clock time is one hour off in summer unless the caller shifts it.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

from microgrid.dispatch.battery_lp import OptimalBattery
from microgrid.dispatch.series import billing_months, finite_values
from microgrid.dispatch.series import interval_hours as _infer_interval


def _check_rate(name: str, v: float) -> None:
    if not math.isfinite(v):
        raise ValueError(f"{name} must be finite, got {v}.")
    if v < 0:
        raise ValueError(f"{name} cannot be negative, got {v}.")


@dataclass(frozen=True)
class TouPeriod:
    """A rate ($/kWh) for given clock hours (0-23) and, optionally, months (1-12) and weekdays only."""

    rate: float
    hours: tuple[int, ...]
    months: tuple[int, ...] | None = None
    weekdays_only: bool = False

    def __post_init__(self) -> None:
        _check_rate("TouPeriod.rate", self.rate)
        if not _whole_numbers_in(self.hours, 0, 23):
            raise ValueError(f"TouPeriod.hours must be a non-empty set of whole hours 0-23, got {self.hours!r}.")
        if self.months is not None and not _whole_numbers_in(self.months, 1, 12):
            raise ValueError(
                f"TouPeriod.months must be None or a non-empty set of whole months 1-12, got {self.months!r}."
            )
        if not isinstance(self.weekdays_only, (bool, np.bool_)):
            raise ValueError(f"TouPeriod.weekdays_only must be True or False, got {self.weekdays_only!r}.")


def _whole_numbers_in(values: object, lo: int, hi: int) -> bool:
    """A non-empty tuple or list of integers (not booleans, not floats) within [lo, hi]."""
    if not isinstance(values, (tuple, list)) or not values:
        return False
    return all(
        isinstance(v, (int, np.integer)) and not isinstance(v, (bool, np.bool_)) and lo <= v <= hi for v in values
    )


@dataclass(frozen=True)
class Tariff:
    energy_rate: float  # $/kWh when no TOU period matches
    demand_rate: float = 0.0  # $/kW-month on the monthly peak interval import
    fixed_monthly: float = 0.0  # $/month
    export_rate: float | None = None  # $/kWh credited for exports; None = the interval's retail rate
    tou: tuple[TouPeriod, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        _check_rate("energy_rate", self.energy_rate)
        _check_rate("demand_rate", self.demand_rate)
        _check_rate("fixed_monthly", self.fixed_monthly)
        if self.export_rate is not None:
            _check_rate("export_rate", self.export_rate)
        for p in self.tou:
            if not isinstance(p, TouPeriod):
                raise ValueError(f"Tariff.tou must hold TouPeriod objects, got {type(p).__name__}.")

    def rates(self, index: pd.DatetimeIndex) -> pd.Series:
        """$/kWh for every interval start stamp. The FIRST matching TOU period wins."""
        out = np.full(len(index), float(self.energy_rate))
        done = np.zeros(len(index), dtype=bool)
        for p in self.tou:
            m = np.asarray(index.hour.isin(p.hours))
            if p.months is not None:
                m &= np.asarray(index.month.isin(p.months))
            if p.weekdays_only:
                m &= np.asarray(index.day_of_week < 5)
            m &= ~done
            out[m] = p.rate
            done |= m
        return pd.Series(out, index=index, dtype=float)


@dataclass(frozen=True)
class Bill:
    """Monthly bill. `monthly` has columns energy, demand, fixed, total ($), indexed by calendar month (Period)."""

    monthly: pd.DataFrame
    interval_hours: float
    import_kwh: float
    export_kwh: float
    partial_months: tuple[str, ...]  # months with fewer intervals than the calendar month holds

    @property
    def total(self) -> float:
        return float(self.monthly["total"].sum())

    @property
    def energy(self) -> float:
        return float(self.monthly["energy"].sum())

    @property
    def demand(self) -> float:
        return float(self.monthly["demand"].sum())

    @property
    def fixed(self) -> float:
        return float(self.monthly["fixed"].sum())


def compute_bill(net_kw: pd.Series, tariff: Tariff, *, interval_hours: float | None = None) -> Bill:
    """Bill for an interval net-load series. INPUT IS AVERAGE kW PER INTERVAL (negative = export), not kWh.

    A caller holding energy per interval (for example the load engine's `kwh_15min`, kWh per 15 minutes) must
    convert first: `kw_from_interval_kwh(series)` (here: divide by 0.25). The engine's `hourly_kwh` is kWh per
    hour, which already equals average kW.

    The interval length is inferred from the index (pass `interval_hours` only for a one-stamp series, or as a
    check). NaN or infinite values, empty, irregular, unsorted or time-zone-aware series are refused.
    """
    dt = _infer_interval(net_kw.index, interval_hours=interval_hours, what="net_kw")
    idx = net_kw.index
    assert isinstance(idx, pd.DatetimeIndex)
    v = finite_values(net_kw, "net_kw")
    rate = tariff.rates(idx).to_numpy()
    imp, exp = np.clip(v, 0, None), np.clip(-v, 0, None)
    credit = rate if tariff.export_rate is None else np.full(len(v), float(tariff.export_rate))
    months = billing_months(idx)
    frame = pd.DataFrame({"energy": dt * (imp * rate - exp * credit), "imp": imp, "month": months})
    g = frame.groupby("month", sort=True)
    df = pd.DataFrame({"energy": g["energy"].sum(), "demand": g["imp"].max() * tariff.demand_rate})
    df["fixed"] = float(tariff.fixed_monthly)
    df["total"] = df["energy"] + df["demand"] + df["fixed"]
    df.index.name = "month"
    counts = g.size()
    per_hour = round(1 / dt)
    partial = tuple(str(p) for p, n in counts.items() if n < p.days_in_month * 24 * per_hour)  # type: ignore[attr-defined]
    return Bill(df, dt, float(imp.sum() * dt), float(exp.sum() * dt), partial)


def tariff_prices(tariff: Tariff, index: pd.DatetimeIndex) -> tuple[pd.Series, pd.Series, float]:
    """(import $/kWh, export $/kWh, demand $/kW-month) on `index`, for a dispatch model."""
    rate = tariff.rates(index)
    exp = rate.copy() if tariff.export_rate is None else pd.Series(float(tariff.export_rate), index=index)
    return rate, exp, float(tariff.demand_rate)


def optimal_battery(
    kw: float,
    kwh: float,
    tariff: Tariff,
    index: pd.DatetimeIndex,
    *,
    round_trip_efficiency: float = 0.90,
    initial_soc_fraction: float = 0.5,
    name: str = "battery-optimal",
) -> OptimalBattery:
    """A bill-minimising `OptimalBattery` for this tariff. PERFECT FORESIGHT: its savings are an upper bound.

    Fixed charges do not depend on dispatch, so the LP objective equals `compute_bill(...).energy + .demand`.
    """
    imp, exp, dem = tariff_prices(tariff, index)
    return OptimalBattery(kw, kwh, imp, exp, dem, round_trip_efficiency, initial_soc_fraction, name)
