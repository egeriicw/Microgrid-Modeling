"""Electric bills from an hourly net-load profile.

All rates are inputs. This module ships no real utility tariff: copy the rates from the
customer's actual rate schedule. Bills are computed hour by hour:
  energy:   import hours pay the hour's rate; export hours (negative net load) are credited at
            `export_rate`, or at that hour's own rate if `export_rate` is None (net billing at retail).
            This is NOT monthly net-metering with banked credits.
  demand:   demand_rate x the month's highest hourly net kW (hourly data understates 15-minute peaks).
  fixed:    fixed_monthly per month.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import pandas as pd


@dataclass(frozen=True)
class TouPeriod:
    """A rate that applies in given hours (0-23) and, optionally, months (1-12) and weekdays only."""
    rate: float                                  # $/kWh
    hours: tuple[int, ...]
    months: tuple[int, ...] | None = None
    weekdays_only: bool = False


@dataclass(frozen=True)
class Tariff:
    energy_rate: float                           # $/kWh when no TOU period matches
    demand_rate: float = 0.0                     # $/kW-month on the monthly peak net import
    fixed_monthly: float = 0.0                   # $/month
    export_rate: float | None = None             # $/kWh credited for exports; None = the hour's retail rate
    tou: tuple[TouPeriod, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        if min(self.energy_rate, self.demand_rate, self.fixed_monthly) < 0:
            raise ValueError("Tariff charges cannot be negative.")
        for p in self.tou:
            if not p.hours or any(not 0 <= h <= 23 for h in p.hours):
                raise ValueError("TouPeriod.hours must be a non-empty set of hours 0-23.")
            if p.months is not None and any(not 1 <= m <= 12 for m in p.months):
                raise ValueError("TouPeriod.months must be 1-12.")

    def rates(self, index: pd.DatetimeIndex) -> pd.Series:
        """$/kWh for every timestamp. The FIRST matching TOU period wins."""
        out = pd.Series(self.energy_rate, index=index, dtype=float)
        done = pd.Series(False, index=index)
        for p in self.tou:
            m = index.hour.isin(p.hours)
            if p.months is not None:
                m &= index.month.isin(p.months)
            if p.weekdays_only:
                m &= index.day_of_week < 5
            m = pd.Series(m, index=index) & ~done
            out[m] = p.rate
            done |= m
        return out


@dataclass(frozen=True)
class Bill:
    monthly: pd.DataFrame            # columns: energy, demand, fixed, total  (index = month number)

    @property
    def total(self) -> float:
        return float(self.monthly["total"].sum())

    @property
    def energy(self) -> float:
        return float(self.monthly["energy"].sum())

    @property
    def demand(self) -> float:
        return float(self.monthly["demand"].sum())


def compute_bill(net_kw: pd.Series, tariff: Tariff) -> Bill:
    """Bill for hourly net load (kW = kWh per hour; negative = export)."""
    if not isinstance(net_kw.index, pd.DatetimeIndex):
        raise ValueError("net_kw needs a DatetimeIndex.")
    rate = tariff.rates(net_kw.index)
    imp, exp = net_kw.clip(lower=0), (-net_kw).clip(lower=0)
    credit = rate if tariff.export_rate is None else tariff.export_rate
    energy_cost = imp * rate - exp * credit
    month = net_kw.index.month
    df = pd.DataFrame({
        "energy": energy_cost.groupby(month).sum(),
        "demand": imp.groupby(month).max() * tariff.demand_rate,
    })
    df["fixed"] = tariff.fixed_monthly
    df["total"] = df["energy"] + df["demand"] + df["fixed"]
    return Bill(df)


def tariff_prices(tariff: Tariff, index: pd.DatetimeIndex) -> tuple[pd.Series, pd.Series | float, float]:
    """(import price, export price, demand rate) for a dispatch model, from a tariff."""
    rate = tariff.rates(index)
    return rate, (rate if tariff.export_rate is None else tariff.export_rate), tariff.demand_rate


def optimal_battery(placements, tariff: Tariff, index: pd.DatetimeIndex, **kwargs):
    """A bill-minimising `OptimalBattery` for this tariff (perfect foresight)."""
    from microgrid.dispatch import OptimalBattery

    imp, exp, dem = tariff_prices(tariff, index)
    return OptimalBattery(placements, imp, exp, dem, **kwargs)
