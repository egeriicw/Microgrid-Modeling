"""Cash flows for a DER investment: NPV, IRR and payback. Every cost and rate is an input; none ships.

Conventions: year 0 holds the capital cost (net of an upfront incentive, floored at zero), undiscounted. Year t
(1..N) holds S x (1 + tariff_escalation)^(t-1) x (1 - degradation)^(t-1) - O&M x (1 + om_escalation)^(t-1), where S
is the bill saving of one representative year, so year 1 is neither escalated nor degraded. Degradation scales the
saving whatever its sign (a negative saving shrinks too). Year t is discounted by (1 + discount_rate)^t. Payback is
simple (undiscounted), interpolated within a year; there is no discounted payback. Not modelled:
replacements, tax credits, financing, changes in tariff structure. If the DER results come from a perfect-foresight
dispatch, the savings are an upper bound.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

import numpy as np
import pandas as pd

from microgrid.der.base import DERResult
from microgrid.economics.tariff import Tariff, compute_bill


def _check(name: str, v: float, *, nonneg: bool = False) -> None:
    if not math.isfinite(v):
        raise ValueError(f"{name} must be finite, got {v}.")
    if nonneg and v < 0:
        raise ValueError(f"{name} cannot be negative, got {v}.")


@dataclass(frozen=True)
class Costs:
    """Installed and running costs. No defaults for capital costs: take them from quotes or a cost source."""

    pv_per_kw_dc: float  # $/kW-DC installed
    battery_per_kwh: float  # $/kWh installed
    battery_per_kw: float = 0.0  # $/kW installed (power-related cost)
    om_per_year: float = 0.0  # $ per year, all assets (year-1 dollars)

    def __post_init__(self) -> None:
        for k in ("pv_per_kw_dc", "battery_per_kwh", "battery_per_kw", "om_per_year"):
            _check(k, getattr(self, k), nonneg=True)


@dataclass(frozen=True)
class Finance:
    discount_rate: float
    years: int = 25
    tariff_escalation: float = 0.0  # yearly growth in the bill savings
    om_escalation: float = 0.0
    degradation: float = 0.005  # yearly loss of DER benefit (fraction)
    upfront_incentive: float = 0.0  # $ off the capex (e.g. a rebate); tax credits are not modelled

    def __post_init__(self) -> None:
        for k in ("discount_rate", "tariff_escalation", "om_escalation", "degradation", "upfront_incentive"):
            _check(k, getattr(self, k))
        if not isinstance(self.years, (int, np.integer)) or isinstance(self.years, (bool, np.bool_)) or self.years < 1:
            raise ValueError(f"years must be a positive whole number, got {self.years!r}.")
        if self.discount_rate <= -1:
            raise ValueError("discount_rate must be above -100%.")
        if self.tariff_escalation <= -1 or self.om_escalation <= -1:
            raise ValueError("escalation rates must be above -100%.")
        if not 0 <= self.degradation < 1:
            raise ValueError("degradation must be in [0, 1).")
        if self.upfront_incentive < 0:
            raise ValueError("upfront_incentive cannot be negative.")


def npv(rate: float, cash_flows: np.ndarray) -> float:
    """Net present value; cash_flows[0] is year 0 (not discounted)."""
    cf = np.asarray(cash_flows, dtype=float)
    if not np.isfinite(cf).all() or not math.isfinite(rate):
        raise ValueError("npv needs finite cash flows and rate.")
    if rate <= -1:
        raise ValueError("discount rate must be above -100%.")
    return float(sum(c / (1 + rate) ** t for t, c in enumerate(cf)))


def irr(cash_flows: np.ndarray) -> float | None:
    """Internal rate of return by bisection on [-99 %, 1000 %]; None when no sign change brackets a root.

    With several sign changes there can be several IRRs; this returns one of them.
    """
    cf = _finite_flows(cash_flows)
    if not (cf.min() < 0 < cf.max()):
        return None
    lo, hi = -0.99, 10.0
    if npv(lo, cf) * npv(hi, cf) > 0:
        return None
    for _ in range(200):
        mid = (lo + hi) / 2
        lo, hi = (mid, hi) if npv(lo, cf) * npv(mid, cf) > 0 else (lo, mid)
    return (lo + hi) / 2


def payback_years(cash_flows: np.ndarray) -> float | None:
    """Simple payback: years until the cumulative (undiscounted) cash flow turns non-negative FOR GOOD.

    The answer is interpolated within the year of the last turn from negative to non-negative. None when the
    cumulative flow ends negative, and None when it never goes below zero but never rises above it either (nothing
    gained). 0.0 means there was no net outlay: the cumulative flow is never negative and at some point positive.
    """
    cum = np.cumsum(_finite_flows(cash_flows))
    negative = np.flatnonzero(cum < 0)
    if len(negative) == 0:
        return 0.0 if (cum > 0).any() else None
    k = int(negative[-1])
    if k == len(cum) - 1:
        return None
    return float(k + (-cum[k]) / (cum[k + 1] - cum[k]))


def _finite_flows(cash_flows: np.ndarray) -> np.ndarray:
    cf = np.asarray(cash_flows, dtype=float)
    if cf.ndim != 1 or len(cf) == 0 or not np.isfinite(cf).all():
        raise ValueError("cash flows must be a non-empty 1-D array of finite numbers.")
    return cf


@dataclass(frozen=True)
class Evaluation:
    capex: float
    bill_before: float
    bill_after: float
    annual_savings_year1: float
    npv: float
    irr: float | None
    payback_years: float | None
    cash_flows: tuple[float, ...]
    notes: tuple[str, ...]
    perfect_foresight: bool  # True if any DER result came from a perfect-foresight dispatch: savings are an upper bound


def evaluate_der(
    base_kw: pd.Series,
    net_kw: pd.Series,
    der_results: list[DERResult],
    tariff: Tariff,
    costs: Costs,
    finance: Finance,
) -> Evaluation:
    """Value of the DER set: bill without them (base_kw) vs with them (net_kw), over `finance.years`.

    Both series must share one index covering one full year, meaning 12 complete consecutive months (any start
    month), because the year-1 saving is read straight from the two bills. `net_kw` must equal `base_kw` plus the
    DER results' `net_kw` (to 1e-6 kW). Each result must name its kind in `metadata["kind"]`:
    "pv" (sized by `installed_kw_dc`) or "battery" (sized by `kwh` and `kw`). Anything else is refused rather
    than costed at zero.
    """
    if not base_kw.index.equals(net_kw.index):
        raise ValueError("base_kw and net_kw must have the same index.")
    before, after = compute_bill(base_kw, tariff), compute_bill(net_kw, tariff)
    if len(before.monthly) != 12 or before.partial_months:
        raise ValueError(
            f"evaluate_der needs one full year of intervals (12 complete consecutive months); got "
            f"{len(before.monthly)} months, partial: {list(before.partial_months)}."
        )
    if not der_results:
        raise ValueError("evaluate_der needs at least one DER result (their sizes set the capital cost).")
    implied = base_kw.to_numpy(dtype=float).copy()
    for r in der_results:
        if not r.net_kw.index.equals(base_kw.index):
            raise ValueError(f"DER result '{r.name}' must have the same index as base_kw.")
        implied += r.net_kw.to_numpy(dtype=float)
    if not np.allclose(implied, net_kw.to_numpy(dtype=float), rtol=0.0, atol=1e-6):
        raise ValueError("net_kw must equal base_kw plus the DER results' net_kw (difference above 1e-6 kW).")
    capex = 0.0
    perfect_foresight = False
    for r in der_results:
        md = r.metadata
        kind = md.get("kind")
        if kind == "pv":
            capex += costs.pv_per_kw_dc * _size(r, "installed_kw_dc")
        elif kind == "battery":
            capex += costs.battery_per_kwh * _size(r, "kwh") + costs.battery_per_kw * _size(r, "kw")
        else:
            raise ValueError(
                f"DER result '{r.name}' has metadata kind={kind!r}; evaluate_der costs only 'pv' and 'battery'."
            )
        perfect_foresight |= bool(md.get("perfect_foresight", False))
    capex = max(capex - finance.upfront_incentive, 0.0)
    y1 = before.total - after.total
    flows = [-capex]
    for t in range(1, finance.years + 1):
        saving = y1 * (1 + finance.tariff_escalation) ** (t - 1) * (1 - finance.degradation) ** (t - 1)
        flows.append(saving - costs.om_per_year * (1 + finance.om_escalation) ** (t - 1))
    cf = np.array(flows)
    notes = [
        f"demand billed on {before.interval_hours:g}-hour intervals; hourly data understates 15-minute demand peaks",
        "one representative year repeated; no replacement, tax credits or financing",
    ]
    if perfect_foresight:
        notes.append("battery dispatch has perfect foresight: savings are an upper bound")
    return Evaluation(
        capex=capex,
        bill_before=before.total,
        bill_after=after.total,
        annual_savings_year1=y1,
        npv=npv(finance.discount_rate, cf),
        irr=irr(cf),
        payback_years=payback_years(cf),
        cash_flows=tuple(float(x) for x in cf),
        notes=tuple(notes),
        perfect_foresight=perfect_foresight,
    )


def _size(r: DERResult, key: str) -> float:
    if key not in r.metadata:
        raise ValueError(f"DER result '{r.name}' ({r.metadata.get('kind')}) has no '{key}' in its metadata.")
    v = float(r.metadata[key])  # type: ignore[arg-type]
    _check(f"{r.name} {key}", v, nonneg=True)
    return v
