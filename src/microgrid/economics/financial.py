"""Cash flows for a DER investment: NPV, IRR and payback. Every cost and rate is an input."""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from microgrid.der.base import DERResult
from microgrid.economics.tariff import Tariff, compute_bill


@dataclass(frozen=True)
class Costs:
    """Installed costs and running costs. No defaults: take them from quotes or a cost source."""
    pv_per_kw_dc: float            # $/kW-DC installed
    battery_per_kwh: float         # $/kWh installed
    battery_per_kw: float = 0.0    # $/kW installed (power-related cost)
    om_per_year: float = 0.0       # $ per year, all assets (year-1 dollars)


@dataclass(frozen=True)
class Finance:
    discount_rate: float
    years: int = 25
    tariff_escalation: float = 0.0     # yearly growth in the bill savings
    om_escalation: float = 0.0
    degradation: float = 0.005         # yearly loss of PV/battery benefit
    upfront_incentive: float = 0.0     # $ off the capex (e.g. a rebate); tax credits are not modelled

    def __post_init__(self) -> None:
        if self.years < 1:
            raise ValueError("years must be at least 1.")
        if self.discount_rate <= -1:
            raise ValueError("discount_rate must be above -100%.")


def npv(rate: float, cash_flows: np.ndarray) -> float:
    return float(sum(cf / (1 + rate) ** t for t, cf in enumerate(cash_flows)))


def irr(cash_flows: np.ndarray) -> float | None:
    """Internal rate of return by bisection; None when the flows never change sign."""
    cf = np.asarray(cash_flows, dtype=float)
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
    """Years until cumulative (undiscounted) cash flow turns non-negative, interpolated; None if never."""
    cum = np.cumsum(cash_flows)
    for t in range(1, len(cum)):
        if cum[t] >= 0 > cum[t - 1]:
            return float(t - 1 + (-cum[t - 1]) / (cum[t] - cum[t - 1]))
    return 0.0 if cum[0] >= 0 else None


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


def evaluate_der(
    base_kw, net_kw, der_results: list[DERResult], tariff: Tariff, costs: Costs, finance: Finance,
) -> Evaluation:
    """Value of the DER set: bill without them (base_kw) vs with them (net_kw), over `finance.years`.

    Capex is read from the DER results' metadata: PV `installed_kw_dc`; battery `kwh` and `kw`.
    One representative year of savings is repeated with escalation and degradation; it does not
    model replacement, tax credits, financing or changes in tariff structure.
    """
    capex = 0.0
    for r in der_results:
        md = r.metadata
        capex += costs.pv_per_kw_dc * float(md.get("installed_kw_dc", 0.0))
        if "kwh" in md:                                   # a battery result
            capex += costs.battery_per_kwh * float(md["kwh"]) + costs.battery_per_kw * float(md.get("kw", 0.0))
    capex = max(capex - finance.upfront_incentive, 0.0)
    before, after = compute_bill(base_kw, tariff).total, compute_bill(net_kw, tariff).total
    y1 = before - after
    flows = [-capex]
    for t in range(1, finance.years + 1):
        saving = y1 * (1 + finance.tariff_escalation) ** (t - 1) * (1 - finance.degradation) ** (t - 1)
        flows.append(saving - costs.om_per_year * (1 + finance.om_escalation) ** (t - 1))
    cf = np.array(flows)
    return Evaluation(
        capex=capex, bill_before=before, bill_after=after, annual_savings_year1=y1,
        npv=npv(finance.discount_rate, cf), irr=irr(cf), payback_years=payback_years(cf),
        cash_flows=tuple(float(x) for x in cf),
        notes=("hourly data understates 15-minute demand peaks",
               "one representative year repeated; no replacement, tax credits or financing"),
    )
