"""Financial models: tariff bills and DER cash flows. All rates and costs are inputs; none ships."""

from microgrid.dispatch.series import kw_from_interval_kwh
from microgrid.economics.financial import Costs, Evaluation, Finance, evaluate_der, irr, npv, payback_years
from microgrid.economics.tariff import (
    Bill,
    Tariff,
    TouPeriod,
    compute_bill,
    optimal_battery,
    tariff_prices,
)

__all__ = [
    "Bill",
    "Costs",
    "Evaluation",
    "Finance",
    "Tariff",
    "TouPeriod",
    "compute_bill",
    "evaluate_der",
    "irr",
    "kw_from_interval_kwh",
    "npv",
    "optimal_battery",
    "payback_years",
    "tariff_prices",
]
