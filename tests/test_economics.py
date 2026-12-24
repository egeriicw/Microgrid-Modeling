"""Tariff bills and DER cash flows, checked against hand calculations."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.der.base import DERResult
from microgrid.economics import Costs, Finance, Tariff, TouPeriod, compute_bill, evaluate_der, irr, npv, payback_years

IDX = pd.date_range("2018-01-01", periods=8760, freq="h")


def flat(kw):
    return pd.Series(float(kw), index=IDX)


def test_flat_energy_bill_by_hand():
    b = compute_bill(flat(10), Tariff(energy_rate=0.10, fixed_monthly=5.0))
    assert b.energy == pytest.approx(10 * 8760 * 0.10)
    assert b.total == pytest.approx(10 * 8760 * 0.10 + 60.0)
    assert len(b.monthly) == 12 and b.demand == 0


def test_demand_charge_uses_each_months_peak():
    load = flat(10)
    load[(IDX.month == 1) & (IDX.day == 3) & (IDX.hour == 18)] = 50.0
    load[(IDX.month == 7) & (IDX.day == 9) & (IDX.hour == 15)] = 30.0
    b = compute_bill(load, Tariff(energy_rate=0.0, demand_rate=12.0))
    assert b.monthly.loc[1, "demand"] == 600 and b.monthly.loc[7, "demand"] == 360 and b.monthly.loc[3, "demand"] == 120


def test_tou_first_match_wins_and_months_weekdays_apply():
    t = Tariff(energy_rate=0.10, tou=(TouPeriod(0.30, hours=(17, 18, 19), months=(6, 7, 8), weekdays_only=True),
                                     TouPeriod(0.99, hours=(17,))))
    r = t.rates(IDX)
    summer_wd = (IDX.month == 7) & (IDX.day_of_week < 5) & (IDX.hour == 18)
    assert (r[summer_wd] == 0.30).all()
    assert (r[(IDX.month == 7) & (IDX.day_of_week >= 5) & (IDX.hour == 18)] == 0.10).all()    # weekend
    assert (r[(IDX.month == 1) & (IDX.hour == 17)] == 0.99).all()                            # second period, winter
    assert (r[(IDX.month == 7) & (IDX.day_of_week < 5) & (IDX.hour == 17)] == 0.30).all()     # first match wins


def test_exports_credited_at_retail_by_default_and_at_export_rate_when_given():
    net = flat(0.0)
    net[IDX.hour == 12] = -4.0                       # 365 kWh/yr... x4 exported
    exported = 4.0 * 365
    assert compute_bill(net, Tariff(energy_rate=0.2)).energy == pytest.approx(-0.2 * exported)
    assert compute_bill(net, Tariff(energy_rate=0.2, export_rate=0.05)).energy == pytest.approx(-0.05 * exported)
    assert compute_bill(net, Tariff(energy_rate=0.2, demand_rate=10)).demand == 0           # exports never create demand


def test_tariff_validation():
    with pytest.raises(ValueError, match="negative"):
        Tariff(energy_rate=-0.1)
    with pytest.raises(ValueError, match="hours"):
        Tariff(0.1, tou=(TouPeriod(0.2, hours=(24,)),))
    with pytest.raises(ValueError, match="months"):
        Tariff(0.1, tou=(TouPeriod(0.2, hours=(1,), months=(13,)),))
    with pytest.raises(ValueError, match="DatetimeIndex"):
        compute_bill(pd.Series([1.0, 2.0]), Tariff(0.1))


# -- finance --------------------------------------------------------------------------------------------

def test_npv_irr_payback_match_textbook_values():
    cf = np.array([-1000.0, 400.0, 400.0, 400.0])
    assert npv(0.1, cf) == pytest.approx(-1000 + 400 / 1.1 + 400 / 1.21 + 400 / 1.331)
    assert irr(cf) == pytest.approx(0.0970, abs=1e-4)
    assert payback_years(cf) == pytest.approx(2.5)
    assert irr(np.array([-1.0, -1.0])) is None and payback_years(np.array([-1.0, 0.1])) is None
    assert payback_years(np.array([0.0, 1.0])) == 0.0


def _pv_result(kw):
    return DERResult("pv", -flat(kw / 10), {"installed_kw_dc": kw})


def _bat_result(kw, kwh):
    return DERResult("bat", flat(0.0), {"kw": kw, "kwh": kwh})


def test_evaluate_der_capex_and_savings_by_hand():
    base, net = flat(10), flat(8)                         # DER cuts 2 kW all year
    tariff = Tariff(energy_rate=0.10)
    ev = evaluate_der(base, net, [_pv_result(20), _bat_result(5, 10)], tariff,
                      Costs(pv_per_kw_dc=2000, battery_per_kwh=500, battery_per_kw=100, om_per_year=100),
                      Finance(discount_rate=0.05, years=3, degradation=0.0))
    assert ev.capex == pytest.approx(20 * 2000 + 10 * 500 + 5 * 100)
    assert ev.annual_savings_year1 == pytest.approx(2 * 8760 * 0.10)
    assert ev.cash_flows[1] == pytest.approx(1752 - 100) and len(ev.cash_flows) == 4
    assert ev.npv == pytest.approx(npv(0.05, np.array(ev.cash_flows)))


def test_escalation_degradation_incentive_and_validation():
    base, net = flat(10), flat(8)
    kw = dict(tariff=Tariff(0.10), costs=Costs(1000, 0))
    a = evaluate_der(base, net, [_pv_result(10)], finance=Finance(0.0, 3, tariff_escalation=0.1, degradation=0.0), **kw)
    assert a.cash_flows[3] == pytest.approx(1752 * 1.21)
    b = evaluate_der(base, net, [_pv_result(10)], finance=Finance(0.0, 3, degradation=0.1), **kw)
    assert b.cash_flows[3] == pytest.approx(1752 * 0.81)
    c = evaluate_der(base, net, [_pv_result(10)], finance=Finance(0.0, 3, upfront_incentive=4000), **kw)
    assert c.capex == 6000 and evaluate_der(base, net, [_pv_result(10)], finance=Finance(0.0, 3, upfront_incentive=1e9), **kw).capex == 0
    with pytest.raises(ValueError, match="years"):
        Finance(0.05, years=0)
    assert any("15-minute" in n for n in a.notes)
