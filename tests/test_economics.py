"""Tariff bills and DER cash flows, checked against hand calculations.

Every rate and cost below is an ILLUSTRATIVE test number, not a real tariff, quote or incentive.
Load series follow the trunk convention: naive local-standard stamps at interval START, values are the
average kW over the interval (so kWh = kW x interval hours).
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.der.base import DERResult
from microgrid.economics import (
    Costs,
    Finance,
    Tariff,
    TouPeriod,
    compute_bill,
    evaluate_der,
    irr,
    kw_from_interval_kwh,
    npv,
    payback_years,
    tariff_prices,
)

IDX = pd.date_range("2018-01-01", periods=8760, freq="h")


def flat(kw, idx=IDX):
    return pd.Series(float(kw), index=idx)


# -- bills: hand calculations -----------------------------------------------------------------------------


def test_flat_energy_bill_by_hand():
    """10 kW for 8760 h = 87,600 kWh x $0.10 = $8,760; plus 12 months x $5 fixed = $60."""
    b = compute_bill(flat(10), Tariff(energy_rate=0.10, fixed_monthly=5.0))
    assert b.energy == pytest.approx(8760.0)
    assert b.total == pytest.approx(8760.0 + 60.0)
    assert len(b.monthly) == 12 and b.demand == 0
    assert b.interval_hours == 1.0 and b.partial_months == ()
    assert b.import_kwh == pytest.approx(87_600.0) and b.export_kwh == 0.0


def test_demand_charge_uses_each_months_peak():
    load = flat(10)
    load[(IDX.month == 1) & (IDX.day == 3) & (IDX.hour == 18)] = 50.0
    load[(IDX.month == 7) & (IDX.day == 9) & (IDX.hour == 15)] = 30.0
    b = compute_bill(load, Tariff(energy_rate=0.0, demand_rate=12.0))
    m = b.monthly
    assert m.loc[pd.Period("2018-01", "M"), "demand"] == 600
    assert m.loc[pd.Period("2018-07", "M"), "demand"] == 360
    assert m.loc[pd.Period("2018-03", "M"), "demand"] == 120


def test_fifteen_minute_series_energy_and_demand_by_hand():
    """One day at 15 minutes: 10 kW flat except one quarter-hour at 40 kW.

    Energy = (95 x 10 + 1 x 40) kW x 0.25 h = 247.5 kWh.  Demand = 40 kW (the 15-minute peak), not 4 x 40
    (treating kW as kWh per interval) and not 17.5 (the hourly average of 40, 10, 10, 10).
    """
    idx = pd.date_range("2018-03-05", periods=96, freq="15min")
    load = flat(10, idx)
    load.iloc[70] = 40.0
    b = compute_bill(load, Tariff(energy_rate=0.10, demand_rate=10.0))
    assert b.interval_hours == 0.25
    assert b.import_kwh == pytest.approx(247.5)
    assert b.energy == pytest.approx(24.75)
    assert b.demand == pytest.approx(400.0)


def test_same_energy_at_hourly_and_fifteen_minute_resolution():
    hourly = flat(7.0, pd.date_range("2018-05-01", periods=48, freq="h"))
    quarter = flat(7.0, pd.date_range("2018-05-01", periods=192, freq="15min"))
    t = Tariff(energy_rate=0.2, demand_rate=3.0, fixed_monthly=1.0)
    assert compute_bill(hourly, t).total == pytest.approx(compute_bill(quarter, t).total)


def test_explicit_interval_must_agree_with_the_index():
    idx = pd.date_range("2018-03-05", periods=8, freq="15min")
    with pytest.raises(ValueError, match="interval"):
        compute_bill(flat(1, idx), Tariff(0.1), interval_hours=1.0)
    one = pd.Series([4.0], index=pd.DatetimeIndex(["2018-03-05 10:00"]))
    with pytest.raises(ValueError, match="interval_hours"):
        compute_bill(one, Tariff(0.1))
    assert compute_bill(one, Tariff(0.1), interval_hours=0.25).energy == pytest.approx(0.1)


def test_leap_year_february_and_month_boundaries():
    idx = pd.date_range("2020-01-01", periods=8784, freq="h")
    load = flat(1.0, idx)
    load[pd.Timestamp("2020-02-29 12:00")] = 90.0  # leap day belongs to February
    load[pd.Timestamp("2020-01-31 23:00")] = 70.0  # last interval of January
    load[pd.Timestamp("2020-03-01 00:00")] = 80.0  # first interval of March (interval-start stamps)
    b = compute_bill(load, Tariff(energy_rate=0.0, demand_rate=1.0))
    m = b.monthly
    assert len(m) == 12 and b.partial_months == ()
    assert m.loc[pd.Period("2020-01", "M"), "demand"] == 70
    assert m.loc[pd.Period("2020-02", "M"), "demand"] == 90
    assert m.loc[pd.Period("2020-03", "M"), "demand"] == 80


def test_same_month_in_different_years_is_billed_separately():
    idx = pd.date_range("2018-12-01", "2019-02-28 23:00", freq="h")
    load = flat(1.0, idx)
    load[pd.Timestamp("2019-01-10 10:00")] = 5.0
    b = compute_bill(load, Tariff(0.0, demand_rate=1.0, fixed_monthly=2.0))
    assert list(b.monthly.index.astype(str)) == ["2018-12", "2019-01", "2019-02"]
    assert b.demand == pytest.approx(1 + 5 + 1) and b.monthly["fixed"].sum() == 6


def test_partial_year_bills_only_the_months_present_and_flags_partial_months():
    idx = pd.date_range("2018-01-20", "2018-02-28 23:00", freq="h")
    b = compute_bill(flat(1.0, idx), Tariff(0.1, fixed_monthly=10.0))
    assert len(b.monthly) == 2
    assert b.partial_months == ("2018-01",)  # January is only 12 of 31 days
    assert b.monthly["fixed"].sum() == 20.0  # full fixed charge per billed month, stated in the docstring


# -- time of use ---------------------------------------------------------------------------------------


def test_tou_first_match_wins_and_months_weekdays_apply():
    t = Tariff(
        energy_rate=0.10,
        tou=(TouPeriod(0.30, hours=(17, 18, 19), months=(6, 7, 8), weekdays_only=True), TouPeriod(0.99, hours=(17,))),
    )
    r = t.rates(IDX)
    summer_wd = (IDX.month == 7) & (IDX.day_of_week < 5) & (IDX.hour == 18)
    assert (r[summer_wd] == 0.30).all()
    assert (r[(IDX.month == 7) & (IDX.day_of_week >= 5) & (IDX.hour == 18)] == 0.10).all()  # weekend
    assert (r[(IDX.month == 1) & (IDX.hour == 17)] == 0.99).all()  # second period, winter
    assert (r[(IDX.month == 7) & (IDX.day_of_week < 5) & (IDX.hour == 17)] == 0.30).all()  # first match wins


def test_tou_window_wrapping_midnight():
    t = Tariff(0.10, tou=(TouPeriod(0.05, hours=(22, 23, 0, 1)),))
    r = t.rates(IDX)
    assert (r[IDX.hour.isin([22, 23, 0, 1])] == 0.05).all()
    assert (r[IDX.hour.isin([2, 21])] == 0.10).all()


def test_tou_hour_of_a_fifteen_minute_interval_is_its_start_hour():
    idx = pd.date_range("2018-03-05 16:00", periods=8, freq="15min")  # 16:00 .. 17:45
    r = Tariff(0.10, tou=(TouPeriod(0.40, hours=(17,)),)).rates(idx)
    assert list(r) == [0.10] * 4 + [0.40] * 4


# -- exports -------------------------------------------------------------------------------------------


def test_exports_credited_at_retail_by_default_and_at_export_rate_when_given():
    net = flat(0.0)
    net[IDX.hour == 12] = -4.0
    exported = 4.0 * 365
    assert compute_bill(net, Tariff(energy_rate=0.2)).energy == pytest.approx(-0.2 * exported)
    assert compute_bill(net, Tariff(energy_rate=0.2, export_rate=0.05)).energy == pytest.approx(-0.05 * exported)
    b = compute_bill(net, Tariff(energy_rate=0.2, demand_rate=10))
    assert b.demand == 0 and b.export_kwh == pytest.approx(exported)  # exports never create demand


def test_tariff_prices_bridge_gives_series_on_the_index():
    idx = pd.date_range("2018-03-05", periods=24, freq="h")
    t = Tariff(0.1, demand_rate=4.0, tou=(TouPeriod(0.3, hours=(18,)),))
    imp, exp, dem = tariff_prices(t, idx)
    assert imp.index.equals(idx) and exp.index.equals(idx) and dem == 4.0
    assert (exp == imp).all()  # retail export credit when export_rate is None
    _, exp2, _ = tariff_prices(Tariff(0.1, export_rate=0.03), idx)
    assert (exp2 == 0.03).all()


# -- refusals ------------------------------------------------------------------------------------------


def test_tariff_validation():
    with pytest.raises(ValueError, match="negative"):
        Tariff(energy_rate=-0.1)
    with pytest.raises(ValueError, match="negative"):
        Tariff(0.1, tou=(TouPeriod(-0.2, hours=(1,)),))
    with pytest.raises(ValueError, match="negative"):
        Tariff(0.1, export_rate=-0.01)
    with pytest.raises(ValueError, match="finite"):
        Tariff(float("nan"))
    with pytest.raises(ValueError, match="finite"):
        Tariff(0.1, demand_rate=float("inf"))
    with pytest.raises(ValueError, match="hours"):
        Tariff(0.1, tou=(TouPeriod(0.2, hours=(24,)),))
    with pytest.raises(ValueError, match="hours"):
        Tariff(0.1, tou=(TouPeriod(0.2, hours=()),))
    with pytest.raises(ValueError, match="months"):
        Tariff(0.1, tou=(TouPeriod(0.2, hours=(1,), months=(13,)),))
    with pytest.raises(ValueError, match="months"):
        Tariff(0.1, tou=(TouPeriod(0.2, hours=(1,), months=()),))


@pytest.mark.parametrize(
    "series, match",
    [
        (pd.Series([1.0, 2.0]), "DatetimeIndex"),
        (pd.Series([], index=pd.DatetimeIndex([]), dtype=float), "empty"),
        (pd.Series([1.0, np.nan], index=pd.date_range("2018-01-01", periods=2, freq="h")), "finite"),
        (pd.Series([1.0, np.inf], index=pd.date_range("2018-01-01", periods=2, freq="h")), "finite"),
        (pd.Series([1.0, 2.0], index=pd.date_range("2018-01-01", periods=2, freq="h", tz="UTC")), "naive"),
        (
            pd.Series(
                [1.0, 2.0, 3.0], index=pd.DatetimeIndex(["2018-01-01 00:00", "2018-01-01 01:00", "2018-01-01 03:00"])
            ),
            "regular",
        ),
        (pd.Series([1.0, 2.0], index=pd.DatetimeIndex(["2018-01-01 01:00", "2018-01-01 00:00"])), "increasing"),
        (pd.Series([1.0, 2.0], index=pd.DatetimeIndex(["2018-01-01 01:00", "2018-01-01 01:00"])), "increasing"),
        (pd.Series([1.0, 2.0], index=pd.date_range("2018-01-01", periods=2, freq="2h")), "divide one hour"),
        (pd.Series([1.0, 2.0], index=pd.date_range("2018-01-01 00:10", periods=2, freq="15min")), "aligned"),
    ],
)
def test_compute_bill_refuses_bad_series(series, match):
    with pytest.raises(ValueError, match=match):
        compute_bill(series, Tariff(0.1))


# -- finance --------------------------------------------------------------------------------------------


def test_npv_irr_payback_match_textbook_values():
    cf = np.array([-1000.0, 400.0, 400.0, 400.0])
    assert npv(0.1, cf) == pytest.approx(-1000 + 400 / 1.1 + 400 / 1.21 + 400 / 1.331)
    assert irr(cf) == pytest.approx(0.0970, abs=1e-4)
    assert payback_years(cf) == pytest.approx(2.5)
    assert irr(np.array([-1.0, -1.0])) is None and payback_years(np.array([-1.0, 0.1])) is None
    assert payback_years(np.array([0.0, 1.0])) == 0.0


def test_npv_refuses_non_finite_input():
    with pytest.raises(ValueError, match="finite"):
        npv(0.1, np.array([-1.0, np.nan]))
    with pytest.raises(ValueError, match="rate"):
        npv(-1.0, np.array([-1.0, 2.0]))


def _pv_result(kw_dc, cut_kw):
    """PV result: `cut_kw` off the load every hour; sized `kw_dc` for capex."""
    return DERResult("pv", -flat(cut_kw), {"kind": "pv", "installed_kw_dc": kw_dc})


def _bat_result(kw, kwh):
    return DERResult("bat", flat(0.0), {"kind": "battery", "kw": kw, "kwh": kwh})


def test_evaluate_der_capex_and_savings_by_hand():
    """DER cuts 2 kW all year: 17,520 kWh x $0.10 = $1,752/yr; year-1 flow = 1752 - 100 O&M."""
    base, net = flat(10), flat(8)
    ev = evaluate_der(
        base,
        net,
        [_pv_result(20, 2.0), _bat_result(5, 10)],
        Tariff(energy_rate=0.10),
        Costs(pv_per_kw_dc=2000, battery_per_kwh=500, battery_per_kw=100, om_per_year=100),
        Finance(discount_rate=0.05, years=3, degradation=0.0),
    )
    assert ev.capex == pytest.approx(20 * 2000 + 10 * 500 + 5 * 100)
    assert ev.annual_savings_year1 == pytest.approx(1752.0)
    assert ev.cash_flows[1] == pytest.approx(1752 - 100) and len(ev.cash_flows) == 4
    assert ev.npv == pytest.approx(npv(0.05, np.array(ev.cash_flows)))


def test_escalation_degradation_incentive_and_validation():
    base, net = flat(10), flat(8)
    kw = dict(tariff=Tariff(0.10), costs=Costs(1000, 0))
    a = evaluate_der(
        base, net, [_pv_result(10, 2.0)], finance=Finance(0.0, 3, tariff_escalation=0.1, degradation=0.0), **kw
    )
    assert a.cash_flows[3] == pytest.approx(1752 * 1.21)
    b = evaluate_der(base, net, [_pv_result(10, 2.0)], finance=Finance(0.0, 3, degradation=0.1), **kw)
    assert b.cash_flows[3] == pytest.approx(1752 * 0.81)
    c = evaluate_der(base, net, [_pv_result(10, 2.0)], finance=Finance(0.0, 3, upfront_incentive=4000), **kw)
    assert c.capex == 6000
    big = evaluate_der(base, net, [_pv_result(10, 2.0)], finance=Finance(0.0, 3, upfront_incentive=1e9), **kw)
    assert big.capex == 0
    with pytest.raises(ValueError, match="years"):
        Finance(0.05, years=0)
    with pytest.raises(ValueError, match="degradation"):
        Finance(0.05, degradation=1.0)
    with pytest.raises(ValueError, match="finite"):
        Finance(float("nan"))
    with pytest.raises(ValueError, match="negative"):
        Costs(pv_per_kw_dc=-1, battery_per_kwh=0)
    with pytest.raises(ValueError, match="negative"):
        Finance(0.05, upfront_incentive=-5)


def test_evaluate_der_refuses_partial_years_and_mismatched_series():
    half = pd.date_range("2018-01-01", periods=24 * 100, freq="h")
    with pytest.raises(ValueError, match="one full year"):
        evaluate_der(flat(10, half), flat(8, half), [], Tariff(0.1), Costs(0, 0), Finance(0.05))
    with pytest.raises(ValueError, match="same index"):
        evaluate_der(flat(10), flat(8, IDX + pd.Timedelta(hours=1)), [], Tariff(0.1), Costs(0, 0), Finance(0.05))


def test_evaluate_der_refuses_empty_inconsistent_and_unsized_results():
    base, net = flat(10), flat(8)
    args = (Tariff(0.1), Costs(1000, 500), Finance(0.05))
    with pytest.raises(ValueError, match="at least one"):
        evaluate_der(base, net, [], *args)
    with pytest.raises(ValueError, match="base_kw plus"):
        evaluate_der(base, net, [_pv_result(10, 1.0)], *args)  # PV cuts 1 kW but net is 2 kW lower
    with pytest.raises(ValueError, match="kind"):
        evaluate_der(base, net, [DERResult("x", -flat(2), {"kwh": 10.0})], *args)  # a kwh key alone is not a battery
    with pytest.raises(ValueError, match="kind"):
        evaluate_der(base, net, [DERResult("ev", -flat(2), {"kind": "ev", "kwh": 10.0})], *args)
    with pytest.raises(ValueError, match="installed_kw_dc"):
        evaluate_der(base, net, [DERResult("pv", -flat(2), {"kind": "pv"})], *args)
    with pytest.raises(ValueError, match="kwh"):
        evaluate_der(base, net, [DERResult("b", -flat(2), {"kind": "battery", "kw": 2.0})], *args)


def test_evaluation_carries_a_perfect_foresight_field():
    base, net = flat(10), flat(8)
    plain = evaluate_der(base, net, [_pv_result(10, 2.0)], Tariff(0.1), Costs(1000, 0), Finance(0.05, 3))
    assert plain.perfect_foresight is False
    lp = DERResult("b", -flat(2), {"kind": "battery", "kw": 2.0, "kwh": 10.0, "perfect_foresight": True})
    ev = evaluate_der(base, net, [lp], Tariff(0.1), Costs(1000, 0), Finance(0.05, 3))
    assert ev.perfect_foresight is True and any("upper bound" in n for n in ev.notes)


@pytest.mark.parametrize(
    "flows, want",
    [
        ([-10.0, 5.0, 10.0], 1.5),
        ([-10.0, 20.0, -30.0], None),  # turns positive, then ends negative: never stays paid back
        ([-10.0, 20.0, -15.0, 10.0], 2.5),  # last turn to non-negative is between years 2 and 3
        ([0.0, 1.0], 0.0),  # no net outlay and never below zero
        ([0.0, -100.0, -100.0], None),
        ([0.0, 0.0], None),  # nothing gained or lost
    ],
)
def test_payback_cases(flows, want):
    got = payback_years(np.array(flows))
    assert got == (None if want is None else pytest.approx(want))


@pytest.mark.parametrize("function", [irr, payback_years])
def test_irr_and_payback_refuse_non_finite(function):
    with pytest.raises(ValueError, match="finite"):
        function(np.array([-1.0, np.inf]))


@pytest.mark.parametrize(
    "kwargs",
    [{"hours": (16.0,)}, {"hours": (True,)}, {"hours": ("16",)}, {"months": (6.0,)}, {"weekdays_only": 1}],
)
def test_tou_fields_must_be_whole_numbers_and_bool(kwargs):
    with pytest.raises(ValueError):
        Tariff(0.1, tou=(TouPeriod(**({"rate": 0.5, "hours": (16,)} | kwargs)),))


def test_tou_accepts_numpy_integers():
    assert Tariff(0.1, tou=(TouPeriod(0.5, hours=(np.int64(16),), months=(np.int32(6),)),)).tou


@pytest.mark.parametrize("years", [2.5, True, "3"])
def test_finance_years_must_be_a_positive_whole_number(years):
    with pytest.raises(ValueError, match="years"):
        Finance(0.05, years=years)


@pytest.mark.parametrize("values", [["1.0", "2.0"], [True, False]])
def test_non_numeric_load_is_refused(values):
    s = pd.Series(values, index=pd.date_range("2018-01-01", periods=2, freq="h"))
    with pytest.raises(ValueError, match="numeric"):
        compute_bill(s, Tariff(0.1))


def test_kw_from_interval_kwh_reads_the_step():
    """2.5 kWh in each 15 minutes is 10 kW average; 7 kWh in an hour is 7 kW."""
    q = pd.Series(2.5, index=pd.date_range("2018-01-01", periods=8, freq="15min"))
    assert (kw_from_interval_kwh(q) == 10.0).all() and kw_from_interval_kwh(q).index.equals(q.index)
    h = pd.Series(7.0, index=pd.date_range("2018-01-01", periods=3, freq="h"))
    assert (kw_from_interval_kwh(h) == 7.0).all()
    with pytest.raises(ValueError, match="regular"):
        kw_from_interval_kwh(q.drop(q.index[2]))
