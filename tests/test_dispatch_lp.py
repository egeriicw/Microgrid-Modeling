"""LP battery dispatch: hand-solved cases, physical invariants, refusals and agreement with the bill model.

All prices and tariffs here are ILLUSTRATIVE test numbers. Perfect foresight: every result is an upper bound on
what a real controller could save.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.core.types import LoadResult
from microgrid.dispatch import MAX_INTERVALS, BatteryDispatch, OptimalBattery, solve_battery
from microgrid.dispatch import battery_lp as blp
from microgrid.economics import Tariff, TouPeriod, compute_bill, optimal_battery
from microgrid.geo.types import Neighborhood, Structure, UseClass
from microgrid.study import Study

NB = Neighborhood("t", ((0, 0), (1, 0), (1, 1)), (Structure("S", UseClass.RESIDENTIAL_MF, 100.0, (0.5, 0.5)),))


def day_idx(days=2, freq="h"):
    return pd.date_range("2018-03-01", periods=int(days * {"h": 24, "15min": 96}[freq]), freq=freq)


def two_price(idx, low=0.10, high=0.30):
    return pd.Series(np.where(idx.hour < 12, low, high), index=idx)


def energy_cost(load, price, dt=1.0):
    return float((load * price).sum() * dt)


# -- known answers -------------------------------------------------------------------------------------


def test_two_price_day_arbitrage_by_hand_lossless():
    """10 kW flat; $0.10 before noon, $0.30 after; 5 kW / 20 kWh, lossless, starts empty.

    Optimum: fill 20 kWh in the cheap half, empty it in the dear half -> saves 20 x $0.20 = $4.00 per day.
    """
    idx = day_idx(2)
    load = pd.Series(10.0, index=idx)
    d = solve_battery(
        load,
        kw=5,
        kwh=20,
        import_price=two_price(idx),
        export_price=0.0,
        round_trip_efficiency=1.0,
        initial_soc_fraction=0.0,
    )
    assert energy_cost(load, two_price(idx)) - d.objective == pytest.approx(8.0)
    assert (d.battery_kw.abs() <= 5 + 1e-7).all()
    assert d.battery_kw[idx.hour < 12].sum() == pytest.approx(40.0)  # 20 kWh charged per morning
    assert d.battery_kw[idx.hour >= 12].sum() == pytest.approx(-40.0)


def test_same_arbitrage_at_fifteen_minutes_gives_the_same_dollars():
    """Same day at 15-minute steps: energy is kW x 0.25 h, so the saving is still $4.00 per day, not 4x or 1/4."""
    idx = day_idx(2, "15min")
    load = pd.Series(10.0, index=idx)
    d = solve_battery(
        load,
        kw=5,
        kwh=20,
        import_price=two_price(idx),
        export_price=0.0,
        round_trip_efficiency=1.0,
        initial_soc_fraction=0.0,
    )
    assert d.interval_hours == 0.25
    assert energy_cost(load, two_price(idx), 0.25) - d.objective == pytest.approx(8.0)
    assert float(d.soc_kwh.max()) == pytest.approx(20.0)


def test_round_trip_losses_reduce_the_arbitrage_by_hand():
    """RTE 0.81 -> 0.9 each way. Fill 20 kWh: buy 20/0.9 = 22.22 kWh at $0.10; deliver 20 x 0.9 = 18 kWh at $0.30.

    Saving = 18 x 0.30 - 22.22 x 0.10 = 5.40 - 2.222 = $3.178.
    """
    idx = day_idx(1)
    load = pd.Series(10.0, index=idx)
    d = solve_battery(
        load,
        kw=100,
        kwh=20,
        import_price=two_price(idx),
        export_price=0.0,
        round_trip_efficiency=0.81,
        initial_soc_fraction=0.0,
    )
    assert energy_cost(load, two_price(idx)) - d.objective == pytest.approx(18 * 0.30 - 20 / 0.9 * 0.10, rel=1e-6)


def test_peak_shaving_beats_arbitrage_by_hand():
    """Four hours; demand charge $10/kW; 20 kW / 10 kWh lossless, starts empty.

    hour  load  price      Arbitrage only (charge h0-1, discharge h2): saves 10 x $0.40 = $4, peak stays 30.
     0     10   0.10       Peak shaving (charge h0-1, discharge h3): energy cost unchanged (0.10 in, 0.10 out),
     1     10   0.10       peak 30 -> 20 saves $100.  Base = $10 energy + $300 demand = $310; optimum = $210.
     2     10   0.50       Nothing can do better: 10 kWh cannot cover both h2 and h3, and $10/kW >> $0.40/kWh.
     3     30   0.10
    """
    idx = pd.date_range("2018-03-01", periods=4, freq="h")
    load = pd.Series([10.0, 10.0, 10.0, 30.0], index=idx)
    price = pd.Series([0.10, 0.10, 0.50, 0.10], index=idx)
    d = solve_battery(
        load,
        kw=20,
        kwh=10,
        import_price=price,
        export_price=0.0,
        demand_rate=10.0,
        round_trip_efficiency=1.0,
        initial_soc_fraction=0.0,
    )
    assert d.objective == pytest.approx(210.0)
    assert d.battery_kw.iloc[2] == pytest.approx(0.0, abs=1e-7)
    assert d.battery_kw.iloc[3] == pytest.approx(-10.0)
    assert float((load + d.battery_kw).max()) == pytest.approx(20.0)


def test_demand_charge_peak_shaving_within_power_and_energy_limits():
    idx = pd.date_range("2018-03-01", periods=72, freq="h")
    load = pd.Series(10.0, index=idx)
    load.iloc[40] = 50.0
    for kw, kwh, expect in [(20, 100, 30.0), (100, 5, 45.0), (10, 100, 40.0)]:
        d = solve_battery(
            load,
            kw,
            kwh,
            pd.Series(0.0, index=idx),
            0.0,
            demand_rate=10.0,
            round_trip_efficiency=1.0,
            initial_soc_fraction=1.0,
        )
        assert float((load + d.battery_kw).max()) == pytest.approx(expect, abs=1e-6)  # power- or energy-limited


def test_fifteen_minute_demand_is_the_fifteen_minute_peak():
    """A single 15-minute spike of 50 kW over a 10 kW base; 40 kW / 10 kWh battery, full at the start.

    The battery starts full and must END at least full, so whatever it discharges at the spike (interval 50) it
    must buy back in the 45 later intervals, which also counts toward the peak P. Shaving the spike to P takes
    (50 - P) x 0.25 kWh; refilling at (P - 10) kW over 45 x 0.25 h gives 45 (P - 10) >= 50 - P, so
    P = 500 / 46 = 10.8696 kW (needs 39.1 kW < 40 kW and 9.78 kWh < 10 kWh, so neither limit binds).
    If kW were mistaken for kWh per interval (dt = 1) the spike would need 50 - P kWh <= 10, so P = 40 kW.
    """
    idx = day_idx(1, "15min")
    load = pd.Series(10.0, index=idx)
    load.iloc[50] = 50.0
    d = solve_battery(
        load,
        40,
        10,
        pd.Series(0.0, index=idx),
        0.0,
        demand_rate=10.0,
        round_trip_efficiency=1.0,
        initial_soc_fraction=1.0,
    )
    assert float((load + d.battery_kw).max()) == pytest.approx(500 / 46, abs=1e-6)
    assert float(d.soc_kwh.iloc[-1]) >= 10 - 1e-6  # ends full (the SOC path in between is not unique)


def test_monthly_peaks_cross_a_leap_day_month_boundary():
    """Spikes on 29 Feb 2020 23:00 and 1 Mar 2020 00:00 are in different billing months: both are shaved."""
    idx = pd.date_range("2020-02-28", periods=72, freq="h")
    load = pd.Series(10.0, index=idx)
    load[pd.Timestamp("2020-02-29 23:00")] = 30.0
    load[pd.Timestamp("2020-03-01 00:00")] = 30.0
    d = solve_battery(
        load,
        20,
        40,
        pd.Series(0.0, index=idx),
        0.0,
        demand_rate=10.0,
        round_trip_efficiency=1.0,
        initial_soc_fraction=1.0,
    )
    net = load + d.battery_kw
    t = Tariff(0.0, demand_rate=10.0)
    assert compute_bill(net, t).demand == pytest.approx(d.objective)
    assert compute_bill(net, t).demand < compute_bill(load, t).demand
    assert len(compute_bill(net, t).monthly) == 2


# -- invariants ----------------------------------------------------------------------------------------


def test_no_price_spread_means_no_cycling():
    idx = day_idx(2)
    load = pd.Series(10.0, index=idx)
    d = solve_battery(load, 5, 20, pd.Series(0.15, index=idx), 0.0, initial_soc_fraction=0.0)
    assert d.battery_kw.abs().max() < 1e-6  # losses make any cycle a net loss


def test_zero_power_or_zero_energy_equals_the_no_battery_bill_exactly():
    idx = day_idx(3)
    rng = np.random.default_rng(3)
    load = pd.Series(10 + 5 * rng.random(len(idx)), index=idx)
    t = Tariff(0.1, demand_rate=5.0, export_rate=0.02, tou=(TouPeriod(0.3, hours=(18, 19)),))
    imp, exp, dem = (t.rates(idx), 0.02, 5.0)
    base = compute_bill(load, t)
    for kw, kwh in [(0.0, 50.0), (10.0, 0.0), (0.0, 0.0)]:
        d = solve_battery(load, kw, kwh, imp, exp, dem)
        assert (d.battery_kw == 0.0).all()
        after = compute_bill(load + d.battery_kw, t)
        assert after.total == base.total  # exact, not approximate
        assert d.objective == pytest.approx(base.energy + base.demand)


def test_soc_stays_in_bounds_and_start_end_conditions_hold():
    rng = np.random.default_rng(0)
    idx = pd.date_range("2018-01-01", periods=24 * 20, freq="h")
    load = pd.Series(20 + 15 * rng.random(len(idx)), index=idx)
    price = pd.Series(0.1 + 0.2 * rng.random(len(idx)), index=idx)
    kwh, eff = 40.0, 0.85
    d = solve_battery(load, 15, kwh, price, 0.05, demand_rate=5.0, round_trip_efficiency=eff, initial_soc_fraction=0.5)
    soc = d.soc_kwh.to_numpy()
    assert len(soc) == len(idx) + 1
    assert soc.min() >= -1e-6 and soc.max() <= kwh + 1e-6
    assert soc[0] == pytest.approx(20.0) and soc[-1] >= 20.0 - 1e-6  # starts at 50 %, ends at least as full
    eta = np.sqrt(eff)
    rebuilt = 20.0 + np.concatenate(
        [[0], np.cumsum(np.where(d.battery_kw > 0, eta * d.battery_kw, d.battery_kw / eta))]
    )
    assert np.allclose(rebuilt, soc, atol=1e-5)  # no hidden simultaneous charge+discharge
    assert d.simultaneous_kwh < 1e-6


def test_efficiency_one_and_below_one_order_the_savings():
    idx = day_idx(3)
    load = pd.Series(10.0, index=idx)
    p = two_price(idx)
    obj = {
        e: solve_battery(load, 5, 20, p, 0.0, round_trip_efficiency=e, initial_soc_fraction=0.0).objective
        for e in (1.0, 0.9, 0.7)
    }
    assert obj[1.0] < obj[0.9] < obj[0.7] < energy_cost(load, p)


def test_lp_objective_equals_the_bill_model_with_exports_and_tou():
    idx = pd.date_range("2018-01-01", periods=24 * 59, freq="h")  # Jan + Feb: demand charge per month
    rng = np.random.default_rng(1)
    base = 5 + 10 * np.sin((idx.hour - 6) / 24 * 2 * np.pi) + 5 * rng.random(len(idx))  # dips below zero: export
    load = pd.Series(base, index=idx)
    tariff = Tariff(
        energy_rate=0.10,
        demand_rate=12.0,
        fixed_monthly=7.0,
        export_rate=0.04,
        tou=(TouPeriod(0.28, hours=(17, 18, 19, 20)),),
    )
    lp = optimal_battery(20, 60, tariff, idx)
    res = lp.simulate(NB, LoadResult(load, "x"))
    bill_lp = compute_bill(load + res.net_kw, tariff)
    assert (load < 0).any()
    assert res.metadata["lp_objective"] == pytest.approx(bill_lp.energy + bill_lp.demand, rel=1e-7)
    assert bill_lp.total < compute_bill(load, tariff).total
    assert res.metadata["perfect_foresight"] is True


def test_export_credit_equal_to_retail_is_allowed_and_matches_the_bill():
    idx = day_idx(2)
    load = pd.Series(np.where(idx.hour % 12 < 6, -3.0, 6.0), index=idx)
    t = Tariff(0.12, tou=(TouPeriod(0.30, hours=tuple(range(12, 24))),))  # export credited at retail
    imp, exp, dem = t.rates(idx), t.rates(idx), 0.0
    d = solve_battery(load, 5, 20, imp, exp, dem, round_trip_efficiency=0.9)
    assert d.objective == pytest.approx(compute_bill(load + d.battery_kw, t).energy, rel=1e-7)


def test_deterministic():
    rng = np.random.default_rng(5)
    idx = pd.date_range("2018-06-01", periods=24 * 10, freq="h")
    load = pd.Series(20 + 10 * rng.random(len(idx)), index=idx)
    price = pd.Series(0.1 + 0.2 * rng.random(len(idx)), index=idx)
    a = solve_battery(load, 10, 30, price, 0.02, demand_rate=8.0)
    b = solve_battery(load, 10, 30, price, 0.02, demand_rate=8.0)
    assert a.battery_kw.equals(b.battery_kw) and a.objective == b.objective


def test_result_carries_the_perfect_foresight_label():
    idx = day_idx(1)
    d = solve_battery(pd.Series(1.0, index=idx), 1, 1, pd.Series(0.1, index=idx), 0.0)
    assert isinstance(d, BatteryDispatch)
    assert d.perfect_foresight is True and "upper bound" in d.caveat


# -- refusals ------------------------------------------------------------------------------------------


def test_input_refusals():
    idx = day_idx(1)
    one, price = pd.Series(1.0, index=idx), pd.Series(0.1, index=idx)
    with pytest.raises(ValueError, match="negative"):
        solve_battery(one, -1, 10, price, 0.0)
    with pytest.raises(ValueError, match="round_trip_efficiency"):
        solve_battery(one, 1, 10, price, 0.0, round_trip_efficiency=0.0)
    with pytest.raises(ValueError, match="round_trip_efficiency"):
        solve_battery(one, 1, 10, price, 0.0, round_trip_efficiency=1.1)
    with pytest.raises(ValueError, match="initial_soc_fraction"):
        solve_battery(one, 1, 10, price, 0.0, initial_soc_fraction=1.5)
    with pytest.raises(ValueError, match="DatetimeIndex"):
        solve_battery(pd.Series([1.0, 2.0]), 1, 1, pd.Series([0.1, 0.1]), 0.0)
    with pytest.raises(ValueError, match="same index"):
        solve_battery(one, 1, 1, pd.Series(0.1, index=idx[:5]), 0.0)
    with pytest.raises(ValueError, match="finite"):
        solve_battery(one.where(one.index.hour != 3, np.nan), 1, 1, price, 0.0)
    with pytest.raises(ValueError, match="finite"):
        solve_battery(one, 1, 1, price.where(price.index.hour != 3, np.inf), 0.0)
    with pytest.raises(ValueError, match="finite"):
        solve_battery(one, 1, 1, price, 0.0, demand_rate=float("nan"))
    with pytest.raises(ValueError, match="negative"):
        solve_battery(one, 1, 1, price, -0.01)
    with pytest.raises(ValueError, match="export price above"):
        solve_battery(one, 1, 1, price, 0.2)  # cannot be written as an LP; refuse rather than go unbounded
    with pytest.raises(ValueError, match="empty"):
        solve_battery(
            pd.Series([], index=pd.DatetimeIndex([]), dtype=float),
            1,
            1,
            pd.Series([], index=pd.DatetimeIndex([]), dtype=float),
            0.0,
        )


def test_size_limit_refused_with_a_message():
    idx = pd.date_range("2018-01-01", periods=MAX_INTERVALS + 1, freq="15min")
    s = pd.Series(1.0, index=idx)
    with pytest.raises(ValueError, match="at most"):
        solve_battery(s, 1, 1, s * 0.1, 0.0)


def test_solver_failure_is_raised_not_hidden(monkeypatch):
    class Fail:
        status, message, x, fun = 2, "The problem is infeasible.", None, None

    monkeypatch.setattr(blp, "linprog", lambda *a, **k: Fail())
    idx = day_idx(1)
    with pytest.raises(RuntimeError, match="infeasible"):
        solve_battery(pd.Series(1.0, index=idx), 1, 1, pd.Series(0.1, index=idx), 0.0)


def test_study_integration_and_labelled_metadata():
    idx = day_idx(1)

    class Src:
        def profile(self, n):
            return LoadResult(pd.Series(10.0, index=idx), "flat")

    battery = OptimalBattery(5, 20, two_price(idx), 0.0, round_trip_efficiency=1.0, initial_soc_fraction=0.0)
    out = Study(NB, Src(), [battery]).run()
    md = out.der[0].metadata
    assert md["perfect_foresight"] is True and "upper bound" in str(md["note"])
    assert md["kw"] == 5 and md["kwh"] == 20
    assert out.net_load_kw.index.equals(idx)


# -- fix pass: physically followable dispatch, Study refusal -------------------------------------------------


def _replay(charge, discharge, s0, rte, dt):
    eta = np.sqrt(rte)
    return s0 + np.concatenate([[0.0], np.cumsum(dt * (eta * charge - discharge / eta))])


def test_charge_and_discharge_are_returned_and_reproduce_the_soc():
    rng = np.random.default_rng(7)
    idx = pd.date_range("2018-01-01", periods=24 * 5, freq="15min")
    load = pd.Series(10 + 5 * rng.random(len(idx)), index=idx)
    price = pd.Series(0.1 + 0.2 * rng.random(len(idx)), index=idx)
    d = solve_battery(load, 8, 6, price, 0.0, demand_rate=4.0, round_trip_efficiency=0.85, initial_soc_fraction=0.3)
    assert d.charge_kw.index.equals(idx) and d.discharge_kw.index.equals(idx)
    assert (d.charge_kw >= 0).all() and (d.discharge_kw >= 0).all()
    assert np.allclose(d.battery_kw, d.charge_kw - d.discharge_kw, atol=1e-12)
    assert np.allclose(
        _replay(d.charge_kw.to_numpy(), d.discharge_kw.to_numpy(), 1.8, 0.85, 0.25), d.soc_kwh, atol=1e-6
    )


def test_zero_price_ties_are_resolved_into_a_followable_schedule():
    """Free import or a zero export price with surplus makes wasting energy cost nothing; the second pass removes it.

    Only the bill-optimal schedules with the least throughput are returned, so the net power alone replays the SOC.
    """
    for seed in range(40):
        g = np.random.default_rng(seed)
        idx = pd.date_range("2018-06-01", periods=12, freq="h")
        load = pd.Series(g.normal(0, 20, 12).round(), index=idx)
        price = pd.Series(g.choice([0.0, 0.1, 0.3], 12), index=idx)
        d = solve_battery(load, 50, 20, price, price * 0.0, 0.0, 0.8, 0.5)
        assert d.simultaneous_kwh < 1e-6
        net_replay = _replay(
            d.battery_kw.clip(lower=0).to_numpy(), (-d.battery_kw).clip(lower=0).to_numpy(), 10, 0.8, 1
        )
        assert np.allclose(net_replay, d.soc_kwh, atol=1e-6)


def test_simultaneous_use_left_after_the_second_pass_raises(monkeypatch):
    monkeypatch.setattr(blp, "_least_throughput", lambda *a, **k: a[0])  # pretend the second pass changed nothing
    idx = pd.date_range("2018-06-01", periods=12, freq="h")
    found = False
    for seed in range(40):
        g = np.random.default_rng(seed)
        load = pd.Series(g.normal(0, 20, 12).round(), index=idx)
        price = pd.Series(g.choice([0.0, 0.1, 0.3], 12), index=idx)
        try:
            solve_battery(load, 50, 20, price, price, 0.0, 0.8, 0.5)
        except RuntimeError as e:
            assert "simultaneous" in str(e)
            found = True
            break
    assert found, "no tie case found to exercise the guard"


def test_optimal_battery_beside_another_der_is_refused_in_a_study():
    idx = day_idx(1)

    class Src:
        def profile(self, n):
            return LoadResult(pd.Series(10.0, index=idx), "flat")

    class PV:
        name = "pv"

        def simulate(self, n, load):
            from microgrid.der.base import DERResult

            return DERResult("pv", pd.Series(np.where(idx.hour == 12, -5.0, 0.0), index=idx), {})

    battery = OptimalBattery(5, 20, two_price(idx), 0.0)
    with pytest.raises(ValueError, match="gross load"):
        Study(NB, Src(), [PV(), battery]).run()
    Study(NB, Src(), [battery]).run()  # alone it is fine
