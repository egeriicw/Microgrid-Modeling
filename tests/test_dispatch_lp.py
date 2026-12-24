"""LP battery dispatch: hand-solvable cases, physical invariants, and agreement with the bill model."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.core.types import LoadResult
from microgrid.der.battery import Battery
from microgrid.der.placement import Placement
from microgrid.dispatch import OptimalBattery, solve_battery
from microgrid.economics import Tariff, TouPeriod, compute_bill, optimal_battery
from microgrid.geo.types import Neighborhood, Structure, UseClass
from microgrid.study import Study

NB = Neighborhood("t", ((0, 0), (1, 0), (1, 1)), (Structure("S", UseClass.RESIDENTIAL_MF, 100.0, (0.5, 0.5)),))


def day_idx(days=2):
    return pd.date_range("2018-03-01", periods=24 * days, freq="h")


def two_price(idx, low=0.10, high=0.30):
    return pd.Series(np.where(idx.hour < 12, low, high), index=idx)


def test_arbitrage_matches_hand_calculation_lossless():
    idx = day_idx(2)
    load = pd.Series(10.0, index=idx)
    batt, info = solve_battery(load, kw=5, kwh=20, import_price=two_price(idx), export_price=0.0,
                               round_trip_efficiency=1.0, initial_soc_fraction=0.0)
    base = float((load * two_price(idx)).sum())
    assert base - info["objective"] == pytest.approx(2 * 20 * (0.30 - 0.10))      # 20 kWh/day x $0.20 spread x 2 days
    assert (batt.abs() <= 5 + 1e-7).all()


def test_round_trip_losses_reduce_the_arbitrage_by_hand():
    idx = day_idx(1)
    load = pd.Series(10.0, index=idx)
    _, info = solve_battery(load, kw=100, kwh=20, import_price=two_price(idx), export_price=0.0,
                            round_trip_efficiency=0.81, initial_soc_fraction=0.0)
    eta = 0.9
    charge_kwh = 20 / eta                          # grid energy to fill 20 kWh
    delivered = 20 * eta
    base = float((load * two_price(idx)).sum())
    assert base - info["objective"] == pytest.approx(delivered * 0.30 - charge_kwh * 0.10, rel=1e-6)


def test_no_price_spread_means_no_cycling():
    idx = day_idx(2)
    load = pd.Series(10.0, index=idx)
    batt, _ = solve_battery(load, 5, 20, pd.Series(0.15, index=idx), 0.0, initial_soc_fraction=0.0)
    assert batt.abs().max() < 1e-6                 # losses make any cycle a net loss


def test_demand_charge_peak_shaving_within_power_and_energy_limits():
    idx = pd.date_range("2018-03-01", periods=72, freq="h")
    load = pd.Series(10.0, index=idx); load.iloc[40] = 50.0
    for kw, kwh, expect in [(20, 100, 30.0), (100, 5, 45.0), (10, 100, 40.0)]:
        batt, _ = solve_battery(load, kw, kwh, pd.Series(0.0, index=idx), 0.0, demand_rate=10.0,
                                round_trip_efficiency=1.0, initial_soc_fraction=1.0)
        assert float((load + batt).max()) == pytest.approx(expect, abs=1e-6)     # power- or energy-limited


def test_soc_stays_in_bounds_and_battery_never_creates_energy():
    rng = np.random.default_rng(0)
    idx = pd.date_range("2018-01-01", periods=24 * 20, freq="h")
    load = pd.Series(20 + 15 * rng.random(len(idx)), index=idx)
    price = pd.Series(0.1 + 0.2 * rng.random(len(idx)), index=idx)
    kwh, eff = 40.0, 0.85
    batt, info = solve_battery(load, 15, kwh, price, 0.05, demand_rate=5.0, round_trip_efficiency=eff, initial_soc_fraction=0.5)
    eta = np.sqrt(eff)
    soc = 20.0 + np.concatenate([[0], np.cumsum(np.where(batt > 0, eta * batt, batt / eta))])
    assert soc.min() >= -1e-6 and soc.max() <= kwh + 1e-6
    assert soc[-1] >= 20.0 - 1e-6                  # ends at least as full as it started
    assert np.allclose(soc, info["soc_kwh"], atol=1e-5)
    assert (batt[batt < 0].sum() * -1) <= (batt[batt > 0].sum() * eff) + 20.0 + 1e-6      # out <= in x efficiency + initial charge


def test_lp_objective_equals_the_bill_model_and_beats_the_heuristic_battery():
    idx = pd.date_range("2018-01-01", periods=24 * 59, freq="h")                 # Jan + Feb: demand charges per month
    rng = np.random.default_rng(1)
    base = 30 + 10 * np.sin((idx.hour - 6) / 24 * 2 * np.pi) + 5 * rng.random(len(idx))
    load = pd.Series(base, index=idx)
    tariff = Tariff(energy_rate=0.10, demand_rate=12.0, fixed_monthly=0.0, export_rate=0.04,
                    tou=(TouPeriod(0.28, hours=(17, 18, 19, 20)),))
    pl = [Placement("battery", structure_id="S", kw=20, kwh=60)]
    lp = optimal_battery(pl, tariff, idx)
    res = lp.simulate(NB, LoadResult(load, "x"))
    bill_lp = compute_bill(load + res.net_kw, tariff)
    assert res.metadata["lp_objective"] == pytest.approx(bill_lp.energy + bill_lp.demand, rel=1e-6)
    heur = Battery(pl).simulate(NB, LoadResult(load, "x"))
    bill_heur = compute_bill(load + heur.net_kw, tariff).total
    assert bill_lp.total <= bill_heur + 1e-6 < compute_bill(load, tariff).total + 1e-6
    assert bill_lp.total < compute_bill(load, tariff).total


def test_errors_and_study_integration():
    idx = day_idx(1)
    with pytest.raises(ValueError, match="positive"):
        solve_battery(pd.Series(1.0, index=idx), 0, 10, pd.Series(0.1, index=idx), 0.0)
    with pytest.raises(ValueError, match="DatetimeIndex"):
        solve_battery(pd.Series([1.0, 2.0]), 1, 1, pd.Series([0.1, 0.1]), 0.0)
    with pytest.raises(ValueError, match="cover every"):
        solve_battery(pd.Series(1.0, index=idx), 1, 1, pd.Series(0.1, index=idx[:5]), 0.0)
    with pytest.raises(ValueError, match="unknown structure"):
        OptimalBattery([Placement("battery", structure_id="zz", kw=1, kwh=1)], pd.Series(0.1, index=idx), 0.0).simulate(
            NB, LoadResult(pd.Series(1.0, index=idx), "x"))

    class Src:
        def profile(self, n):
            return LoadResult(pd.Series(10.0, index=idx), "flat")

    battery = OptimalBattery([Placement("battery", structure_id="S", kw=5, kwh=20)], two_price(idx), 0.0,
                             round_trip_efficiency=1.0, initial_soc_fraction=0.0)
    out = Study(NB, Src(), [battery]).run()
    assert out.der[0].metadata["note"].startswith("perfect-foresight")
    assert (out.net_load_kw.index == idx).all()
