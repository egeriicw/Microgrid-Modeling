"""QA (independent): battery dispatch checked against other formulations and a physical replay.

Prices are illustrative. Nothing here trusts the solver's own objective or state-of-charge output.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest
from scipy.optimize import linprog

from microgrid.core.types import LoadResult
from microgrid.der.base import DERResult
from microgrid.dispatch import OptimalBattery, solve_battery
from microgrid.economics import Tariff, compute_bill, optimal_battery
from microgrid.geo.types import Neighborhood, Structure, UseClass
from microgrid.study import Study


def bill(net, pi, pe, months, demand, dt):
    cost = sum(dt * x * (p if x > 0 else e) for x, p, e in zip(net, pi, pe, strict=True))
    return cost + demand * sum(max([0.0, *net[months == m]]) for m in np.unique(months))


def epigraph_minimum(load, pi, pe, months, demand, dt, kw, kwh, s0, rte):
    """Minimum bill with state of charge as the only decision. No charge/discharge pair exists here, so the answer
    is that of a physical battery: grid power is max(load + ds/(dt eta), load + ds eta/dt), and cost is convex in it."""
    eta, n = np.sqrt(rte), len(load)
    labels = np.unique(months)
    width = n + 1 + n + len(labels)  # soc, cost, peak
    rows, rhs = [], []
    for t in range(n):
        for slope in (1 / (dt * eta), eta / dt):
            for price in (pi[t], pe[t]):
                r = np.zeros(width)
                r[t + 1], r[t], r[n + 1 + t] = dt * price * slope, -dt * price * slope, -1
                rows.append(r)
                rhs.append(-dt * price * load[t])
            r = np.zeros(width)
            r[t + 1], r[t], r[2 * n + 1 + int(np.flatnonzero(labels == months[t])[0])] = slope, -slope, -1
            rows.append(r)
            rhs.append(-load[t])
        up = np.zeros(width)
        up[t + 1], up[t] = 1, -1
        rows += [up, -up]
        rhs += [dt * eta * kw, dt * kw / eta]
    c = np.r_[np.zeros(n + 1), np.ones(n), np.full(len(labels), demand)]
    bounds = [(s0, s0), *[(0, kwh)] * (n - 1), (s0, kwh), *[(None, None)] * n, *[(0, None)] * len(labels)]
    res = linprog(c, A_ub=np.array(rows), b_ub=rhs, bounds=bounds)
    assert res.status == 0
    return res.fun


def replay(battery_kw, s0, rte, dt):
    """State of charge a real battery would have after following `battery_kw` alone."""
    eta, soc = np.sqrt(rte), [s0]
    for b in battery_kw:
        soc.append(soc[-1] + dt * (eta * b if b > 0 else b / eta))
    return np.array(soc)


@pytest.mark.parametrize("seed", range(60))
def test_minimum_bill_and_feasibility_against_an_independent_formulation(seed):
    g = np.random.default_rng(seed)
    n, dt = int(g.integers(6, 25)), (1.0, 0.25)[seed % 2]
    idx = pd.date_range("2018-02-28 21:00", periods=n, freq=pd.Timedelta(hours=dt))
    load = g.normal(5, 20, n)
    pi = g.uniform(0.02, 0.5, n)
    pe = pi * float(g.choice([0.2, 0.7, 1.0]))
    kw, kwh = float(g.choice([1, 8, 500])), float(g.choice([1, 15, 900]))
    frac, rte, demand = float(g.choice([0, 0.5, 1])), float(g.choice([0.6, 0.9, 1.0])), float(g.choice([0, 3, 15]))
    r = solve_battery(
        pd.Series(load, index=idx), kw, kwh, pd.Series(pi, index=idx), pd.Series(pe, index=idx), demand, rte, frac
    )
    b, months = r.battery_kw.to_numpy(), np.array([(t.year, t.month) for t in idx]) @ [100, 1]
    own = bill(load + b, pi, pe, months, demand, dt)
    best = epigraph_minimum(load, pi, pe, months, demand, dt, kw, kwh, frac * kwh, rte)
    assert own == pytest.approx(best, abs=1e-5, rel=1e-6)
    assert r.objective == pytest.approx(own, abs=1e-5, rel=1e-6)
    soc = replay(b, frac * kwh, rte, dt)
    assert np.abs(b).max() <= kw + 1e-6
    assert soc.min() >= -1e-6 and soc.max() <= kwh + 1e-6 and soc[-1] >= frac * kwh - 1e-6
    np.testing.assert_allclose(r.soc_kwh, soc, atol=1e-5)


@pytest.mark.parametrize("seed", range(8))
def test_lossless_minimum_equals_exhaustive_search_on_integers(seed):
    """Whole-number data, no losses and no demand charge: the optimum sits on whole kWh, so searching them is exact."""
    g = np.random.default_rng(100 + seed)
    n, kw, kwh, s0 = 10, 3, 8, int(g.choice([0, 4, 8]))
    load, pi = g.integers(-6, 9, n), g.integers(1, 9, n) / 20
    pe = pi / 2
    best = {s0: 0.0}
    for t in range(n):
        step: dict[int, float] = {}
        for s, cost in best.items():
            for b in range(max(-kw, -s), min(kw, kwh - s) + 1):
                x = load[t] + b
                step[s + b] = min(step.get(s + b, np.inf), cost + x * (pi[t] if x > 0 else pe[t]))
        best = step
    idx = pd.date_range("2018-05-01", periods=n, freq="h")
    r = solve_battery(
        pd.Series(load, index=idx), kw, kwh, pd.Series(pi, index=idx), pd.Series(pe, index=idx), 0.0, 1.0, s0 / kwh
    )
    assert r.objective == pytest.approx(min(c for s, c in best.items() if s >= s0), abs=1e-7)


def test_dispatch_is_physically_possible_when_energy_is_free():
    """Where the import price is zero, wasting energy costs nothing, so the LP may charge and discharge at once.
    Only the net power is returned; following it must still keep a real battery within its capacity."""
    worst = 0.0
    for seed in range(120):
        g = np.random.default_rng(seed)
        idx = pd.date_range("2018-06-01", periods=12, freq="h")
        load = pd.Series(g.normal(0, 20, 12).round(), index=idx)
        price = pd.Series(g.choice([0.0, 0.1, 0.3], 12), index=idx)
        r = solve_battery(load, 50, 20, price, price, 0.0, 0.8, 0.5)
        soc = replay(r.battery_kw, 10.0, 0.8, 1.0)
        worst = max(worst, soc.max() - 20, -soc.min())
    assert worst < 1e-5, f"following battery_kw overshoots a 20 kWh battery by {worst:.1f} kWh"


NB = Neighborhood("t", ((0, 0), (1, 0), (1, 1)), (Structure("S", UseClass.RESIDENTIAL_MF, 100.0, (0.5, 0.5)),))


class Fixed:
    name = "pv"

    def __init__(self, series):
        self.series = series

    def profile(self, neighborhood):
        return LoadResult(self.series, "t")

    def simulate(self, neighborhood, load):
        return DERResult("pv", self.series, {"installed_kw_dc": 30.0})


def test_study_battery_is_optimal_or_refused_when_other_ders_change_the_net_load():
    """`OptimalBattery` promises the minimum bill and labels its saving an upper bound. In a Study with PV it sees
    only the gross load, so the promise fails unless the PV is taken into account (or the combination is refused)."""
    idx = pd.date_range("2018-06-01", periods=72, freq="h")
    load = pd.Series(10.0, index=idx)
    pv = pd.Series(np.where((idx.hour >= 9) & (idx.hour < 16), -25.0, 0.0), index=idx)
    tariff = Tariff(0.2, export_rate=0.02)
    best = solve_battery(load + pv, 10, 40, 0.2, 0.02).objective
    battery = optimal_battery(10, 40, tariff, idx)
    try:
        net = Study(NB, Fixed(load), [Fixed(pv), battery]).run().net_load_kw
    except (ValueError, NotImplementedError):
        return
    assert compute_bill(net, tariff).total == pytest.approx(best, rel=1e-6)


def test_degenerate_loads_and_oversized_battery():
    idx = pd.date_range("2018-06-01", periods=48, freq="h")
    zero = solve_battery(pd.Series(0.0, index=idx), 5, 10, 0.2, 0.0, 10.0)
    assert zero.objective == pytest.approx(0, abs=1e-9) and zero.battery_kw.abs().max() < 1e-7
    load = pd.Series(np.arange(48.0), index=idx)
    big = solve_battery(load, 1e5, 1e6, 0.0, 0.0, 2.0, 1.0, 0.5)
    assert big.objective == pytest.approx(2.0 * load.mean(), rel=1e-6)  # perfectly flat net load
    a = OptimalBattery(5, 10, 0.2, 0.1).simulate(NB, LoadResult(load, "t"))
    b = OptimalBattery(5, 10, 0.2, 0.1).simulate(NB, LoadResult(load, "t"))
    pd.testing.assert_series_equal(a.net_kw, b.net_kw, check_exact=True)
    assert a.metadata["perfect_foresight"] is True


def test_negative_import_price_is_refused():
    idx = pd.date_range("2018-06-01", periods=3, freq="h")
    with pytest.raises(ValueError):
        solve_battery(pd.Series(1.0, index=idx), 1, 1, -0.1, 0.0)
