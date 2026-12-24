"""Bill-minimising battery dispatch as a linear programme, with PERFECT FORESIGHT.

The whole load and price series is known in advance, so the result is an UPPER BOUND on what a battery of this size
could save; a real controller working from forecasts will save less. Every result says so (`perfect_foresight`).

Units: load in average kW per interval (interval-start stamps, see `microgrid.dispatch.series`), prices in $/kWh,
demand rate in $/kW per billing month, battery power in kW, energy in kWh, dt = interval length in hours.

Variables per interval t: charge c_t, discharge d_t (kW, battery side of the meter), grid import i_t and export e_t
(kW), state of charge s_t (kWh, t = 0..T), and one peak p_m (kW) per calendar month m.

    minimise   sum_t dt (pi_t i_t - pe_t e_t) + demand_rate sum_m p_m
    subject to i_t - e_t = load_t + c_t - d_t                         (power balance at the meter)
               s_{t+1} = s_t + dt (eta c_t - d_t / eta)               (eta = sqrt(round-trip efficiency))
               0 <= c_t, d_t <= kw;  0 <= s_t <= kwh;  i_t, e_t >= 0;  i_t <= p_{month(t)}
               s_0 = initial_soc_fraction x kwh;  s_T >= s_0          (no energy borrowed from outside the horizon)

The energy cost of a net load x is pi max(x, 0) - pe max(-x, 0), which is convex (so LP-representable) only when
0 <= pe_t <= pi_t. Outside that range the LP would be unbounded or wrong, so it is refused.

Simultaneous charge and discharge: the formulation does not forbid it. With losses (eta < 1) it wastes energy, which
raises imports or lowers exports, so it never lowers the bill; but it can TIE with the optimum wherever wasting energy
costs nothing: an interval with a zero import price, or with surplus (export) at a zero export price, and no effect
on the monthly peak. Such a schedule cannot be followed by a real battery from its net power alone. So when the first
solve leaves more than `SIMULTANEOUS_TOL_KWH` of simultaneous use, a second LP minimises total throughput
sum dt (c_t + d_t) over the same constraints with the bill held within `BILL_TOL` (relative) of the optimum. No
cycling penalty is added to the bill objective. If simultaneous use remains after that pass, RuntimeError is raised.
The result returns `charge_kw` and `discharge_kw` separately as well as the net `battery_kw`; `soc_kwh` replays
exactly from them. The battery may export to the grid (no export limit is modelled), and degradation, cycle costs
and ramp limits are not modelled.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd
from scipy.optimize import linprog  # type: ignore[import-untyped]
from scipy.sparse import coo_matrix, vstack  # type: ignore[import-untyped]

from microgrid.core.types import LoadResult
from microgrid.der.base import DERResult
from microgrid.dispatch.series import billing_months, finite_values
from microgrid.dispatch.series import interval_hours as _infer_interval
from microgrid.geo.types import Neighborhood

# One leap year at 15-minute resolution (366 x 96). Larger problems are refused rather than left to run unbounded.
MAX_INTERVALS = 366 * 96
SIMULTANEOUS_TOL_KWH = 1e-6  # x max(1, kwh): above this, the throughput pass runs
BILL_TOL = 1e-7  # relative slack (x max(1, |bill|)) allowed on the bill in the throughput pass

CAVEAT = (
    "Perfect-foresight dispatch: an upper bound on what this battery can save; "
    "a real controller working from forecasts will save less."
)


@dataclass(frozen=True)
class BatteryDispatch:
    """Result of `solve_battery`. `perfect_foresight` is always True: read `caveat` before quoting savings."""

    battery_kw: pd.Series  # + charging, - discharging (kW, average over each interval) = charge_kw - discharge_kw
    charge_kw: pd.Series  # >= 0, battery side of the meter
    discharge_kw: pd.Series  # >= 0, battery side of the meter
    soc_kwh: pd.Series  # T + 1 values: start of each interval, then the end of the last one
    objective: float  # $ energy + demand for the dispatched net load (fixed charges excluded)
    interval_hours: float
    simultaneous_kwh: float  # energy charged and discharged in the same interval (see module docstring)
    status: str
    perfect_foresight: bool = True
    caveat: str = CAVEAT


def _prices(price: pd.Series | float, index: pd.DatetimeIndex, what: str) -> np.ndarray:
    if isinstance(price, pd.Series):
        if not price.index.equals(index):
            raise ValueError(f"{what} must have the same index as the load (no silent re-alignment).")
        return finite_values(price, what)
    v = float(price)
    if not np.isfinite(v):
        raise ValueError(f"{what} must be finite.")
    return np.full(len(index), v)


def _cost_without_battery(load: np.ndarray, pi: np.ndarray, pe: np.ndarray, dt: float, rate: float, mi: np.ndarray):
    imp, exp = np.clip(load, 0, None), np.clip(-load, 0, None)
    peaks = np.zeros(int(mi.max()) + 1)
    np.maximum.at(peaks, mi, imp)
    return float(dt * (pi * imp - pe * exp).sum() + rate * peaks.sum())


def solve_battery(
    load_kw: pd.Series,
    kw: float,
    kwh: float,
    import_price: pd.Series | float,
    export_price: pd.Series | float,
    demand_rate: float = 0.0,
    round_trip_efficiency: float = 0.90,
    initial_soc_fraction: float = 0.5,
    *,
    interval_hours: float | None = None,
) -> BatteryDispatch:
    """Bill-minimising dispatch (perfect foresight). Raises ValueError on bad input, RuntimeError if not solved.

    `load_kw` is AVERAGE kW PER INTERVAL, not kWh: a caller holding the load engine's `kwh_15min` (kWh per
    15 minutes) must convert first with `microgrid.dispatch.series.kw_from_interval_kwh` (divide by 0.25).

    `kw` or `kwh` of zero returns an all-zero dispatch without calling the solver, so the bill equals the
    no-battery bill exactly. The state of charge starts at `initial_soc_fraction x kwh` and must end at least there.
    """
    dt = _infer_interval(load_kw.index, interval_hours=interval_hours, what="load_kw")
    idx = load_kw.index
    assert isinstance(idx, pd.DatetimeIndex)
    T = len(idx)
    if T > MAX_INTERVALS:
        raise ValueError(
            f"Battery LP accepts at most {MAX_INTERVALS} intervals (one leap year at 15 minutes); got {T}. "
            "Split the horizon or resample."
        )
    for name, v in (("kw", kw), ("kwh", kwh), ("demand_rate", demand_rate)):
        if not np.isfinite(v):
            raise ValueError(f"{name} must be finite.")
        if v < 0:
            raise ValueError(f"{name} cannot be negative.")
    if not 0 < round_trip_efficiency <= 1:
        raise ValueError("round_trip_efficiency must be in (0, 1].")
    if not 0 <= initial_soc_fraction <= 1:
        raise ValueError("initial_soc_fraction must be in [0, 1].")
    load = finite_values(load_kw, "load_kw")
    pi = _prices(import_price, idx, "import_price")
    pe = _prices(export_price, idx, "export_price")
    if (pe < 0).any():
        raise ValueError("export_price cannot be negative.")
    if (pe > pi + 1e-12).any():
        raise ValueError(
            "An export price above the import price in some interval makes the bill non-convex; "
            "this LP cannot represent it (it would need integer variables)."
        )
    months = billing_months(idx)
    mi = pd.factorize(months)[0]
    M = int(mi.max()) + 1
    dt_soc_index = idx.append(pd.DatetimeIndex([idx[-1] + pd.Timedelta(hours=dt)]))

    if kw == 0 or kwh == 0:
        soc0 = kwh * initial_soc_fraction
        return BatteryDispatch(
            battery_kw=pd.Series(0.0, index=idx, name="battery_kw"),
            charge_kw=pd.Series(0.0, index=idx, name="charge_kw"),
            discharge_kw=pd.Series(0.0, index=idx, name="discharge_kw"),
            soc_kwh=pd.Series(soc0, index=dt_soc_index, name="soc_kwh"),
            objective=_cost_without_battery(load, pi, pe, dt, demand_rate, mi),
            interval_hours=dt,
            simultaneous_kwh=0.0,
            status="no battery (zero power or energy): solver not called",
        )

    eta = float(np.sqrt(round_trip_efficiency))
    soc0 = kwh * initial_soc_fraction
    # variable layout: charge[T] discharge[T] soc[T+1] imp[T] exp[T] peak[M]
    C, D, S, IM, EX = 0, T, 2 * T, 3 * T + 1, 4 * T + 1
    PK = 5 * T + 1
    n = PK + M
    t = np.arange(T)
    ones = np.ones(T)
    rows = np.concatenate([t, t, t, t, T + t, T + t, T + t, T + t])
    cols = np.concatenate([IM + t, EX + t, C + t, D + t, S + t + 1, S + t, C + t, D + t])
    vals = np.concatenate([ones, -ones, -ones, ones, ones, -ones, -dt * eta * ones, dt / eta * ones])
    A_eq = coo_matrix((vals, (rows, cols)), shape=(2 * T, n)).tocsr()
    b_eq = np.concatenate([load, np.zeros(T)])
    A_ub = coo_matrix(
        (np.concatenate([ones, -ones]), (np.concatenate([t, t]), np.concatenate([IM + t, PK + mi]))), shape=(T, n)
    ).tocsr()
    cost = np.zeros(n)
    cost[IM : IM + T] = dt * pi
    cost[EX : EX + T] = -dt * pe
    cost[PK:] = demand_rate
    lb = np.zeros(n)
    ub = np.full(n, np.inf)
    ub[C : C + 2 * T] = kw
    ub[S : S + T + 1] = kwh
    lb[S] = ub[S] = soc0
    lb[S + T] = soc0
    bounds = np.column_stack([lb, ub])
    res = linprog(cost, A_ub=A_ub, b_ub=np.zeros(T), A_eq=A_eq, b_eq=b_eq, bounds=bounds, method="highs")
    if res.status != 0 or res.x is None:
        raise RuntimeError(f"Battery dispatch LP not solved (status {res.status}): {res.message}")
    x, status = res.x, str(res.message)
    sim_tol = SIMULTANEOUS_TOL_KWH * max(1.0, kwh)

    def simultaneous(v: np.ndarray) -> float:
        return float(np.minimum(v[C : C + T], v[D : D + T]).sum() * dt)

    if simultaneous(x) > sim_tol:
        x = _least_throughput(x, cost, A_ub, A_eq, b_eq, bounds, float(res.fun), C, D, T, dt)
        status += "; throughput pass removed simultaneous charge and discharge (zero-cost tie)"
        if simultaneous(x) > sim_tol:
            raise RuntimeError(
                f"Battery dispatch still has {simultaneous(x):.3g} kWh of simultaneous charge and discharge after "
                "the throughput pass; the schedule could not be made physically followable."
            )
    c, d = x[C : C + T], x[D : D + T]
    return BatteryDispatch(
        battery_kw=pd.Series(c - d, index=idx, name="battery_kw"),
        charge_kw=pd.Series(c.copy(), index=idx, name="charge_kw"),
        discharge_kw=pd.Series(d.copy(), index=idx, name="discharge_kw"),
        soc_kwh=pd.Series(x[S : S + T + 1], index=dt_soc_index, name="soc_kwh"),
        objective=float(cost @ x),
        interval_hours=dt,
        simultaneous_kwh=simultaneous(x),
        status=status,
    )


def _least_throughput(
    x: np.ndarray,
    cost: np.ndarray,
    A_ub,
    A_eq,
    b_eq: np.ndarray,
    bounds: np.ndarray,
    best: float,
    C: int,
    D: int,
    T: int,
    dt: float,
) -> np.ndarray:
    """Among schedules whose bill is within BILL_TOL of `best`, the one with least charge + discharge throughput.

    Reducing a simultaneous pair (charge by delta, discharge by eta^2 delta) keeps the state of charge and never
    raises the bill, so the least-throughput optimum has no simultaneous use. `x` is the first-pass solution.
    """
    n = len(cost)
    throughput = np.zeros(n)
    throughput[C : C + T] = dt
    throughput[D : D + T] = dt
    A2 = vstack([A_ub, coo_matrix(cost.reshape(1, n))]).tocsr()
    b2 = np.concatenate([np.zeros(A_ub.shape[0]), [best + BILL_TOL * max(1.0, abs(best))]])
    res = linprog(throughput, A_ub=A2, b_ub=b2, A_eq=A_eq, b_eq=b_eq, bounds=bounds, method="highs")
    if res.status != 0 or res.x is None:
        raise RuntimeError(f"Battery dispatch throughput pass not solved (status {res.status}): {res.message}")
    return np.asarray(res.x)


@dataclass
class OptimalBattery:
    """DER model: one aggregate battery dispatched to minimise the bill implied by the given prices.

    PERFECT FORESIGHT: the savings it implies are an upper bound (see `CAVEAT`). Build it from a tariff with
    `microgrid.economics.optimal_battery`. Prices must share the load's index.

    It dispatches against the load it is given, which in a `Study` is the GROSS load. A Study therefore refuses it
    beside any other DER that changes the net load (`dispatches_against_gross_load`).
    """

    dispatches_against_gross_load = True  # class attribute read by Study; not a dataclass field

    kw: float
    kwh: float
    import_price: pd.Series | float
    export_price: pd.Series | float
    demand_rate: float = 0.0
    round_trip_efficiency: float = 0.90
    initial_soc_fraction: float = 0.5
    name: str = "battery-optimal"

    def simulate(self, neighborhood: Neighborhood, load: LoadResult) -> DERResult:
        y = load.profile_kw
        r = solve_battery(
            y,
            self.kw,
            self.kwh,
            self.import_price,
            self.export_price,
            self.demand_rate,
            self.round_trip_efficiency,
            self.initial_soc_fraction,
        )
        return DERResult(
            self.name,
            r.battery_kw,
            {
                "kind": "battery",
                "kw": self.kw,
                "kwh": self.kwh,
                "interval_hours": r.interval_hours,
                "peak_before_kw": float(y.max()),
                "peak_after_kw": float((y + r.battery_kw).max()),
                "discharge_kwh": float(-r.battery_kw.clip(upper=0).sum() * r.interval_hours),
                "lp_objective": r.objective,
                "simultaneous_kwh": r.simultaneous_kwh,
                "perfect_foresight": True,
                "note": CAVEAT,
            },
        )
