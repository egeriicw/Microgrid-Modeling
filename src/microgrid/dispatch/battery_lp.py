"""Bill-minimising battery dispatch as a linear program (perfect foresight).

Minimises   sum(import_price x import) - sum(export_price x export) + demand_rate x sum(monthly peak import)
subject to  import - export = load + charge - discharge   (every hour)
            soc[t+1] = soc[t] + eta x charge - discharge / eta,   0 <= soc <= kwh
            0 <= charge, discharge <= kw;   soc[0] = initial;   soc[end] >= initial (no free energy)
            import[t] <= peak of its month
with eta = sqrt(round-trip efficiency). Because the whole year is known in advance this is the
BEST a battery of this size could do; a real controller working from forecasts will do worse.
Prices are inputs (see `microgrid.economics.tariff_prices`); this module knows nothing of tariffs.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

import numpy as np
import pandas as pd
from scipy.optimize import linprog
from scipy.sparse import coo_matrix

from microgrid.core.types import LoadResult
from microgrid.der.base import DERResult
from microgrid.der.placement import Placement
from microgrid.geo.types import Neighborhood


def solve_battery(
    load_kw: pd.Series,
    kw: float,
    kwh: float,
    import_price: pd.Series,
    export_price: pd.Series | float,
    demand_rate: float = 0.0,
    round_trip_efficiency: float = 0.90,
    initial_soc_fraction: float = 0.5,
) -> tuple[pd.Series, dict]:
    """Return (battery kW: +charge / -discharge, info). Raises RuntimeError if the LP is not solved."""
    if not isinstance(load_kw.index, pd.DatetimeIndex):
        raise ValueError("load_kw needs a DatetimeIndex.")
    if kw <= 0 or kwh <= 0 or not 0 < round_trip_efficiency <= 1:
        raise ValueError("kw, kwh must be positive and 0 < round_trip_efficiency <= 1.")
    T = len(load_kw)
    load = load_kw.to_numpy(float)
    pi = import_price.reindex(load_kw.index).to_numpy(float)
    pe = (np.full(T, float(export_price)) if np.isscalar(export_price)
          else export_price.reindex(load_kw.index).to_numpy(float))
    if np.isnan(pi).any() or np.isnan(pe).any():
        raise ValueError("Prices must cover every load timestamp.")
    months = load_kw.index.month.to_numpy()
    uniq = np.unique(months)
    mi = np.searchsorted(uniq, months)
    eta = float(np.sqrt(round_trip_efficiency))
    soc0 = kwh * initial_soc_fraction

    # variable layout: charge[T] discharge[T] soc[T+1] imp[T] exp[T] peak[M]
    C, D, S, I, E = 0, T, 2 * T, 3 * T + 1, 4 * T + 1
    Pk = 5 * T + 1
    n = Pk + len(uniq)
    t = np.arange(T)
    # equalities: balance (T rows) then soc dynamics (T rows)
    rows = np.concatenate([t, t, t, t, T + t, T + t, T + t, T + t])
    cols = np.concatenate([I + t, E + t, C + t, D + t, S + t + 1, S + t, C + t, D + t])
    vals = np.concatenate([np.ones(T), -np.ones(T), -np.ones(T), np.ones(T),
                           np.ones(T), -np.ones(T), -eta * np.ones(T), np.ones(T) / eta])
    A_eq = coo_matrix((vals, (rows, cols)), shape=(2 * T, n)).tocsr()
    b_eq = np.concatenate([load, np.zeros(T)])
    # inequality: imp[t] - peak[month(t)] <= 0
    A_ub = coo_matrix((np.concatenate([np.ones(T), -np.ones(T)]),
                       (np.concatenate([t, t]), np.concatenate([I + t, Pk + mi]))), shape=(T, n)).tocsr()
    cost = np.zeros(n)
    cost[I:I + T], cost[E:E + T], cost[Pk:] = pi, -pe, demand_rate
    bounds = ([(0, kw)] * (2 * T) + [(0, kwh)] * (T + 1) + [(0, None)] * (2 * T) + [(0, None)] * len(uniq))
    bounds[S] = (soc0, soc0)
    bounds[S + T] = (soc0, kwh)
    res = linprog(cost, A_ub=A_ub, b_ub=np.zeros(T), A_eq=A_eq, b_eq=b_eq, bounds=bounds, method="highs")
    if res.status != 0:
        raise RuntimeError(f"Battery dispatch LP not solved: {res.message}")
    x = res.x
    batt = pd.Series(x[C:C + T] - x[D:D + T], index=load_kw.index, name="battery_kw")
    return batt, {"objective": float(res.fun), "status": res.message, "soc_kwh": x[S:S + T + 1]}


@dataclass
class OptimalBattery:
    """DERModel: battery placements dispatched to minimise the bill implied by the given prices."""
    placements: Sequence[Placement]
    import_price: pd.Series
    export_price: pd.Series | float
    demand_rate: float = 0.0
    round_trip_efficiency: float = 0.90
    initial_soc_fraction: float = 0.5
    name: str = "battery-optimal"

    def simulate(self, neighborhood: Neighborhood, load: LoadResult) -> DERResult:
        packs = [p for p in self.placements if p.kind == "battery"]
        if not packs:
            raise ValueError("OptimalBattery has no battery placements.")
        known = {s.id for s in neighborhood.structures}
        for p in packs:
            if p.structure_id is not None and p.structure_id not in known:
                raise ValueError(f"Battery placement refers to unknown structure '{p.structure_id}'.")
        kw, kwh = sum(p.kw for p in packs), sum(p.kwh for p in packs)
        y = load.profile_kw
        batt, info = solve_battery(y, kw, kwh, self.import_price, self.export_price, self.demand_rate,
                                   self.round_trip_efficiency, self.initial_soc_fraction)
        return DERResult(self.name, batt, {
            "kw": kw, "kwh": kwh, "peak_before_kw": float(y.max()), "peak_after_kw": float((y + batt).max()),
            "throughput_kwh": float(-batt[batt < 0].sum()), "lp_objective": info["objective"],
            "note": "perfect-foresight upper bound on what this battery can save",
        })
