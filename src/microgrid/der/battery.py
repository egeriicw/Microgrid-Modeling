"""A battery placed at a structure or point, with a simple peak-shaving rule.

This is a placeholder rule, not an optimiser: real dispatch belongs in `microgrid.dispatch`.
The rule searches for the lowest net-load ceiling the battery can hold all year, discharging
above it and recharging below it. It sees the NEIGHBORHOOD net load, so a battery "at building X"
shaves the aggregate; per-building load is not modelled, and the placement only records where it sits.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

import numpy as np
import pandas as pd

from microgrid.core.types import LoadResult
from microgrid.der.base import DERResult
from microgrid.der.placement import Placement
from microgrid.geo.types import Neighborhood


def _run(load: np.ndarray, ceiling: float, kw: float, kwh: float, eff: float, soc0: float):
    """One pass at a fixed ceiling. Returns (battery_kw, ok): +charge, -discharge; ok if the ceiling held."""
    n, soc, out, ok = len(load), soc0, np.zeros(len(load)), True
    one_way = np.sqrt(eff)
    for t in range(n):
        if load[t] > ceiling:
            want = min(load[t] - ceiling, kw, soc * one_way)         # kW delivered to the grid side
            out[t] = -want
            soc -= want / one_way
            if load[t] - want > ceiling + 1e-9:
                ok = False
        else:
            room = (kwh - soc) / one_way
            put = min(ceiling - load[t], kw, room)
            out[t] = put
            soc += put * one_way
    return out, ok


@dataclass
class Battery:
    placements: Sequence[Placement]
    round_trip_efficiency: float = 0.90
    initial_soc_fraction: float = 0.5
    name: str = "battery"

    def simulate(self, neighborhood: Neighborhood, load: LoadResult) -> DERResult:
        packs = [p for p in self.placements if p.kind == "battery"]
        if not packs:
            raise ValueError("Battery has no battery placements.")
        for p in packs:
            if p.structure_id is not None and p.structure_id not in {s.id for s in neighborhood.structures}:
                raise ValueError(f"Battery placement refers to unknown structure '{p.structure_id}'.")
        kw, kwh = sum(p.kw for p in packs), sum(p.kwh for p in packs)
        y = load.profile_kw.to_numpy(dtype=float)
        lo, hi = max(float(y.min()), 0.0), float(y.max())
        best, _ = _run(y, hi, kw, kwh, self.round_trip_efficiency, kwh * self.initial_soc_fraction)
        for _ in range(40):                                         # bisection on the ceiling
            mid = (lo + hi) / 2
            out, ok = _run(y, mid, kw, kwh, self.round_trip_efficiency, kwh * self.initial_soc_fraction)
            if ok:
                hi, best = mid, out
            else:
                lo = mid
        net = pd.Series(best, index=load.profile_kw.index, name=self.name)
        return DERResult(
            name=self.name, net_kw=net,
            metadata={"kw": kw, "kwh": kwh, "ceiling_kw": hi,
                      "peak_before_kw": float(y.max()), "peak_after_kw": float((y + best).max()),
                      "throughput_kwh": float(-best[best < 0].sum())},
        )
