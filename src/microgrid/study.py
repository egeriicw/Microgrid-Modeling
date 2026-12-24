"""A Study chains Neighborhood -> load -> DER adjustments into one reproducible result."""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Sequence

import pandas as pd

from microgrid.geo.types import Neighborhood
from microgrid.core.types import LoadResult
from microgrid.der.base import DERModel, DERResult
from microgrid.community_load.sources.base import LoadSource


@dataclass
class StudyResult:
    neighborhood: Neighborhood
    load: LoadResult
    der: list[DERResult]
    net_load_kw: pd.Series

    @property
    def net_peak_kw(self) -> float:
        return float(self.net_load_kw.max())


@dataclass
class Study:
    neighborhood: Neighborhood
    load_source: LoadSource
    der_models: Sequence[DERModel] = field(default_factory=tuple)

    def run(self) -> StudyResult:
        load = self.load_source.profile(self.neighborhood)
        # Models run in order and each sees the net load left by the ones before it, so a battery
        # placed after PV shaves the post-PV peak.
        results: list[DERResult] = []
        net = load.profile_kw.copy()
        for m in self.der_models:
            r = m.simulate(self.neighborhood, replace(load, profile_kw=net))
            if not r.net_kw.index.equals(net.index):
                raise ValueError(f"DER '{r.name}' index does not match the load profile index")
            results.append(r)
            net = net + r.net_kw
        return StudyResult(self.neighborhood, load, results, net)
