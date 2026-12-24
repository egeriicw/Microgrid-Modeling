"""A Study chains Neighborhood -> load -> DER adjustments into one reproducible result."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Sequence

import pandas as pd

from microgrid.community_load.sources.base import LoadSource
from microgrid.core.types import LoadResult
from microgrid.der.base import DERModel, DERResult
from microgrid.geo.types import Neighborhood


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
        results = [m.simulate(self.neighborhood, load) for m in self.der_models]
        net = load.profile_kw.copy()
        for r in results:
            if not r.net_kw.index.equals(net.index):
                raise ValueError(f"DER '{r.name}' index does not match the load profile index")
            net = net + r.net_kw
        self._refuse_gross_load_dispatch_beside_other_ders(results)
        return StudyResult(self.neighborhood, load, results, net)

    def _refuse_gross_load_dispatch_beside_other_ders(self, results: list[DERResult]) -> None:
        """A model flagged `dispatches_against_gross_load` (the optimal battery) only sees the gross load, so its
        promise of a minimum bill fails if any other DER changes the net load. Refuse rather than mislead."""
        flagged = [m.name for m in self.der_models if getattr(m, "dispatches_against_gross_load", False)]
        if not flagged:
            return
        others = [
            r.name
            for m, r in zip(self.der_models, results, strict=True)
            if not getattr(m, "dispatches_against_gross_load", False) and bool((r.net_kw != 0).any())
        ]
        if len(flagged) > 1 or others:
            raise ValueError(
                f"{flagged} would be dispatched against the gross load, ignoring {others or flagged[1:]}, which also "
                "change the net load; its bill would not be optimal. Run the battery alone in a Study for now."
            )
