"""Rooftop PV on specific structures, sized from their footprints."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Sequence

import pandas as pd
import pvlib

from microgrid.core.types import LoadResult
from microgrid.der.base import DERResult
from microgrid.der.placement import Placement
from microgrid.geo.types import Neighborhood

HOURS_FROM_UTC = "Etc/GMT+5"   # US Eastern standard time, no DST (the EULP weather convention)


@dataclass
class RooftopPV:
    """Fixed-tilt PV at each `pv` placement; output is negative net load (generation).

    A structure placement without `kw` is sized as footprint x roof_usable_fraction x
    kw_per_m2. Both are assumptions, not measurements: usable fraction covers pitch, setbacks,
    obstructions and shading, and 0.2 kW/m2 is a typical module density. Every structure shares
    one tilt/azimuth. Weather is a start-stamped hourly frame (see der.weather).
    """
    placements: Sequence[Placement]
    weather: pd.DataFrame
    tilt_deg: float = 20.0
    azimuth_deg: float = 180.0          # south
    roof_usable_fraction: float = 0.25
    kw_per_m2: float = 0.20
    dc_ac_ratio: float = 1.2
    system_losses: float = 0.14          # soiling, wiring, mismatch, availability
    gamma_pdc: float = -0.004            # power temperature coefficient, per degC
    tz: str = HOURS_FROM_UTC
    name: str = "rooftop-pv"
    _per_kw: pd.Series | None = field(default=None, init=False, repr=False)

    def _site(self, neighborhood: Neighborhood) -> tuple[float, float]:
        pts = [s.centroid for s in neighborhood.structures] or list(neighborhood.boundary)
        return (sum(p[1] for p in pts) / len(pts), sum(p[0] for p in pts) / len(pts))  # lat, lon

    def yield_per_kw(self, neighborhood: Neighborhood) -> pd.Series:
        """Hourly AC kW per installed kW-DC at the neighborhood's centre."""
        lat, lon = self._site(neighborhood)
        w = self.weather
        mid = (w.index + pd.Timedelta(minutes=30)).tz_localize(self.tz)   # hour's midpoint
        sp = pvlib.solarposition.get_solarposition(mid, lat, lon)
        poa = pvlib.irradiance.get_total_irradiance(
            self.tilt_deg, self.azimuth_deg, sp["apparent_zenith"].values, sp["azimuth"].values,
            w["dni"].values, w["ghi"].values, w["dhi"].values,
            dni_extra=pvlib.irradiance.get_extra_radiation(mid).values, model="haydavies",
        )["poa_global"]
        poa = pd.Series(poa, index=w.index).clip(lower=0).fillna(0.0)
        cell = pvlib.temperature.faiman(poa, w["temp_air"], w["wind_speed"])
        dc = pvlib.pvsystem.pvwatts_dc(poa, cell, 1.0, self.gamma_pdc) * (1 - self.system_losses)
        ac = pvlib.inverter.pvwatts(dc, 1.0 / self.dc_ac_ratio)           # clips at the AC rating
        return ac.fillna(0.0).rename("kw_ac_per_kw_dc")

    def _size_kw(self, p: Placement, by_id: dict[str, object]) -> float:
        if p.kw is not None:
            return p.kw
        s = by_id.get(p.structure_id)
        if s is None:
            raise ValueError(f"PV placement refers to unknown structure '{p.structure_id}'.")
        return s.footprint_m2 * self.roof_usable_fraction * self.kw_per_m2

    def simulate(self, neighborhood: Neighborhood, load: LoadResult) -> DERResult:
        by_id = {s.id: s for s in neighborhood.structures}
        unit = self.yield_per_kw(neighborhood)
        if not unit.index.equals(load.profile_kw.index):
            raise ValueError("Weather index does not match the load profile index; align them first.")
        sites: dict[str, dict[str, float]] = {}
        total = pd.Series(0.0, index=unit.index)
        for i, p in enumerate((p for p in self.placements if p.kind == "pv")):
            kw = self._size_kw(p, by_id)
            key = p.structure_id or f"point{i}@{p.lonlat}"
            sites[key] = {"kw_dc": kw, "annual_kwh": float((unit * kw).sum())}
            total = total + unit * kw
        kw_dc = sum(v["kw_dc"] for v in sites.values())
        return DERResult(
            name=self.name,
            net_kw=-total,
            metadata={
                "installed_kw_dc": kw_dc,
                "annual_kwh": float(total.sum()),
                "specific_yield_kwh_per_kw": float(total.sum() / kw_dc) if kw_dc else 0.0,
                "sites": sites,
                "assumptions": {"tilt_deg": self.tilt_deg, "azimuth_deg": self.azimuth_deg,
                                "roof_usable_fraction": self.roof_usable_fraction,
                                "kw_per_m2": self.kw_per_m2, "system_losses": self.system_losses},
            },
        )
