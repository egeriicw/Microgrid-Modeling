"""Where a DER asset sits. A placement ties an asset to a structure (or a map point)."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from microgrid.geo.types import LonLat

Kind = Literal["pv", "battery"]


@dataclass(frozen=True)
class Placement:
    """One asset at one place.

    Attach to a structure with `structure_id`, or to a map point with `lonlat`. PV sizes itself
    from the structure's roof unless `kw` is given; a point placement must give `kw`. For a
    battery, `kw` is power and `kwh` is energy capacity.
    """
    kind: Kind
    structure_id: str | None = None
    lonlat: LonLat | None = None
    kw: float | None = None
    kwh: float | None = None

    def __post_init__(self) -> None:
        if (self.structure_id is None) == (self.lonlat is None):
            raise ValueError("Placement needs exactly one of structure_id or lonlat.")
        if self.kind == "pv" and self.structure_id is None and self.kw is None:
            raise ValueError("A PV placement at a map point needs an explicit kw.")
        if self.kind == "battery" and (not self.kw or not self.kwh):
            raise ValueError("A battery placement needs kw (power) and kwh (energy).")
        for name in ("kw", "kwh"):
            v = getattr(self, name)
            if v is not None and v <= 0:
                raise ValueError(f"{name} must be positive.")
