"""Pick a neighborhood out of a footprint layer: by boundary polygon, box, radius, or ids."""
from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Iterable, Sequence

from microgrid.geo.geometry import point_in_ring
from microgrid.geo.types import LonLat, Neighborhood, Ring, Structure, UseClass

Bbox = tuple[float, float, float, float]   # min_lon, min_lat, max_lon, max_lat
EARTH_R_M = 6_371_008.8


def haversine_m(a: LonLat, b: LonLat) -> float:
    (lo1, la1), (lo2, la2) = a, b
    p1, p2 = math.radians(la1), math.radians(la2)
    h = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lo2 - lo1) / 2) ** 2
    return 2 * EARTH_R_M * math.asin(math.sqrt(h))


def bbox_ring(b: Bbox) -> Ring:
    x0, y0, x1, y1 = b
    if x0 >= x1 or y0 >= y1:
        raise ValueError("bbox must be (min_lon, min_lat, max_lon, max_lat) with min < max.")
    return ((x0, y0), (x1, y0), (x1, y1), (x0, y1), (x0, y0))


def read_boundary(path: Path | str, crs: str | int | None = None) -> Ring:
    """Read one boundary polygon (outer ring) as lon/lat from GeoJSON or a polygon shapefile.

    A FeatureCollection with several polygons is refused rather than guessing which one.
    """
    path = Path(path)
    if path.suffix.lower() == ".shp":
        import shapefile
        from pyproj import CRS, Transformer
        from microgrid.geo.shapefile_reader import WGS84, _crs_for, _reproject
        with shapefile.Reader(str(path)) as r:
            geoms = [dict(s.__geo_interface__) for s in r.shapes() if s.shapeType != shapefile.NULL]
        src = _crs_for(path, crs)
        tf = None if src == WGS84 else Transformer.from_crs(src, WGS84, always_xy=True)
        if tf is not None:
            for g in geoms:
                g["coordinates"] = _reproject(g["coordinates"], tf)
    else:
        if crs is not None:
            raise ValueError("crs applies to shapefiles only; GeoJSON is read as lon/lat.")
        data = json.loads(path.read_text())
        feats = data.get("features") or [data]
        geoms = [f.get("geometry", f) for f in feats]
    polys = []
    for g in geoms:
        if g.get("type") == "Polygon":
            polys.append(g["coordinates"][0])
        elif g.get("type") == "MultiPolygon":
            polys.extend(p[0] for p in g["coordinates"])
    if len(polys) != 1:
        raise ValueError(f"{path.name}: expected exactly one boundary polygon, found {len(polys)}.")
    return tuple((float(x), float(y)) for x, y, *_ in polys[0])


def select_structures(
    structures: Iterable[Structure],
    *,
    boundary: Ring | None = None,
    bbox: Bbox | None = None,
    center: LonLat | None = None,
    radius_m: float | None = None,
    ids: Sequence[str] | None = None,
    uses: Sequence[UseClass] | None = None,
) -> tuple[Structure, ...]:
    """Structures satisfying ALL given criteria (centroid-based). At least one is required."""
    if (center is None) != (radius_m is None):
        raise ValueError("center and radius_m go together.")
    if radius_m is not None and radius_m <= 0:
        raise ValueError("radius_m must be positive.")
    if boundary is not None and len(boundary) < 3:
        raise ValueError("boundary needs at least 3 vertices.")
    if all(x is None for x in (boundary, bbox, center, ids, uses)):
        raise ValueError("Give at least one selection criterion.")
    if bbox is not None:
        bbox_ring(bbox)                                  # validates
    idset = set(ids) if ids is not None else None
    out = []
    for s in structures:
        lon, lat = s.centroid
        if boundary is not None and not point_in_ring(s.centroid, boundary):
            continue
        if bbox is not None and not (bbox[0] <= lon <= bbox[2] and bbox[1] <= lat <= bbox[3]):
            continue
        if center is not None and haversine_m(center, s.centroid) > radius_m:
            continue
        if idset is not None and s.id not in idset:
            continue
        if uses is not None and s.use not in uses:
            continue
        out.append(s)
    return tuple(out)


def make_neighborhood(name: str, structures: Iterable[Structure], **criteria) -> Neighborhood:
    """select_structures + a boundary for the result (the given one, the box, or the convex hull's box)."""
    structures = list(structures)
    if criteria.get("ids") is not None:
        absent = set(criteria["ids"]) - {s.id for s in structures}
        if absent:
            raise ValueError(f"Structure ids not in the layer: {', '.join(sorted(absent))}")
    chosen = select_structures(structures, **criteria)
    if criteria.get("boundary") is not None:
        ring = tuple(criteria["boundary"])
    elif criteria.get("bbox") is not None:
        ring = bbox_ring(criteria["bbox"])
    elif chosen:
        xs, ys = [s.centroid[0] for s in chosen], [s.centroid[1] for s in chosen]
        ring = bbox_ring((min(xs), min(ys), max(xs) + 1e-9, max(ys) + 1e-9))
    else:
        ring = ((0.0, 0.0), (0.0, 0.0), (0.0, 0.0))
    return Neighborhood(name=name, boundary=ring, structures=chosen)
