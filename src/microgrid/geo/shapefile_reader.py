"""Read building footprints from an ESRI Shapefile (.shp + .shx + .dbf, with .prj for the CRS).

Most municipal footprint layers are in a projected CRS (state plane, UTM), not lon/lat. The .prj
is read and coordinates are reprojected to WGS84 before anything else sees them. A layer with no
.prj is refused unless the caller names the CRS, because guessing would silently misplace every
building. Zipped shapefiles are not read: unzip them first.
"""

from __future__ import annotations

import math
import warnings
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import shapefile  # type: ignore[import-untyped]  # pyshp ships no type information
from pyproj import CRS, Transformer
from pyproj.exceptions import CRSError, ProjError

from microgrid.geo.classify import AttributeMapping
from microgrid.geo.geojson import structures_from_features
from microgrid.geo.geometry import point_in_ring
from microgrid.geo.types import Structure

WGS84 = CRS.from_epsg(4326)
MAX_PRJ_BYTES = 64 * 1024  # a .prj is one WKT string, a few kB at most
MAX_FOOTPRINT_M2 = 10_000_000.0  # 10 km2: larger than any single building footprint (stated limit)
_POLYGON_TYPES = (shapefile.POLYGON, shapefile.POLYGONZ, shapefile.POLYGONM)

Transform = Callable[[float, float], tuple[float, float]]


def _find_prj(shp: Path) -> Path | None:
    for ext in (".prj", ".PRJ"):
        cand = shp.with_suffix(ext)
        if cand.exists():
            return cand
    return None


def _crs_for(shp: Path, crs: str | int | None) -> CRS:
    prj = _find_prj(shp)
    if crs is not None:
        try:
            chosen = CRS.from_user_input(crs)
        except CRSError as e:
            raise ValueError(f"crs {crs!r} is not a coordinate system pyproj knows: {e}") from None
        if prj is not None:
            _warn_if_override_differs(prj, chosen, crs)
        return chosen
    if prj is None:
        raise ValueError(
            f"{shp.name} has no .prj file, so its coordinate system is unknown. Pass crs='EPSG:xxxx' if you know it."
        )
    if prj.stat().st_size > MAX_PRJ_BYTES:
        raise ValueError(f"{prj.name} is too large to be a projection file ({prj.stat().st_size} bytes).")
    try:
        return CRS.from_wkt(prj.read_text(errors="replace"))
    except CRSError as e:
        raise ValueError(
            f"{prj.name} is not a coordinate system pyproj can read ({e}). Pass crs='EPSG:xxxx' if you know it."
        ) from None


def _warn_if_override_differs(prj: Path, chosen: CRS, crs: str | int) -> None:
    """The caller's `crs` wins over the .prj, but never silently when the two disagree."""
    try:
        declared: CRS | None = CRS.from_wkt(prj.read_text(errors="replace")[:MAX_PRJ_BYTES])
    except CRSError:
        declared = None
    if declared is None:
        warnings.warn(f"{prj.name} could not be read; using crs={crs!r} instead.", UserWarning, stacklevel=4)
    elif not declared.equals(chosen, ignore_axis_order=True):
        warnings.warn(
            f"{prj.name} says {declared.name!r} but crs={crs!r} ({chosen.name!r}) was passed; using {chosen.name!r}.",
            UserWarning,
            stacklevel=4,
        )


def _transform_for(src: CRS, label: str) -> Transform | None:
    """None when the layer is already lon/lat WGS84 (coordinates are used as they are)."""
    if src.equals(WGS84, ignore_axis_order=True):
        return None
    # Engineering/local CRSs (a site grid) have no earth reference, so there is no way to lon/lat.
    if not src.is_geographic and not src.is_projected:
        raise ValueError(f"{label}: the coordinate system {src.name!r} cannot be converted to lon/lat.")
    try:
        tf = Transformer.from_crs(src, WGS84, always_xy=True)
    except (CRSError, ProjError) as e:
        raise ValueError(f"{label}: the coordinate system {src.name!r} cannot be converted to lon/lat ({e}).") from None

    def run(x: float, y: float) -> tuple[float, float]:
        lon, lat = tf.transform(x, y)
        return float(lon), float(lat)

    return run


def _convert(coords: Any, tf: Transform | None, where: str) -> Any:
    """Recursively transform nested coordinate lists, refusing non-finite or out-of-range results."""
    if coords and isinstance(coords[0], (int, float)):
        x, y = float(coords[0]), float(coords[1])
        if not (math.isfinite(x) and math.isfinite(y)):
            raise ValueError(f"{where}: coordinate ({x}, {y}) is not a number.")
        lon, lat = tf(x, y) if tf is not None else (x, y)
        if not (math.isfinite(lon) and math.isfinite(lat)) or not (-180 <= lon <= 180 and -90 <= lat <= 90):
            raise ValueError(
                f"{where}: coordinate ({x}, {y}) converts to ({lon}, {lat}), outside lon/lat range. "
                "The .prj (or crs) probably does not match the coordinates."
            )
        return [lon, lat]
    return [_convert(c, tf, where) for c in coords]


def _planar_area(ring: Sequence[Sequence[float]]) -> float:
    pts = [(float(p[0]), float(p[1])) for p in ring]
    return abs(sum(x0 * y1 - x1 * y0 for (x0, y0), (x1, y1) in zip(pts, pts[1:] + pts[:1], strict=True))) / 2


def _exterior_rings(points: Sequence[Sequence[float]], parts: Sequence[int]) -> list[list[list[float]]]:
    """The record's outer rings, in file order, decided by containment rather than winding.

    The Shapefile specification says outer rings run clockwise and holes counter-clockwise, but files written
    with the GeoJSON convention (the reverse) exist, and pyshp trusts the winding: it would report a courtyard
    as the building. Here a ring is a hole when an odd number of larger rings contain it (an island inside a
    courtyard is an outer ring again). A ring with zero area in the layer's own coordinates is kept as an outer
    ring collapsed to one repeated point: reprojection would otherwise bend it into a sliver with a tiny
    positive area, and collapsed it is skipped and reported by `structures_from_features`.
    """
    bounds = [*parts, len(points)]
    rings = [[[float(p[0]), float(p[1])] for p in points[a:b]] for a, b in zip(bounds, bounds[1:], strict=False)]
    rings = [r for r in rings if r]
    areas = [_planar_area(r) for r in rings]
    out: list[list[list[float]]] = []
    for i, ring in enumerate(rings):
        if areas[i] == 0:
            out.append([ring[0]] * len(ring))
            continue
        probe = (sum(p[0] for p in ring) / len(ring), sum(p[1] for p in ring) / len(ring))
        depth = sum(
            1
            for j, other in enumerate(rings)
            if j != i and areas[j] > areas[i] and point_in_ring(probe, tuple((q[0], q[1]) for q in other))
        )
        if depth % 2 == 0:
            out.append(ring)
    return out


def _check_mapping(mapping: AttributeMapping | None, fields: list[str], name: str) -> None:
    """Refuse a mapping that names a field the layer lacks.

    Only fields the caller changed from the `AttributeMapping` defaults are checked: the defaults are
    OpenStreetMap GeoJSON names that a shapefile is not expected to carry, and a missing default means
    "not available", as in the GeoJSON reader.
    """
    if mapping is None:
        return
    defaults = AttributeMapping()
    missing = [
        f"{attr}={getattr(mapping, attr)!r}"
        for attr in ("id", "use", "stories", "height_m", "units", "year_built")
        if getattr(mapping, attr) is not None
        and getattr(mapping, attr) != getattr(defaults, attr)
        and getattr(mapping, attr) not in fields
    ]
    if missing:
        raise ValueError(
            f"{name}: the attribute mapping names field(s) the layer does not have: {', '.join(missing)}. "
            f"The layer's fields are: {', '.join(fields) or '(none)'} (names are case-sensitive)."
        )


def read_shapefile_structures(
    path: Path | str,
    mapping: AttributeMapping | None = None,
    crs: str | int | None = None,
    encoding: str = "utf-8",
) -> list[Structure]:
    """Parse a polygon shapefile into Structures (same rules as `read_structures`).

    `crs` overrides the .prj (e.g. "EPSG:2248"), with a warning when the two differ. Outer rings and holes
    are told apart by containment, not winding; only outer rings count. Null shapes and zero-area parts are
    skipped with a warning. These are errors: a record whose shape is not a polygon, a coordinate that is not
    finite or lands outside lon/lat range, a footprint larger than `MAX_FOOTPRINT_M2`, a mapping naming a field
    the layer lacks, and a layer with no usable footprint.
    """
    path = Path(path)
    if path.suffix.lower() != ".shp":
        path = path.with_suffix(".shp")
    if not path.exists():
        raise FileNotFoundError(path)
    tf = _transform_for(_crs_for(path, crs), path.name)

    features: list[dict[str, Any]] = []
    n_null = 0
    try:
        with shapefile.Reader(str(path), encoding=encoding) as r:
            if r.shapeType not in _POLYGON_TYPES:
                raise ValueError(f"{path.name} holds {r.shapeTypeName} shapes; need Polygon footprints.")
            fields = [f[0] for f in r.fields[1:]]
            _check_mapping(mapping, fields, path.name)
            for i, sr in enumerate(r.iterShapeRecords()):
                st = sr.shape.shapeType
                if st == shapefile.NULL:
                    n_null += 1
                    continue
                if st not in _POLYGON_TYPES:  # pyshp normally refuses this itself; kept as a second guard
                    kind = shapefile.SHAPETYPE_LOOKUP.get(st, str(st))
                    raise ValueError(f"{path.name} record {i} is a {kind} shape in a Polygon layer; the file is mixed.")
                where = f"{path.name} record {i}"
                outers = [_convert(ring, tf, where) for ring in _exterior_rings(sr.shape.points, sr.shape.parts)]
                geom = (
                    {"type": "Polygon", "coordinates": [outers[0]]}
                    if len(outers) == 1
                    else {"type": "MultiPolygon", "coordinates": [[ring] for ring in outers]}
                )
                features.append({"properties": dict(zip(fields, sr.record, strict=True)), "geometry": geom})
    except shapefile.ShapefileException as e:
        raise ValueError(f"{path.name} could not be read as a shapefile: {e}") from None

    skipped: list[str] = []
    out = structures_from_features(features, mapping, on_skip=lambda sid, why: skipped.append(sid))
    too_big = [s for s in out if s.footprint_m2 > MAX_FOOTPRINT_M2]
    if too_big:
        s = too_big[0]
        raise ValueError(
            f"{path.name}: footprint {s.id!r} covers {s.footprint_m2 / 1e6:,.1f} km2, larger than any building "
            f"(limit {MAX_FOOTPRINT_M2 / 1e6:g} km2). The coordinates are probably in metres or feet while the .prj "
            "(or crs) says degrees; pass the right crs."
        )
    if n_null:
        warnings.warn(f"{path.name}: skipped {n_null} null shape(s) with no geometry.", UserWarning, stacklevel=2)
    if skipped:
        shown = ", ".join(skipped[:5]) + (" ..." if len(skipped) > 5 else "")
        warnings.warn(
            f"{path.name}: skipped {len(skipped)} zero-area polygon part(s): {shown}.", UserWarning, stacklevel=2
        )
    if not out:
        raise ValueError(f"{path.name} has no polygon footprints (records: {len(features) + n_null}).")
    return out
