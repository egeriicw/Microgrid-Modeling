"""Read building footprints from an ESRI Shapefile (.shp + .dbf, with .prj for the CRS).

Most municipal footprint layers are in a projected CRS (state plane, UTM), not lon/lat. The
.prj is read and coordinates are reprojected to WGS84 before anything else sees them. A layer
with no .prj is refused unless the caller names the CRS, because guessing would silently
misplace every building.
"""
from __future__ import annotations

from pathlib import Path

import shapefile  # pyshp
from pyproj import CRS, Transformer

from microgrid.geo.classify import AttributeMapping
from microgrid.geo.geojson import structures_from_features
from microgrid.geo.types import Structure

WGS84 = CRS.from_epsg(4326)


def _crs_for(shp: Path, crs: str | int | None) -> CRS:
    if crs is not None:
        return CRS.from_user_input(crs)
    prj = shp.with_suffix(".prj")
    if not prj.exists():
        raise ValueError(
            f"{shp.name} has no .prj file, so its coordinate system is unknown. "
            "Pass crs='EPSG:xxxx' if you know it."
        )
    return CRS.from_wkt(prj.read_text())


def _reproject(coords, tf: Transformer):
    """Recursively transform nested coordinate lists."""
    if coords and isinstance(coords[0], (int, float)):
        x, y = tf.transform(coords[0], coords[1])
        return [x, y]
    return [_reproject(c, tf) for c in coords]


def read_shapefile_structures(
    path: Path | str,
    mapping: AttributeMapping | None = None,
    crs: str | int | None = None,
    encoding: str = "utf-8",
) -> list[Structure]:
    """Parse a polygon shapefile into Structures (same rules as `read_structures`).

    `crs` overrides the .prj (e.g. "EPSG:2248"). Null geometries and non-polygon shapes are
    skipped. Polygon rings are grouped into outer ring + holes by pyshp; only outer rings count.
    """
    path = Path(path)
    if path.suffix.lower() != ".shp":
        path = path.with_suffix(".shp")
    if not path.exists():
        raise FileNotFoundError(path)
    src = _crs_for(path, crs)
    tf = None if src == WGS84 else Transformer.from_crs(src, WGS84, always_xy=True)

    features = []
    with shapefile.Reader(str(path), encoding=encoding) as r:
        if r.shapeType not in (shapefile.POLYGON, shapefile.POLYGONZ, shapefile.POLYGONM):
            raise ValueError(f"{path.name} holds {r.shapeTypeName} shapes; need Polygon footprints.")
        fields = [f[0] for f in r.fields[1:]]
        for sr in r.iterShapeRecords():
            if sr.shape.shapeType == shapefile.NULL:
                continue
            geom = dict(sr.shape.__geo_interface__)
            if tf is not None:
                geom["coordinates"] = _reproject(geom["coordinates"], tf)
            features.append({"properties": dict(zip(fields, sr.record)), "geometry": geom})
    return structures_from_features(features, mapping)
