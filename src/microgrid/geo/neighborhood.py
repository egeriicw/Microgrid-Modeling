"""Build a Neighborhood from a footprint layer and a boundary."""
from __future__ import annotations

from pathlib import Path

from microgrid.geo.types import Neighborhood, Ring
from microgrid.geo.classify import AttributeMapping
from microgrid.geo.geojson import read_structures
from microgrid.geo.shapefile_reader import read_shapefile_structures
from microgrid.geo.geometry import point_in_ring


def build_neighborhood(
    name: str,
    structures_path: Path | str,
    boundary: Ring,
    mapping: AttributeMapping | None = None,
    crs: str | int | None = None,
) -> Neighborhood:
    """Keep structures whose centroid falls inside `boundary` (lon/lat ring).

    The layer format follows the extension: `.shp` is read as a Shapefile (reprojected to
    WGS84 from its .prj, or from `crs`), anything else as GeoJSON (always lon/lat).
    """
    if len(boundary) < 3:
        raise ValueError("boundary needs at least 3 vertices")
    if Path(structures_path).suffix.lower() == ".shp":
        structures = read_shapefile_structures(structures_path, mapping, crs=crs)
    elif crs is not None:
        raise ValueError("crs applies to shapefiles only; GeoJSON is read as lon/lat.")
    else:
        structures = read_structures(structures_path, mapping)
    inside = tuple(s for s in structures if point_in_ring(s.centroid, boundary))
    return Neighborhood(name=name, boundary=boundary, structures=inside)
