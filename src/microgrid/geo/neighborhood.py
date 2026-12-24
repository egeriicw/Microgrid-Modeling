"""Build a Neighborhood from a footprint layer and a boundary."""

from __future__ import annotations

from pathlib import Path

from microgrid.geo.classify import AttributeMapping
from microgrid.geo.geojson import read_structures
from microgrid.geo.geometry import point_in_ring
from microgrid.geo.shapefile_reader import read_shapefile_structures
from microgrid.geo.types import Neighborhood, Ring

# Layer formats people will try that this reader does not handle; refused by name rather than parsed as GeoJSON.
_UNSUPPORTED = {
    ".zip": "unzip the archive and pass the .shp inside it",
    ".gpkg": "GeoPackage is not supported; export the layer as a Shapefile or GeoJSON",
    ".gdb": "file geodatabases are not supported; export the layer as a Shapefile or GeoJSON",
}


def build_neighborhood(
    name: str,
    structures_path: Path | str,
    boundary: Ring,
    mapping: AttributeMapping | None = None,
    crs: str | int | None = None,
) -> Neighborhood:
    """Keep structures whose centroid falls inside `boundary` (lon/lat ring).

    The layer format follows the extension: `.shp` is read as a Shapefile (reprojected to WGS84 from its
    .prj, or from `crs`), anything else as GeoJSON (always lon/lat, so `crs` is refused for it).
    """
    if len(boundary) < 3:
        raise ValueError("boundary needs at least 3 vertices")
    suffix = Path(structures_path).suffix.lower()
    if suffix in _UNSUPPORTED:
        raise ValueError(f"{Path(structures_path).name}: {_UNSUPPORTED[suffix]}.")
    if suffix == ".shp":
        structures = read_shapefile_structures(structures_path, mapping, crs=crs)
    elif crs is not None:
        raise ValueError("crs applies to shapefiles only; GeoJSON is read as lon/lat.")
    else:
        structures = read_structures(structures_path, mapping)
    inside = tuple(s for s in structures if point_in_ring(s.centroid, boundary))
    return Neighborhood(name=name, boundary=boundary, structures=inside)
