"""Command line: `python -m microgrid.cli select ...` builds a neighborhood from a footprint layer."""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from microgrid.community_load.neighborhood_overlay import write_neighborhood_overlay
from microgrid.geo.classify import AttributeMapping
from microgrid.geo.geojson import read_structures
from microgrid.geo.selection import make_neighborhood, read_boundary
from microgrid.geo.shapefile_reader import read_shapefile_structures
from microgrid.geo.types import UseClass


def _parse(argv: list[str] | None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="microgrid")
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("select", help="Select structures from a footprint layer and summarise (optionally write a scenario overlay).")
    s.add_argument("layer", help="footprints: .shp or GeoJSON")
    s.add_argument("--boundary", help="polygon file (GeoJSON or .shp) bounding the neighborhood")
    s.add_argument("--bbox", type=float, nargs=4, metavar=("MINLON", "MINLAT", "MAXLON", "MAXLAT"))
    s.add_argument("--center", type=float, nargs=2, metavar=("LON", "LAT"))
    s.add_argument("--radius-m", type=float)
    s.add_argument("--ids", nargs="+", help="structure ids")
    s.add_argument("--crs", help="CRS for shapefile layers without a .prj")
    s.add_argument("--boundary-crs", help="CRS for a boundary shapefile without a .prj")
    s.add_argument("--map", nargs="*", default=[], metavar="FIELD=COLUMN",
                   help="attribute mapping, e.g. id=BLDG_ID use=USE stories=STORIES units=UNITS")
    s.add_argument("--name", default="selection")
    s.add_argument("--base-config", help="baseline scenario; with --out-overlay writes fixed counts onto it")
    s.add_argument("--out-overlay")
    return p.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    a = _parse(argv)
    mapping = AttributeMapping(**dict(kv.split("=", 1) for kv in a.map)) if a.map else None
    layer = Path(a.layer)
    structures = (read_shapefile_structures(layer, mapping, crs=a.crs) if layer.suffix.lower() == ".shp"
                  else read_structures(layer, mapping))
    criteria: dict = {}
    if a.boundary:
        criteria["boundary"] = read_boundary(a.boundary, crs=a.boundary_crs)
    if a.bbox:
        criteria["bbox"] = tuple(a.bbox)
    if a.center:
        criteria["center"], criteria["radius_m"] = tuple(a.center), a.radius_m
    if a.ids:
        criteria["ids"] = a.ids
    try:
        n = make_neighborhood(a.name, structures, **criteria)
    except ValueError as e:
        print(f"error: {e}", file=sys.stderr)
        return 2
    summary = {"name": n.name, "structures": n.n_structures, "footprint_m2": round(n.total_footprint_m2),
               "by_use": {u.value: c for u, c in n.count_by_use().items()}}
    if a.out_overlay:
        if not a.base_config:
            print("error: --out-overlay needs --base-config", file=sys.stderr)
            return 2
        summary["skipped_unmodeled"] = write_neighborhood_overlay(a.out_overlay, n, a.base_config)
        summary["overlay"] = a.out_overlay
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
