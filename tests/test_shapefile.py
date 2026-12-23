"""Shapefile footprint import, including reprojection from a projected CRS."""
from __future__ import annotations

import pytest
import shapefile
from pyproj import CRS, Transformer

from microgrid.geo import AttributeMapping, UseClass, read_shapefile_structures

UTM18 = CRS.from_epsg(32618)          # metres; covers Washington DC
ORIGIN = Transformer.from_crs(4326, UTM18, always_xy=True).transform(-77.0365, 38.8977)


def _square(x0, y0, side):
    # pyshp: outer rings clockwise
    return [[x0, y0], [x0, y0 + side], [x0 + side, y0 + side], [x0 + side, y0], [x0, y0]]


def _write(tmp_path, shapes, records, *, prj=True, name="bldg", fields=(("BLDG_ID", "C", 12), ("USE", "C", 20), ("STORIES", "N", 4))):
    base = tmp_path / name
    with shapefile.Writer(str(base), shapeType=shapefile.POLYGON) as w:
        for f in fields:
            w.field(*f)
        for parts, rec in zip(shapes, records):
            if parts is None:
                w.null()
            else:
                w.poly(parts)
            w.record(*rec)
    if prj:
        base.with_suffix(".prj").write_text(UTM18.to_wkt())
    return base.with_suffix(".shp")


MAP = AttributeMapping(id="BLDG_ID", use="USE", stories="STORIES")


def test_projected_layer_is_reprojected_and_area_is_in_square_metres(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 20)]], [("A1", "Apartment", 5)])
    [s] = read_shapefile_structures(shp, MAP)
    assert s.id == "A1" and s.stories == 5 and s.use == UseClass.RESIDENTIAL_MF
    assert s.footprint_m2 == pytest.approx(400, rel=0.01)          # 20 m x 20 m
    lon, lat = s.centroid
    assert (-77.04, 38.89) < (lon, lat) < (-77.03, 38.91)           # lands in DC, not at ~(500000, 4.3e6)


def test_layer_already_in_lonlat_is_not_transformed(tmp_path):
    shp = _write(tmp_path, [[_square(-77.0, 38.9, 0.0002)]], [("B", "House", 2)], prj=False)
    with pytest.raises(ValueError, match="no .prj"):
        read_shapefile_structures(shp, MAP)
    [s] = read_shapefile_structures(shp, MAP, crs="EPSG:4326")
    assert s.centroid == pytest.approx((-77.0 + 0.0001, 38.9 + 0.0001), abs=1e-6)


def test_crs_argument_overrides_prj(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 10)]], [("C", "House", 1)], prj=False)
    [s] = read_shapefile_structures(shp, MAP, crs=32618)
    assert s.footprint_m2 == pytest.approx(100, rel=0.01)


def test_holes_are_ignored_and_multipart_gives_one_structure_per_part(tmp_path):
    x, y = ORIGIN
    outer = _square(x, y, 40)
    hole = [list(reversed(p)) for p in _square(x + 10, y + 10, 10)]  # counter-clockwise = hole
    shp = _write(tmp_path, [[outer, hole], [_square(x + 100, y, 10), _square(x + 200, y, 10)]],
                 [("H", "House", 2), ("M", "House", 2)])
    got = read_shapefile_structures(shp, MAP)
    by = {s.id: s for s in got}
    assert by["H"].footprint_m2 == pytest.approx(1600, rel=0.01)    # hole not subtracted: outer ring only
    assert set(by) == {"H", "M#0", "M#1"}


def test_null_geometry_skipped_and_wrong_shape_type_refused(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [None, [_square(x, y, 10)]], [("N", "House", 1), ("K", "House", 1)])
    assert [s.id for s in read_shapefile_structures(shp, MAP)] == ["K"]

    pts = tmp_path / "pts"
    with shapefile.Writer(str(pts), shapeType=shapefile.POINT) as w:
        w.field("ID", "C")
        w.point(1, 2)
        w.record("p")
    pts.with_suffix(".prj").write_text(UTM18.to_wkt())
    with pytest.raises(ValueError, match="need Polygon"):
        read_shapefile_structures(pts.with_suffix(".shp"), MAP)


def test_extension_optional_and_missing_file(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 10)]], [("E", "House", 1)])
    assert len(read_shapefile_structures(shp.with_suffix(""), MAP)) == 1
    with pytest.raises(FileNotFoundError):
        read_shapefile_structures(tmp_path / "nope.shp", MAP)


def test_shapefile_feeds_build_neighborhood(tmp_path):
    from microgrid.geo import build_neighborhood
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 20)], [_square(x + 500, y, 20)]],
                 [("In", "Apartment", 4), ("Out", "Apartment", 4)])
    structs = read_shapefile_structures(shp, MAP)
    lon, lat = structs[0].centroid
    box = ((lon - 0.0005, lat - 0.0005), (lon + 0.0005, lat - 0.0005),
           (lon + 0.0005, lat + 0.0005), (lon - 0.0005, lat + 0.0005), (lon - 0.0005, lat - 0.0005))
    n = build_neighborhood("t", shp, box, MAP)
    assert [s.id for s in n.structures] == ["In"]
    with pytest.raises(ValueError, match="shapefiles only"):
        build_neighborhood("t", tmp_path / "x.geojson", box, crs="EPSG:4326")
