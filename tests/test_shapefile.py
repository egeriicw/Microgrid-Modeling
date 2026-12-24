"""Shapefile footprint import, including reprojection from a projected CRS.

All layers here are synthetic squares written with pyshp; no real footprint file is used.
"""

from __future__ import annotations

import math
import struct
import warnings
from pathlib import Path

import pytest
import shapefile
from pyproj import CRS, Transformer

from microgrid.geo import AttributeMapping, UseClass, build_neighborhood, read_shapefile_structures
from microgrid.geo.geojson import structures_from_features

UTM18 = CRS.from_epsg(32618)  # metres; one UTM zone, chosen only because it is a common projected CRS
ORIGIN = Transformer.from_crs(4326, UTM18, always_xy=True).transform(-77.0365, 38.8977)

ESRI_WGS84_PRJ = (
    'GEOGCS["GCS_WGS_1984",DATUM["D_WGS_1984",SPHEROID["WGS_1984",6378137.0,298.257223563]],'
    'PRIMEM["Greenwich",0.0],UNIT["Degree",0.0174532925199433]]'
)


def _square(x0: float, y0: float, side: float) -> list[list[float]]:
    # pyshp: outer rings clockwise
    return [[x0, y0], [x0, y0 + side], [x0 + side, y0 + side], [x0 + side, y0], [x0, y0]]


FIELDS = (("BLDG_ID", "C", 12), ("USE", "C", 20), ("STORIES", "N", 4))


def _write(tmp_path, shapes, records, *, prj: str | None = "utm", name="bldg", fields=FIELDS) -> Path:
    base = tmp_path / name
    with shapefile.Writer(str(base), shapeType=shapefile.POLYGON) as w:
        for f in fields:
            w.field(*f)
        for parts, rec in zip(shapes, records, strict=True):
            if parts is None:
                w.null()
            else:
                w.poly(parts)
            w.record(*rec)
    if prj == "utm":
        base.with_suffix(".prj").write_text(UTM18.to_wkt())
    elif prj is not None:
        base.with_suffix(".prj").write_text(prj)
    return base.with_suffix(".shp")


MAP = AttributeMapping(id="BLDG_ID", use="USE", stories="STORIES")


# -- behaviour ported from the other branch ----------------------------------------------------


def test_projected_layer_is_reprojected_and_area_is_in_square_metres(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 20)]], [("A1", "Apartment", 5)])
    [s] = read_shapefile_structures(shp, MAP)
    assert s.id == "A1" and s.stories == 5 and s.use == UseClass.RESIDENTIAL_MF
    assert s.footprint_m2 == pytest.approx(400, rel=0.01)  # 20 m x 20 m
    lon, lat = s.centroid
    assert -77.04 < lon < -77.03 and 38.89 < lat < 38.91  # lon/lat, not ~(500000, 4.3e6)


def test_layer_in_another_region_reprojects_too(tmp_path):
    utm10 = CRS.from_epsg(32610)
    x, y = Transformer.from_crs(4326, utm10, always_xy=True).transform(-122.33, 47.61)
    shp = _write(tmp_path, [[_square(x, y, 10)]], [("W", "House", 1)], prj=utm10.to_wkt())
    [s] = read_shapefile_structures(shp, MAP)
    assert s.centroid == pytest.approx((-122.33, 47.61), abs=1e-3)
    assert s.footprint_m2 == pytest.approx(100, rel=0.01)


def test_missing_prj_refused_unless_crs_given(tmp_path):
    shp = _write(tmp_path, [[_square(-77.0, 38.9, 0.0002)]], [("B", "House", 2)], prj=None)
    with pytest.raises(ValueError, match="no .prj"):
        read_shapefile_structures(shp, MAP)
    [s] = read_shapefile_structures(shp, MAP, crs="EPSG:4326")
    assert s.centroid == pytest.approx((-77.0 + 0.0001, 38.9 + 0.0001), abs=1e-6)


def test_crs_argument_overrides_prj(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 10)]], [("C", "House", 1)], prj=ESRI_WGS84_PRJ)
    with pytest.warns(UserWarning, match=r"bldg\.prj says 'WGS 84'.*UTM zone 18N"):
        [s] = read_shapefile_structures(shp, MAP, crs=32618)
    assert s.footprint_m2 == pytest.approx(100, rel=0.01)


def test_unreadable_prj_with_crs_override_warns_and_uses_the_override(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 10)]], [("C", "House", 1)], prj="garbage")
    with pytest.warns(UserWarning, match="could not be read"):
        [s] = read_shapefile_structures(shp, MAP, crs=32618)
    assert s.footprint_m2 == pytest.approx(100, rel=0.01)


def test_island_inside_a_courtyard_is_a_building_again(tmp_path):
    x, y = ORIGIN
    outer, hole, island = _square(x, y, 100), list(reversed(_square(x + 20, y + 20, 60))), _square(x + 40, y + 40, 10)
    shp = _write(tmp_path, [[outer, hole, island]], [("I", "House", 1)])
    got = sorted(s.footprint_m2 for s in read_shapefile_structures(shp, MAP))
    assert got == pytest.approx([100, 10_000], rel=0.01)


def test_mapping_field_check_names_the_layer_fields(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 10)]], [("C", "House", 1)])
    with pytest.raises(ValueError, match=r"stories='FLOORS'.*BLDG_ID, USE, STORIES"):
        read_shapefile_structures(shp, AttributeMapping(id="BLDG_ID", use="USE", stories="FLOORS"))


def test_footprint_larger_than_any_building_refused(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 4000)]], [("big", "House", 1)])  # 16 km2
    with pytest.raises(ValueError, match="larger than any building"):
        read_shapefile_structures(shp, MAP)


def test_holes_are_ignored_and_multipart_gives_one_structure_per_part(tmp_path):
    x, y = ORIGIN
    outer = _square(x, y, 40)
    hole = list(reversed(_square(x + 10, y + 10, 10)))  # counter-clockwise = hole
    shp = _write(
        tmp_path,
        [[outer, hole], [_square(x + 100, y, 10), _square(x + 200, y, 10)]],
        [("H", "House", 2), ("M", "House", 2)],
    )
    by = {s.id: s for s in read_shapefile_structures(shp, MAP)}
    assert by["H"].footprint_m2 == pytest.approx(1600, rel=0.01)  # outer ring only, as the GeoJSON reader
    assert set(by) == {"H", "M#0", "M#1"}


def test_wrong_layer_shape_type_refused(tmp_path):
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
    x, y = ORIGIN
    shp = _write(
        tmp_path, [[_square(x, y, 20)], [_square(x + 500, y, 20)]], [("In", "Apartment", 4), ("Out", "Apartment", 4)]
    )
    lon, lat = read_shapefile_structures(shp, MAP)[0].centroid
    d = 0.0005
    box = ((lon - d, lat - d), (lon + d, lat - d), (lon + d, lat + d), (lon - d, lat + d), (lon - d, lat - d))
    n = build_neighborhood("t", shp, box, MAP)
    assert [s.id for s in n.structures] == ["In"]
    assert n.crs == "EPSG:4326"
    # upper-case extension dispatches the same way
    upper = shp.with_name("bldg.SHP")
    if not upper.exists():  # case-sensitive file system
        for ext in (".shp", ".shx", ".dbf", ".prj"):
            shp.with_suffix(ext).rename(shp.with_suffix(ext.upper()))
    assert [s.id for s in build_neighborhood("t", upper, box, MAP).structures] == ["In"]


def test_crs_with_geojson_refused(tmp_path):
    gj = tmp_path / "x.geojson"
    gj.write_text('{"type": "FeatureCollection", "features": []}')
    box = ((0.0, 0.0), (1.0, 0.0), (1.0, 1.0))
    with pytest.raises(ValueError, match="shapefiles only"):
        build_neighborhood("t", gj, box, crs="EPSG:4326")


def test_structures_from_features_matches_read_structures(tmp_path):
    from microgrid.geo import read_structures

    feats = [
        {
            "type": "Feature",
            "properties": {"BLDG_ID": "g1", "USE": "House"},
            "geometry": {"type": "Polygon", "coordinates": [_square(-77.0, 38.9, 0.0002)]},
        }
    ]
    gj = tmp_path / "g.geojson"
    import json

    gj.write_text(json.dumps({"type": "FeatureCollection", "features": feats}))
    assert structures_from_features(feats, MAP) == read_structures(gj, MAP)


# -- hardening ---------------------------------------------------------------------------------


def test_null_shapes_skipped_with_a_warning_naming_the_count(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [None, [_square(x, y, 10)], None], [("N", "House", 1), ("K", "House", 1), ("Z", "", 0)])
    with pytest.warns(UserWarning, match="skipped 2 null"):
        got = read_shapefile_structures(shp, MAP)
    assert [s.id for s in got] == ["K"]


def test_no_warning_when_nothing_skipped(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 10)]], [("K", "House", 1)])
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        read_shapefile_structures(shp, MAP)


def test_empty_layer_refused(tmp_path):
    shp = _write(tmp_path, [], [])
    with pytest.raises(ValueError, match="no polygon footprints"):
        read_shapefile_structures(shp, MAP)


def test_all_null_layer_refused(tmp_path):
    shp = _write(tmp_path, [None, None], [("a", "", 0), ("b", "", 0)])
    with pytest.raises(ValueError, match="no polygon footprints"), pytest.warns(UserWarning):
        read_shapefile_structures(shp, MAP)


def _patch_record_shape_type(shp: Path, record_index: int, new_type: int) -> None:
    """Rewrite one record's shape type in place (pyshp's writer refuses mixed layers, real files may not)."""
    data = bytearray(shp.read_bytes())
    pos = 100
    for _ in range(record_index):
        (length_words,) = struct.unpack(">i", data[pos + 4 : pos + 8])
        pos += 8 + 2 * length_words
    struct.pack_into("<i", data, pos + 8, new_type)
    shp.write_bytes(bytes(data))


def test_mixed_geometry_record_refused_not_skipped(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 10)], [_square(x + 50, y, 10)]], [("a", "House", 1), ("b", "House", 1)])
    _patch_record_shape_type(shp, 1, shapefile.POLYLINE)
    with pytest.raises(ValueError, match=r"bldg\.shp.*(record 1|oid: 1)"):
        read_shapefile_structures(shp, MAP)


def test_unknown_projection_in_prj_is_a_clear_error(tmp_path):
    shp = _write(tmp_path, [[_square(0, 0, 10)]], [("u", "House", 1)], prj='PROJCS["made up",NONSENSE[1]]')
    with pytest.raises(ValueError, match=r"bldg\.prj.*not a coordinate system"):
        read_shapefile_structures(shp, MAP)


def test_unknown_crs_override_is_a_clear_error(tmp_path):
    shp = _write(tmp_path, [[_square(0, 0, 10)]], [("u", "House", 1)])
    with pytest.raises(ValueError, match="crs 'EPSG:99999999'"):
        read_shapefile_structures(shp, MAP, crs="EPSG:99999999")


def test_engineering_crs_without_earth_reference_refused(tmp_path):
    local = 'LOCAL_CS["site grid",LOCAL_DATUM["arbitrary",0],UNIT["metre",1],AXIS["X",EAST],AXIS["Y",NORTH]]'
    shp = _write(tmp_path, [[_square(0, 0, 10)]], [("u", "House", 1)], prj=local)
    with pytest.raises(ValueError, match="cannot be converted to lon/lat"):
        read_shapefile_structures(shp, MAP)


def test_coordinates_already_wgs84_with_esri_prj_are_unchanged(tmp_path):
    shp = _write(tmp_path, [[_square(-77.0, 38.9, 0.0002)]], [("g", "House", 1)], prj=ESRI_WGS84_PRJ)
    [s] = read_shapefile_structures(shp, MAP)
    assert s.centroid == pytest.approx((-76.9999, 38.9001), abs=1e-7)


def test_prj_says_lonlat_but_coordinates_are_metres_is_refused(tmp_path):
    x, y = ORIGIN
    shp = _write(tmp_path, [[_square(x, y, 10)]], [("m", "House", 1)], prj=ESRI_WGS84_PRJ)
    with pytest.raises(ValueError, match="outside lon/lat range"):
        read_shapefile_structures(shp, MAP)


def test_non_finite_coordinates_refused(tmp_path):
    x, y = ORIGIN
    sq = _square(x, y, 10)
    sq[1] = [math.nan, y + 10]
    shp = _write(tmp_path, [[sq]], [("n", "House", 1)])
    with pytest.raises(ValueError, match="record 0"):
        read_shapefile_structures(shp, MAP)


def test_degenerate_polygon_is_skipped_with_warning(tmp_path):
    x, y = ORIGIN
    flat = [[x, y], [x, y + 10], [x, y + 20], [x, y]]  # zero area
    shp = _write(tmp_path, [[flat], [_square(x, y, 10)]], [("f", "House", 1), ("ok", "House", 1)])
    with pytest.warns(UserWarning, match="zero-area"):
        got = read_shapefile_structures(shp, MAP)
    assert [s.id for s in got] == ["ok"]


def test_oversized_prj_refused(tmp_path):
    shp = _write(tmp_path, [[_square(0, 0, 10)]], [("u", "House", 1)], prj="X" * 200_000)
    with pytest.raises(ValueError, match="too large"):
        read_shapefile_structures(shp, MAP)


def test_zip_archives_are_refused_explicitly(tmp_path):
    z = tmp_path / "layer.zip"
    z.write_bytes(b"PK\x03\x04")
    box = ((0.0, 0.0), (1.0, 0.0), (1.0, 1.0))
    with pytest.raises(ValueError, match="unzip"):
        build_neighborhood("t", z, box)
