"""Independent QA review of the Shapefile footprint reader and the GeoJSON path it shares.

Every layer is synthetic, written with pyshp in a temporary folder. Expected areas and centroids are
computed here independently (pyproj geodesic area, pyproj inverse projection), not with the module's helpers.
Tests marked "DEFECT" fail on the reviewed code on purpose; they stay failing until fixed.
"""

from __future__ import annotations

import json
import time
import warnings
from pathlib import Path

import pytest
import shapefile
from pyproj import CRS, Geod, Transformer

from microgrid.geo import AttributeMapping, build_neighborhood, read_shapefile_structures, read_structures

UTM18 = CRS.from_epsg(32618)
MD_FT = CRS.from_epsg(2248)  # NAD83 / Maryland (ftUS): a projected CRS in US survey feet
GK4 = CRS.from_epsg(31468)  # DHDN / 3-degree Gauss-Kruger zone 4: EPSG axis order is northing first
GEOD = Geod(ellps="WGS84")
LON0, LAT0 = -77.0365, 38.8977
FT = 1200 / 3937  # metres per US survey foot

MAP = AttributeMapping(id="ID", use="USE")


def _to(crs: CRS, lon: float, lat: float) -> tuple[float, float]:
    return Transformer.from_crs(4326, crs, always_xy=True).transform(lon, lat)


def _from(crs: CRS, x: float, y: float) -> tuple[float, float]:
    return Transformer.from_crs(crs, 4326, always_xy=True).transform(x, y)


def _sq(x: float, y: float, s: float, *, clockwise: bool = True) -> list[list[float]]:
    ring = [[x, y], [x, y + s], [x + s, y + s], [x + s, y], [x, y]]
    return ring if clockwise else ring[::-1]


def _write(
    tmp_path: Path,
    name: str,
    shapes: list[list[list[list[float]]]],
    *,
    prj: str | None,
    shape_type: int = shapefile.POLYGON,
    fields: tuple[tuple[str, str, int], ...] = (("ID", "C", 10), ("USE", "C", 20)),
    records: list[list[object]] | None = None,
    encoding: str = "utf-8",
) -> Path:
    base = tmp_path / name
    with shapefile.Writer(str(base), shapeType=shape_type, encoding=encoding) as w:
        for f in fields:
            w.field(*f)
        for i, parts in enumerate(shapes):
            if shape_type == shapefile.POLYGONZ:
                w.polyz(parts)
            elif shape_type == shapefile.POLYGONM:
                w.polym(parts)
            else:
                w.poly(parts)
            w.record(*(records[i] if records else [f"b{i}", "house"]))
    if prj is not None:
        base.with_suffix(".prj").write_text(prj)
    return base.with_suffix(".shp")


def _geodesic_area(crs: CRS, ring: list[list[float]]) -> float:
    lons, lats = zip(*(_from(crs, x, y) for x, y, *_ in ring), strict=True)
    area, _ = GEOD.polygon_area_perimeter(lons, lats)
    return abs(area)


def _read(path: Path, **kw):
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # nothing in these clean layers should warn
        return read_shapefile_structures(path, MAP, **kw)


# ---------------------------------------------------------------------------------------------
# Areas and centroids after reprojection, checked independently
# ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("crs", "side"),
    [(UTM18, 20.0), (MD_FT, 20.0 / FT), (UTM18, 150.0)],
    ids=["utm_metres_20m", "state_plane_feet_20m", "utm_metres_150m"],
)
def test_area_and_centroid_match_independent_geodesy(tmp_path, crs, side):
    x0, y0 = _to(crs, LON0, LAT0)
    ring = _sq(x0, y0, side)
    s = _read(_write(tmp_path, "a", [[ring]], prj=crs.to_wkt()))[0]
    assert s.footprint_m2 == pytest.approx(_geodesic_area(crs, ring), rel=5e-3)
    cx, cy = _from(crs, x0 + side / 2, y0 + side / 2)
    assert s.centroid[0] == pytest.approx(cx, abs=2e-6)
    assert s.centroid[1] == pytest.approx(cy, abs=2e-6)


def test_esri_flavour_prj_in_feet_reads_the_same(tmp_path):
    x0, y0 = _to(MD_FT, LON0, LAT0)
    ring = _sq(x0, y0, 20 / FT)
    a = _read(_write(tmp_path, "ogc", [[ring]], prj=MD_FT.to_wkt()))[0]
    b = _read(_write(tmp_path, "esri", [[ring]], prj=MD_FT.to_wkt("WKT1_ESRI")))[0]
    assert a.footprint_m2 == pytest.approx(b.footprint_m2, rel=1e-9)
    assert a.centroid == pytest.approx(b.centroid, abs=1e-9)


def test_northing_first_crs_is_read_as_x_easting(tmp_path):
    """Shapefile coordinates are always x=easting, y=northing, whatever the CRS's declared axis order."""
    assert GK4.axis_info[0].direction == "north"
    x0, y0 = _to(GK4, 12.0, 50.0)
    s = _read(_write(tmp_path, "gk", [[_sq(x0, y0, 20)]], prj=GK4.to_wkt()))[0]
    assert s.centroid[0] == pytest.approx(12.0, abs=1e-3)
    assert s.centroid[1] == pytest.approx(50.0, abs=1e-3)
    assert s.footprint_m2 == pytest.approx(_geodesic_area(GK4, _sq(x0, y0, 20)), rel=5e-3)


@pytest.mark.parametrize("crs", [CRS.from_epsg(4326), CRS.from_epsg(4269)], ids=["epsg4326", "nad83"])
def test_latitude_first_geographic_crs_keeps_lon_lat_order(tmp_path, crs):
    s = _read(_write(tmp_path, "g", [[_sq(LON0, LAT0, 0.0002)]], prj=crs.to_wkt()))[0]
    assert s.centroid == pytest.approx((LON0 + 0.0001, LAT0 + 0.0001), abs=1e-6)


def test_metres_written_with_a_geographic_prj_are_not_read_as_a_continent(tmp_path):
    """DEFECT (minor): small metre values (here 10..30) are inside lon/lat range, so a layer in metres
    with a lon/lat .prj is read as one 'building' of about 4.7 million km2 without complaint. A footprint
    larger than any building (say 1 km2) should at least be refused or warned about."""
    path = _write(tmp_path, "m", [[_sq(10, 10, 20)]], prj=CRS.from_epsg(4326).to_wkt())
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        try:
            out = read_shapefile_structures(path, MAP)
        except ValueError:
            return
    assert out[0].footprint_m2 < 1e6 or caught


def test_crs_override_that_contradicts_the_prj_is_not_silent(tmp_path):
    """DEFECT (judgment for the lead): with both a .prj and a different `crs`, the .prj is ignored without
    a word. Here a UTM layer read as Maryland feet lands in Canada. The project rule is to never silently
    ignore an input; at least a warning naming both systems is expected."""
    x0, y0 = _to(UTM18, LON0, LAT0)
    path = _write(tmp_path, "o", [[_sq(x0, y0, 20)]], prj=UTM18.to_wkt())
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        try:
            read_shapefile_structures(path, MAP, crs="EPSG:2248")
        except ValueError:
            return
    assert any("prj" in str(w.message).lower() for w in caught)


def test_crs_override_equal_to_prj_is_quiet(tmp_path):
    x0, y0 = _to(UTM18, LON0, LAT0)
    path = _write(tmp_path, "q", [[_sq(x0, y0, 20)]], prj=UTM18.to_wkt())
    assert len(_read(path, crs=32618)) == 1


# ---------------------------------------------------------------------------------------------
# Rings: holes, multipart, winding, Z and M
# ---------------------------------------------------------------------------------------------


def _utm_origin() -> tuple[float, float]:
    return _to(UTM18, LON0, LAT0)


def test_hole_does_not_change_outer_area(tmp_path):
    x0, y0 = _utm_origin()
    outer, hole = _sq(x0, y0, 20), _sq(x0 + 5, y0 + 5, 5, clockwise=False)
    with_hole = _read(_write(tmp_path, "h", [[outer, hole]], prj=UTM18.to_wkt()))
    plain = _read(_write(tmp_path, "p", [[outer]], prj=UTM18.to_wkt()))
    assert len(with_hole) == 1
    assert with_hole[0].footprint_m2 == pytest.approx(plain[0].footprint_m2, rel=1e-12)


def test_multipart_gives_one_structure_per_part_with_independent_areas(tmp_path):
    x0, y0 = _utm_origin()
    a, b = _sq(x0, y0, 20), _sq(x0 + 100, y0, 10)
    out = _read(_write(tmp_path, "mp", [[a, b]], prj=UTM18.to_wkt()))
    assert [s.id for s in out] == ["b0#0", "b0#1"]
    assert out[0].footprint_m2 == pytest.approx(_geodesic_area(UTM18, a), rel=5e-3)
    assert out[1].footprint_m2 == pytest.approx(_geodesic_area(UTM18, b), rel=5e-3)


def test_single_counter_clockwise_ring_still_counts(tmp_path):
    x0, y0 = _utm_origin()
    out = read_shapefile_structures(
        _write(tmp_path, "ccw", [[_sq(x0, y0, 20, clockwise=False)]], prj=UTM18.to_wkt()), MAP
    )
    assert len(out) == 1 and out[0].footprint_m2 == pytest.approx(400, rel=5e-3)


def test_reversed_winding_with_a_hole_does_not_report_the_hole_as_the_building(tmp_path):
    """DEFECT: outer ring counter-clockwise and hole clockwise (the GeoJSON convention, common in files
    converted by hand-written tools). pyshp takes the clockwise ring as the exterior, so the reader returns
    the 25 m2 courtyard as the footprint and silently drops the 400 m2 building."""
    x0, y0 = _utm_origin()
    outer, hole = _sq(x0, y0, 20, clockwise=False), _sq(x0 + 5, y0 + 5, 5, clockwise=True)
    path = _write(tmp_path, "rev", [[outer, hole]], prj=UTM18.to_wkt())
    with warnings.catch_warnings(record=True):
        warnings.simplefilter("always")
        try:
            out = read_shapefile_structures(path, MAP)
        except ValueError:
            return
    assert max(s.footprint_m2 for s in out) == pytest.approx(400, rel=5e-3)


@pytest.mark.parametrize("shape_type", [shapefile.POLYGONZ, shapefile.POLYGONM], ids=["Z", "M"])
def test_z_and_m_polygons_read_like_plain_polygons(tmp_path, shape_type):
    x0, y0 = _utm_origin()
    ring = _sq(x0, y0, 20)
    plain = _read(_write(tmp_path, "p", [[ring]], prj=UTM18.to_wkt()))[0]
    zm = _read(_write(tmp_path, "zm", [[[[*p, 7.5] for p in ring]]], prj=UTM18.to_wkt(), shape_type=shape_type))[0]
    assert zm.footprint_m2 == pytest.approx(plain.footprint_m2, rel=1e-12)
    assert zm.centroid == pytest.approx(plain.centroid, abs=1e-12)


# ---------------------------------------------------------------------------------------------
# Attributes: encoding, field-name case
# ---------------------------------------------------------------------------------------------


def test_non_utf8_attribute_text_is_a_plain_error_not_mojibake(tmp_path):
    x0, y0 = _utm_origin()
    path = _write(tmp_path, "l1", [[_sq(x0, y0, 20)]], prj=UTM18.to_wkt(), records=[["b0", "café"]], encoding="latin-1")
    with pytest.raises(ValueError, match="could not be read"):
        read_shapefile_structures(path, MAP)
    assert read_shapefile_structures(path, MAP, encoding="latin-1")[0].subtype is not None


def test_mapping_field_absent_from_the_layer_is_not_silently_ignored(tmp_path):
    """DEFECT: the layer's fields are `id`/`use` (lower case), the mapping names `ID`/`USE`. The reader
    knows the field list, yet every mapped attribute silently becomes None and the id falls back to the
    record number. A mapping that names a field the layer does not have should be refused (or at least
    warned about, naming the fields that do exist)."""
    x0, y0 = _utm_origin()
    path = _write(
        tmp_path,
        "case",
        [[_sq(x0, y0, 20)]],
        prj=UTM18.to_wkt(),
        fields=(("id", "C", 10), ("use", "C", 20)),
        records=[["lower", "house"]],
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        try:
            out = read_shapefile_structures(path, MAP)
        except ValueError:
            return
    assert caught or out[0].id == "lower"


# ---------------------------------------------------------------------------------------------
# Scale
# ---------------------------------------------------------------------------------------------


def test_five_thousand_records_read_quickly_and_completely(tmp_path):
    x0, y0 = _utm_origin()
    shapes = [[_sq(x0 + 30 * (i % 100), y0 + 30 * (i // 100), 20)] for i in range(5000)]
    path = _write(tmp_path, "big", shapes, prj=UTM18.to_wkt())
    t = time.perf_counter()
    out = _read(path)
    elapsed = time.perf_counter() - t
    assert len(out) == 5000 and len({s.id for s in out}) == 5000
    assert elapsed < 10, f"5000 footprints took {elapsed:.1f}s"


# ---------------------------------------------------------------------------------------------
# GeoJSON path unchanged (outputs hand-checked against the pre-change reader on a HEAD export)
# ---------------------------------------------------------------------------------------------

D = 0.0001


def _gsq(lon: float, lat: float, side: float = D) -> list[list[float]]:
    return [[lon, lat], [lon + side, lat], [lon + side, lat + side], [lon, lat + side], [lon, lat]]


def _geojson(tmp_path: Path) -> Path:
    lon, lat = -77.0, 38.9
    feats = [
        {
            "type": "Feature",
            "properties": {"id": "a", "building": "apartments", "building:levels": "2"},
            "geometry": {"type": "Polygon", "coordinates": [_gsq(lon, lat), _gsq(lon + D / 4, lat + D / 4, D / 4)]},
        },
        {
            "type": "Feature",
            "id": "fid",
            "properties": {"building": "house"},
            "geometry": {
                "type": "MultiPolygon",
                "coordinates": [[_gsq(lon + 0.001, lat)], [[[lon, lat], [lon, lat], [lon, lat], [lon, lat]]]],
            },
        },
        {"type": "Feature", "properties": {"id": "pt"}, "geometry": {"type": "Point", "coordinates": [lon, lat]}},
        {"type": "Feature", "properties": None, "geometry": None},
    ]
    p = tmp_path / "s.geojson"
    p.write_text(json.dumps({"type": "FeatureCollection", "features": feats}))
    return p


def test_geojson_reader_output_unchanged(tmp_path):
    """Values recorded from the reader at HEAD (before this change) on the same layer."""
    out = read_structures(_geojson(tmp_path))
    assert [s.id for s in out] == ["a", "fid#0"]  # zero-area part 1 dropped, numbering kept
    assert out[0].footprint_m2 == pytest.approx(96.22462037983337, rel=1e-15)
    assert out[0].centroid == pytest.approx((-76.99995, 38.90005), abs=1e-12)
    assert out[0].stories == 2


def test_geojson_skips_zero_area_without_warning(tmp_path):
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        read_structures(_geojson(tmp_path))


def test_build_neighborhood_same_for_geojson_with_and_without_explicit_crs_none(tmp_path):
    p = _geojson(tmp_path)
    b = ((-77.01, 38.89), (-76.99, 38.89), (-76.99, 38.91), (-77.01, 38.91))
    assert build_neighborhood("n", p, b) == build_neighborhood("n", p, b, crs=None)
