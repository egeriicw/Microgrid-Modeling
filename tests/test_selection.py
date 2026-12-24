"""Selecting a neighborhood from a footprint layer, and turning it into a scenario overlay."""
from __future__ import annotations

import json
from pathlib import Path

import pytest
import shapefile
import yaml
from pyproj import CRS, Transformer

from microgrid import cli
from microgrid.community_load.neighborhood_overlay import overlay_for_neighborhood, write_neighborhood_overlay
from microgrid.community_load.synthetic.config import load_config
from microgrid.geo import UseClass, make_neighborhood, read_boundary, select_structures
from microgrid.geo.selection import haversine_m
from microgrid.geo.types import Structure

BASE = Path(__file__).parent.parent / "configs" / "scenarios" / "dc_multifamily_baseline.yaml"


def S(i, lon, lat, use=UseClass.RESIDENTIAL_MF, stories=2):
    return Structure(i, use, 300.0, (lon, lat), stories=stories, units=10)


LAYER = [S("a", -77.030, 38.900), S("b", -77.031, 38.900), S("c", -77.020, 38.910),
         S("d", -77.030, 38.9005, UseClass.COMMERCIAL, None), S("e", -77.0305, 38.9002, UseClass.RESIDENTIAL_SF, 2)]
BOX = (-77.035, 38.895, -77.025, 38.905)


def test_each_criterion_alone():
    assert {s.id for s in select_structures(LAYER, bbox=BOX)} == {"a", "b", "d", "e"}
    ring = ((-77.035, 38.895), (-77.025, 38.895), (-77.025, 38.905), (-77.035, 38.905))
    assert {s.id for s in select_structures(LAYER, boundary=ring)} == {"a", "b", "d", "e"}
    near = select_structures(LAYER, center=(-77.030, 38.900), radius_m=120)
    assert {s.id for s in near} == {"a", "b", "d", "e"} and haversine_m((-77.03, 38.9), (-77.031, 38.9)) == pytest.approx(86.5, abs=1)
    assert {s.id for s in select_structures(LAYER, radius_m=50, center=(-77.030, 38.900))} == {"a", "e"}   # d is 56 m away, e 49 m
    assert {s.id for s in select_structures(LAYER, ids=["c", "a"])} == {"a", "c"}
    assert {s.id for s in select_structures(LAYER, uses=[UseClass.COMMERCIAL])} == {"d"}


def test_criteria_combine_with_and_and_bad_input_is_refused():
    assert {s.id for s in select_structures(LAYER, bbox=BOX, uses=[UseClass.RESIDENTIAL_MF])} == {"a", "b"}
    for kw, msg in [({}, "at least one"), ({"center": (0, 0)}, "go together"),
                    ({"center": (0, 0), "radius_m": -1}, "positive"), ({"boundary": ((0, 0), (1, 1))}, "3 vertices"),
                    ({"bbox": (1, 1, 0, 0)}, "min < max")]:
        with pytest.raises(ValueError, match=msg):
            select_structures(LAYER, **kw)


def test_make_neighborhood_boundary_and_missing_ids():
    assert make_neighborhood("n", LAYER, bbox=BOX).boundary[0] == (-77.035, 38.895)
    n = make_neighborhood("n", LAYER, ids=["a", "c"])
    assert n.n_structures == 2 and all(n.boundary)                                 # hull box built from centroids
    with pytest.raises(ValueError, match="not in the layer: zz"):
        make_neighborhood("n", LAYER, ids=["a", "zz"])


def test_read_boundary_geojson_and_multi_polygon_refusal(tmp_path):
    ring = [[-77.1, 38.8], [-77.0, 38.8], [-77.0, 38.9], [-77.1, 38.9], [-77.1, 38.8]]
    one = tmp_path / "one.geojson"
    one.write_text(json.dumps({"type": "FeatureCollection", "features": [
        {"type": "Feature", "properties": {}, "geometry": {"type": "Polygon", "coordinates": [ring]}}]}))
    assert read_boundary(one)[0] == (-77.1, 38.8)
    two = tmp_path / "two.geojson"
    two.write_text(json.dumps({"type": "MultiPolygon", "coordinates": [[ring], [ring]]}))
    with pytest.raises(ValueError, match="exactly one boundary polygon, found 2"):
        read_boundary(two)
    with pytest.raises(ValueError, match="shapefiles only"):
        read_boundary(one, crs="EPSG:4326")


def _utm_shapefile(tmp_path, name, squares, fields=None):
    utm = CRS.from_epsg(32618)
    tf = Transformer.from_crs(4326, utm, always_xy=True).transform
    base = tmp_path / name
    with shapefile.Writer(str(base), shapeType=shapefile.POLYGON) as w:
        for f in (fields or [("BLDG_ID", "C", 8), ("USE", "C", 16), ("STORIES", "N", 3)]):
            w.field(*f)
        for rec, (lon, lat, side) in squares:
            x, y = tf(lon, lat)
            w.poly([[[x, y], [x, y + side], [x + side, y + side], [x + side, y], [x, y]]])
            w.record(*rec)
    base.with_suffix(".prj").write_text(utm.to_wkt())
    return base.with_suffix(".shp")


def test_read_boundary_from_projected_shapefile(tmp_path):
    shp = _utm_shapefile(tmp_path, "bnd", [(("b", "", 0), (-77.03, 38.9, 500))], fields=[("N", "C", 8), ("U", "C", 8), ("S", "N", 3)])
    ring = read_boundary(shp)
    lons, lats = [p[0] for p in ring], [p[1] for p in ring]
    assert -77.04 < min(lons) < max(lons) < -77.02 and 38.89 < min(lats) < max(lats) < 38.91


# -- overlay ----------------------------------------------------------------------------------------

def test_overlay_pins_absent_baseline_categories_to_zero_and_loads(tmp_path):
    n = make_neighborhood("n", LAYER, bbox=BOX)                 # 2 low-rise MF + 1 commercial + 1 SF(skipped)
    skipped = write_neighborhood_overlay(tmp_path / "ov.yaml", n, BASE)
    assert skipped == {"residential_sf": 1}
    text = (tmp_path / "ov.yaml").read_text()
    assert "skipped 1 x residential_sf" in text and "NOT in the study" in text
    cfg = load_config(tmp_path / "ov.yaml")
    counts = {c: b.fixed_count for c, b in cfg.composition.categories.items()}
    assert counts["mf_small"] == 2 and counts["commercial_private"] == 1
    assert sum(counts.values()) == cfg.composition.total_buildings == 3
    assert counts["mf_mid"] == counts["mf_large"] == 0           # not left to the baseline's fractions


def test_overlay_errors(tmp_path):
    only_sf = make_neighborhood("sf", LAYER, ids=["e"])
    with pytest.raises(ValueError, match="no structures SNLG can model"):
        overlay_for_neighborhood(only_sf, BASE)
    mid = [Structure("m", UseClass.RESIDENTIAL_MF, 500.0, (-77.0, 38.9), stories=5, units=40)]
    n = make_neighborhood("m", mid, ids=["m"])
    base = tmp_path / "small.yaml"
    base.write_text(yaml.safe_dump({"composition": {"total_buildings": 1, "categories": {
        "mf_small": {"fixed_count": 1, "source": "resstock"}}}}))
    with pytest.raises(ValueError, match="no category definition"):
        overlay_for_neighborhood(n, base)


# -- CLI --------------------------------------------------------------------------------------------

def test_cli_select_projected_shapefile_with_boundary_and_overlay(tmp_path, capsys):
    layer = _utm_shapefile(tmp_path, "bldg", [(("in1", "apartments", 2), (-77.030, 38.900, 20)),
                                              (("in2", "apartments", 3), (-77.031, 38.900, 20)),
                                              (("out", "apartments", 3), (-77.000, 38.950, 20))])
    bnd = _utm_shapefile(tmp_path, "bnd", [(("b", "", 0), (-77.035, 38.895, 1000))], fields=[("N", "C", 8), ("U", "C", 8), ("S", "N", 3)])
    out = tmp_path / "ov.yaml"
    rc = cli.main(["select", str(layer), "--boundary", str(bnd), "--map", "id=BLDG_ID", "use=USE", "stories=STORIES",
                   "--name", "demo", "--base-config", str(BASE), "--out-overlay", str(out)])
    summary = json.loads(capsys.readouterr().out)
    assert rc == 0 and summary["structures"] == 2 and summary["by_use"] == {"residential_mf": 2}
    assert load_config(out).composition.categories["mf_small"].fixed_count == 2


def test_cli_reports_errors_with_exit_code_2(tmp_path, capsys):
    layer = _utm_shapefile(tmp_path, "bldg", [(("x", "apartments", 2), (-77.03, 38.9, 20))])
    assert cli.main(["select", str(layer), "--map", "id=BLDG_ID", "use=USE", "stories=STORIES"]) == 2     # no criterion
    assert "at least one" in capsys.readouterr().err
    assert cli.main(["select", str(layer), "--ids", "x", "--out-overlay", str(tmp_path / "o.yaml"),
                     "--map", "id=BLDG_ID", "use=USE", "stories=STORIES"]) == 2                           # no base config
    assert "--base-config" in capsys.readouterr().err
