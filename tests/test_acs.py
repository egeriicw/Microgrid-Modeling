"""ACS import: parsing, aggregation, caching, and conversion to scenario settings."""
from __future__ import annotations

import json

import pytest
import yaml

from microgrid.community_load.acs_inputs import (
    bedroom_mix, category_shares, overlay_dict, write_overlay,
)
from microgrid.community_load.synthetic.config import load_config
from microgrid.geo import acs

HEADER = ["NAME", *acs.STRUCTURE_VARS, *acs.BEDROOM_VARS, "state", "county", "tract"]


def _row(name, tract, structs, beds):
    return [name, *map(str, structs), *map(str, beds), "11", "001", tract]


# structs: sfd, sfa, 2, 3-4, 5-9, 10-19, 20-49, 50+, mobile, other
ROWS = [
    HEADER,
    _row("Tract A", "000100", [100, 50, 10, 20, 30, 40, 50, 100, 0, 0], [10, 50, 100, 150, 80, 10]),
    _row("Tract B", "000200", [0, 0, 0, 0, 0, 0, 0, 200, 5, 5], [100, 90, 10, 0, 0, 0]),
]


def test_parse_sums_selected_tracts():
    p = acs.parse_acs_json(ROWS, 2023)
    assert p.n_geographies == 2
    assert p.structures["units_50_plus"] == 300
    assert p.total_units == 100 + 50 + 10 + 20 + 30 + 40 + 50 + 300 + 5 + 5
    assert p.geoids == ("11001000100", "11001000200")


def test_select_geoids_and_missing_geoid():
    p = acs.parse_acs_json(ROWS, 2023, select_geoids=["11001000200"])
    assert p.n_geographies == 1 and p.structures["units_50_plus"] == 200
    with pytest.raises(ValueError, match="not in the response"):
        acs.parse_acs_json(ROWS, 2023, select_geoids=["11001999999"])


def test_unavailable_estimates_are_errors_not_zeros():
    bad = [HEADER, _row("Tract A", "000100", [1] * 10, [1] * 6)]
    bad[1][1] = "-666666666"
    with pytest.raises(ValueError, match="unavailable"):
        acs.parse_acs_json(bad, 2023)
    bad[1][1] = None
    with pytest.raises(ValueError, match="unavailable"):
        acs.parse_acs_json(bad, 2023)


def test_missing_column_and_empty_response():
    with pytest.raises(ValueError, match="missing columns"):
        acs.parse_acs_json([["NAME"], ["x"]], 2023)
    with pytest.raises(ValueError, match="no data rows"):
        acs.parse_acs_json([HEADER], 2023)


def test_fetch_caches_and_second_call_needs_no_network(tmp_path):
    calls = []

    def fake(url):
        calls.append(url)
        return json.dumps(ROWS).encode()

    a = acs.fetch_acs(2023, "tract:*", "state:11 county:001", cache_dir=tmp_path, fetch=fake)
    b = acs.fetch_acs(2023, "tract:*", "state:11 county:001", cache_dir=tmp_path,
                      fetch=lambda u: (_ for _ in ()).throw(AssertionError("network used")))
    assert len(calls) == 1 and a.structures == b.structures
    assert "api.census.gov/data/2023/acs/acs5" in calls[0] and "B25024_002E" in calls[0]


def test_api_key_is_used_but_never_cached_or_recorded(tmp_path, monkeypatch):
    monkeypatch.setenv("CENSUS_API_KEY", "SECRET123")
    seen = []
    p = acs.fetch_acs(2023, "state:11", cache_dir=tmp_path,
                      fetch=lambda u: seen.append(u) or json.dumps(ROWS).encode())
    assert "key=SECRET123" in seen[0]
    assert "SECRET123" not in p.source
    assert all("SECRET123" not in f.name for f in tmp_path.iterdir())


def test_read_acs_json_from_file(tmp_path):
    f = tmp_path / "r.json"
    f.write_text(json.dumps(ROWS))
    assert acs.read_acs_json(f, 2023).source == str(f)


# -- conversion -----------------------------------------------------------------------------

def test_category_shares_sum_to_one_and_report_unmodeled():
    p = acs.parse_acs_json(ROWS, 2023)
    shares, unmodeled = category_shares(p)
    assert sum(shares.values()) == pytest.approx(1.0)
    assert unmodeled == 10
    # 2, 3-4, 5-9, 10-19 all land in mf_small: 10+20+30+40 of 100+50+300+... modeled homes
    modeled = p.total_units - 10
    assert shares["mf_small"] == pytest.approx(100 / modeled)
    assert shares["mf_large"] == pytest.approx(300 / modeled)


def test_bedroom_mix_folds_studios_into_one_bedroom():
    mix = bedroom_mix(acs.parse_acs_json(ROWS, 2023))
    assert 0 not in mix and sum(mix.values()) == pytest.approx(1.0)
    assert mix[1] == pytest.approx((10 + 50 + 100 + 90) / 600)


def test_overlay_bounds_clamped_and_loadable(tmp_path):
    p = acs.parse_acs_json(ROWS, 2023)
    out = write_overlay(tmp_path / "ov.yaml", p, extends="dc_multifamily_baseline.yaml", spread=0.1)
    text = out.read_text()
    assert text.startswith("# Generated from ACS 2023") and "bedroom mix covers ALL housing" in text
    d = yaml.safe_load(text)
    for b in d["composition"]["categories"].values():
        assert 0 <= b["min_fraction"] <= b["max_fraction"] <= 1
    assert sum(d["multifamily"]["unit_mix"].values()) == pytest.approx(1.0, abs=1e-3)


def test_overlay_extends_the_real_baseline_and_validates(tmp_path):
    from pathlib import Path
    root = Path(__file__).parent.parent / "configs" / "scenarios"
    p = acs.parse_acs_json(ROWS, 2023)
    out = write_overlay(root / "_tmp_acs_overlay.yaml", p, extends="dc_multifamily_baseline.yaml")
    try:
        cfg = load_config(out)
    finally:
        out.unlink()
    assert cfg.multifamily.unit_mix and cfg.composition.categories["commercial_private"].fixed_count == 4


def test_bad_spread_rejected():
    with pytest.raises(ValueError, match="spread"):
        overlay_dict(acs.parse_acs_json(ROWS, 2023), extends="x.yaml", spread=2)


def test_html_missing_key_page_gives_actionable_error():
    with pytest.raises(RuntimeError, match="CENSUS_API_KEY"):
        acs.fetch_acs(2023, "state:11", fetch=lambda u: b"<html><title>Missing Key</title></html>")
