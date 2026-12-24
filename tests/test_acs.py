"""ACS import: parsing, aggregation, caching, and conversion to scenario settings.

Every test uses synthetic rows and a fake fetcher. Nothing here calls the Census API.
"""

from __future__ import annotations

import json
import logging

import pytest
import yaml

from microgrid.community_load.acs_inputs import (
    DEFAULT_STRUCTURE_MAP,
    bedroom_mix,
    category_shares,
    overlay_dict,
    write_overlay,
)
from microgrid.community_load.registry import default_registry
from microgrid.geo import acs

HEADER = ["NAME", *acs.STRUCTURE_VARS, *acs.BEDROOM_VARS, "state", "county", "tract"]
SECRET = "SECRET123abc"


def _row(name, tract, structs, beds, state="11", county="001"):
    return [name, *map(str, structs), *map(str, beds), state, county, tract]


# structs: sfd, sfa, 2, 3-4, 5-9, 10-19, 20-49, 50+, mobile, other
ROWS = [
    HEADER,
    _row("Tract A", "000100", [100, 50, 10, 20, 30, 40, 50, 100, 0, 0], [10, 50, 100, 150, 80, 10]),
    _row("Tract B", "000200", [0, 0, 0, 0, 0, 0, 0, 200, 5, 5], [100, 90, 10, 0, 0, 0]),
]


def _body(rows=ROWS) -> bytes:
    return json.dumps(rows).encode()


def _no_network(url: str) -> bytes:
    raise AssertionError("network used")


@pytest.fixture(autouse=True)
def _no_env_key(monkeypatch):
    monkeypatch.delenv("CENSUS_API_KEY", raising=False)


# -- parsing (ported) --------------------------------------------------------------------------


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


@pytest.mark.parametrize("bad", ["-666666666", "-999999999", "-888888888", "-222222222", "-1", None, "", "N/A"])
def test_unavailable_estimates_are_errors_not_zeros(bad):
    rows = [HEADER, _row("Tract A", "000100", [1] * 10, [1] * 6)]
    rows[1][1] = bad
    with pytest.raises(ValueError, match="unavailable"):
        acs.parse_acs_json(rows, 2023)


@pytest.mark.parametrize("bad", ["inf", "nan", "1e400", "12.5", True])
def test_non_count_values_are_errors(bad):
    rows = [HEADER, _row("Tract A", "000100", [1] * 10, [1] * 6)]
    rows[1][2] = bad
    with pytest.raises(ValueError, match="unavailable|not a whole count"):
        acs.parse_acs_json(rows, 2023)


def test_float_text_is_not_a_count():
    rows = [HEADER, _row("Tract A", "000100", [1] * 10, [1] * 6)]
    rows[1][1] = "7.0"  # lead decision: only plain integers are counts, so no float path and no rounding
    with pytest.raises(ValueError, match="not a whole count"):
        acs.parse_acs_json(rows, 2023)
    rows[1][1] = 7
    assert acs.parse_acs_json(rows, 2023).structures["sf_detached"] == 7


def test_missing_column_and_empty_response():
    with pytest.raises(ValueError, match="missing columns"):
        acs.parse_acs_json([["NAME"], ["x"]], 2023)
    with pytest.raises(ValueError, match="no data rows"):
        acs.parse_acs_json([HEADER], 2023)


@pytest.mark.parametrize(
    "rows",
    [
        {"error": "unknown variable 'B25024_099E'"},
        "error: unknown variable",
        [HEADER, "not a row"],
        [["NAME", "NAME", *HEADER[1:]], ["x"] * (len(HEADER) + 1)],
    ],
)
def test_malformed_response_shapes_are_errors(rows):
    with pytest.raises(ValueError):
        acs.parse_acs_json(rows, 2023)


def test_short_row_is_an_error_not_a_silent_truncation():
    rows = [HEADER, _row("Tract A", "000100", [1] * 10, [1] * 6)[:-2]]
    with pytest.raises(ValueError, match="row 1 has"):
        acs.parse_acs_json(rows, 2023)


def test_duplicate_geography_rows_would_double_count_and_are_refused():
    with pytest.raises(ValueError, match="more than once"):
        acs.parse_acs_json([HEADER, ROWS[1], ROWS[1]], 2023)


def test_read_acs_json_from_file(tmp_path):
    f = tmp_path / "r.json"
    f.write_text(json.dumps(ROWS))
    assert acs.read_acs_json(f, 2023).source == str(f)


def test_read_acs_json_corrupt_file_names_the_file(tmp_path):
    f = tmp_path / "r.json"
    f.write_text("[[not json")
    with pytest.raises(ValueError, match=r"r\.json.*not valid JSON"):
        acs.read_acs_json(f, 2023)


def test_oversized_saved_file_refused(tmp_path, monkeypatch):
    monkeypatch.setattr(acs, "MAX_RESPONSE_BYTES", 100)
    f = tmp_path / "r.json"
    f.write_text(json.dumps(ROWS))
    with pytest.raises(ValueError, match="too large"):
        acs.read_acs_json(f, 2023)


# -- fetch and cache ---------------------------------------------------------------------------


def test_fetch_caches_and_second_call_needs_no_network(tmp_path):
    calls: list[str] = []

    def fake(url: str) -> bytes:
        calls.append(url)
        return _body()

    a = acs.fetch_acs(2023, "tract:*", "state:11 county:001", cache_dir=tmp_path, fetch=fake)
    b = acs.fetch_acs(2023, "tract:*", "state:11 county:001", cache_dir=tmp_path, fetch=_no_network)
    assert len(calls) == 1 and a.structures == b.structures
    assert "api.census.gov/data/2023/acs/acs5" in calls[0] and "B25024_002E" in calls[0]


def test_cache_read_keeps_the_original_retrieval_date(tmp_path):
    a = acs.fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=lambda u: _body(), retrieved="2026-01-02")
    b = acs.fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)
    assert a.retrieved == b.retrieved == "2026-01-02"
    assert b.source == a.source and "key=" not in b.source


def test_different_queries_use_different_cache_files(tmp_path):
    acs.fetch_acs(2023, "tract:*", "state:11 county:001", cache_dir=tmp_path, fetch=lambda u: _body())
    rows_24 = [HEADER, _row("Tract X", "000100", [1] * 10, [1] * 6, state="24", county="031")]
    p = acs.fetch_acs(2023, "tract:*", "state:24 county:031", cache_dir=tmp_path, fetch=lambda u: _body(rows_24))
    assert p.geoids == ("24031000100",)
    assert len(list(tmp_path.iterdir())) == 2


def test_cache_from_another_query_is_refused(tmp_path):
    acs.fetch_acs(2023, "tract:*", "state:11 county:001", cache_dir=tmp_path, fetch=lambda u: _body())
    [cached] = list(tmp_path.iterdir())
    # someone copies the file under the name another query would use
    other = acs.cache_path(tmp_path, 2023, "tract:*", "state:24 county:031")
    other.write_bytes(cached.read_bytes())
    with pytest.raises(ValueError, match="was saved for a different query"):
        acs.fetch_acs(2023, "tract:*", "state:24 county:031", cache_dir=tmp_path, fetch=_no_network)


def test_corrupt_cache_is_refused_not_refetched_or_overwritten(tmp_path):
    path = acs.cache_path(tmp_path, 2023, "state:11", None)
    path.write_text("{truncated")
    with pytest.raises(ValueError, match="corrupt"):
        acs.fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)
    assert path.read_text() == "{truncated"


def test_response_for_the_wrong_geography_is_refused(tmp_path):
    rows_24 = [HEADER, _row("Tract X", "000100", [1] * 10, [1] * 6, state="24", county="031")]
    with pytest.raises(ValueError, match="state 24.*asked for 11"):
        acs.fetch_acs(2023, "tract:*", "state:11 county:001", cache_dir=tmp_path, fetch=lambda u: _body(rows_24))
    assert list(tmp_path.iterdir()) == []  # nothing cached


def test_error_body_is_not_cached(tmp_path):
    with pytest.raises(ValueError):
        acs.fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=lambda u: b'{"error": "bad"}')
    assert list(tmp_path.iterdir()) == []


def test_html_missing_key_page_gives_actionable_error():
    with pytest.raises(RuntimeError, match="CENSUS_API_KEY"):
        acs.fetch_acs(2023, "state:11", fetch=lambda u: b"<html><title>Missing Key</title></html>")


def test_oversized_response_refused(monkeypatch):
    monkeypatch.setattr(acs, "MAX_RESPONSE_BYTES", 100)
    with pytest.raises(ValueError, match="too large"):
        acs.fetch_acs(2023, "state:11", fetch=lambda u: _body())


@pytest.mark.parametrize("year", [1999, 2101, "2023"])
def test_bad_year_refused(year):
    with pytest.raises(ValueError, match="year"):
        acs.fetch_acs(year, "state:11", fetch=_no_network)


# -- the API key -------------------------------------------------------------------------------


def test_api_key_is_used_but_never_cached_or_recorded(tmp_path, monkeypatch, caplog):
    monkeypatch.setenv("CENSUS_API_KEY", SECRET)
    seen: list[str] = []
    caplog.set_level(logging.DEBUG)
    p = acs.fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=lambda u: seen.append(u) or _body())
    assert f"key={SECRET}" in seen[0]
    assert SECRET not in repr(p)
    for f in tmp_path.iterdir():
        assert SECRET not in f.name and SECRET not in f.read_text()
    assert SECRET not in caplog.text


def test_key_passed_explicitly_is_used_and_not_recorded(tmp_path):
    seen: list[str] = []
    p = acs.fetch_acs(2023, "state:11", cache_dir=tmp_path, key=SECRET, fetch=lambda u: seen.append(u) or _body())
    assert f"key={SECRET}" in seen[0] and SECRET not in repr(p)


def test_key_does_not_change_the_cache_file(tmp_path, monkeypatch):
    acs.fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=lambda u: _body())
    monkeypatch.setenv("CENSUS_API_KEY", SECRET)
    acs.fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)  # cache hit despite the key


def test_key_never_in_fetcher_exception_text(monkeypatch):
    monkeypatch.setenv("CENSUS_API_KEY", SECRET)

    def boom(url: str) -> bytes:
        raise OSError(f"connection failed for {url}")

    with pytest.raises(RuntimeError) as ei:
        acs.fetch_acs(2023, "state:11", fetch=boom)
    assert SECRET not in str(ei.value)
    assert ei.value.__cause__ is None and ei.value.__context__ is None


def test_key_never_in_error_body_text(monkeypatch):
    monkeypatch.setenv("CENSUS_API_KEY", SECRET)
    with pytest.raises(RuntimeError) as ei:
        acs.fetch_acs(2023, "state:11", fetch=lambda u: f"<html>Invalid Key {SECRET}</html>".encode())
    assert SECRET not in str(ei.value) and "CENSUS_API_KEY" in str(ei.value)


def test_key_never_in_http_error_text(monkeypatch):
    import io
    import urllib.error

    monkeypatch.setenv("CENSUS_API_KEY", SECRET)

    def raise_http(url, timeout):
        raise urllib.error.HTTPError(url, 400, "Bad Request", {}, io.BytesIO(f"error for key={SECRET}".encode()))  # type: ignore[arg-type]

    monkeypatch.setattr(acs.urllib.request, "urlopen", raise_http)
    with pytest.raises(RuntimeError) as ei:
        acs.fetch_acs(2023, "state:11")  # default fetcher, network stubbed out
    assert "400" in str(ei.value) and SECRET not in str(ei.value)
    assert ei.value.__cause__ is None


# -- conversion --------------------------------------------------------------------------------


def test_default_structure_map_uses_registry_keys():
    known = {t.key for t in default_registry().types}
    assert set(DEFAULT_STRUCTURE_MAP.values()) <= known


def test_category_shares_sum_to_one_and_report_unmodeled():
    p = acs.parse_acs_json(ROWS, 2023)
    shares, unmodeled = category_shares(p)
    assert sum(shares.values()) == pytest.approx(1.0)
    assert unmodeled == 10
    modeled = p.total_units - 10
    assert shares["mf_small"] == pytest.approx(100 / modeled)  # 2, 3-4, 5-9, 10-19
    assert shares["mf_large"] == pytest.approx(300 / modeled)


def test_custom_map_with_unknown_bin_refused():
    p = acs.parse_acs_json(ROWS, 2023)
    with pytest.raises(ValueError, match="unknown ACS structure bin"):
        category_shares(p, {"units_5_plus": "mf_small"})


def test_custom_map_that_models_mobile_homes_does_not_also_count_them_as_unmodeled():
    p = acs.parse_acs_json(ROWS, 2023)
    shares, unmodeled = category_shares(p, {**DEFAULT_STRUCTURE_MAP, "mobile_home": "sf_detached"})
    assert unmodeled == 5  # only "other"
    assert sum(shares.values()) == pytest.approx(1.0)


def test_bedroom_mix_folds_studios_into_one_bedroom():
    mix = bedroom_mix(acs.parse_acs_json(ROWS, 2023))
    assert 0 not in mix and sum(mix.values()) == pytest.approx(1.0)
    assert mix[1] == pytest.approx((10 + 50 + 100 + 90) / 600)


def test_overlay_keys_and_bounds(tmp_path):
    p = acs.parse_acs_json(ROWS, 2023)
    d = overlay_dict(p, extends="baseline.yaml", spread=0.1, total_buildings=50)
    assert set(d) == {"extends", "composition", "multifamily"}
    assert set(d["composition"]) == {"categories", "total_buildings"}
    assert set(d["multifamily"]) == {"unit_mix"}
    for b in d["composition"]["categories"].values():
        assert set(b) == {"min_fraction", "max_fraction", "source"}
        assert 0 <= b["min_fraction"] <= b["max_fraction"] <= 1


def test_overlay_written_with_provenance_and_no_key(tmp_path, monkeypatch):
    monkeypatch.setenv("CENSUS_API_KEY", SECRET)
    p = acs.fetch_acs(2023, "state:11", fetch=lambda u: _body())
    out = write_overlay(tmp_path / "ov.yaml", p, extends="baseline.yaml", spread=0.1)
    text = out.read_text()
    assert text.startswith("# Generated from ACS 2023") and "bedroom mix covers ALL housing" in text
    assert SECRET not in text
    d = yaml.safe_load(text)
    assert d["extends"] == "baseline.yaml"
    assert sum(d["multifamily"]["unit_mix"].values()) == pytest.approx(1.0, abs=1e-3)


def test_overlay_refuses_to_overwrite_an_existing_file(tmp_path):
    p = acs.parse_acs_json(ROWS, 2023)
    target = tmp_path / "ov.yaml"
    target.write_text("owner's file\n")
    with pytest.raises(FileExistsError):
        write_overlay(target, p, extends="baseline.yaml")
    assert target.read_text() == "owner's file\n"
    write_overlay(target, p, extends="baseline.yaml", overwrite=True)
    assert target.read_text().startswith("# Generated")


def test_bad_spread_rejected():
    with pytest.raises(ValueError, match="spread"):
        overlay_dict(acs.parse_acs_json(ROWS, 2023), extends="x.yaml", spread=2)


# -- fix pass ----------------------------------------------------------------------------------


def test_keep_empty_writes_zero_home_types_with_zero_bounds():
    p = acs.parse_acs_json([HEADER, ROWS[2]], 2023)  # Tract B: only 50+ unit buildings among modeled types
    cats = overlay_dict(p, extends="b", keep_empty=True)["composition"]["categories"]
    assert cats["sf_detached"] == {"min_fraction": 0.0, "max_fraction": 0.0, "source": "resstock"}
    assert set(cats) == set(DEFAULT_STRUCTURE_MAP.values())
    assert "sf_detached" not in overlay_dict(p, extends="b", keep_empty=False)["composition"]["categories"]


def test_response_echoing_the_key_is_refused_and_not_cached(tmp_path):
    rows = [HEADER, _row(f"Tract {SECRET}", "000100", [1] * 10, [1] * 6)]
    with pytest.raises(ValueError, match="contains the API key") as ei:
        acs.fetch_acs(2023, "state:11", cache_dir=tmp_path, key=SECRET, fetch=lambda u: _body(rows))
    assert SECRET not in str(ei.value) and list(tmp_path.iterdir()) == []


def test_default_fetcher_error_has_no_exception_chain(monkeypatch):
    import io
    import urllib.error

    def raise_http(url, timeout):
        raise urllib.error.HTTPError(url, 500, "x", {}, io.BytesIO(b"oops"))  # type: ignore[arg-type]

    monkeypatch.setattr(acs.urllib.request, "urlopen", raise_http)
    with pytest.raises(RuntimeError) as ei:
        acs._urlopen(f"https://example.invalid/?key={SECRET}")
    assert ei.value.__context__ is None and "HTTP 500: oops" in str(ei.value)


def test_stated_totals_are_requested_and_checked():
    assert "B25024_001E" in acs.query_url(2023, "state:11") and "B25041_001E" in acs.query_url(2023, "state:11")
    header = [*HEADER, "B25024_001E", "B25041_001E"]
    ok = [*_row("A", "000100", [1] * 10, [2] * 6), "10", "12"]
    assert acs.parse_acs_json([header, ok], 2023).total_units == 10
    bad = [*_row("A", "000100", [1] * 10, [2] * 6), "10", "11"]
    with pytest.raises(ValueError, match="B25041_001E.*12"):
        acs.parse_acs_json([header, bad], 2023)


def test_unicode_line_separators_cannot_leave_the_header_comment(tmp_path):
    p = acs.parse_acs_json(ROWS, 2023)
    from dataclasses import replace

    p = replace(p, geography="A\u2028rng: 1\x85b\rc")
    d = yaml.safe_load(write_overlay(tmp_path / "o.yaml", p, extends="b").read_text())
    assert set(d) == {"extends", "composition", "multifamily"}
