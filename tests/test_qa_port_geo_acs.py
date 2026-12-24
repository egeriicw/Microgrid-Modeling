"""Independent QA review of `microgrid.geo.acs` (Census ACS import): key secrecy, hostile responses, cache.

No test here touches the network: every fetch goes through a fake fetcher or a stubbed `urlopen`.
Tests marked "DEFECT" in their docstring fail on the reviewed code on purpose; they stay failing until fixed.
"""

from __future__ import annotations

import io
import json
import logging
import os
import threading
import urllib.error
from pathlib import Path

import pytest

from microgrid.geo import acs
from microgrid.geo.acs import ALL_VARS, STRUCTURE_VARS, fetch_acs, parse_acs_json

KEY = "QaSecretKey0123456789abcdefXYZ"  # 30 characters, nothing like it appears in legitimate text
HEADER = [*ALL_VARS, "state", "county", "tract"]


def _row(tract: str, values: list[object] | None = None, name: str | None = None) -> list[object]:
    vals = values if values is not None else ["10"] * 16
    return [name or f"Tract {tract}", *vals, "11", "001", tract]


def _rows(*tracts: str) -> list[list[object]]:
    return [HEADER, *(_row(t) for t in tracts)]


def _state_body() -> bytes:
    return json.dumps([[*ALL_VARS, "state"], ["Somewhere", *["7"] * 16, "11"]]).encode()


def _chain(exc: BaseException | None) -> list[BaseException]:
    """Every exception reachable from `exc` through __cause__ and __context__ (suppressed or not)."""
    seen: list[BaseException] = []
    stack = [exc]
    while stack:
        e = stack.pop()
        if e is None or any(e is s for s in seen):
            continue
        seen.append(e)
        stack.extend([e.__cause__, e.__context__])
    return seen


def _texts(exc: BaseException) -> str:
    parts: list[str] = []
    for e in _chain(exc):
        parts += [str(e), repr(e), repr(e.args)]
        for attr in ("filename", "filename2", "url", "reason", "msg"):
            parts.append(repr(getattr(e, attr, None)))
    return "\n".join(parts)


# ---------------------------------------------------------------------------------------------
# Key secrecy
# ---------------------------------------------------------------------------------------------


class _UrlInArgs(Exception):
    def __init__(self, url: str) -> None:
        super().__init__("request failed", url)
        self.url = url


class _UrlOnlyInAttr(Exception):
    def __init__(self, url: str) -> None:
        super().__init__("request failed")
        self.url = url


def _raisers():
    return {
        "oserror_filename": lambda u: (_ for _ in ()).throw(OSError(2, "No such file", u)),
        "valueerror_msg": lambda u: (_ for _ in ()).throw(ValueError(f"bad url {u}")),
        "args_tuple": lambda u: (_ for _ in ()).throw(_UrlInArgs(u)),
        "attr_only": lambda u: (_ for _ in ()).throw(_UrlOnlyInAttr(u)),
        "keyerror": lambda u: (_ for _ in ()).throw(KeyError(u)),
        "urlerror": lambda u: (_ for _ in ()).throw(urllib.error.URLError(f"cannot open {u}")),
        "httperror": lambda u: (_ for _ in ()).throw(
            urllib.error.HTTPError(u, 500, "x", {}, io.BytesIO(u.encode()))  # type: ignore[arg-type]
        ),
    }


@pytest.mark.parametrize("kind", sorted(_raisers()))
def test_key_absent_from_message_of_every_fetcher_failure(kind):
    with pytest.raises(RuntimeError) as ei:
        fetch_acs(2023, "state:11", fetch=_raisers()[kind], key=KEY)
    assert KEY not in str(ei.value)
    assert KEY not in repr(ei.value)
    assert "state:11" in str(ei.value)  # the safe query is still reported


@pytest.mark.parametrize("kind", sorted(_raisers()))
def test_key_absent_from_the_whole_exception_chain(kind):
    """DEFECT (blocker per review rule): `raise ... from None` hides the original exception from a
    printed traceback but leaves it on `__context__`. The original exception's message, args,
    `filename` or `url` carries the keyed URL, so any code that walks the chain (error reporters,
    task queues that pickle exceptions) can read the key."""
    with pytest.raises(RuntimeError) as ei:
        fetch_acs(2023, "state:11", fetch=_raisers()[kind], key=KEY)
    assert KEY not in _texts(ei.value)


def test_key_absent_from_formatted_traceback():
    import traceback

    with pytest.raises(RuntimeError) as ei:
        fetch_acs(2023, "state:11", fetch=_raisers()["valueerror_msg"], key=KEY)
    text = "".join(traceback.format_exception(ei.value))
    assert KEY not in text


def test_key_prefix_not_leaked_when_non_json_body_is_truncated():
    """DEFECT: the body is cut to 80 bytes and only then redacted. A key that straddles byte 80
    is no longer whole, so the redaction misses it and its first characters are shown."""
    body = b"x" * 70 + KEY.encode() + b" trailing"
    with pytest.raises(RuntimeError) as ei:
        fetch_acs(2023, "state:11", fetch=lambda u: body, key=KEY)
    assert KEY[:10] not in str(ei.value)


def test_key_prefix_not_leaked_when_http_error_body_is_truncated(monkeypatch):
    """DEFECT: `_urlopen` keeps the first 200 characters of an HTTP error body (unredacted); a key
    straddling character 200 survives the later whole-key redaction as a prefix."""

    def raise_http(url, timeout):
        body = ("e" * 190 + KEY).encode()
        raise urllib.error.HTTPError(url, 400, "Bad Request", {}, io.BytesIO(body))  # type: ignore[arg-type]

    monkeypatch.setattr(acs.urllib.request, "urlopen", raise_http)
    with pytest.raises(RuntimeError) as ei:
        fetch_acs(2023, "state:11", key=KEY)
    assert KEY[:10] not in str(ei.value)


def test_key_absent_when_api_returns_json_error_object_echoing_it():
    """DEFECT: a 200 response with a JSON error object (not a list of rows) is reported by
    `parse_acs_json` with the first 120 characters of the object, unredacted."""
    body = json.dumps({"error": f"key {KEY} is not valid"}).encode()
    with pytest.raises((ValueError, RuntimeError)) as ei:
        fetch_acs(2023, "state:11", fetch=lambda u: body, key=KEY)
    assert KEY not in str(ei.value)


def test_key_absent_when_json_rows_echo_it_in_a_value():
    """DEFECT: a parse error quoting a cell value passes through `fetch_acs` unredacted."""
    rows = [[*ALL_VARS, "state"], ["S", f"key={KEY}", *["1"] * 15, "11"]]
    with pytest.raises((ValueError, RuntimeError)) as ei:
        fetch_acs(2023, "state:11", fetch=lambda u: json.dumps(rows).encode(), key=KEY)
    assert KEY not in str(ei.value)


@pytest.mark.parametrize("key", ["a+b/c=d", "k&ey=1?x#y", "sp ace%20", "(.*)[a-z]+$^", "ü-ключ"])
def test_key_with_url_or_regex_metacharacters_is_redacted_in_every_encoding(key):
    import urllib.parse

    seen: list[str] = []

    def boom(url: str) -> bytes:
        seen.append(url)
        raise ValueError(f"raw={key} url={url} unquoted={urllib.parse.unquote_plus(url)}")

    with pytest.raises(RuntimeError) as ei:
        fetch_acs(2023, "state:11", fetch=boom, key=key)
    assert urllib.parse.parse_qs(urllib.parse.urlsplit(seen[0]).query)["key"] == [key]
    msg = str(ei.value)
    for form in (key, urllib.parse.quote(key, safe=""), urllib.parse.quote_plus(key)):
        assert form not in msg


def test_very_short_key_is_redacted_but_query_still_reported():
    """A one-letter key also occurs in legitimate text. It must not leak as `key=a`, and the safe query
    (outside the fetcher's text) must still be readable."""
    with pytest.raises(RuntimeError) as ei:
        fetch_acs(2023, "state:11", fetch=lambda u: (_ for _ in ()).throw(ValueError(u)), key="a")
    msg = str(ei.value)
    assert "key=a" not in msg
    assert acs.query_url(2023, "state:11") in msg


def test_nothing_logged_with_the_key_at_debug(caplog, tmp_path, monkeypatch):
    monkeypatch.setenv("CENSUS_API_KEY", KEY)
    caplog.set_level(logging.DEBUG)
    fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=lambda u: _state_body())
    with pytest.raises(RuntimeError):
        fetch_acs(2023, "state:12", fetch=lambda u: (_ for _ in ()).throw(OSError(u)))
    assert KEY not in caplog.text


def test_key_absent_from_profile_repr_cache_name_and_content(tmp_path, monkeypatch):
    monkeypatch.setenv("CENSUS_API_KEY", KEY)
    p = fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=lambda u: _state_body())
    assert KEY not in repr(p) and KEY not in p.source
    files = list(tmp_path.rglob("*"))
    assert files
    for f in files:
        assert KEY not in str(f)
        assert KEY.encode() not in f.read_bytes()


def test_query_url_never_contains_key_even_if_env_set(monkeypatch):
    monkeypatch.setenv("CENSUS_API_KEY", KEY)
    assert KEY not in acs.query_url(2023, "tract:*", "state:11 county:001")
    assert KEY not in acs.cache_path("/c", 2023, "tract:*", "state:11 county:001").name


# ---------------------------------------------------------------------------------------------
# Census parsing: hostile and odd responses
# ---------------------------------------------------------------------------------------------


def test_header_only_response_refused():
    with pytest.raises(ValueError, match="no data rows"):
        parse_acs_json([HEADER], 2023)


def test_extra_and_margin_of_error_columns_are_ignored_not_summed():
    moe = [v.replace("E", "M") for v in STRUCTURE_VARS]
    header = [*HEADER, *moe, "B25024_001E"]
    rows = [header, [*_row("000100"), *["999"] * len(moe), "100"]]
    p = parse_acs_json(rows, 2023)
    assert p.structures["sf_detached"] == 10 and p.total_units == 100


def test_reordered_columns_read_by_name():
    header = list(reversed(HEADER))
    vals = list(range(1, 17))
    row = list(reversed(_row("000100", [str(v) for v in vals])))
    p = parse_acs_json([header, row], 2023)
    assert list(p.structures.values()) == vals[:10]
    assert list(p.bedrooms.values()) == vals[10:]


def test_hand_checked_sum_over_two_tracts():
    a = ["1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16"]
    b = ["100"] * 16
    p = parse_acs_json([HEADER, _row("000100", a), _row("000200", b)], 2023)
    assert p.structures["sf_detached"] == 101 and p.structures["other"] == 110
    assert p.bedrooms == {0: 111, 1: 112, 2: 113, 3: 114, 4: 115, 5: 116}
    assert p.total_units == sum(range(1, 11)) + 1000 == 1055
    assert p.n_geographies == 2 and p.geoids == ("11001000100", "11001000200")


@pytest.mark.parametrize("raw", ["12345678901234567891", 12345678901234567891])
def test_huge_integers_are_not_silently_rounded(raw):
    """DEFECT: counts go through float(), so an integer above 2**53 comes back as a different number
    (12345678901234567891 -> 12345678901234567168). Either keep it exact or refuse it."""
    vals: list[object] = [raw, *["1"] * 15]
    try:
        p = parse_acs_json([HEADER, _row("000100", vals)], 2023)
    except ValueError:
        return
    assert p.structures["sf_detached"] == 12345678901234567891


@pytest.mark.parametrize("raw", ["1_000", "1e3", "١٢"])
def test_non_plain_integer_text_is_refused(raw):
    """DEFECT (minor): float() accepts digit separators, exponent notation and non-ASCII digits, so
    '1_000', '1e3' and Arabic-Indic digits become counts. The Census API writes plain integers; anything
    else is not a count it published."""
    with pytest.raises(ValueError):
        parse_acs_json([HEADER, _row("000100", [raw, *["1"] * 15])], 2023)


@pytest.mark.parametrize("raw", [None, "", "-666666666", "-999999999", "-222222222", "nan", "inf", "-inf", "1.5"])
def test_unavailable_or_non_count_values_never_become_counts(raw):
    with pytest.raises(ValueError):
        parse_acs_json([HEADER, _row("000100", [raw, *["1"] * 15])], 2023)


def test_duplicate_tract_refused():
    with pytest.raises(ValueError, match="more than once"):
        parse_acs_json(_rows("000100", "000100"), 2023)


def test_duplicate_geography_without_state_county_tract_columns_is_refused():
    """DEFECT: the GEOID is built only from state/county/tract/block group. For a geography such as a
    ZIP Code Tabulation Area the GEOID is empty, the duplicate check skips it, and the same area listed
    twice is counted twice."""
    header = [*ALL_VARS, "zip code tabulation area"]
    row = ["ZCTA5 00001", *["1"] * 16, "00001"]
    with pytest.raises(ValueError):
        parse_acs_json([header, row, list(row)], 2023)


def test_distinct_places_in_one_state_are_not_called_duplicates():
    """DEFECT: for `place:*` in a state every row's GEOID collapses to the state code, so two different
    places are refused as 'listed more than once'. The module claims any for/in geography works."""
    header = [*ALL_VARS, "state", "place"]
    rows = [header, ["Place A", *["1"] * 16, "11", "00100"], ["Place B", *["1"] * 16, "11", "00200"]]
    p = parse_acs_json(rows, 2023)
    assert p.n_geographies == 2 and p.total_units == 20


def test_stated_total_that_disagrees_with_bins_is_not_silently_accepted():
    """DEFECT (data check gap): B25024_001E (total units) is neither requested nor checked, so a response
    whose bins do not add up to its own total is accepted. When the total column is present and differs
    from the sum of the bins, the response should be refused."""
    header = [*HEADER, "B25024_001E"]
    rows = [header, [*_row("000100"), "500"]]  # bins sum to 100
    with pytest.raises(ValueError):
        parse_acs_json(rows, 2023)


def test_row_values_that_are_lists_or_dicts_refused():
    with pytest.raises(ValueError):
        parse_acs_json([HEADER, _row("000100", [[1], *["1"] * 15])], 2023)
    with pytest.raises(ValueError):
        parse_acs_json([HEADER, _row("000100", [{"v": 1}, *["1"] * 15])], 2023)


def test_mixed_geography_in_fetched_response_refused():
    rows = [HEADER, _row("000100"), [*_row("000200")[:-3], "11", "003", "000200"]]
    with pytest.raises(ValueError, match="county"):
        fetch_acs(2023, "tract:*", "state:11 county:001", fetch=lambda u: json.dumps(rows).encode())


# ---------------------------------------------------------------------------------------------
# Cache
# ---------------------------------------------------------------------------------------------


def _prime(tmp_path: Path) -> Path:
    fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=lambda u: _state_body())
    return acs.cache_path(tmp_path, 2023, "state:11")


def _no_network(url: str) -> bytes:
    raise AssertionError("network used")


@pytest.mark.parametrize("cut", [1, 10, 50, -2])
def test_truncated_cache_refused(tmp_path, cut):
    f = _prime(tmp_path)
    data = f.read_bytes()
    f.write_bytes(data[:cut])
    with pytest.raises(ValueError, match="corrupt"):
        fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)
    assert f.read_bytes() == data[:cut]  # not overwritten


def test_cache_from_older_format_refused(tmp_path):
    f = _prime(tmp_path)
    env = json.loads(f.read_text())
    env["format"] = "microgrid-acs-cache/0"
    f.write_text(json.dumps(env))
    with pytest.raises(ValueError, match="corrupt"):
        fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)


def test_bare_rows_list_saved_as_cache_refused(tmp_path):
    f = acs.cache_path(tmp_path, 2023, "state:11")
    f.write_bytes(_state_body())  # raw API rows, no envelope
    with pytest.raises(ValueError, match="corrupt"):
        fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)


def test_cache_with_rows_tampered_to_wrong_geography_refused(tmp_path):
    f = _prime(tmp_path)
    env = json.loads(f.read_text())
    env["rows"][1][-1] = "24"
    f.write_text(json.dumps(env))
    with pytest.raises(ValueError, match="state"):
        fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)


def test_cache_year_mismatch_refused(tmp_path):
    f = _prime(tmp_path)
    env = json.loads(f.read_text())
    env["year"] = 2022
    f.write_text(json.dumps(env))
    with pytest.raises(ValueError, match="different query"):
        fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)


def test_cache_path_that_is_a_directory_fails_loudly(tmp_path):
    acs.cache_path(tmp_path, 2023, "state:11").mkdir()
    with pytest.raises((ValueError, OSError)):
        fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)


def test_symlinked_cache_for_another_query_refused(tmp_path):
    other = tmp_path / "other"
    fetch_acs(2023, "state:12", cache_dir=other, fetch=lambda u: _state_body().replace(b'"11"', b'"12"'))
    target = acs.cache_path(other, 2023, "state:12")
    link = acs.cache_path(tmp_path, 2023, "state:11")
    os.symlink(target, link)
    with pytest.raises(ValueError, match="different query"):
        fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)


@pytest.mark.parametrize("clause", ["../../etc/passwd", "state:11/../../x", "/abs/path", "state:11\x00"])
def test_query_text_cannot_move_the_cache_outside_cache_dir(tmp_path, clause):
    p = acs.cache_path(tmp_path, 2023, clause)
    assert p.parent == tmp_path and "/" not in p.name and ".." not in p.name


def test_failed_cache_write_leaves_no_partial_file(tmp_path, monkeypatch):
    """DEFECT (minor): the cache is written in place with `write_text`. If writing stops part way (disk
    full, crash) a truncated file is left, and every later run is refused until someone moves it. Write to
    a temporary name and rename, so the cache is either whole or absent."""
    real = Path.write_text

    def half_then_fail(self, data, *a, **k):
        real(self, data[: len(data) // 2], *a, **k)
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(Path, "write_text", half_then_fail)
    with pytest.raises(OSError):
        fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=lambda u: _state_body())
    monkeypatch.undo()
    assert not acs.cache_path(tmp_path, 2023, "state:11").exists()


def test_concurrent_writers_leave_a_readable_cache(tmp_path):
    errors: list[BaseException] = []

    def work():
        try:
            fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=lambda u: _state_body(), retrieved="2026-01-01")
        except BaseException as e:  # noqa: BLE001 - collected for the assertion
            errors.append(e)

    threads = [threading.Thread(target=work) for _ in range(16)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    p = fetch_acs(2023, "state:11", cache_dir=tmp_path, fetch=_no_network)
    assert p.total_units == 70
    # readers racing a writer may see a partial file and be refused loudly; they must never get wrong counts
    assert all(isinstance(e, ValueError) and "corrupt" in str(e) for e in errors)
