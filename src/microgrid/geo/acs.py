"""American Community Survey (ACS) housing statistics for a geography.

Reads the Census Data API's JSON (list of rows, header first), either from a saved file or fetched
live and cached on disk. A cached file makes a study reproducible and works offline.

Tables used (ACS 5-year detailed tables, estimates only, no margins of error):
  B25024  units in structure
  B25041  bedrooms (all housing, NOT split by structure type; Census publishes no such
          table, so a multifamily bedroom mix from here leans toward larger units)

Nothing here is specific to one place: the geography is whatever `for`/`in` clause the caller passes.

The API key (argument or `CENSUS_API_KEY`) is added to the request URL at the last moment and nowhere
else: not in the cache file name or content, the profile's `source`, or any exception text.

Only geography-level statistics live here. Turning them into scenario settings is
`microgrid.community_load.acs_inputs`.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

API = "https://api.census.gov/data/{year}/acs/acs5"
CACHE_FORMAT = "microgrid-acs-cache/1"
MAX_RESPONSE_BYTES = 64 * 1024 * 1024  # every tract in the country is a few MB; anything bigger is not this table
MIN_YEAR, MAX_YEAR = 2009, 2100  # first ACS 5-year release covers 2005-2009

STRUCTURE_VARS: dict[str, str] = {
    "B25024_002E": "sf_detached",
    "B25024_003E": "sf_attached",
    "B25024_004E": "units_2",
    "B25024_005E": "units_3_4",
    "B25024_006E": "units_5_9",
    "B25024_007E": "units_10_19",
    "B25024_008E": "units_20_49",
    "B25024_009E": "units_50_plus",
    "B25024_010E": "mobile_home",
    "B25024_011E": "other",
}
BEDROOM_VARS: dict[str, int] = {  # key = bedrooms; 5 means "5 or more"
    "B25041_002E": 0,
    "B25041_003E": 1,
    "B25041_004E": 2,
    "B25041_005E": 3,
    "B25041_006E": 4,
    "B25041_007E": 5,
}
ALL_VARS = ["NAME", *STRUCTURE_VARS, *BEDROOM_VARS]
# Table totals: requested with the bins and, when the response carries them, checked against the bins' sum.
TOTAL_VARS: dict[str, str] = {"B25024_001E": "structures", "B25041_001E": "bedrooms"}
GEO_COLUMNS = ("state", "county", "tract", "block group")  # Census hierarchy order, used first in a GEOID
_VARIABLE = re.compile(r"[A-Z]+\d+[A-Z]*_\d+[A-Z]+")  # a Census variable name such as B25024_002E or B25024_002M
_PLAIN_INT = re.compile(r"-?[0-9]+", re.ASCII)
_KEY_ECHO_MIN = 8  # a key shorter than this occurs in ordinary text, so its presence in a response is not checked

Fetcher = Callable[[str], bytes]


@dataclass(frozen=True)
class AcsHousingProfile:
    """Housing counts summed over one or more census geographies."""

    geography: str
    year: int
    n_geographies: int
    structures: Mapping[str, int]
    bedrooms: Mapping[int, int]
    source: str = ""  # API query (without key) or file the data came from
    retrieved: str = ""  # ISO date of the query (provenance)
    geoids: tuple[str, ...] = field(default_factory=tuple)

    @property
    def total_units(self) -> int:
        return sum(self.structures.values())


def _check_year(year: object) -> int:
    if not isinstance(year, int) or isinstance(year, bool) or not MIN_YEAR <= year <= MAX_YEAR:
        raise ValueError(f"year must be an integer ACS 5-year vintage between {MIN_YEAR} and {MAX_YEAR}, got {year!r}.")
    return year


def query_url(year: int, for_clause: str, in_clause: str | None = None) -> str:
    """Census API URL for the variables this module reads, WITHOUT any key. Safe to record.

    Examples: for_clause="state:11"; for_clause="tract:*", in_clause="state:11 county:001".
    """
    q = {"get": ",".join([*ALL_VARS, *TOTAL_VARS]), "for": for_clause}
    if in_clause:
        q["in"] = in_clause
    return f"{API.format(year=_check_year(year))}?{urllib.parse.urlencode(q, safe=':*,')}"


def build_url(year: int, for_clause: str, in_clause: str | None = None, key: str | None = None) -> str:
    """`query_url` plus the API key (argument, else `CENSUS_API_KEY`). Pass only to the fetcher; never record it."""
    url = query_url(year, for_clause, in_clause)
    key = key or os.environ.get("CENSUS_API_KEY")
    return f"{url}&{urllib.parse.urlencode({'key': key})}" if key else url


def _key_forms(key: str) -> list[str]:
    """The key as written raw and URL-encoded, longest first so a longer form is replaced whole."""
    return sorted({key, urllib.parse.quote(key, safe=""), urllib.parse.quote_plus(key)}, key=len, reverse=True)


def _redact(text: str, key: str | None) -> str:
    """Replace every form of the key in `text`. Call BEFORE truncating, or a cut key survives as a prefix."""
    if not key:
        return text
    for form in _key_forms(key):
        text = text.replace(form, "<key>")
    return text


def _key_in(url: str) -> str | None:
    values = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query).get("key")
    return values[0] if values else None


def _urlopen(url: str) -> bytes:
    """Default fetcher. Its errors carry no URL (it holds the key) and are raised outside the `except`
    block, so no exception holding the URL stays reachable through `__context__`."""
    key = _key_in(url)
    failure: str | None = None
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            return bytes(r.read(MAX_RESPONSE_BYTES + 1))
    except urllib.error.HTTPError as e:
        body = _redact(e.read(64 * 1024).decode("utf-8", "replace"), key)  # redact first, then cut
        failure = f"Census API returned HTTP {e.code}: {body[:200]}"
    except urllib.error.URLError as e:
        failure = f"Census API could not be reached: {_redact(str(e.reason), key)}"
    raise RuntimeError(failure)


def _geo_columns(header: Sequence[str]) -> list[str]:
    """Geography columns in a response: every column that is not NAME or a Census variable.

    The Census hierarchy (state, county, tract, block group) comes first in that order, then any other
    geography (place, zip code tabulation area, ...) in the order the response gives them. A GEO_ID column,
    when present, is used alone.
    """
    if "GEO_ID" in header:
        return ["GEO_ID"]
    others = [h for h in header if h != "NAME" and not _VARIABLE.fullmatch(h)]
    return [c for c in GEO_COLUMNS if c in others] + [c for c in others if c not in GEO_COLUMNS]


def _geoid(row: Mapping[str, object], geo_cols: Sequence[str]) -> str:
    return "".join(str(row[c]) for c in geo_cols if row.get(c) is not None)


def _count(rec: Mapping[str, object], var: str) -> int:
    """One estimate as a whole, non-negative count.

    Only a JSON integer or text of plain ASCII digits is a count (the Census API writes counts as digit
    strings). Floats, exponents, digit separators, non-ASCII digits, blanks and nulls are refused, as is any
    negative value: Census writes "annotation" codes such as -666666666 in place of an estimate.
    """
    raw = rec[var]
    where = f"{var} for {rec['NAME']!r}"
    if isinstance(raw, int) and not isinstance(raw, bool):
        v = raw
    elif isinstance(raw, str) and _PLAIN_INT.fullmatch(raw):
        v = int(raw)
    else:
        raise ValueError(f"{where} unavailable or not a whole count (got {str(raw)[:40]!r}).")
    if v < 0:
        raise ValueError(f"{where} unavailable (Census annotation value {raw!r}, not a count).")
    return v


def parse_acs_json(
    rows: object,
    year: int,
    select_geoids: Sequence[str] | None = None,
    source: str = "",
    retrieved: str = "",
) -> AcsHousingProfile:
    """Sum the Census API rows (optionally only the listed GEOIDs) into one profile.

    Raises ValueError on a response that is not a header plus rows, a missing or repeated column, a row of
    the wrong length, a geography listed twice, an unavailable estimate (null, blank, or a negative Census
    annotation value such as -666666666), or when the selection matches no row.
    """
    if not isinstance(rows, list) or not all(isinstance(r, list) for r in rows):
        raise ValueError(f"ACS response is not a list of rows (got {type(rows).__name__}): {str(rows)[:120]}")
    if len(rows) < 2:
        raise ValueError("ACS response has no data rows.")
    header = [str(h) for h in rows[0]]
    if len(set(header)) != len(header):
        raise ValueError("ACS response header repeats a column.")
    missing = [v for v in ALL_VARS if v not in header]
    if missing:
        raise ValueError(f"ACS response is missing columns: {', '.join(missing)}")
    for i, r in enumerate(rows[1:], start=1):
        if len(r) != len(header):
            raise ValueError(f"ACS response row {i} has {len(r)} values; the header has {len(header)}.")

    records = [dict(zip(header, r, strict=True)) for r in rows[1:]]
    geo_cols = _geo_columns(header) or ["NAME"]  # with no geography column, the name is all that tells rows apart
    ids = [_geoid(r, geo_cols) for r in records]
    dupes = sorted(g for g, n in Counter(ids).items() if n > 1)
    if dupes:
        raise ValueError(f"ACS response lists geographies more than once: {', '.join(dupes)[:200]}")
    if select_geoids is not None:
        wanted = set(select_geoids)
        records = [r for r in records if _geoid(r, geo_cols) in wanted]
        absent = wanted - {_geoid(r, geo_cols) for r in records}
        if absent:
            raise ValueError(f"GEOIDs not in the response: {', '.join(sorted(absent))}")
    if not records:
        raise ValueError("No ACS rows selected.")

    for r in records:
        for total_var, table in TOTAL_VARS.items():
            if total_var in r:
                bins = STRUCTURE_VARS if table == "structures" else BEDROOM_VARS
                stated, summed = _count(r, total_var), sum(_count(r, v) for v in bins)
                if stated != summed:
                    raise ValueError(
                        f"{total_var} for {r['NAME']!r} states {stated} units but its {table} bins add up to {summed}."
                    )
    structures = {name: sum(_count(r, var) for r in records) for var, name in STRUCTURE_VARS.items()}
    bedrooms = {n: sum(_count(r, var) for r in records) for var, n in BEDROOM_VARS.items()}
    names = [str(r["NAME"]) for r in records]
    label = names[0] if len(names) == 1 else f"{len(names)} geographies, e.g. {names[0]}"
    return AcsHousingProfile(
        geography=label,
        year=year,
        n_geographies=len(records),
        structures=structures,
        bedrooms=bedrooms,
        source=source,
        retrieved=retrieved or date.today().isoformat(),
        geoids=tuple(g for g in (_geoid(r, geo_cols) for r in records) if g) if geo_cols != ["NAME"] else (),
    )


def _read_limited(path: Path) -> str:
    size = path.stat().st_size
    if size > MAX_RESPONSE_BYTES:
        raise ValueError(f"{path} is too large to be an ACS response ({size} bytes; limit {MAX_RESPONSE_BYTES}).")
    return path.read_text(encoding="utf-8", errors="replace")


def read_acs_json(path: Path | str, year: int, select_geoids: Sequence[str] | None = None) -> AcsHousingProfile:
    """Load a saved Census API response (the raw list of rows) and sum it. Works offline."""
    path = Path(path)
    try:
        rows = json.loads(_read_limited(path))
    except json.JSONDecodeError as e:
        raise ValueError(f"{path} is not valid JSON ({e}).") from None
    return parse_acs_json(rows, year, select_geoids, source=str(path))


_CLAUSE = re.compile(r"\s*([^:]+?):(\S+)")


def _clauses(*clauses: str | None) -> dict[str, str]:
    """'state:11 county:001' -> {'state': '11', 'county': '001'}; names may hold spaces ('block group:1').

    Wildcards and lists are dropped: only a single named value can be checked against the rows.
    """
    out: dict[str, str] = {}
    for clause in clauses:
        for name, value in _CLAUSE.findall(clause or ""):
            if value != "*" and "," not in value:
                out[name.strip()] = value
    return out


def _check_geography(rows: Any, for_clause: str, in_clause: str | None) -> None:
    """Every row must belong to the geography that was asked for (catches a wrong or swapped response)."""
    wanted = _clauses(for_clause, in_clause)
    header = [str(h) for h in rows[0]]
    for name, value in wanted.items():
        if name not in header:
            raise ValueError(f"ACS response has no {name!r} column, but the query asked for {name} {value}.")
        col = header.index(name)
        for r in rows[1:]:
            if str(r[col]) != value:
                raise ValueError(f"ACS response holds a row for {name} {r[col]}; the query asked for {value}.")


def cache_path(cache_dir: Path | str, year: int, for_clause: str, in_clause: str | None = None) -> Path:
    """Where `fetch_acs` caches this query. Named from the key-free query, so the key never reaches disk."""
    digest = hashlib.sha256(query_url(year, for_clause, in_clause).encode()).hexdigest()[:16]
    return Path(cache_dir) / f"acs5_{year}_{digest}.json"


def _read_cache(path: Path, query: str, year: int) -> tuple[list[Any], str]:
    try:
        env = json.loads(_read_limited(path))
    except json.JSONDecodeError:
        raise ValueError(f"ACS cache file {path} is corrupt (not valid JSON). Move it aside and fetch again.") from None
    if not isinstance(env, dict) or env.get("format") != CACHE_FORMAT or not isinstance(env.get("rows"), list):
        raise ValueError(f"ACS cache file {path} is corrupt (not a {CACHE_FORMAT} file). Move it aside, fetch again.")
    if env.get("query") != query or env.get("year") != year:
        raise ValueError(
            f"ACS cache file {path} was saved for a different query ({env.get('query')!r}), not {query!r}. "
            "Move it aside and fetch again."
        )
    return env["rows"], str(env.get("retrieved") or "")


def fetch_acs(
    year: int,
    for_clause: str,
    in_clause: str | None = None,
    select_geoids: Sequence[str] | None = None,
    cache_dir: Path | str | None = None,
    fetch: Fetcher = _urlopen,
    key: str | None = None,
    retrieved: str | None = None,
) -> AcsHousingProfile:
    """Query the Census API, or reuse the cached response for the same query.

    With `cache_dir`, the response rows are saved (with the key-free query, year and retrieval date) as
    `cache_path(...)` and read back on later calls, so reruns are identical and need no network. A cache
    file that is corrupt or was saved for another query is refused, never silently refetched or overwritten.
    Only a response that parsed and matched the requested geography is cached.
    """
    query = query_url(year, for_clause, in_clause)
    cache_file = cache_path(cache_dir, year, for_clause, in_clause) if cache_dir is not None else None
    if cache_file is not None and cache_file.exists():
        cached_rows, cached_when = _read_cache(cache_file, query, year)
        _check_geography(cached_rows, for_clause, in_clause)
        return parse_acs_json(cached_rows, year, select_geoids, source=query, retrieved=cached_when)

    secret = key or os.environ.get("CENSUS_API_KEY")
    # Every failure below is raised OUTSIDE its `except` block, so the original exception (which may hold the
    # keyed URL in its message, args, `filename` or `url`) is not reachable through `__context__`.
    failure: str | None = None
    body = b""
    try:
        body = fetch(build_url(year, for_clause, in_clause, key=secret))
    except Exception as e:  # noqa: BLE001 - any fetcher failure is reported without the key
        failure = f"Census API request failed for {query}: {_redact(str(e), secret)[:300]}"
    if failure is not None:
        raise RuntimeError(failure)
    if len(body) > MAX_RESPONSE_BYTES:
        raise ValueError(f"Census API response is too large ({len(body)} bytes; limit {MAX_RESPONSE_BYTES}).")
    text = body.decode("utf-8", "replace")
    rows: object = None
    try:
        rows = json.loads(text)
    except ValueError:
        hint = (
            " The API wants a key: get a free one at https://api.census.gov/data/key_signup.html "
            "and set CENSUS_API_KEY."
            if "Missing Key" in text or "Invalid Key" in text
            else ""
        )
        failure = f"Census API did not return JSON (first bytes: {_redact(text, secret)[:80]!r}).{hint}"
    if failure is not None:
        raise RuntimeError(failure)
    if secret and len(secret) >= _KEY_ECHO_MIN and any(f in text for f in _key_forms(secret)):
        raise ValueError("Census API response contains the API key; it is neither used nor cached.")
    when = retrieved or date.today().isoformat()
    profile: AcsHousingProfile | None = None
    try:
        profile = parse_acs_json(rows, year, select_geoids, source=query, retrieved=when)
        _check_geography(rows, for_clause, in_clause)  # parse_acs_json has checked it is a list of rows
    except ValueError as e:
        failure = _redact(str(e), secret)
    if failure is not None or profile is None:
        raise ValueError(failure)
    if cache_file is not None:
        envelope = {"format": CACHE_FORMAT, "query": query, "year": year, "retrieved": when, "rows": rows}
        _write_atomic(cache_file, json.dumps(envelope))
    return profile


def _write_atomic(path: Path, text: str) -> None:
    """Write to a temporary file beside `path`, then rename: the cache is either whole or absent."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    os.close(fd)
    tmp = Path(tmp_name)
    try:
        tmp.write_text(text)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)
