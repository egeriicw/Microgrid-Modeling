"""American Community Survey (ACS) housing statistics for a geography.

Reads the Census Data API's JSON (list of rows, header first), either from a saved file or
fetched live and cached on disk. A cached file makes a study reproducible and works offline.

Tables used (ACS 5-year detailed tables, estimates only, no margins of error):
  B25024  units in structure
  B25041  bedrooms (all housing, NOT split by structure type; Census publishes no such
          table, so a multifamily bedroom mix from here leans toward larger units)

Only geography-level statistics live here. Turning them into scenario settings is
`microgrid.community_load.acs_inputs`.
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Callable, Mapping, Sequence

API = "https://api.census.gov/data/{year}/acs/acs5"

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
BEDROOM_VARS: dict[str, int] = {   # key = bedrooms; 5 means "5 or more"
    "B25041_002E": 0,
    "B25041_003E": 1,
    "B25041_004E": 2,
    "B25041_005E": 3,
    "B25041_006E": 4,
    "B25041_007E": 5,
}
ALL_VARS = ["NAME", *STRUCTURE_VARS, *BEDROOM_VARS]
GEO_COLUMNS = ("state", "county", "tract", "block group")

Fetcher = Callable[[str], bytes]


@dataclass(frozen=True)
class AcsHousingProfile:
    """Housing counts summed over one or more census geographies."""
    geography: str
    year: int
    n_geographies: int
    structures: Mapping[str, int]
    bedrooms: Mapping[int, int]
    source: str = ""            # API URL or file the data came from
    retrieved: str = ""         # ISO date of the query (provenance)
    geoids: tuple[str, ...] = field(default_factory=tuple)

    @property
    def total_units(self) -> int:
        return sum(self.structures.values())


def build_url(year: int, for_clause: str, in_clause: str | None = None, key: str | None = None) -> str:
    """Census API URL for the variables this module reads.

    Examples: for_clause="state:11"; for_clause="tract:*", in_clause="state:11 county:001".
    """
    q = {"get": ",".join(ALL_VARS), "for": for_clause}
    if in_clause:
        q["in"] = in_clause
    key = key or os.environ.get("CENSUS_API_KEY")
    if key:
        q["key"] = key
    return f"{API.format(year=year)}?{urllib.parse.urlencode(q, safe=':*,')}"


def _urlopen(url: str) -> bytes:
    try:
        with urllib.request.urlopen(url, timeout=30) as r:
            return r.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")[:200]
        raise RuntimeError(f"Census API returned {e.code} for {url}: {detail}") from e


def _geoid(row: dict) -> str:
    return "".join(row[c] for c in GEO_COLUMNS if c in row and row[c] is not None)


def parse_acs_json(
    rows: Sequence[Sequence[object]],
    year: int,
    select_geoids: Sequence[str] | None = None,
    source: str = "",
    retrieved: str = "",
) -> AcsHousingProfile:
    """Sum the Census API rows (optionally only the listed GEOIDs) into one profile.

    Raises ValueError on a missing column, an unavailable estimate (null or a negative Census
    sentinel such as -666666666), or when the selection matches no row.
    """
    if len(rows) < 2:
        raise ValueError("ACS response has no data rows.")
    header = list(rows[0])
    missing = [v for v in ALL_VARS if v not in header]
    if missing:
        raise ValueError(f"ACS response is missing columns: {', '.join(missing)}")

    records = [dict(zip(header, r)) for r in rows[1:]]
    if select_geoids is not None:
        wanted = set(select_geoids)
        records = [r for r in records if _geoid(r) in wanted]
        absent = wanted - {_geoid(r) for r in records}
        if absent:
            raise ValueError(f"GEOIDs not in the response: {', '.join(sorted(absent))}")
    if not records:
        raise ValueError("No ACS rows selected.")

    def value(rec: dict, var: str) -> int:
        raw = rec[var]
        try:
            v = int(float(raw))
        except (TypeError, ValueError):
            raise ValueError(f"{var} unavailable for {rec['NAME']!r} (got {raw!r}).") from None
        if v < 0:
            raise ValueError(f"{var} unavailable for {rec['NAME']!r} (Census sentinel {v}).")
        return v

    structures = {name: sum(value(r, var) for r in records) for var, name in STRUCTURE_VARS.items()}
    bedrooms = {n: sum(value(r, var) for r in records) for var, n in BEDROOM_VARS.items()}
    names = [str(r["NAME"]) for r in records]
    label = names[0] if len(names) == 1 else f"{len(names)} geographies, e.g. {names[0]}"
    return AcsHousingProfile(
        geography=label, year=year, n_geographies=len(records),
        structures=structures, bedrooms=bedrooms, source=source,
        retrieved=retrieved or date.today().isoformat(),
        geoids=tuple(_geoid(r) for r in records if _geoid(r)),
    )


def read_acs_json(path: Path | str, year: int, select_geoids: Sequence[str] | None = None) -> AcsHousingProfile:
    """Load a saved Census API response (works offline)."""
    path = Path(path)
    return parse_acs_json(json.loads(path.read_text()), year, select_geoids, source=str(path))


def fetch_acs(
    year: int,
    for_clause: str,
    in_clause: str | None = None,
    select_geoids: Sequence[str] | None = None,
    cache_dir: Path | str | None = None,
    fetch: Fetcher = _urlopen,
) -> AcsHousingProfile:
    """Query the Census API, or reuse the cached response for the same query.

    With cache_dir, the raw response is saved as acs5_<year>_<hash>.json and read back on later
    calls, so reruns are identical and need no network.
    """
    url = build_url(year, for_clause, in_clause)
    cache_file = None
    if cache_dir is not None:
        import hashlib
        safe_url = url.split("&key=")[0]       # never key the cache on a secret
        cache_file = Path(cache_dir) / f"acs5_{year}_{hashlib.sha1(safe_url.encode()).hexdigest()[:10]}.json"
        if cache_file.exists():
            return read_acs_json(cache_file, year, select_geoids)
    body = fetch(url)
    try:
        rows = json.loads(body)
    except ValueError:
        hint = (" The API wants a key: get a free one at https://api.census.gov/data/key_signup.html "
                "and set CENSUS_API_KEY." if b"Missing Key" in body or b"Invalid Key" in body else "")
        raise RuntimeError(
            f"Census API did not return JSON (first bytes: {body[:80]!r}).{hint}"
        ) from None
    profile = parse_acs_json(rows, year, select_geoids, source=url.split("&key=")[0])
    if cache_file is not None:
        cache_file.parent.mkdir(parents=True, exist_ok=True)
        cache_file.write_bytes(body)
    return profile
