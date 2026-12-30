"""Named places: a set of counties, or a census place (city, town) with a file listing its tracts.

The places themselves are data, in ``outside/places.yaml`` under the data root (docs/reference/reference-data.md).
"""

from __future__ import annotations

import difflib
import re
import unicodedata
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from microgrid.datasets.pathsafety import is_inside
from microgrid.reference.errors import ReferenceDataError
from microgrid.reference.files import need
from microgrid.reference.states import STATE_FIPS, state_name, state_of
from microgrid.reference.strict import identifier, mapping, read_entries, shorten, text
from microgrid.reference.tracts import TractLists, all_tract_codes, check_tract_codes

PLACES_FILE = "outside/places.yaml"
PLACES_VERSION = 1
INSIDE = 0.5  # a tract belongs to a city when at least this share of its land is in the city
_SHARES = ("land_share_2010", "land_share_2020")


@dataclass(frozen=True)
class Place:
    """Either ``counties`` (five-digit codes), or ``census_place`` (seven digits) with ``tract_file``.

    ``whole_counties`` states that the place is all of its counties, although its name does not say so.
    """

    key: str
    name: str
    counties: tuple[str, ...] = ()
    census_place: str | None = None
    tract_file: str | None = None  # relative to the data root
    whole_counties: bool = False


def load_places(data_root: Path, path: Path | None = None) -> dict[str, Place]:
    """Key -> place, from ``outside/places.yaml`` under the data root, or from ``path``."""
    path = path or Path(data_root) / PLACES_FILE
    seen: set[str] = set()
    places = [
        _place(raw, f"{path}: places[{i}]", Path(data_root), seen)
        for i, raw in enumerate(read_entries(path, PLACES_VERSION, "places"))
    ]
    return {p.key: p for p in places}


def _place(raw: Any, where: str, data_root: Path, seen: set[str]) -> Place:
    entry = mapping(raw, where, ("key", "name"), ("counties", "census_place", "tract_file", "whole_counties"))
    key, name = identifier(entry["key"], f"{where}: key", seen), text(entry["name"], f"{where}: name")
    whole = entry.get("whole_counties", False)
    if "whole_counties" in entry and whole is not True:
        raise ReferenceDataError(f"{where}: whole_counties must be true, or be left out, got {shorten(whole)}")
    if whole and "counties" not in entry:
        raise ReferenceDataError(f"{where}: whole_counties goes with counties")
    if "counties" in entry:
        if "census_place" in entry:
            raise ReferenceDataError(f"{where}: give counties or census_place, not both")
        if "tract_file" in entry:
            raise ReferenceDataError(f"{where}: tract_file goes with census_place; a county's tracts are looked up")
        if not isinstance(entry["counties"], list) or not entry["counties"]:
            raise ReferenceDataError(f"{where}: counties must be a list with at least one code")
        counties = tuple(_code(c, 5, "five digits", f"{where}: counties") for c in entry["counties"])
        if len(set(counties)) < len(counties):
            raise ReferenceDataError(f"{where}: counties has a code twice")
        return Place(key, name, counties=counties, whole_counties=whole)
    if "census_place" not in entry or "tract_file" not in entry:
        raise ReferenceDataError(f"{where}: needs counties, or census_place together with tract_file")
    file = text(entry["tract_file"], f"{where}: tract_file")
    if Path(file).is_absolute() or not is_inside(data_root, data_root / file):
        raise ReferenceDataError(f"{where}: tract_file must be a path inside the data root, got {shorten(file)}")
    return Place(key, name, census_place=_code(entry["census_place"], 7, "seven digits", where), tract_file=file)


def _code(raw: Any, digits: int, words: str, where: str) -> str:
    if not isinstance(raw, str) or not re.fullmatch(rf"[0-9]{{{digits}}}", raw):
        raise ReferenceDataError(f"{where}: a code must be {words} in quotes, got {shorten(raw)}")
    state_of(raw)
    return raw


def find_place_name(name: str, state: str, known: Iterable[str]) -> str | None:
    """The name among ``known`` that is ``name``, or differs from it only in form. None if there is none.

    ``known`` are written as NREL writes them: "Cleveland, OH". Differences in form are capitals, accents, full stops,
    apostrophes, hyphens and spaces; the state left out, spelled out or put first; and "City of", or "city" after the
    name (also town, village and CDP). A name that is in ``known`` without its "city" ("Grove City") is not shortened.
    Nothing else is forgiven, so another town with a similar name never matches.
    """
    known = sorted(set(known))
    if name in known:
        return name
    by_plain: dict[str, list[str]] = {}
    for k in known:
        by_plain.setdefault(_bare(k, state), []).append(k)
    bare = _bare(name, state)
    for form in (_plain(name), bare, re.sub(r"^(city|town|village) of | (city|town|village|cdp)$", "", bare)):
        found = by_plain.get(form, [])
        if len(found) > 1:
            raise ReferenceDataError(
                f"{shorten(name)} could be any of {found}; write it in {PLACES_FILE} as one of them"
            )
        if found:
            return found[0]
    return None


_COUNTY_WORDS = "county|counties|parish|parishes|borough|municipality"
_SAYS_COUNTY = re.compile(rf"\b({_COUNTY_WORDS})\b")


def state_in_name(name: str) -> str | None:
    """The state that a place's name gives: "OH" for "Cleveland, OH", "OH, Cleveland" and "Cleveland Ohio". None if it
    gives none.

    "Port Washington" and "Kansas City" name no state here. Without a comma, a state counts only as two capitals at the
    end, or spelled out after the word county.
    """
    codes = {_plain(code): code for code in STATE_FIPS}
    states = codes | {_plain(state_name(code)): code for code in STATE_FIPS}
    parts = [_plain(part) for part in name.split(",")]
    if len(parts) > 1:
        return states.get(parts[-1]) or codes.get(parts[0])
    last = name.split()[-1] if len(name.split()) > 1 else ""
    if last.replace(".", "") in STATE_FIPS:
        return last.replace(".", "")
    spelled = re.search(rf"\b(?:{_COUNTY_WORDS}) (.+)$", parts[0])
    return states.get(spelled[1]) if spelled else None


def says_county(name: str) -> bool:
    """Whether the name has the word county in it, or what a state has instead of counties."""
    return _SAYS_COUNTY.search(_plain(name)) is not None


def city_in_name(name: str, state: str) -> str | None:
    """What of a place's name can be a city: "Cleveland" for "Cleveland, Cuyahoga County, OH". None for a county by its
    name ("Cuyahoga County, OH"), for the state itself, and for a name that is not in the form of a city's."""
    parts = [part.strip() for part in re.split(r"[,;/()]", name) if part.strip()]
    of_state = {_plain(state), _plain(state_name(state))}
    if len(parts) > 1 and _plain(parts[-1]) in of_state:
        parts.pop()
    elif len(parts) > 1 and _plain(parts[0]) in of_state:
        parts.pop(0)
    parts = [part for part in parts if not says_county(part)]
    city = ", ".join(parts)
    if not city or _plain(city) == _plain(state_name(state)):
        return None
    return city if all(c.isalpha() or c in " .,'\u2019-" for c in unicodedata.normalize("NFC", city)) else None


def close_place_names(name: str, state: str, known: Iterable[str]) -> list[str]:
    """Names in ``known`` that look like ``name``, the closest first; for a message, never for a match.

    Where ``name`` has a county in it ("Cleveland, Cuyahoga County, OH"), the city written beside it comes first.
    """
    by_plain = {_bare(k, state): k for k in sorted(set(known))}
    bare = _bare(name, state)
    words = re.sub(r"^(city|town|village) of ", "", " ".join(re.sub(r"[()/;]", " ", bare).split()))
    beside: list[str] = []
    if re.search(r"\bcounty\b", words):
        beside = [b for b in by_plain if words.startswith(f"{b} ") or words.endswith(f" {b}")]
    close = [*sorted(beside, key=len, reverse=True), *difflib.get_close_matches(bare, by_plain, n=5)]
    return [by_plain[b] for b in dict.fromkeys(close)][:5]


def _plain(name: str) -> str:
    letters = "".join(c for c in unicodedata.normalize("NFKD", name) if not unicodedata.combining(c))
    return " ".join(re.sub(r"[,-]", " ", re.sub(r"[.'\u2019]", "", letters)).casefold().split())


def _bare(name: str, state: str) -> str:
    """``name`` in plain form without its state."""
    first, comma, rest = name.partition(",")
    if comma and _plain(first) == state.casefold():
        return _plain(rest)
    plain = _plain(name)
    for ending in (state, state_name(state)):
        if plain.endswith(f" {_plain(ending)}"):
            return plain.removesuffix(f" {_plain(ending)}")
    return plain


def tracts_for(place: Place, data_root: Path) -> TractLists:
    """The place's tracts in both censuses, as eleven-digit codes."""
    if place.tract_file is not None:
        return _city_tracts(place, need(Path(data_root) / place.tract_file))
    lists = [frozenset(c for c in codes if c[:5] in place.counties) for codes in all_tract_codes(data_root)]
    unknown = set(place.counties) - {c[:5] for codes in lists for c in codes}
    if unknown:
        raise ReferenceDataError(f"{place.name}: no census tract in county {sorted(unknown)}; check the code")
    return TractLists(*lists)


def _city_tracts(place: Place, path: Path) -> TractLists:
    df = pd.read_csv(path, dtype=str)
    absent = {"tract_geoid", *_SHARES} - set(df.columns)
    if absent:
        raise ReferenceDataError(f"{path.name}: missing column(s) {sorted(absent)}")
    codes = df["tract_geoid"]
    check_tract_codes(codes, path.name)
    if codes.duplicated().any():
        raise ReferenceDataError(f"{path.name}: tract {codes[codes.duplicated()].iloc[0]} is listed twice")
    elsewhere = codes[codes.str[:2] != str(place.census_place)[:2]]
    if len(elsewhere):
        raise ReferenceDataError(f"{path.name}: tract {elsewhere.iloc[0]} is not in the state of {place.name}")
    shares = df[list(_SHARES)].apply(pd.to_numeric, errors="coerce")
    unreadable = (shares.isna() & df[list(_SHARES)].notna()) | (shares < 0) | (shares > 1)
    if unreadable.to_numpy().any():
        raise ReferenceDataError(f"{path.name}: a land share must be between 0 and 1, or blank for no such tract")
    if shares.isna().all(axis=1).any():
        raise ReferenceDataError(f"{path.name}: tract {codes[shares.isna().all(axis=1)].iloc[0]} is in neither census")
    lists = [frozenset(codes[shares[column] >= INSIDE]) for column in _SHARES]
    for column, tracts in zip(_SHARES, lists, strict=True):
        if not tracts:
            raise ReferenceDataError(f"{path.name}: {column} puts no tract in {place.name}; both censuses are needed")
    return TractLists(*lists)
