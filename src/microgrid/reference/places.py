"""Named places: a set of counties, or a census place (city, town) with a file listing its tracts.

The places themselves are data, in ``outside/places.yaml`` under the data root (docs/reference/reference-data.md).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from microgrid.datasets.pathsafety import is_inside
from microgrid.reference.errors import ReferenceDataError
from microgrid.reference.files import need
from microgrid.reference.states import state_of
from microgrid.reference.strict import identifier, mapping, read_entries, text
from microgrid.reference.tracts import TractLists, all_tract_codes, check_tract_codes

PLACES_FILE = "outside/places.yaml"
PLACES_VERSION = 1
INSIDE = 0.5  # a tract belongs to a city when at least this share of its land is in the city
_SHARES = ("land_share_2010", "land_share_2020")


@dataclass(frozen=True)
class Place:
    """Either ``counties`` (five-digit codes), or ``census_place`` (seven digits) with ``tract_file``."""

    key: str
    name: str
    counties: tuple[str, ...] = ()
    census_place: str | None = None
    tract_file: str | None = None  # relative to the data root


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
    entry = mapping(raw, where, ("key", "name"), ("counties", "census_place", "tract_file"))
    key, name = identifier(entry["key"], f"{where}: key", seen), text(entry["name"], f"{where}: name")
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
        return Place(key, name, counties=counties)
    if "census_place" not in entry or "tract_file" not in entry:
        raise ReferenceDataError(f"{where}: needs counties, or census_place together with tract_file")
    file = text(entry["tract_file"], f"{where}: tract_file")
    if Path(file).is_absolute() or not is_inside(data_root, data_root / file):
        raise ReferenceDataError(f"{where}: tract_file must be a path inside the data root, got {file!r}")
    return Place(key, name, census_place=_code(entry["census_place"], 7, "seven digits", where), tract_file=file)


def _code(raw: Any, digits: int, words: str, where: str) -> str:
    if not isinstance(raw, str) or not re.fullmatch(rf"[0-9]{{{digits}}}", raw):
        raise ReferenceDataError(f"{where}: a code must be {words} in quotes, got {raw!r}")
    state_of(raw)
    return raw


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
