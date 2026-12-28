"""Census tract codes of two censuses. A tract code here is eleven digits of text, as in the concept location_tract."""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from microgrid.reference.errors import MissingFileError, ReferenceDataError
from microgrid.reference.files import read_tract_codes
from microgrid.reference.strict import shorten

RELATIONSHIP_FILE = "outside/census/tab20_tract20_tract10_natl.txt"
RELATIONSHIP_URL = "https://www2.census.gov/geo/docs/maps-data/data/rel2020/tract/tab20_tract20_tract10_natl.txt"


@dataclass(frozen=True)
class TractLists:
    """The tracts of a place, as the 2010 census drew them and as the 2020 census did."""

    in_2010: frozenset[str]
    in_2020: frozenset[str]

    @property
    def either(self) -> frozenset[str]:
        """Use this to pick a place's rows: ComStock's tract column holds codes of both censuses."""
        return self.in_2010 | self.in_2020


@dataclass(frozen=True)
class TractMatch:
    """How many rows of a table have a tract in a place's lists. ``missing`` rows have no tract code at all."""

    both: int
    only_2010: int
    only_2020: int
    neither: int
    missing: int

    @property
    def matched(self) -> int:
        return self.both + self.only_2010 + self.only_2020

    @property
    def rows(self) -> int:
        return self.matched + self.neither + self.missing


def gisjoin_tract_to_geoid(code: str) -> str:
    """G3900350107701 -> 39035107701: NHGIS adds a zero after the state and after the county."""
    if not re.fullmatch(r"G\d{2}0\d{3}0\d{6}", code):
        raise ReferenceDataError(f"not a tract code: {shorten(code)}")
    return code[1:3] + code[4:7] + code[8:]


def geoid_to_gisjoin_tract(geoid: str) -> str:
    if not re.fullmatch(r"\d{11}", geoid):
        raise ReferenceDataError(f"not a tract GEOID: {shorten(geoid)}")
    return f"G{geoid[:2]}0{geoid[2:5]}0{geoid[5:]}"


def classify_codes(codes: Iterable[str], in_2010: Iterable[str], in_2020: Iterable[str]) -> dict[str, set[str]]:
    """Split tract codes by the census they exist in."""
    older, newer = frozenset(in_2010), frozenset(in_2020)
    out: dict[str, set[str]] = {"both": set(), "2010 only": set(), "2020 only": set(), "neither": set()}
    for code in codes:
        old, new = code in older, code in newer
        out["both" if old and new else "2010 only" if old else "2020 only" if new else "neither"].add(code)
    return out


def check_tract_codes(codes: Iterable[object], where: str) -> None:
    """Refuse a code in another form. It would match nothing, which looks like a tract that does not exist."""
    bad = [c for c in codes if not (isinstance(c, str) and re.fullmatch(r"[0-9]{11}", c))]
    if bad:
        raise ReferenceDataError(
            f"{where}: a tract code must be text of eleven digits, got {shorten(bad[0])} ({len(bad)} such codes). "
            "NREL's own form (G3900350107701) is converted by gisjoin_tract_to_geoid."
        )


def all_tract_codes(data_root: Path) -> tuple[set[str], set[str]]:
    """Every tract code of the 2010 and of the 2020 census, for the whole country."""
    path = Path(data_root) / RELATIONSHIP_FILE
    if not path.is_file():
        raise MissingFileError(f"missing file: {path}. Download it from {RELATIONSHIP_URL}")
    return read_tract_codes(path)


def label_tracts(codes: Iterable[str], data_root: Path) -> dict[str, str]:
    """Code -> "both", "2010 only", "2020 only" or "neither": which census has a tract with that code."""
    distinct = dict.fromkeys(codes)
    check_tract_codes(distinct, "label_tracts")
    kinds = classify_codes(distinct, *all_tract_codes(data_root))
    label = {code: kind for kind, members in kinds.items() for code in members}
    return {code: label[code] for code in distinct}


def match_tracts(column: pd.Series, tracts: TractLists) -> TractMatch:
    """How a table's tract column (``location_tract`` after import) lines up with a place's two lists, in rows."""
    counts = column.astype(object).value_counts()
    check_tract_codes(counts.index, "tract column")
    kinds = classify_codes(counts.index, tracts.in_2010, tracts.in_2020)
    rows = {kind: int(sum(counts[c] for c in members)) for kind, members in kinds.items()}
    return TractMatch(rows["both"], rows["2010 only"], rows["2020 only"], rows["neither"], int(column.isna().sum()))
