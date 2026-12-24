"""Readers for the census's published files. They return what a file says; judging it is left to the caller."""

from __future__ import annotations

import csv
import io
import re
import zipfile
from collections.abc import Iterable
from pathlib import Path

import pandas as pd

from microgrid.reference.errors import MissingFileError, ReferenceDataError


def need(path: Path) -> Path:
    if not path.is_file():
        raise MissingFileError(f"missing file: {path}")
    return path


def read_acs(path: Path, geoids: Iterable[str]) -> dict[str, list[float]]:
    """GEOID -> estimates, from a table file of the ACS summary file (estimates and margins alternate)."""
    wanted, out = set(geoids), {}
    with need(path).open() as handle:
        header = handle.readline().strip().split("|")
        if header[0] != "GEO_ID":
            raise ReferenceDataError(f"{path.name} is not an ACS table file")
        keep = [i for i, name in enumerate(header) if re.search(r"_E\d+$", name)]
        for line in handle:
            if line[: line.index("|")] in wanted:
                cells = line.strip().split("|")
                out[cells[0]] = [float(cells[i] or "nan") for i in keep]
    return out


def _sequence_place(lookup: Path, table: str) -> tuple[str, int, int]:
    """(sequence number, first column, number of columns) of a table in the older by-state files."""
    with need(lookup).open(encoding="latin-1", newline="") as handle:
        first = next((r for r in csv.reader(handle) if r[1] == table and "CELL" in r[5]), None)
    if first is None:
        raise ReferenceDataError(f"{lookup.name} does not list table {table}")
    return first[2], int(first[4]) - 1, int(first[5].split()[0])


def sequence_files(folder: Path, lookup: Path, year: int, state: str, table: str) -> tuple[Path, Path]:
    """The estimates and geography files that hold ``table`` for ``state`` (lower case) in the older format."""
    sequence = _sequence_place(lookup, table)[0]
    return folder / f"{year}5{state}{sequence}000.zip", folder / f"g{year}5{state}.csv"


def read_acs_sequence(folder: Path, lookup: Path, year: int, state: str, table: str) -> dict[str, list[float]]:
    """GEOID -> estimates of one table, from the older by-state 'sequence' files."""
    _, start, cells = _sequence_place(lookup, table)
    estimates, geography = sequence_files(folder, lookup, year, state, table)
    with need(geography).open(encoding="latin-1", newline="") as handle:
        names = {r[4]: r[48] for r in csv.reader(handle)}
    with zipfile.ZipFile(need(estimates)) as archive:
        member = "e" + estimates.name.replace(".zip", ".txt")
        rows = csv.reader(io.TextIOWrapper(archive.open(member), encoding="latin-1", newline=""))
        return {names[r[5]]: [float(c or "nan") for c in r[start : start + cells]] for r in rows}


def read_line_labels(lookup: Path, table: str) -> list[str]:
    """What each line of a table counts, in order, from the lookup file that comes with the older format."""
    with need(lookup).open(encoding="latin-1", newline="") as handle:
        rows = [r for r in csv.reader(handle) if r[1] == table and re.fullmatch(r"\d+", r[3].strip())]
    return [r[7].strip().rstrip(":") for r in sorted(rows, key=lambda r: int(r[3]))]


def read_tract_codes(path: Path) -> tuple[set[str], set[str]]:
    """Every tract code of the 2010 census and of the 2020 census, from the tract relationship file."""
    df = pd.read_csv(need(path), sep="|", dtype=str, encoding="utf-8-sig", usecols=["GEOID_TRACT_20", "GEOID_TRACT_10"])
    return set(df["GEOID_TRACT_10"].dropna()), set(df["GEOID_TRACT_20"].dropna())
