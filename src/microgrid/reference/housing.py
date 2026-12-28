"""How many homes a place has, from the census (American Community Survey, five-year figures).

NREL's ResStock table is built on an older survey, so its count of homes in a place can be several percent off.
Count homes with this module; use ResStock for the mix of homes and the energy each uses.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

from microgrid.datasets.manifest import sha256_file
from microgrid.reference.errors import MissingFileError, ReferenceDataError
from microgrid.reference.files import read_acs, read_acs_sequence, read_line_labels, sequence_files
from microgrid.reference.places import Place
from microgrid.reference.states import STATE_FIPS, state_of

CENSUS_FOLDER = "outside/census"
_SITE = "https://www2.census.gov/programs-surveys/acs/summary_file"
TOTAL, OCCUPANCY, STRUCTURE, YEAR_BUILT, HEATING_FUEL = "B25001", "B25002", "B25024", "B25034", "B25040"


@dataclass(frozen=True)
class SourceFile:
    table: str  # the census table read from it
    path: str  # relative to the data root
    sha256: str


@dataclass(frozen=True)
class HousingUnits:
    """Counts of housing units (homes, lived in or not). A breakdown is None when its file is not on disk.

    ``units_in_structure`` and ``year_built`` split all homes; ``heating_fuel`` splits occupied homes. Their keys are
    the census's own line names. ``missing`` says, for everything that is None, which file would supply it.
    """

    place: str
    vintage: int  # last year of the five
    total: int
    occupied: int | None
    units_in_structure: dict[str, int] | None
    year_built: dict[str, int] | None
    heating_fuel: dict[str, int] | None
    sources: tuple[SourceFile, ...]
    missing: tuple[str, ...]

    @property
    def period(self) -> str:
        return f"{self.vintage - 4}-{self.vintage}"


def housing_units(place: str | Place, data_root: Path, *, vintage: int) -> HousingUnits:
    """Homes in a state (``"OH"``), county (``"39035"``), census place (``"3916000"``) or defined ``Place``.

    ``vintage`` is the last year of the five-year survey, and has no default because the answer depends on it.
    Raises MissingFileError when the total is not on disk for that place and vintage.
    """
    name, areas = _areas(place)
    reader = _Reader(Path(data_root), vintage, areas)
    total = reader.lines(TOTAL)[0]
    occupied = None
    breakdowns: dict[str, dict[str, int] | None] = {}
    occupancy = reader.lines_if_present(OCCUPANCY)
    if occupancy:
        _check_sum(OCCUPANCY, name, occupancy, total, "the count of all homes (B25001)")
        occupied = occupancy[1]
    for table in (STRUCTURE, YEAR_BUILT, HEATING_FUEL):
        breakdowns[table] = None
        lines = reader.lines_if_present(table)
        if lines and table == HEATING_FUEL:
            _check_sum(table, name, lines, occupied, "the count of occupied homes (B25002)")
        elif lines:
            _check_sum(table, name, lines, total, "the count of all homes (B25001)")
        labels = reader.labels_if_present(table, len(lines)) if lines else None
        if lines and labels:
            breakdowns[table] = dict(zip(labels[1:], lines[1:], strict=True))
    return HousingUnits(
        place=name,
        vintage=vintage,
        total=total,
        occupied=occupied,
        units_in_structure=breakdowns[STRUCTURE],
        year_built=breakdowns[YEAR_BUILT],
        heating_fuel=breakdowns[HEATING_FUEL],
        sources=tuple(dict.fromkeys(reader.sources)),
        missing=tuple(reader.missing),
    )


def _areas(place: str | Place) -> tuple[str, list[tuple[str, str]]]:
    """(name, [(census summary level, code), ...]); the areas add up to the place."""
    if isinstance(place, Place):
        if place.census_place:
            return place.name, [("160", place.census_place)]
        return place.name, [("050", c) for c in place.counties]
    if place in STATE_FIPS:
        return place, [("040", STATE_FIPS[place])]
    level = {5: "050", 7: "160"}.get(len(place)) if re.fullmatch(r"[0-9]+", place) else None
    if level is None:
        raise ReferenceDataError(
            f"cannot read the place {place!r}: give a state (OH), a five-digit county code, a seven-digit census place "
            "code, or a place from load_places"
        )
    state_of(place)
    return place, [(level, place)]


def _check_sum(table: str, name: str, lines: list[int], expected: int | None, what: str) -> None:
    if sum(lines[1:]) != lines[0]:
        raise ReferenceDataError(f"{table}, {name}: the lines do not add up to their total")
    if expected is not None and lines[0] != expected:
        raise ReferenceDataError(f"{table}, {name}: total {lines[0]:,} differs from {what}, {expected:,}")


class _Reader:
    """Reads one place and vintage from whichever of the census's two file formats is on disk, noting each file used."""

    def __init__(self, data_root: Path, vintage: int, areas: list[tuple[str, str]]) -> None:
        self.root, self.vintage, self.areas = data_root, vintage, areas
        self.folder = data_root / CENSUS_FOLDER
        self.lookup = self.folder / f"acs{vintage}_5yr_seq_lookup.txt"
        self.sources: list[SourceFile] = []
        self.missing: list[str] = []

    def lines(self, table: str) -> list[int]:
        """The table's lines, summed over the areas."""
        path = self.folder / f"acsdt5y{self.vintage}-{table.lower()}.dat"
        if path.is_file():
            wanted = {f"{level}0000US{code}" for level, code in self.areas}
            found, where = read_acs(path, wanted), path.name
            self._used(table, path)
        else:
            wanted = {f"{level}00US{code}" for level, code in self.areas}
            found, where = self._older_format(table, path), f"the {self.vintage} files by state"
        absent = sorted(wanted - set(found))
        if absent:
            raise ReferenceDataError(f"{table}: {', '.join(absent)} is not in {where}; check the place's code")
        rows = [found[g] for g in sorted(wanted)]
        for value in (v for row in rows for v in row):
            if not (value >= 0 and value == int(value)):  # the census writes large negative numbers for "no figure"
                raise ReferenceDataError(f"{table}, {', '.join(sorted(wanted))}: {value} is not a count of homes")
        return [int(sum(column)) for column in zip(*rows, strict=True)]

    def _older_format(self, table: str, newer: Path) -> dict[str, list[float]]:
        folder = self.folder / f"seq{self.vintage}"
        if not self.lookup.is_file():
            raise MissingFileError(
                f"{table} for {self.vintage}: needs {self._name(newer)}, from {self._address(newer.name)}"
            )
        found: dict[str, list[float]] = {}
        for state in sorted({state_of(code).lower() for _, code in self.areas}):
            files = sequence_files(folder, self.lookup, self.vintage, state, table)
            absent = [self._name(f) for f in files if not f.is_file()]
            if absent:
                raise MissingFileError(
                    f"{table} for {self.vintage}: needs {self._name(newer)}, or {' and '.join(absent)} "
                    f"from {_SITE}/{self.vintage}/data/5_year_seq_by_state/"
                )
            found |= read_acs_sequence(folder, self.lookup, self.vintage, state, table)
            self._used(table, *files, self.lookup)
        return found

    def _name(self, path: Path) -> str:
        """The file as seen from the data root. These texts go into reports, which must not say where that is."""
        return path.relative_to(self.root).as_posix()

    def _address(self, name: str) -> str:
        if self.vintage == 2019:
            return f"{_SITE}/2019/prototype/5YRData/{name}"
        if self.vintage >= 2021:
            return f"{_SITE}/{self.vintage}/table-based-SF/data/5YRData/{name}"
        return f"{_SITE}/{self.vintage}/"

    def lines_if_present(self, table: str) -> list[int] | None:
        try:
            return self.lines(table)
        except MissingFileError as error:
            self.missing.append(str(error))
            return None

    def labels_if_present(self, table: str, count: int) -> list[str] | None:
        """The names of the table's lines. They change between vintages, so another year's are never used."""
        if not self.lookup.is_file():
            where = self._name(self.lookup)
            self.missing.append(f"{table} for {self.vintage}: the names of its lines are read from {where}")
            return None
        labels = read_line_labels(self.lookup, table)
        if len(labels) != count or len(set(labels)) != count:
            raise ReferenceDataError(f"{table}: {self.lookup.name} has {len(labels)} labels for {count} lines")
        self._used(table, self.lookup)
        return labels

    def _used(self, table: str, *paths: Path) -> None:
        self.sources += [SourceFile(table, self._name(p), sha256_file(p)) for p in paths]
