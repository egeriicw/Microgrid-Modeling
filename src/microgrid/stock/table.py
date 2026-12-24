"""Build the stock table of one state from the files ``python -m microgrid.datasets.oedi`` downloaded.

Every file is checked against the data root's manifest before it is read, and anything that does not fit stops the
build. One gap remains: the manifest lists what was downloaded, not what the store holds. A county that was never
downloaded, for example because the download was interrupted, cannot be noticed here;
``python -m microgrid.datasets.oedi --verify`` without ``--offline`` does notice it.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from microgrid.datasets.catalog import CatalogError
from microgrid.datasets.manifest import MANIFEST_NAME, FileEntry, read_manifest
from microgrid.datasets.oedi import BASE_PREFIX, LOCAL_FOLDER, Selection, select, verify
from microgrid.mapping import ImportReport, ImportResult, MappingError, MappingProfile, import_file
from microgrid.mapping.shipped import load_shipped_profile, shipped_profiles
from microgrid.ontology import Ontology, load_ontology
from microgrid.stock.errors import StockError

SOURCE_COLUMNS = ("product", "release", "weather")  # not concepts: they say which dataset a row is from
ESTIMATED = "__estimated"
_NAMES_SHOWN = 5


@dataclass(frozen=True)
class SourceFile:
    path: str  # relative to the data root
    size: int
    sha256: str
    rows: int


@dataclass(frozen=True)
class Provenance:
    product: str
    release: str
    weather: str
    state: str
    profile: str
    profile_version: int
    ontology_version: int
    files: tuple[SourceFile, ...]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self) | {"files": [asdict(f) for f in self.files]}


@dataclass(frozen=True)
class StockTable:
    """``table`` has one row per source row, in ontology terms. Every concept column is followed by a true/false column
    ``<concept>__estimated``, and the columns ``product``, ``release`` and ``weather`` say where the row is from.

    ``reports`` holds the import report of each file, in the order of ``provenance.files``.
    """

    table: pd.DataFrame
    provenance: Provenance
    reports: tuple[ImportReport, ...]

    def combined_report(self) -> dict[str, Any]:
        """The import reports of all files, added up."""
        concepts: dict[str, dict[str, int]] = {}
        for report in self.reports:
            for c in report.concepts:
                counts = concepts.setdefault(
                    c.concept, dict.fromkeys(("present", "missing", "filled_by_default", "estimated"), 0)
                )
                for name in counts:
                    counts[name] += getattr(c, name)
        return {
            "files": len(self.reports),
            "rows_in": sum(r.rows_in for r in self.reports),
            "rows_out": sum(r.rows_out for r in self.reports),
            "concepts": concepts,
        }


def build_stock_table(
    product: str, release: str, weather: str, state: str, data_root: Path | str, *, ontology: Ontology | None = None
) -> StockTable:
    """The stock table of ``state``. Raises StockError if a file is missing or fails the manifest, if an import has any
    problem, or if a row is lost or gained.
    """
    root = Path(data_root)
    try:
        ontology = ontology or load_ontology()
        selection = select(product, release, weather, state)
        profile = _profile(selection, ontology)
        entries = _checked_files(selection, root)
        results = [import_file(root / rel, profile, ontology) for rel in entries]
    except (CatalogError, MappingError, OSError, RuntimeError) as exc:
        raise StockError(str(exc)) from exc
    files = []
    for (rel, entry), result in zip(entries.items(), results, strict=True):
        _check_import(rel, result, selection)
        files.append(SourceFile(rel, entry.size, entry.sha256, len(result.table)))
    table = _stack(list(entries), [r.table for r in results])
    if not len(table):
        raise StockError(f"the files of {selection} have no rows")
    for name in reversed(SOURCE_COLUMNS):
        table.insert(0, name, getattr(selection, name))
    provenance = Provenance(
        product=selection.product,
        release=selection.release,
        weather=selection.weather,
        state=selection.state,
        profile=profile.name,
        profile_version=results[0].report.profile_version,
        ontology_version=ontology.version,
        files=tuple(files),
    )
    return StockTable(table, provenance, tuple(r.report for r in results))


def _profile(selection: Selection, ontology: Ontology) -> MappingProfile:
    wanted = {name: getattr(selection, name) for name in SOURCE_COLUMNS}
    found = [p for n in shipped_profiles() if dict((p := load_shipped_profile(n, ontology)).source) == wanted]
    if len(found) != 1:
        raise StockError(f"{len(found)} shipped mapping profiles are for {wanted}; exactly one is needed")
    return found[0]


def _checked_files(selection: Selection, root: Path) -> dict[str, FileEntry]:
    """The state's baseline tables and their manifest entries, once all of them are what the manifest says."""
    report = verify(selection, root)
    folder = f"{LOCAL_FOLDER}/{selection.state_prefix.removeprefix(BASE_PREFIX)}"
    recorded = {r: e for r, e in read_manifest(root / MANIFEST_NAME).files.items() if r.startswith(folder)}
    tables = {r: e for r, e in sorted(recorded.items()) if selection.baseline_pattern.fullmatch(r.removeprefix(folder))}
    wrong = [
        f"{what}: {_some(names)}"
        for what, names in (
            ("missing", report.missing),
            ("changed since download", report.modified),
            ("not in the manifest", report.extra),
            ("folders that are links, which are not looked into", report.skipped_dirs),
            ("not baseline tables", sorted(set(recorded) - set(tables))),
        )
        if names
    ]
    if wrong:
        raise StockError(f"the files of {selection} do not match the manifest at {root}. {'; '.join(wrong)}")
    return tables


def _some(names: list[str]) -> str:
    more = f" and {len(names) - _NAMES_SHOWN} more" if len(names) > _NAMES_SHOWN else ""
    return ", ".join(names[:_NAMES_SHOWN]) + more


def _check_import(rel: str, result: ImportResult, selection: Selection) -> None:
    report, table = result.report, result.table
    if report.problems:
        raise StockError(f"{rel}: values could not be used: {_some([p.message for p in report.problems])}")
    if not report.rows_in == report.rows_out == len(table):
        raise StockError(f"{rel}: {report.rows_in} rows in, {report.rows_out} rows out, {len(table)} rows in the table")
    states = table["location_state"].astype(object)
    others = sorted({repr(s) for s in states[states != selection.state]})
    if others:
        raise StockError(f"{rel}: has rows of other states than {selection.state}: {_some(others)}")


def _stack(names: list[str], tables: list[pd.DataFrame]) -> pd.DataFrame:
    """One table with one estimate flag per concept. An import leaves the flag out where a file has nothing to flag."""

    def concepts_of(table: pd.DataFrame) -> list[str]:
        return [c for c in map(str, table.columns) if not c.endswith(ESTIMATED)]

    concepts = concepts_of(tables[0])
    for name, table in zip(names, tables, strict=True):
        differ = set(concepts) ^ set(concepts_of(table))
        if differ:
            raise StockError(f"{name} does not have the same concepts as {names[0]}: {sorted(differ)}")
    columns: dict[str, pd.Series] = {}
    for c in concepts:
        columns[c] = pd.concat([t[c] for t in tables], ignore_index=True)
        flag = c + ESTIMATED
        flags = [t[flag].astype(bool) if flag in t else pd.Series(False, index=t.index) for t in tables]
        columns[flag] = pd.concat(flags, ignore_index=True)
    return pd.DataFrame(columns)
