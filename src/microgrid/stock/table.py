"""Build the stock table of one state from the files ``python -m microgrid.datasets.oedi`` downloaded.

Every file is checked against the data root's manifest before it is read, and anything that does not fit stops the
build, including a download that was cut off. Data downloaded before the manifest recorded what a state consists of
cannot be checked for that: the table is built, and ``Provenance.completeness_checked`` and every output say so.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from microgrid.datasets.catalog import CatalogError
from microgrid.datasets.manifest import MANIFEST_NAME, FileEntry, read_manifest
from microgrid.datasets.oedi import (
    Selection,
    StatePlan,
    is_os_file,
    partial_files,
    recorded_plan,
    select,
    state_folder,
    verify,
)
from microgrid.mapping import ImportReport, ImportResult, MappingError, MappingProfile, import_file
from microgrid.mapping.shipped import load_shipped_profile, shipped_profiles
from microgrid.ontology import Ontology, load_ontology
from microgrid.stock.design import SAMPLE_DESIGNS, SampleDesign
from microgrid.stock.errors import StockError

SOURCE_COLUMNS = ("product", "release", "weather")  # not concepts: they say which dataset a row is from
ESTIMATED = "__estimated"
PLACE, MODEL = "place", "model"  # what a subset can go by (``StockTable.subset``)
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
    completeness_checked: bool = False  # whether the download is known to hold every file of the state
    filters: tuple[str, ...] = ()  # what was left out of the files' rows, in words, one per ``StockTable.subset``

    def to_dict(self) -> dict[str, Any]:
        return asdict(self) | {"files": [asdict(f) for f in self.files], "filters": list(self.filters)}

    def notes(self) -> list[str]:
        if self.completeness_checked:
            return []
        return [
            "Completeness was not checked: this data was downloaded before downloads were recorded as complete, so a "
            "county that never arrived would go unnoticed and totals would be too low. To check, run python -m "
            f"microgrid.datasets.oedi --product {self.product} --release {self.release} --weather {self.weather} "
            f"--state {self.state} --data-root <data root> --verify (online, without --offline). The same command "
            "without --verify fetches what is missing and records the result."
        ]


@dataclass(frozen=True)
class RangeBasis:
    """What ranges must know about the rows that a subset left out, where NREL allocated floor area (``design.py``).

    ``table`` holds the rows of the place, before any were left out by a property of the models, and ``kept`` says which
    of them are left. Both are None if none were. ``known`` is false if some were left out in a way that follows neither
    places nor models, so that no range can be given. ``too_wide``: rows were left out by a concept that the design
    names in ``too_wide_by``.
    """

    table: pd.DataFrame | None = None
    kept: np.ndarray | None = None
    known: bool = True
    too_wide: bool = False


@dataclass(frozen=True)
class StockTable:
    """``table`` has one row per source row, in ontology terms. Every concept column is followed by a true/false column
    ``<concept>__estimated``, and the columns ``product``, ``release`` and ``weather`` say where the row is from. A
    product may also have columns of its own under the source's names (``design.py``); they are not concepts.

    ``reports`` holds the import report of each file, in the order of ``provenance.files``. ``range_basis`` is kept by
    ``subset`` and ``in_counties``. ``subset_kinds`` says for each of ``provenance.filters`` whether it went by "place"
    or by a property of the "model"; None if that was not said and is not known.
    ``load_remarks``: for a table read from a saved file, what was not checked then.
    """

    table: pd.DataFrame
    provenance: Provenance
    reports: tuple[ImportReport, ...]
    range_basis: RangeBasis = RangeBasis()
    subset_kinds: tuple[str | None, ...] = ()
    load_remarks: tuple[str, ...] = ()

    def save(self, path: Path | str, *, overwrite: bool = False, allow_in_repository: bool = False) -> None:
        """Write the table with everything a summary needs to one ``.parquet`` file, for ``load_stock_table``. Never
        among NREL's downloaded files, and in a git repository only with ``allow_in_repository``."""
        from microgrid.stock.store import save_stock_table  # which needs this module

        save_stock_table(self, path, overwrite=overwrite, allow_in_repository=allow_in_repository)

    def subset(self, mask: Any, description: str, *, kind: str | None = None) -> StockTable:
        """The rows where ``mask`` is true, as a stock table that says so in every output.

        ``mask`` holds one true or false per row, such as ``stock.table["vintage"] == "1970s"``. ``description`` says in
        plain words which rows are kept. The import reports still describe the whole files.

        ``kind`` matters for the ranges of ComStock. In a subset by "place", NREL set the floor area in advance. In one
        by a property of the "model", such as its vintage, it did not: the ranges are those of the same group in a
        breakdown of the table. A mask that does not fit the ``kind`` given is refused. Without ``kind`` it is read off
        the mask: by place if it keeps all rows of a place or none, by model if it keeps all rows of a model or none. If
        it does neither, or both, the subset has figures but no ranges. For a place and a property, take two steps, the
        place first.
        """
        if kind not in (None, PLACE, MODEL):
            raise StockError(f"the kind of a subset is {PLACE!r}, {MODEL!r} or None, not {kind!r}")
        if not isinstance(description, str) or not description.strip():
            raise StockError("a subset needs a description of which rows it keeps")
        if isinstance(mask, pd.Series) and not mask.index.equals(self.table.index):
            raise StockError("the mask is for a table with other rows")
        keep = pd.Series(np.asarray(mask, dtype=object).ravel())
        if len(keep) != len(self.table) or not keep.map(lambda v: isinstance(v, bool | np.bool_)).all():
            raise StockError(f"the mask must hold true or false for each of the {len(self.table)} rows")
        kept = keep.to_numpy(dtype=bool)
        return self._keep(kept, description, *self._basis_after(kept, kind))

    def _keep(self, kept: np.ndarray, description: str, basis: RangeBasis, kind: str | None) -> StockTable:
        table = self.table[kept].reset_index(drop=True)
        if not len(table):
            raise StockError(f"no rows are left: {description}")
        provenance = replace(self.provenance, filters=(*self.provenance.filters, description.strip()))
        kinds = (*self.subset_kinds, kind)
        return replace(self, table=table, provenance=provenance, range_basis=basis, subset_kinds=kinds)

    def _basis_after(self, kept: np.ndarray, kind: str | None) -> tuple[RangeBasis, str | None]:
        """What ranges must know once only the rows ``kept`` are left, and the kind of the subset, if it is known."""
        basis, design = self.range_basis, SAMPLE_DESIGNS.get(self.provenance.product, SampleDesign())
        if not design.floor_area_allocated or not basis.known or kept.all():
            return basis, kind
        places = [c for c in map(str, self.table) if c.startswith("location_") and not c.endswith(ESTIMATED)]
        by = {PLACE: _follows(self.table, kept, places), MODEL: _follows(self.table, kept, ["model_id"])}
        if kind is not None and not by[kind]:
            what = "place" if kind == PLACE else "a property of the models"
            raise StockError(f"the mask is not by {what}: it splits the rows of a {kind}")
        if kind is None and by[PLACE] != by[MODEL]:
            kind = PLACE if by[PLACE] else MODEL
        if kind == MODEL:
            if basis.table is None or basis.kept is None:
                everything = replace(basis, table=self.table, kept=kept)
            else:
                left = basis.kept.copy()
                left[left] = kept
                everything = replace(basis, kept=left)
            steered = [c for c in design.too_wide_by if c in self.table]
            too_wide = basis.too_wide or any(_follows(self.table, kept, [c]) for c in steered)
            return replace(everything, too_wide=too_wide), kind
        if kind == PLACE and basis.table is None:
            return basis, kind
        # Not known, or a place whose tracts without any of the models still left cannot be told from the mask.
        return RangeBasis(known=False), kind

    def in_counties(self, codes: Sequence[str]) -> StockTable:
        """The rows of these counties, by five-digit census code. A code without rows is refused."""
        found = self.table["location_county"].astype(object)
        basis = self.range_basis
        if isinstance(codes, str) or not codes:
            raise StockError(f"give a list of county codes, not {codes!r}")
        absent = sorted(set(codes) - set(found))
        if absent:
            known = _some(sorted(set(found.dropna())))
            raise StockError(f"no rows for county {absent}; {self.provenance.state} has {known}")
        wanted = sorted(set(codes))
        if basis.table is not None and basis.kept is not None:  # models were left out before; the place holds them all
            here = basis.table["location_county"].isin(wanted).to_numpy(dtype=bool)
            basis = replace(basis, table=basis.table[here].reset_index(drop=True), kept=basis.kept[here])
        return self._keep(
            found.isin(wanted).to_numpy(dtype=bool), f"only census county {', '.join(wanted)}", basis, PLACE
        )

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


def _follows(table: pd.DataFrame, kept: np.ndarray, columns: list[str]) -> bool:
    """Whether the rows with the same values in ``columns`` are all kept or all left out."""
    if not columns or any(c not in table for c in columns):
        return False
    group = table.groupby(columns, dropna=False, observed=True, sort=False).ngroup().to_numpy()
    rows, left = np.bincount(group), np.bincount(group, weights=kept)
    return bool(((left == 0) | (left == rows)).all())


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
        plan = recorded_plan(selection, root)
        entries = _checked_files(selection, root, plan)
        results = [import_file(root / rel, profile, ontology) for rel in entries]
        extras = [_source_fields(root / rel, selection.product) for rel in entries]
    except (CatalogError, MappingError, OSError, RuntimeError, pa.ArrowException) as exc:
        raise StockError(str(exc)) from exc
    files = []
    for (rel, entry), result in zip(entries.items(), results, strict=True):
        _check_import(rel, result, selection)
        files.append(SourceFile(rel, entry.size, entry.sha256, len(result.table)))
    table = _stack(list(entries), [r.table for r in results])
    for name in extras[0]:
        table[name] = pd.concat([e[name] for e in extras], ignore_index=True)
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
        completeness_checked=plan is not None,
    )
    return StockTable(table, provenance, tuple(r.report for r in results))


def _profile(selection: Selection, ontology: Ontology) -> MappingProfile:
    wanted = {name: getattr(selection, name) for name in SOURCE_COLUMNS}
    found = [p for n in shipped_profiles() if dict((p := load_shipped_profile(n, ontology)).source) == wanted]
    if len(found) != 1:
        raise StockError(f"{len(found)} shipped mapping profiles are for {wanted}; exactly one is needed")
    return found[0]


def _checked_files(selection: Selection, root: Path, plan: StatePlan | None) -> dict[str, FileEntry]:
    """The state's baseline tables and their manifest entries, once all of them are what the manifest says."""
    report = verify(selection, root)
    folder = state_folder(selection)
    manifest = read_manifest(root / MANIFEST_NAME).files
    recorded = {r: e for r, e in manifest.items() if r.startswith(folder) and not is_os_file(r)}
    tables = {r: e for r, e in sorted(recorded.items()) if selection.baseline_pattern.fullmatch(r.removeprefix(folder))}
    empty = [
        p.relative_to(root).as_posix()
        for p in sorted((root / folder).glob("*"))
        if p.is_dir() and not p.is_symlink() and all(is_os_file(f.name) for f in p.rglob("*"))
    ]
    wrong = [
        f"{what}: {_some(names)}"
        for what, names in (
            ("missing", report.missing),
            ("changed since download (run the download again to fetch them anew)", report.modified),
            ("not in the manifest", report.extra),
            ("folders that are links, which are not looked into", report.skipped_dirs),
            ("not baseline tables", sorted(set(recorded) - set(tables))),
            ("not part of the recorded download", sorted(set(tables) - set(plan.files)) if plan else []),
            (
                "left by a download that was cut off or is still going (wait for it, or run the download again, which "
                "removes what a cut-off one left)",
                partial_files(selection, root),
            ),
            ("folders without a table", empty),
        )
        if names
    ]
    if plan is not None and not plan.complete:
        wrong.append("the download is not complete; run it again to fetch what is missing")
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
    match = selection.baseline_pattern.fullmatch(rel.removeprefix(state_folder(selection)))
    folder = match.groupdict().get("county") if match else None
    if folder:  # G, state (2 digits), 0, county (3 digits), 0
        county = folder[1:3] + folder[4:7]
        counties = table["location_county"].astype(object)
        others = sorted({repr(c) for c in counties[counties != county]})
        if others:
            raise StockError(f"{rel}: has rows of other counties than {county}: {_some(others)}")


def _source_fields(path: Path, product: str) -> pd.DataFrame:
    """The product's own columns (``design.py``), as they are, in the order of the file's rows."""
    fields = list(SAMPLE_DESIGNS[product].strata)
    if not fields:
        return pd.DataFrame()
    absent = sorted(set(fields) - set(pq.read_schema(path).names))
    if absent:
        raise StockError(f"{path}: has no field {absent}")
    return pq.read_table(path, columns=fields).to_pandas(ignore_metadata=True)[fields]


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
