"""Save a stock table as one Parquet file, and read it back so that it summarises exactly as before.

The file holds the table and, in its metadata, everything else a summary or a report needs: the provenance with the
checksum of every source file, what each subset left out and by what kind of rule, what ranges must know about it, and
the import reports. For a subset by a property of the models the file holds all rows of the place, with a column that
says which are kept, because the ranges are formed from all of them.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import asdict, fields
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from microgrid.datasets.manifest import MANIFEST_NAME
from microgrid.datasets.oedi import LOCAL_FOLDER
from microgrid.mapping import ImportReport
from microgrid.mapping.report import ConceptReport
from microgrid.mapping.shipped import load_shipped_profile, shipped_profiles
from microgrid.ontology import load_ontology
from microgrid.stock.errors import StockError
from microgrid.stock.output import check_destination, replace_file
from microgrid.stock.table import Provenance, RangeBasis, SourceFile, StockTable

FORMAT = 1  # of the description in the file's metadata
SUFFIX = ".parquet"
_KEY = b"microgrid.stock_table"
_KEPT = "__kept"
DOWNLOADS = LOCAL_FOLDER  # under the data root


def check_table_destination(path: Path, *, overwrite: bool = False) -> None:
    """Refuse a name that cannot be written, that would replace something, or that is among NREL's downloaded files."""
    check_destination(path, overwrite=overwrite, formats=(SUFFIX,))
    for spelling in (Path(os.path.abspath(path)), Path(os.path.realpath(path))):
        for folder in spelling.parents:
            if _is_downloads(folder):
                raise StockError(f"cannot write {path}: {folder} holds NREL's downloaded files, which are only read")


def _is_downloads(folder: Path) -> bool:
    """Whether this is a data root's download folder: it is named so, and beside the manifest or with years in it."""
    if folder.name.casefold() != DOWNLOADS:
        return False
    return (folder.parent / MANIFEST_NAME).exists() or any(re.fullmatch(r"\d{4}", p.name) for p in folder.glob("*"))


def save_stock_table(stock: StockTable, path: Path | str, *, overwrite: bool = False) -> None:
    """Write ``stock`` to a ``.parquet`` file. An existing file is replaced only with ``overwrite``."""
    path = Path(path)
    check_table_destination(path, overwrite=overwrite)
    basis, rows = stock.range_basis, stock.table
    if basis.table is not None and basis.kept is not None:
        if not basis.table[basis.kept].reset_index(drop=True).equals(rows.reset_index(drop=True)):
            raise StockError("the rows of this subset were changed after it was made; use StockTable.subset")
        rows = basis.table.assign(**{_KEPT: basis.kept})
    if any(r.problems for r in stock.reports):
        raise StockError("a table with values that could not be used is not saved")
    about = {
        "format": FORMAT,
        "rows": len(rows),
        "provenance": stock.provenance.to_dict(),
        "subset_kinds": list(stock.subset_kinds),
        "range_basis": {"known": basis.known, "too_wide": basis.too_wide, "all_rows_of_the_place": _KEPT in rows},
        # Parquet keeps only the categories that occur, in the order in which they occur.
        "categories": {
            c: {"values": list(rows[c].cat.categories), "ordered": bool(rows[c].cat.ordered)}
            for c in rows
            if isinstance(rows[c].dtype, pd.CategoricalDtype)
        },
        "reports": [asdict(r) for r in stock.reports],
    }
    try:
        table = pa.Table.from_pandas(rows, preserve_index=False)
        table = table.replace_schema_metadata({**(table.schema.metadata or {}), _KEY: json.dumps(about).encode()})
        replace_file(path, lambda tmp: pq.write_table(table, tmp, write_page_checksum=True))
    except (pa.ArrowException, TypeError, ValueError) as exc:
        raise StockError(f"cannot save the stock table to {path}: {exc}") from exc


def load_stock_table(path: Path | str, *, accept_other_versions: bool = False) -> StockTable:
    """A table written by ``StockTable.save``. Refused if its ontology or mapping profile has another version than this
    program, because concepts may have changed their meaning, unless ``accept_other_versions``. The versions in its
    provenance, and so in every output, stay those it was made with.
    """
    path = Path(path)
    try:
        # A file object, so that the name is not searched for folders such as "state=DC" that would become columns.
        with path.open("rb") as file:
            table = pq.read_table(file, page_checksum_verification=True)
        raw = (table.schema.metadata or {}).get(_KEY)
        if raw is None:
            raise StockError(f"{path} is not a saved stock table")
        about = json.loads(raw)
        if about["format"] != FORMAT:
            raise StockError(f"{path} has format {about['format']} of a saved stock table; this program reads {FORMAT}")
        provenance = _provenance(about["provenance"])
        if not accept_other_versions:
            _check_versions(path, provenance)
        rows = table.to_pandas()
        if len(rows) != about["rows"]:
            raise StockError(f"{path} has {len(rows)} rows, not the {about['rows']} that were saved")
        for column, of in about["categories"].items():
            dtype = pd.CategoricalDtype(of["values"], ordered=of["ordered"])
            rows[column] = rows[column].astype(dtype)
        known = about["range_basis"]
        basis = RangeBasis(known=known["known"], too_wide=known["too_wide"])
        if known["all_rows_of_the_place"]:
            kept = rows.pop(_KEPT).to_numpy(dtype=bool)
            basis = RangeBasis(rows, kept, basis.known, basis.too_wide)
            rows = rows[kept].reset_index(drop=True)
        reports = tuple(_report(r) for r in about["reports"])
        return StockTable(rows, provenance, reports, basis, tuple(about["subset_kinds"]))
    except StockError:
        raise
    except (OSError, pa.ArrowException, KeyError, TypeError, ValueError, AttributeError) as exc:
        raise StockError(f"cannot read the stock table {path}: {type(exc).__name__}: {exc}") from exc


def _check_versions(path: Path, p: Provenance) -> None:
    differ = []
    if p.ontology_version != (now := load_ontology().version):
        differ.append(f"ontology version {p.ontology_version}, and this program has version {now}")
    if p.profile not in shipped_profiles():
        differ.append(f"mapping profile {p.profile}, which this program does not have")
    elif p.profile_version != (now := load_shipped_profile(p.profile).version):
        differ.append(f"mapping profile {p.profile} version {p.profile_version}, and this program has version {now}")
    if differ:
        raise StockError(
            f"{path} was made with {'; and with '.join(differ)}. Its columns may mean something else. Build the table "
            "again, or accept the difference (accept_other_versions=True, or --accept-other-versions on the command "
            "line)"
        )


def _provenance(raw: dict[str, Any]) -> Provenance:
    files = tuple(SourceFile(**f) for f in raw["files"])
    values: dict[str, Any] = raw | {"files": files, "filters": tuple(raw["filters"])}
    return Provenance(**values)


def _report(raw: dict[str, Any]) -> ImportReport:
    """The report as it was: JSON turns its tuples into lists."""
    concepts = tuple(ConceptReport(**(c | {"source_fields": tuple(c["source_fields"])})) for c in raw["concepts"])
    known = {f.name for f in fields(ImportReport)}
    if set(raw) != known:
        raise ValueError(f"an import report has {sorted(set(raw) ^ known)} too many or too few")
    values: dict[str, Any] = {k: _as_tuple(v) for k, v in raw.items()} | {"concepts": concepts}
    return ImportReport(**values)


def _as_tuple(value: Any) -> Any:
    return tuple(map(_as_tuple, value)) if isinstance(value, list) else value
