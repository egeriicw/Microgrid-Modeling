"""Save a stock table as one Parquet file, and read it back so that it summarises exactly as before.

The file holds the table and, in its metadata, everything else a summary or a report needs: the provenance with the
checksum of every source file, what each subset left out and by what kind of rule, what ranges must know about it, and
the import reports. For a subset by a property of the models the file holds all rows of the place, with a column that
says which are kept, because the ranges are formed from all of them.

The file also holds a digest of its rows and one of everything beside them (that description, with the names of the
categories, the state and the provenance). A file that does not fit both is refused. That finds accidents and careless
edits. It does not stop a determined forger, who can work out new digests.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections.abc import Mapping
from dataclasses import asdict, fields
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from microgrid.datasets.manifest import MANIFEST_NAME
from microgrid.datasets.oedi import LOCAL_FOLDER
from microgrid.mapping import ImportReport
from microgrid.mapping.report import ConceptReport
from microgrid.mapping.shipped import shipped_profiles
from microgrid.stock.errors import StockError
from microgrid.stock.output import check_destination, replace_file, version_differences
from microgrid.stock.table import Provenance, RangeBasis, SourceFile, StockTable

FORMAT = 2  # of the description in the file's metadata; 1 had no digests
SUFFIX = ".parquet"
_KEY = b"microgrid.stock_table"
_DIGEST_KEY = b"microgrid.stock_table.sha256"
_PANDAS_KEY = b"pandas"  # what pandas reads the columns' names and types from
# Of a file that is read. The largest saved table in use, Ohio's commercial buildings, has 310,594 rows in 27 MB. The
# unpacked size is Parquet's own count, in which a value stored once for many rows counts once, so rows are limited too.
MAX_FILE_BYTES = 1 << 30
MAX_ROWS = 5_000_000
MAX_UNPACKED_BYTES = 4 << 30
_KEPT = "__kept"
DOWNLOADS = LOCAL_FOLDER  # under the data root


def check_table_destination(path: Path, *, overwrite: bool = False, allow_in_repository: bool = False) -> None:
    """Refuse a name that cannot be written, that would replace something, or that is among NREL's downloaded files."""
    check_destination(path, overwrite=overwrite, formats=(SUFFIX,), allow_in_repository=allow_in_repository)
    for spelling in (Path(os.path.abspath(path)), Path(os.path.realpath(path))):
        for folder in spelling.parents:
            if _is_downloads(folder):
                raise StockError(f"cannot write {path}: {folder} holds NREL's downloaded files, which are only read")


def _is_downloads(folder: Path) -> bool:
    """Whether this is a data root's download folder: it is named so, and beside the manifest or with years in it."""
    if folder.name.casefold() != DOWNLOADS:
        return False
    return (folder.parent / MANIFEST_NAME).exists() or any(re.fullmatch(r"\d{4}", p.name) for p in folder.glob("*"))


def save_stock_table(
    stock: StockTable, path: Path | str, *, overwrite: bool = False, allow_in_repository: bool = False
) -> None:
    """Write ``stock`` to a ``.parquet`` file. An existing file is replaced only with ``overwrite``, and a place in a
    git repository is refused without ``allow_in_repository``."""
    path = Path(path)
    check_table_destination(path, overwrite=overwrite, allow_in_repository=allow_in_repository)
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
        about["rows_sha256"] = rows_digest(table)
        metadata = {**(table.schema.metadata or {}), _KEY: json.dumps(about).encode()}
        table = table.replace_schema_metadata(metadata | {_DIGEST_KEY: description_digest(metadata).encode()})
        replace_file(path, lambda out: pq.write_table(table, out, write_page_checksum=True))
    except (pa.ArrowException, TypeError, ValueError) as exc:
        raise StockError(f"cannot save the stock table to {path}: {exc}") from exc


def load_stock_table(path: Path | str, *, accept_other_versions: bool = False) -> StockTable:
    """A table written by ``StockTable.save``. Refused if its ontology or mapping profile has another version than this
    program, because concepts may have changed their meaning, unless ``accept_other_versions``. The versions in its
    provenance stay those it was made with, and every output says how they differ. That also accepts a table saved
    before there were digests. A mapping profile that this program does not have is refused in any case.

    A table whose rows or description do not fit their digests is refused in any case. This finds accidents and careless
    edits, not a determined forger: a table that loads is not proven to be NREL's data, and it is not compared with the
    downloads again. Only building it again from them does that.
    """
    path = Path(path)
    try:
        # A file object, so that the name is not searched for folders such as "state=DC" that would become columns.
        with path.open("rb") as file:
            _check_size(path, os.fstat(file.fileno()).st_size, pq.ParquetFile(file).metadata)
            file.seek(0)
            table = pq.read_table(file, page_checksum_verification=True)
        metadata = table.schema.metadata or {}
        if _KEY not in metadata:
            raise StockError(f"{path} is not a saved stock table")
        sealed = metadata.get(_DIGEST_KEY)
        if sealed is not None and sealed != description_digest(metadata).encode():
            raise StockError(
                f"the description of {path} (its state, sources or categories) was changed after it was saved. Build "
                "the table again from the downloads"
            )
        about = json.loads(metadata[_KEY])
        remarks = [NOT_COMPARED]
        if about["format"] not in (1, FORMAT):
            raise StockError(f"{path} has format {about['format']} of a saved stock table; this program reads {FORMAT}")
        if about["format"] == FORMAT:
            if sealed is None:
                raise StockError(f"{path} has no digest of its description. Build the table again from the downloads")
            if rows_digest(table) != about["rows_sha256"]:
                raise StockError(
                    f"the rows of {path} were changed after it was saved. Build the table again from the downloads"
                )
        elif not accept_other_versions:
            raise StockError(
                f"{path} was saved by an earlier version of this program, without a digest of its rows, so it cannot "
                "be checked for changes. Build the table again, or accept it as it is (accept_other_versions=True, or "
                "--accept-other-versions on the command line)"
            )
        else:
            remarks.append(NO_DIGEST)
        provenance = _provenance(about["provenance"])
        if provenance.profile not in shipped_profiles():
            raise StockError(
                f"{path} was made with mapping profile {_brief(provenance.profile)}, which this program does not have, "
                "so what its columns mean is not known. Build the table again"
            )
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
        return StockTable(rows, provenance, reports, basis, tuple(about["subset_kinds"]), tuple(remarks))
    except StockError:
        raise
    except (OSError, pa.ArrowException, KeyError, TypeError, ValueError, AttributeError) as exc:
        raise StockError(f"cannot read the stock table {path}: {type(exc).__name__}: {exc}") from exc


NOT_COMPARED = (
    "Read from a saved table: a loaded table is not compared with the downloads again. If they changed since, build "
    "the table again."
)
NO_DIGEST = (
    "The saved table was made by an earlier version of this program and has nothing to check its content against, so "
    "changes since then would not be noticed."
)


def _check_size(path: Path, size: int, about: pq.FileMetaData) -> None:
    """Refuse a file that would fill the memory, before its rows are read."""
    unpacked = sum(about.row_group(i).total_byte_size for i in range(about.num_row_groups))
    for found, most, what in (
        (size, MAX_FILE_BYTES, "bytes"),
        (about.num_rows, MAX_ROWS, "rows"),
        (unpacked, MAX_UNPACKED_BYTES, "bytes when unpacked"),
    ):
        if found > most:
            raise StockError(f"{path} has {found:,} {what}; more than {most:,} are not read")


def description_digest(metadata: Mapping[bytes, bytes]) -> str:
    """SHA-256 of everything in a file's metadata that a loaded table is made from."""
    digest = hashlib.sha256()
    for key in (_KEY, _PANDAS_KEY):
        value = metadata.get(key, b"")
        digest.update(f"{len(value)}\n".encode() + value)
    return digest.hexdigest()


def rows_digest(table: pa.Table) -> str:
    """SHA-256 of the names, types and values of a table's columns, whatever its chunks and encodings are."""
    digest = hashlib.sha256(f"{len(table)}".encode())
    for name, column in zip(table.column_names, table.columns, strict=True):
        if pa.types.is_dictionary(column.type):
            column = column.cast(column.type.value_type)
        is_text = pa.types.is_string(column.type) or pa.types.is_large_string(column.type)
        kind = "text" if is_text else str(column.type)
        digest.update(json.dumps([name, kind]).encode())
        gaps = column.is_null().to_numpy()
        digest.update(np.packbits(gaps).tobytes())
        if pa.types.is_null(column.type):
            continue
        if is_text:
            values = pc.fill_null(column.cast(pa.large_string()), "")
            digest.update(pc.binary_length(values).to_numpy().astype("<i8").tobytes())
            for chunk in values.chunks:
                _, ends, letters = chunk.buffers()
                at = np.frombuffer(ends, "<i8")[chunk.offset : chunk.offset + len(chunk) + 1]
                if letters is not None and len(at):
                    digest.update(memoryview(letters)[at[0] : at[-1]])
        else:
            present = column.drop_null().to_numpy()
            if present.dtype == object:
                raise TypeError(f"column {name!r} holds {column.type}, which a stock table cannot keep")
            digest.update(present.tobytes())
    return digest.hexdigest()


def _check_versions(path: Path, p: Provenance) -> None:
    if differ := version_differences(p):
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


def _brief(name: object) -> str:
    return repr(str(name)[:100])


def _as_tuple(value: Any) -> Any:
    return tuple(map(_as_tuple, value)) if isinstance(value, list) else value
