"""Download NREL's baseline metadata-and-annual-results tables for one state from the public OEDI store (S1-3).

    python -m microgrid.datasets.oedi --product resstock --release 2025_release_1 --weather amy2018 --state DC --list

Without ``--list`` or ``--verify`` the files are downloaded to ``<data root>/oedi/2025/<release folder>/...``, the same
folder names as in the store, and recorded in the data root's ``manifest.json``.

  * Plain HTTPS, no credentials; proxy and certificate settings come from the environment (urllib's defaults).
  * Resume is per file: a file whose size and checksum already match is skipped, anything else is fetched again to a
    temporary name and only then renamed into place. A run that fails keeps the files already finished.
  * Checksum: the store publishes an MD5 (its ETag) for files uploaded in one piece. For files uploaded in parts it
    publishes none, so a download is checked by size only and a later skip relies on the manifest's SHA-256.
  * Only the entries of downloaded files are written to the manifest; all other entries are kept as they are.

What differs between products and releases is in ``LAYOUTS`` only. A release that is not in that table is refused.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import os
import re
import shutil
import sys
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import IO

from microgrid.datasets.catalog import CatalogError, resolve_data_root
from microgrid.datasets.identity import PRODUCTS
from microgrid.datasets.manifest import (
    MANIFEST_NAME,
    FileEntry,
    Manifest,
    VerifyReport,
    _human,
    read_manifest,
    sha256_file,
    verify_manifest,
    write_manifest,
)
from microgrid.datasets.pathsafety import is_inside

STORE_URL = "https://oedi-data-lake.s3.amazonaws.com/"
BASE_PREFIX = "nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/"
LOCAL_FOLDER = "oedi"  # under the data root; below it, folder names are those of the store
DICTIONARY_FILES = ("data_dictionary.tsv", "enumeration_dictionary.tsv", "upgrades_lookup.json")
TIMEOUT_S = 60
_CHUNK = 1 << 20
_NS = "{*}"  # any XML namespace

Opener = Callable[[str], IO[bytes]]
Log = Callable[[str], None]


class OediError(CatalogError):
    """Any problem with the request, the store's answer or a download."""


@dataclass(frozen=True)
class Layout:
    """Where one release keeps its baseline tables, below ``<year>/<release folder>/``.

    ``tables`` maps a detail level to (folder holding the ``state=XX`` folders, regex of the baseline file below
    ``state=XX/``). In the regex, ``{state}`` is filled in; a ``county`` group means one file per county folder.
    """

    folder: str
    tables: dict[str, tuple[str, str]]


_BY_STATE = {
    "full": ("metadata_and_annual_results/by_state/full/parquet/", r"{state}_upgrade0\.parquet"),
}
_BY_COUNTY = {
    "full": (
        "metadata_and_annual_results/by_state_and_county/full/parquet/",
        r"county=(?P<county>G\d{{7}})/{state}_(?P=county)_upgrade0\.parquet",
    ),
    "basic": (
        "metadata_and_annual_results/by_state_and_county/basic/parquet/",
        r"county=(?P<county>G\d{{7}})/{state}_(?P=county)_upgrade0_basic\.parquet",
    ),
}

# (product, release, weather) -> layout. Add a row only after listing the release in the store.
LAYOUTS: dict[tuple[str, str, str], Layout] = {
    ("resstock", "2025_release_1", "amy2018"): Layout("2025/resstock_amy2018_release_1/", _BY_STATE),
    ("comstock", "2025_release_3", "amy2018"): Layout("2025/comstock_amy2018_release_3/", _BY_COUNTY),
}


@dataclass(frozen=True)
class Selection:
    product: str
    release: str
    weather: str
    state: str
    detail: str
    layout: Layout

    @property
    def release_prefix(self) -> str:
        return BASE_PREFIX + self.layout.folder

    @property
    def states_prefix(self) -> str:
        return self.release_prefix + self.layout.tables[self.detail][0]

    @property
    def state_prefix(self) -> str:
        return f"{self.states_prefix}state={self.state}/"

    @property
    def baseline_pattern(self) -> re.Pattern[str]:
        return re.compile(self.layout.tables[self.detail][1].format(state=self.state))

    def __str__(self) -> str:
        return f"{self.product}/{self.release}/{self.weather}/baseline/{self.state} ({self.detail})"


@dataclass(frozen=True)
class RemoteObject:
    key: str
    size: int
    etag: str

    @property
    def md5(self) -> str | None:
        """The content's MD5, or None if the store publishes none (file uploaded in parts)."""
        return self.etag if re.fullmatch(r"[0-9a-f]{32}", self.etag) else None


@dataclass(frozen=True)
class DownloadResult:
    downloaded: int
    skipped: int
    bytes_downloaded: int


def select(product: str, release: str, weather: str, state: str, detail: str = "full") -> Selection:
    """Validate a request against ``LAYOUTS``. Whether the state exists is only known after listing the store."""
    layout = LAYOUTS.get((product, release, weather))
    if layout is None:
        known = ", ".join("/".join(k) for k in LAYOUTS)
        raise OediError(f"unknown dataset {product}/{release}/{weather}; known: {known}")
    if detail not in layout.tables:
        raise OediError(f"{product}/{release}/{weather} has no {detail!r} tables; known: {sorted(layout.tables)}")
    if not re.fullmatch(r"[A-Za-z]{2}", state):
        raise OediError(f"state must be a two-letter code, got {state!r}")
    return Selection(product, release, weather, state.upper(), detail, layout)


def _urlopen(url: str) -> IO[bytes]:
    return urllib.request.urlopen(url, timeout=TIMEOUT_S)


def list_objects(
    prefix: str, *, delimiter: str = "", opener: Opener = _urlopen
) -> tuple[list[RemoteObject], list[str]]:
    """All objects under ``prefix`` and, with a delimiter, its immediate sub-folders. Follows every page."""
    objects: list[RemoteObject] = []
    folders: list[str] = []
    token = ""
    while True:
        query = {"list-type": "2", "prefix": prefix}
        if delimiter:
            query["delimiter"] = delimiter
        if token:
            query["continuation-token"] = token
        try:
            with opener(f"{STORE_URL}?{urllib.parse.urlencode(query)}") as resp:
                doc = ET.fromstring(resp.read())
        except (OSError, http.client.HTTPException) as exc:
            raise OediError(f"cannot list {prefix}: {exc}") from exc
        except ET.ParseError as exc:
            raise OediError(f"listing of {prefix} is not valid XML: {exc}") from exc
        truncated = doc.findtext(_NS + "IsTruncated")
        if not doc.tag.endswith("ListBucketResult") or truncated not in ("true", "false"):
            raise OediError(f"unexpected answer to the listing of {prefix}: <{doc.tag}>")
        for item in doc.iterfind(_NS + "Contents"):
            key, size = item.findtext(_NS + "Key"), item.findtext(_NS + "Size") or ""
            if not key or not size.isdigit():
                raise OediError(f"listing of {prefix} has an entry without a key or size")
            objects.append(RemoteObject(key, int(size), (item.findtext(_NS + "ETag") or "").strip('"')))
        folders += [p.text or "" for p in doc.iterfind(f"{_NS}CommonPrefixes/{_NS}Prefix")]
        if truncated == "false":
            return objects, folders
        token = doc.findtext(_NS + "NextContinuationToken") or ""
        if not token:
            raise OediError(f"listing of {prefix} is cut off without a continuation token")


def plan(sel: Selection, *, opener: Opener = _urlopen) -> list[RemoteObject]:
    """The files to fetch: the state's baseline table file(s), then the release's dictionaries."""
    _, folders = list_objects(sel.states_prefix, delimiter="/", opener=opener)
    states = sorted(f.rstrip("/").rsplit("state=", 1)[-1] for f in folders if "/state=" in f)
    if not states:
        raise OediError(f"the store's listing of {sel.states_prefix} is empty; has the layout changed?")
    if sel.state not in states:
        raise OediError(f"no data for state {sel.state} in {sel}; available: {' '.join(states)}")

    tables: list[RemoteObject] = []
    subfolders: set[str] = set()
    found: set[str] = set()
    for obj in list_objects(sel.state_prefix, opener=opener)[0]:
        rel = obj.key.removeprefix(sel.state_prefix)
        subfolder = rel.rpartition("/")[0]
        if not rel.endswith("/"):
            subfolders.add(subfolder)
        if sel.baseline_pattern.fullmatch(rel):
            tables.append(obj)
            found.add(subfolder)
    if not tables:
        raise OediError(f"no baseline (upgrade 0) file under {sel.state_prefix}; has the layout changed?")
    if subfolders - found:
        raise OediError(f"no baseline (upgrade 0) file in {sorted(subfolders - found)} under {sel.state_prefix}")

    at_root = {o.key: o for o in list_objects(sel.release_prefix, delimiter="/", opener=opener)[0]}
    missing = [n for n in DICTIONARY_FILES if sel.release_prefix + n not in at_root]
    if missing:
        raise OediError(f"{sel.release_prefix} has no {', '.join(missing)}")
    return tables + [at_root[sel.release_prefix + n] for n in DICTIONARY_FILES]


def _relative_path(key: str) -> str:
    rel = key.removeprefix(BASE_PREFIX)
    parts = rel.split("/")
    if rel == key or any(p in ("", ".", "..") for p in parts) or "\\" in rel or not rel.isprintable():
        raise OediError(f"unsafe remote key {key!r}; refusing")
    return f"{LOCAL_FOLDER}/{rel}"


def local_path(root: Path, obj: RemoteObject) -> Path:
    """Where ``obj`` is stored under ``root``. Refuses keys that could lead anywhere else."""
    dest = Path(root) / _relative_path(obj.key)
    if not is_inside(Path(root), dest.parent):  # for example through a symlinked folder
        raise OediError(f"{dest} is outside the data root {root}; refusing")
    return dest


def _free_bytes(root: Path) -> int:
    return shutil.disk_usage(root).free


def _md5_file(path: Path) -> str:
    with open(path, "rb") as fh:
        return hashlib.file_digest(fh, lambda: hashlib.md5(usedforsecurity=False)).hexdigest()


def _existing_entry(dest: Path, obj: RemoteObject, recorded: FileEntry | None) -> FileEntry | None:
    """The manifest entry for ``dest`` if it already holds exactly ``obj``, else None."""
    if dest.is_symlink() or not dest.is_file() or dest.stat().st_size != obj.size:
        return None
    if obj.md5 is not None and _md5_file(dest) != obj.md5:
        return None
    sha = sha256_file(dest)
    if obj.md5 is None and (recorded is None or recorded.sha256 != sha):
        return None
    return FileEntry(obj.size, sha, dest.stat().st_mtime_ns)


def _download_one(obj: RemoteObject, dest: Path, opener: Opener) -> FileEntry:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(f".{dest.name}.part")  # fixed name: a killed run's leftover is replaced by the next run
    tmp.unlink(missing_ok=True)
    md5, sha, size = hashlib.md5(usedforsecurity=False), hashlib.sha256(), 0
    try:
        with open(tmp, "xb") as out:
            try:
                with opener(STORE_URL + urllib.parse.quote(obj.key)) as resp:
                    while block := resp.read(_CHUNK):
                        out.write(block)
                        md5.update(block)
                        sha.update(block)
                        size += len(block)
            except (OSError, http.client.HTTPException) as exc:
                raise OediError(f"download of {obj.key} failed after {size:,} bytes: {exc}") from exc
            out.flush()
            os.fsync(out.fileno())
        if size != obj.size:
            what = "truncated" if size < obj.size else "too long"
            raise OediError(f"download of {obj.key} is {what}: got {size:,} of {obj.size:,} bytes")
        if obj.md5 is not None and md5.hexdigest() != obj.md5:
            raise OediError(f"download of {obj.key} does not match the store's checksum (MD5 {obj.md5})")
        os.replace(tmp, dest)
    finally:
        tmp.unlink(missing_ok=True)
    return FileEntry(size, sha.hexdigest(), dest.stat().st_mtime_ns)


def _read_or_empty(root: Path) -> Manifest:
    path = root / MANIFEST_NAME
    return read_manifest(path) if path.exists() else Manifest()


def _record(root: Path, rel: str, entry: FileEntry) -> None:
    current = _read_or_empty(root)
    if current.files.get(rel) != entry:
        write_manifest(replace(current, files={**current.files, rel: entry}), root / MANIFEST_NAME, root=root)


def _totals(objects: list[RemoteObject]) -> str:
    total = sum(o.size for o in objects)
    return f"{len(objects)} files, {total:,} bytes ({_human(total)})"


def _need_root(root: Path) -> Path:
    if not Path(root).is_dir():
        raise OediError(f"data root {root} does not exist or is not a directory; create it first")
    return Path(root)


def download(sel: Selection, root: Path, *, opener: Opener = _urlopen, log: Log = print) -> DownloadResult:
    """Fetch what is missing or does not match, recording each file in the manifest as soon as it is complete."""
    root = _need_root(root)
    objects = plan(sel, opener=opener)
    dests = [local_path(root, o) for o in objects]  # every key is checked before anything is written
    recorded = _read_or_empty(root).files
    log(f"{sel}: {_totals(objects)}")

    todo: list[tuple[RemoteObject, Path]] = []
    for obj, dest in zip(objects, dests, strict=True):
        rel = _relative_path(obj.key)
        entry = _existing_entry(dest, obj, recorded.get(rel))
        if entry is None:
            todo.append((obj, dest))
        else:
            _record(root, rel, entry)
    skipped = len(objects) - len(todo)
    log(f"already complete: {skipped}; to download: {_totals([o for o, _ in todo])}")
    need, free = sum(o.size for o, _ in todo), _free_bytes(root)
    if need > free:
        raise OediError(f"not enough disk space at {root}: need {_human(need)}, free {_human(free)}")

    done = 0
    for i, (obj, dest) in enumerate(todo, start=1):
        verb = "replacing (content differs)" if dest.exists() else "downloading"
        log(f"[{i}/{len(todo)}] {verb} {dest.name} ({_human(obj.size)}; {_human(done)} of {_human(need)} done)")
        _record(root, _relative_path(obj.key), _download_one(obj, dest, opener))
        done += obj.size
    return DownloadResult(len(todo), skipped, done)


def verify(sel: Selection, root: Path, *, objects: list[RemoteObject] | None = None) -> VerifyReport:
    """Re-hash the selection's files against the manifest. Changes nothing.

    With ``objects`` (from ``plan``) files that were never downloaded are reported missing too; without it only files
    already in the manifest can be checked.
    """
    root = _need_root(root)
    recorded = _read_or_empty(root).files
    state_folder = f"{LOCAL_FOLDER}/{sel.state_prefix.removeprefix(BASE_PREFIX)}"
    dictionaries = {_relative_path(sel.release_prefix + n) for n in DICTIONARY_FILES}
    mine = {r: e for r, e in recorded.items() if r.startswith(state_folder) or r in dictionaries}
    if not any(r.startswith(state_folder) for r in mine):
        raise OediError(f"the manifest at {root} lists no files for {sel}; download first")
    report = verify_manifest(root, Manifest(mine))
    report.extra = [r for r in report.extra if r.startswith(state_folder)]  # other data in the root is not ours
    expected = {_relative_path(o.key) for o in objects or []}
    report.missing = sorted({*report.missing, *(expected - set(mine))})
    return report


def _print_verify(report: VerifyReport, offline: bool) -> int:
    for label, names in (("missing", report.missing), ("modified", report.modified), ("not in manifest", report.extra)):
        for name in names:
            print(f"{label}: {name}")
    if offline:
        print("offline: completeness against the store was not checked")
    print("OK" if report.ok else "MISMATCH")
    return 0 if report.ok else 1


def main(argv: list[str] | None = None, *, opener: Opener = _urlopen) -> int:
    ap = argparse.ArgumentParser(
        prog="python -m microgrid.datasets.oedi",
        description="Download NREL's baseline building tables and dictionaries for one state.",
    )
    ap.add_argument("--product", required=True, choices=PRODUCTS)
    ap.add_argument("--release", required=True, help="for example 2025_release_1")
    ap.add_argument("--weather", required=True, help="for example amy2018")
    ap.add_argument("--state", required=True, help="two-letter code")
    ap.add_argument("--detail", default="full", help="full (default) or, ComStock only, basic (fewer columns)")
    ap.add_argument("--data-root", default=None, help="data root (else env MICROGRID_DATA_DIR); must exist")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--list", action="store_true", help="print files and total size; download nothing")
    mode.add_argument("--verify", action="store_true", help="re-hash downloaded files; exit 1 on any difference")
    ap.add_argument("--offline", action="store_true", help="with --verify: do not ask the store which files exist")
    args = ap.parse_args(argv)
    if args.offline and not args.verify:
        ap.error("--offline only applies to --verify")
    try:
        sel = select(args.product, args.release, args.weather, args.state, args.detail)
        if args.list:
            objects = plan(sel, opener=opener)
            for obj in objects:
                print(f"{obj.size:>14,}  {_relative_path(obj.key)}")
            print(f"{sel}: {_totals(objects)}")
            return 0
        root = resolve_data_root(args.data_root)
        if args.verify:
            objects = [] if args.offline else plan(sel, opener=opener)
            return _print_verify(verify(sel, root, objects=objects), args.offline)
        result = download(sel, root, opener=opener)
        print(f"done: {result.downloaded} downloaded ({_human(result.bytes_downloaded)}), {result.skipped} skipped")
        return 0
    except CatalogError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except (OSError, RuntimeError) as exc:
        print(f"error: filesystem problem: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
