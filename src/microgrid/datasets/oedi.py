"""Download NREL's baseline metadata-and-annual-results tables for one state from the public OEDI store (S1-3).

    python -m microgrid.datasets.oedi --product resstock --release 2025_release_1 --weather amy2018 --state DC --list

Without ``--list`` or ``--verify`` the files are downloaded to ``<data root>/oedi/2025/<release folder>/...``, the same
folder names as in the store, and recorded in the data root's ``manifest.json``.

  * Plain HTTPS, no credentials; proxy and certificate settings come from the environment (urllib's defaults).
  * Resume is per file: a file whose size and checksum already match is skipped, anything else is fetched again to a
    temporary name and only then renamed into place. A run that fails keeps the files already finished.
  * Checksum: the store publishes an MD5 (its ETag) for files uploaded in one piece. For files uploaded in parts it
    publishes none, so a download is checked by size only, and the manifest says so. Later runs then rely on the
    manifest's SHA-256 and on the ETag recorded there, which changes when the store's file does.
  * Only the entries of downloaded files are written to the manifest; all other entries, and fields this tool does not
    know, are kept as they are. Runs may overlap: each uses its own temporary files, and updates of the manifest are
    serialised by a lock file (``.manifest.json.lock``, left in place). ``manifest build`` does not take that lock.
  * A run holds a lock on the temporary file it is writing. The system releases it when the run ends, however it ends,
    so every run can remove at once what a killed one left, and never touches the file of a run that is still going.
  * Before the first file of a run is fetched, the manifest records which files the state consists of, and that it is
    not complete; once all have arrived, that it is (``recorded_plan``). So a download that was cut off can be told from
    a small state without asking the store. In a data root that is still empty the record is written together with the
    first finished file, so that a run that fetches nothing leaves nothing. Running the same download again finishes it,
    or adds the record to data downloaded before there was one, fetching only what is missing.

What differs between products and releases is in ``LAYOUTS`` only. A release that is not in that table is refused.
"""

from __future__ import annotations

import argparse
import fcntl
import hashlib
import http.client
import os
import re
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import IO, Any

from microgrid.datasets.catalog import CatalogError, resolve_data_root
from microgrid.datasets.identity import PRODUCTS
from microgrid.datasets.manifest import (
    CHECKED_MD5,
    CHECKED_SIZE,
    LOCK_NAME,
    MANIFEST_NAME,
    REMEDY,
    FileEntry,
    Manifest,
    VerifyReport,
    _human,
    arrival_checks,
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
MAX_PAGES = 1000  # of a listing, 1,000 keys each; the largest state needs under 20
MAX_PAGE_BYTES = 16 << 20  # of one page; 1,000 keys of the longest kind S3 allows are under 2 MB
LOCK_WAIT_S = 30.0  # the lock is held only while the small manifest file is rewritten
_CHUNK = 1 << 20
_NS = "{*}"  # any XML namespace
_PART = re.compile(r"\.(?P<name>.+?)(?P<run>\.[0-9a-f]{32})?\.part")  # no run id: written by the first version
_PLANS_FIELD = "oedi_states"  # our top-level field in the manifest: state folder -> planned files, and if all arrived
_OS_FILES = re.compile(r"\.DS_Store|\._.*|Thumbs\.db|desktop\.ini")  # what macOS and Windows leave in folders
_STORE_FIELD = (
    "store"  # our field in a manifest entry: the store's ETag the content it was recorded for, and how that was checked
)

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

    @property
    def checked(self) -> str:
        """How a download of it is compared with the store."""
        return CHECKED_SIZE if self.md5 is None else CHECKED_MD5


@dataclass(frozen=True)
class StatePlan:
    """What the manifest says a state's download consists of. ``files`` are paths relative to the data root."""

    files: tuple[str, ...]
    complete: bool


@dataclass(frozen=True)
class DownloadResult:
    downloaded: int
    skipped: int
    bytes_downloaded: int


@dataclass
class StoreVerifyReport(VerifyReport):
    differs: list[str] = field(default_factory=list)  # intact by the manifest or not, but not what the store publishes
    arrived: str = ""  # how the files were checked when they were downloaded (``arrival_checks``)

    @property
    def ok(self) -> bool:
        return super().ok and not self.differs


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


def _same_place(url: str, new: str) -> bool:
    """Whether ``new`` is at the same host as ``url``, by https and on its usual port."""
    try:
        there = urllib.parse.urlsplit(new)
        return (
            there.scheme == "https"
            and there.hostname == urllib.parse.urlsplit(url).hostname
            and there.port in (None, 443)
        )
    except ValueError:  # not a port number
        return False


class _HttpsOnlyRedirects(urllib.request.HTTPRedirectHandler):
    """Follows a redirect only by https and within the host that was asked."""

    def redirect_request(
        self, req: urllib.request.Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> urllib.request.Request | None:
        if not _same_place(req.full_url, newurl):
            why = f"redirect to {newurl} is refused: it is not https at the same host"
            raise urllib.error.HTTPError(req.full_url, code, why, headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def _urlopen(url: str) -> IO[bytes]:
    """The default opener. ``main`` also installs ``_HttpsOnlyRedirects``, so there no other host is ever asked;
    other callers get at least a refusal of an answer that came from one, or from plain http."""
    resp = urllib.request.urlopen(url, timeout=TIMEOUT_S)
    final = getattr(resp, "url", url)
    if not _same_place(url, final):
        resp.close()
        raise OediError(f"{url} was redirected to {final}, which is not https at the same host; refusing")
    return resp


def list_objects(
    prefix: str, *, delimiter: str = "", opener: Opener = _urlopen
) -> tuple[list[RemoteObject], list[str]]:
    """All objects under ``prefix`` and, with a delimiter, its immediate sub-folders. Follows every page."""
    objects: dict[str, RemoteObject] = {}
    folders: dict[str, None] = {}
    token = ""
    seen: set[str] = set()
    for _ in range(MAX_PAGES):
        query = {"list-type": "2", "prefix": prefix}
        if delimiter:
            query["delimiter"] = delimiter
        if token:
            query["continuation-token"] = token
        try:
            with opener(f"{STORE_URL}?{urllib.parse.urlencode(query)}") as resp:
                body = resp.read(MAX_PAGE_BYTES + 1)
        except (OSError, http.client.HTTPException) as exc:
            raise OediError(f"cannot list {prefix}: {exc}") from exc
        if len(body) > MAX_PAGE_BYTES:
            raise OediError(f"listing of {prefix} has a page of more than {MAX_PAGE_BYTES:,} bytes; refusing")
        try:
            doc = ET.fromstring(body)
        except (ET.ParseError, LookupError, ValueError) as exc:  # the last two: an encoding the parser cannot use
            raise OediError(f"listing of {prefix} is not valid XML: {exc}") from exc
        truncated = doc.findtext(_NS + "IsTruncated")
        if not doc.tag.endswith("ListBucketResult") or truncated not in ("true", "false"):
            raise OediError(f"unexpected answer to the listing of {prefix}: <{doc.tag}>")
        for item in doc.iterfind(_NS + "Contents"):
            key, size = item.findtext(_NS + "Key"), item.findtext(_NS + "Size") or ""
            if not key or not re.fullmatch(r"[0-9]{1,15}", size):
                raise OediError(f"listing of {prefix} has an entry without a usable key or size: {key!r}")
            obj = RemoteObject(key, int(size), (item.findtext(_NS + "ETag") or "").strip('"'))
            if objects.setdefault(key, obj) != obj:
                raise OediError(f"listing of {prefix} has {key!r} twice, with different sizes or checksums")
        folders.update((p.text or "", None) for p in doc.iterfind(f"{_NS}CommonPrefixes/{_NS}Prefix"))
        if truncated == "false":
            return list(objects.values()), list(folders)
        token = doc.findtext(_NS + "NextContinuationToken") or ""
        if not token:
            raise OediError(f"listing of {prefix} is cut off without a continuation token")
        if token in seen:
            raise OediError(f"listing of {prefix} repeats a continuation token; stopping")
        seen.add(token)
    raise OediError(f"listing of {prefix} has more than {MAX_PAGES} pages; stopping")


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
    objects = tables + [at_root[sel.release_prefix + n] for n in DICTIONARY_FILES]
    empty = [o.key for o in objects if o.size == 0]
    if empty:
        raise OediError(f"the store lists empty (zero-byte) files: {', '.join(empty)}")
    return objects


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


def _entry(obj: RemoteObject, sha256: str, dest: Path, checked: str | None) -> FileEntry:
    """``checked``: how the download was compared with the store, or None if that is not known."""
    store = {"etag": obj.etag, "sha256": sha256} | ({"checked": checked} if checked else {})
    return FileEntry(obj.size, sha256, dest.stat().st_mtime_ns, {_STORE_FIELD: store})


def _matches_store(path: Path, obj: RemoteObject, recorded: FileEntry | None) -> bool:
    """Whether the file is what the store publishes now, by size and MD5.

    Without a published MD5, the manifest must have the same ETag recorded for exactly this content.
    """
    if path.stat().st_size != obj.size:
        return False
    if obj.md5 is not None:
        return _md5_file(path) == obj.md5
    store = _store_record(recorded)
    return store.get("etag") == obj.etag and store.get("sha256") == sha256_file(path)


def _store_record(recorded: FileEntry | None) -> dict[str, Any]:
    store = recorded.extra.get(_STORE_FIELD) if recorded else None
    return store if isinstance(store, dict) else {}


def _existing_entry(dest: Path, obj: RemoteObject, recorded: FileEntry | None) -> FileEntry | None:
    """The manifest entry for ``dest`` if it already holds exactly ``obj``, else None."""
    if dest.is_symlink() or not dest.is_file() or not _matches_store(dest, obj, recorded):
        return None
    sha256, store = sha256_file(dest), _store_record(recorded)
    return _entry(obj, sha256, dest, store.get("checked") if store.get("sha256") == sha256 else None)


def _remove_stale_parts(dests: list[Path]) -> None:
    """Remove temporary files that a killed run left for ``dests``. Those of a run still going are left alone: it holds
    a lock on them (``_new_part``)."""
    names = {d.name for d in dests}
    for folder in {d.parent for d in dests}:
        for path in folder.iterdir() if folder.is_dir() else ():
            match = _PART.fullmatch(path.name)
            if not match or match["name"] not in names:
                continue
            if match["run"] is None or path.is_symlink():  # never what a run is writing now
                path.unlink(missing_ok=True)
                continue
            try:
                with open(path, "rb") as part:
                    fcntl.flock(part, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    path.unlink()  # while the lock is held, so that its run cannot start writing in between
            except (BlockingIOError, FileNotFoundError):
                pass  # its run is still going, or has just finished with it


@contextmanager
def _new_part(dest: Path) -> Iterator[tuple[Path, IO[bytes]]]:
    """A new temporary file for ``dest``, locked for as long as this run works on it, and removed at the end."""
    while True:
        tmp = dest.with_name(f".{dest.name}.{uuid.uuid4().hex}.part")
        with open(tmp, "xb") as out:
            try:
                fcntl.flock(out, fcntl.LOCK_EX)
                if not tmp.exists():  # another run took it for a leftover before it was locked
                    continue
                yield tmp, out
                return
            finally:
                tmp.unlink(missing_ok=True)


def _download_one(obj: RemoteObject, dest: Path, opener: Opener) -> FileEntry:
    dest.parent.mkdir(parents=True, exist_ok=True)
    md5, sha, size = hashlib.md5(usedforsecurity=False), hashlib.sha256(), 0
    with _new_part(dest) as (tmp, out):
        try:
            with opener(STORE_URL + urllib.parse.quote(obj.key)) as resp:
                # One byte more than is left is enough to notice a body that is too long.
                while block := resp.read(min(_CHUNK, obj.size - size + 1)):
                    size += len(block)
                    if size > obj.size:
                        raise OediError(f"download of {obj.key} is too long: more than {obj.size:,} bytes")
                    out.write(block)
                    md5.update(block)
                    sha.update(block)
        except (OSError, http.client.HTTPException) as exc:
            raise OediError(f"download of {obj.key} failed after {size:,} bytes: {exc}") from exc
        out.flush()
        os.fsync(out.fileno())
        if size < obj.size:
            raise OediError(f"download of {obj.key} is truncated: got {size:,} of {obj.size:,} bytes")
        if obj.md5 is not None and md5.hexdigest() != obj.md5:
            raise OediError(f"download of {obj.key} does not match the store's checksum (MD5 {obj.md5})")
        os.replace(tmp, dest)  # before the lock is released
    return _entry(obj, sha.hexdigest(), dest, obj.checked)


def _read_or_empty(root: Path) -> Manifest:
    path = root / MANIFEST_NAME
    return read_manifest(path) if path.exists() else Manifest()


@contextmanager
def _manifest_lock(root: Path) -> Iterator[None]:
    path = root / LOCK_NAME  # never removed: removing a lock file lets two runs lock two different files
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o644)
    try:
        deadline = time.monotonic() + LOCK_WAIT_S
        while True:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= deadline:
                    raise OediError(
                        f"another run has held the manifest lock {path} for over {LOCK_WAIT_S:g} s; try again later"
                    ) from None
                time.sleep(0.05)
        yield
    finally:
        os.close(fd)  # releases the lock


def _update_manifest(root: Path, change: Callable[[Manifest], Manifest]) -> None:
    with _manifest_lock(root):
        current = _read_or_empty(root)
        new = change(current)
        if new != current:
            write_manifest(new, root / MANIFEST_NAME, root=root)


def _with_file(manifest: Manifest, rel: str, entry: FileEntry) -> Manifest:
    old = manifest.files.get(rel)
    if old:
        entry = replace(entry, extra={**old.extra, **entry.extra})
    return replace(manifest, files={**manifest.files, rel: entry})


def _record(root: Path, rel: str, entry: FileEntry) -> None:
    _update_manifest(root, lambda m: _with_file(m, rel, entry))


def state_folder(sel: Selection) -> str:
    """The folder of the state's tables, relative to the data root, with a slash at the end."""
    return f"{LOCAL_FOLDER}/{sel.state_prefix.removeprefix(BASE_PREFIX)}"


def is_os_file(path: str) -> bool:
    """Whether the operating system, not a person or a program, put this file into the folder."""
    return _OS_FILES.fullmatch(Path(path).name) is not None


def partial_files(sel: Selection, root: Path) -> list[str]:
    """Temporary files of downloads, under way or cut off, in the state's folder."""
    found = (p for p in (Path(root) / state_folder(sel)).rglob("*") if _PART.fullmatch(p.name))
    return sorted(p.relative_to(root).as_posix() for p in found)


def recorded_plan(sel: Selection, root: Path) -> StatePlan | None:
    """The state's download as recorded in the manifest, or None for data from before downloads were recorded."""
    plans = _read_or_empty(Path(root)).extra.get(_PLANS_FIELD, {})
    raw = plans.get(state_folder(sel)) if isinstance(plans, dict) else plans
    if raw is None:
        return None
    if isinstance(raw, dict) and isinstance(raw.get("complete"), bool) and isinstance(raw.get("files"), list):
        if raw["files"] and all(isinstance(f, str) for f in raw["files"]):
            return StatePlan(tuple(raw["files"]), raw["complete"])
    remedy = "run the download again, which writes it anew" if isinstance(plans, dict) else REMEDY
    raise OediError(f"the manifest at {root} has an unreadable record of the download of {sel}; {remedy}")


def _with_plan(manifest: Manifest, sel: Selection, plan: StatePlan) -> Manifest:
    plans = manifest.extra.get(_PLANS_FIELD, {})
    if not isinstance(plans, dict):
        raise OediError(f"the manifest has an unreadable {_PLANS_FIELD!r} field; {REMEDY}")
    plans = {**plans, state_folder(sel): {"complete": plan.complete, "files": sorted(plan.files)}}
    return replace(manifest, extra={**manifest.extra, _PLANS_FIELD: dict(sorted(plans.items()))})


def _with_first_file(manifest: Manifest, *, sel: Selection, plan: StatePlan, rel: str, entry: FileEntry) -> Manifest:
    return _with_file(_with_plan(manifest, sel, plan), rel, entry)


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
    _remove_stale_parts(dests)
    log(f"{sel}: {_totals(objects)}")

    todo: list[tuple[RemoteObject, Path]] = []
    present: dict[str, FileEntry] = {}
    for obj, dest in zip(objects, dests, strict=True):
        rel = _relative_path(obj.key)
        entry = _existing_entry(dest, obj, recorded.get(rel))
        if entry is None:
            todo.append((obj, dest))
        else:
            present[rel] = entry
    skipped = len(objects) - len(todo)
    log(f"already complete: {skipped}; to download: {_totals([o for o, _ in todo])}")
    need, free = sum(o.size for o, _ in todo), _free_bytes(root)
    if need > free:
        raise OediError(f"not enough disk space at {root}: need {_human(need)}, free {_human(free)}")

    incomplete = StatePlan(tuple(_relative_path(o.key) for o in objects), complete=False)
    empty_root = not present and not (root / MANIFEST_NAME).exists()
    if todo and not empty_root:  # from here on the state's files may be a mix of old, new and missing ones
        _update_manifest(root, lambda m: _with_plan(m, sel, incomplete))
    for rel, entry in present.items():
        _record(root, rel, entry)
    done = 0
    for i, (obj, dest) in enumerate(todo, start=1):
        verb = "replacing (content differs)" if dest.exists() else "downloading"
        log(f"[{i}/{len(todo)}] {verb} {dest.name} ({_human(obj.size)}; {_human(done)} of {_human(need)} done)")
        rel, entry = _relative_path(obj.key), _download_one(obj, dest, opener)
        if i == 1:  # in one write, so that no manifest ever lists part of a state without saying so
            _update_manifest(root, partial(_with_first_file, sel=sel, plan=incomplete, rel=rel, entry=entry))
        else:
            _record(root, rel, entry)
        done += obj.size
    _update_manifest(root, lambda m: _with_plan(m, sel, replace(incomplete, complete=True)))
    _remove_stale_parts(dests)  # of a run that was killed while this one was going
    return DownloadResult(len(todo), skipped, done)


def verify(sel: Selection, root: Path, *, objects: list[RemoteObject] | None = None) -> StoreVerifyReport:
    """Re-hash the selection's files against the manifest. Changes nothing; other data in the root is not looked at.

    With ``objects`` (from ``plan``) the files are also compared with what the store publishes, and files that were
    never downloaded are reported missing. Without it, only files that the manifest names as part of the state's
    download can be (``recorded_plan``). Files that the operating system leaves in folders are not looked at.
    """
    root = _need_root(root)
    recorded = _read_or_empty(root).files
    folder = state_folder(sel)
    dictionaries = {_relative_path(sel.release_prefix + n) for n in DICTIONARY_FILES}
    mine = {r: e for r, e in recorded.items() if (r.startswith(folder) and not is_os_file(r)) or r in dictionaries}
    if not any(r.startswith(folder) for r in mine):
        raise OediError(f"the manifest at {root} lists no files for {sel}; download first")
    base = verify_manifest(root, Manifest(mine), extras_under=folder)
    published = {_relative_path(o.key): o for o in objects or []}
    plan = recorded_plan(sel, root)
    unlisted = (dictionaries | set(published) | set(plan.files if plan else ())) - set(mine)
    on_disk = {r for r in unlisted if (root / r).is_file()}
    extra = {r for r in base.extra if not _PART.fullmatch(Path(r).name) and not is_os_file(r)}
    present = set(published) & set(mine) - set(base.missing)
    return StoreVerifyReport(
        missing=sorted({*base.missing, *(unlisted - on_disk)}),
        modified=base.modified,
        extra=sorted(extra | on_disk),
        skipped_dirs=base.skipped_dirs,
        differs=sorted(r for r in present if not _matches_store(root / r, published[r], mine[r])),
        arrived=arrival_checks(mine.values()),
    )


def _print_verify(report: StoreVerifyReport, offline: bool) -> int:
    for label, names in (
        ("missing", report.missing),
        ("modified", report.modified),
        ("not in manifest", report.extra),
        ("differs from the store", report.differs),
    ):
        for name in names:
            print(f"{label}: {name}")
    if offline:
        print("offline: completeness and content were not checked against the store")
    print(report.arrived)
    print("OK" if report.ok else "MISMATCH")
    if report.missing or report.modified or report.differs:
        print("to fetch these files again, run the same command without --verify")
    if report.extra:
        print("move files that are not in the manifest out of the folder, or run the download if they belong to it")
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
    if opener is _urlopen:  # process-wide, so only when this is the program that is running
        urllib.request.install_opener(urllib.request.build_opener(_HttpsOnlyRedirects))
    try:
        sel = select(args.product, args.release, args.weather, args.state, args.detail)
        if args.list:
            if args.data_root is not None:
                _need_root(resolve_data_root(args.data_root))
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
    except KeyboardInterrupt:
        print("interrupted: finished files are kept; run the same command again to continue", file=sys.stderr)
        return 130
    except CatalogError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except (OSError, RuntimeError) as exc:
        print(f"error: filesystem problem: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
