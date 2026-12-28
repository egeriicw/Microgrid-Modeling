"""Data-root manifest: relative path, size and sha256 per file (FR-DATA-1).

Safety rules, enforced in code and tests:
  * never downloads anything and never deletes or rewrites a data file; the only file ever written is the manifest,
    via a uniquely named temporary file created exclusively (never following a symlink) and renamed into place;
  * REFUSED (exit code 2): a symlinked FILE that resolves outside the data root, a symlink loop, a broken symlink,
    an unreadable file, and a manifest target outside the root;
  * SKIPPED (never followed, listed in build/verify/report output): symlinked DIRECTORIES, even if they point inside
    the root, so their contents are not in the manifest;
  * EXCLUDED from the walk (never hashed, never removed): ``manifest.json`` and leftover temporary files
    (``manifest.json.tmp``, ``.manifest.json.*.tmp``) and the lock file (``.manifest.json.lock``) directly under the
    root;
  * fields this module does not know (at the top level or per file) are kept when a manifest is read and rewritten;
  * resumable and idempotent: a previous manifest is reused for files whose size and mtime are unchanged, and the
    manifest bytes carry no timestamps, so rebuilding an unchanged tree reproduces the same file.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
from collections import Counter
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath
from typing import Any

from microgrid.datasets.catalog import CatalogError, resolve_data_root
from microgrid.datasets.outputs import replacement
from microgrid.datasets.pathsafety import is_inside

MANIFEST_NAME = "manifest.json"
LOCK_NAME = "." + MANIFEST_NAME + ".lock"  # held by tools that read, change and rewrite the manifest
MANIFEST_VERSION = 1
_ENTRY_KEYS = ("path", "size", "sha256", "mtime_ns")
REMEDY = (
    "restore it from a backup, or move it away and run the downloads again (docs/runbooks/download-nrel-data.md says "
    "what is kept)"
)
CHECKED_MD5, CHECKED_SIZE = "md5", "size only"  # how a download was compared with the store when it arrived
DEFAULT_BUDGET_GB = 30.0  # owner's disk limit

Progress = Callable[[int, int, str], None]


@dataclass(frozen=True)
class FileEntry:
    size: int
    sha256: str
    mtime_ns: int = 0  # only used to skip re-hashing on resume; verify always re-hashes
    extra: dict[str, Any] = field(default_factory=dict, hash=False)  # fields this module does not know, kept as read


@dataclass(frozen=True)
class Manifest:
    files: dict[str, FileEntry] = field(default_factory=dict)
    skipped_dirs: tuple[str, ...] = ()  # symlinked directories seen while walking; not followed, not serialized
    extra: dict[str, Any] = field(default_factory=dict, hash=False)  # unknown top-level fields, kept as read


@dataclass
class VerifyReport:
    missing: list[str] = field(default_factory=list)
    modified: list[str] = field(default_factory=list)
    extra: list[str] = field(default_factory=list)  # present on disk but not in the manifest (informational)
    skipped_dirs: list[str] = field(default_factory=list)  # symlinked directories, not followed

    @property
    def ok(self) -> bool:
        return not (self.missing or self.modified or self.extra)


def sha256_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        while block := fh.read(chunk):
            h.update(block)
    return h.hexdigest()


def _check_root(root: Path) -> Path:
    if not Path(root).is_dir():
        raise CatalogError(f"data root {root} does not exist or is not a directory")
    return Path(root).resolve()


def _inside(root: Path, path: Path, *, must_exist: bool = True) -> bool:
    try:
        path.resolve(strict=must_exist)  # raises for a broken symlink or loop; containment itself is by identity
        return is_inside(root, path)
    except (OSError, RuntimeError) as exc:  # broken symlink, symlink loop, permission problem
        raise CatalogError(f"cannot resolve {path} (broken or looping symlink?): {exc}") from exc


def _safe_rel(rel: str) -> str:
    p = PurePosixPath(rel)
    if p.is_absolute() or ".." in p.parts:
        raise CatalogError(f"manifest path {rel!r} is outside the data root")
    return rel


def _is_manifest_artifact(rel: str) -> bool:
    """The manifest itself and temporary files left by an interrupted write (root level only)."""
    if "/" in rel:
        return False
    return rel in (MANIFEST_NAME, MANIFEST_NAME + ".tmp", LOCK_NAME) or (
        rel.startswith("." + MANIFEST_NAME + ".") and rel.endswith(".tmp")
    )


def _walk_all(root: Path, under: str = "") -> tuple[list[str], list[str]]:
    """Return (files, symlinked directories), both sorted and relative to ``root``. Directories are never followed.

    ``under`` limits the walk to one folder below ``root``; a folder that does not exist has no files.
    """
    found: list[str] = []
    skipped: list[str] = []
    for dirpath, dirs, names in os.walk(root / under, followlinks=False):
        for d in dirs:
            if (Path(dirpath) / d).is_symlink():
                skipped.append((Path(dirpath) / d).relative_to(root).as_posix())
        for name in names:
            full = Path(dirpath) / name
            rel = full.relative_to(root).as_posix()
            if _is_manifest_artifact(rel):
                continue
            if not _inside(root, full):
                raise CatalogError(f"{full} resolves outside the data root {root}; refusing")
            found.append(rel)
    return sorted(found), sorted(skipped)


def _walk(root: Path) -> list[str]:
    return _walk_all(root)[0]


def build_manifest(root: Path, *, previous: Manifest | None = None, progress: Progress | None = None) -> Manifest:
    """Walk ``root`` and hash every file (reusing ``previous`` hashes for files with unchanged size and mtime)."""
    root = _check_root(root)
    rels, skipped = _walk_all(root)
    files: dict[str, FileEntry] = {}
    for i, rel in enumerate(rels, start=1):
        st = (root / rel).stat()
        old = previous.files.get(rel) if previous else None
        if old and old.size == st.st_size and old.mtime_ns == st.st_mtime_ns:
            files[rel] = old
        else:
            files[rel] = FileEntry(st.st_size, sha256_file(root / rel), st.st_mtime_ns, old.extra if old else {})
        if progress:
            progress(i, len(rels), rel)
    return Manifest(files, tuple(skipped), previous.extra if previous else {})


def write_manifest(manifest: Manifest, path: Path, *, root: Path | None = None) -> Path:
    """Write the manifest atomically. If ``root`` is given, ``path`` must be inside it."""
    path = Path(path)
    if root is not None and not _inside(Path(root), path, must_exist=False):
        raise CatalogError(f"manifest target {path} is outside the data root {root}; refusing")
    doc = {
        "version": MANIFEST_VERSION,
        "files": [
            {"path": rel, "size": e.size, "sha256": e.sha256, "mtime_ns": e.mtime_ns, **e.extra}
            for rel, e in sorted(manifest.files.items())
        ],
        **manifest.extra,
    }
    payload = (json.dumps(doc, indent=1) + "\n").encode()
    with replacement(path) as fh:  # a brand-new file, then renamed: no existing file or symlink is ever opened
        fh.write(payload)
    return path


def arrival_checks(entries: Iterable[FileEntry]) -> str:
    """How the downloads among ``entries`` were compared with the store when they arrived, in words; "" if none are.

    The part files of the hourly data stand for the files they were made from, which are not kept.
    """
    found: Counter[str] = Counter()
    for entry in entries:
        store, hourly = entry.extra.get("store"), entry.extra.get("hourly")
        sources = hourly.get("models") if isinstance(hourly, dict) else None
        for record in [store, *(sources if isinstance(sources, list) else [])]:
            if isinstance(record, dict):
                found[str(record.get("checked", ""))] += 1
    if not found:
        return ""
    md5, size = found[CHECKED_MD5], found[CHECKED_SIZE]
    return (
        f"checked on arrival: {md5:,} files by the store's MD5, {size:,} by size only, "
        f"{found.total() - md5 - size:,} not recorded"
    )


def content_hash(manifest: Manifest, prefix: str) -> str:
    """sha256 over the sorted lines ``relpath<TAB>size<TAB>sha256`` of the files under ``prefix`` ONLY.

    ``relpath`` is relative to ``prefix`` (the dataset folder), so the same content gives the same hash wherever the
    data root lives. No mtimes and no files of other datasets enter the hash. Raises if no file is under ``prefix``.
    """
    base = prefix.rstrip("/") + "/"
    lines = sorted(
        f"{rel[len(base) :]}\t{e.size}\t{e.sha256}" for rel, e in manifest.files.items() if rel.startswith(base)
    )
    if not lines:
        raise CatalogError(f"manifest lists no files under {prefix}")
    return hashlib.sha256(("\n".join(lines) + "\n").encode()).hexdigest()


def read_manifest(path: Path) -> Manifest:
    try:
        doc = json.loads(Path(path).read_text())
    except OSError as exc:
        raise CatalogError(f"cannot read manifest {path}: {exc}") from exc
    except ValueError as exc:  # not JSON, or not even text
        raise CatalogError(f"cannot read manifest {path}: {exc}; {REMEDY}") from exc
    if not isinstance(doc, dict) or doc.get("version") != MANIFEST_VERSION or not isinstance(doc.get("files"), list):
        raise CatalogError(f"manifest {path} has an unsupported format; {REMEDY}")
    files: dict[str, FileEntry] = {}
    for i, item in enumerate(doc["files"]):
        try:
            rel = _safe_rel(str(item["path"]))
            extra = {k: v for k, v in item.items() if k not in _ENTRY_KEYS}
            files[rel] = FileEntry(int(item["size"]), str(item["sha256"]), int(item.get("mtime_ns", 0)), extra)
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise CatalogError(
                f"manifest {path}: entry {i} is malformed (needs path, size, sha256): {type(exc).__name__} {exc}; "
                f"{REMEDY}"
            ) from exc
    return Manifest(files, extra={k: v for k, v in doc.items() if k not in ("version", "files")})


def verify_manifest(
    root: Path, manifest: Manifest, *, progress: Progress | None = None, extras_under: str = ""
) -> VerifyReport:
    """Re-hash every listed file; report missing, modified and unlisted files. Changes nothing on disk.

    ``extras_under`` limits the search for unlisted files to one folder below ``root`` (default: all of it).
    """
    root = _check_root(root)
    report = VerifyReport()
    items = sorted(manifest.files.items())
    for i, (rel, entry) in enumerate(items, start=1):
        full = root / _safe_rel(rel)
        if not (full.is_file() or full.is_symlink()):
            report.missing.append(rel)
        elif not full.is_file():
            report.missing.append(rel)  # broken symlink or loop: the file is not there
        elif not _inside(root, full):
            raise CatalogError(f"{full} resolves outside the data root {root}; refusing")
        elif full.stat().st_size != entry.size or sha256_file(full) != entry.sha256:
            report.modified.append(rel)
        if progress:
            progress(i, len(items), rel)
    walked, report.skipped_dirs = _walk_all(root, extras_under)
    report.extra = [r for r in walked if r not in manifest.files]
    return report


def disk_report(root: Path, *, budget_gb: float = DEFAULT_BUDGET_GB) -> dict[str, object]:
    """Bytes used under ``root`` (total and per top-level folder), free space on the volume, and budget use."""
    root = _check_root(root)
    by_top: dict[str, int] = {}
    total = 0
    walked, skipped = _walk_all(root)
    for rel in walked + ([MANIFEST_NAME] if (root / MANIFEST_NAME).is_file() else []):
        size = (root / rel).stat().st_size
        total += size
        top = rel.split("/", 1)[0] if "/" in rel else "."
        by_top[top] = by_top.get(top, 0) + size
    budget_bytes = budget_gb * 1024**3
    return {
        "root": str(root),
        "total_bytes": total,
        "by_top_level": dict(sorted(by_top.items())),
        "skipped_symlinked_dirs": skipped,
        "free_bytes": shutil.disk_usage(root).free,
        "budget_gb": budget_gb,
        "budget_used_fraction": total / budget_bytes if budget_bytes else 0.0,
    }


def _human(n: float) -> str:
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def format_disk_report(rep: dict[str, object]) -> str:
    by_top = rep["by_top_level"]
    assert isinstance(by_top, dict)
    lines = [f"Disk use under {rep['root']}"]
    lines += [f"  {name:<20}{_human(size):>12}" for name, size in by_top.items()]
    skipped = rep.get("skipped_symlinked_dirs") or []
    assert isinstance(skipped, list)
    for name in skipped:
        lines.append(f"  skipped symlinked directory (not followed, not counted): {name}")
    lines.append(f"  {'TOTAL':<20}{_human(float(str(rep['total_bytes']))):>12}")
    pct = float(str(rep["budget_used_fraction"])) * 100
    lines.append(
        f"  budget {rep['budget_gb']} GB: {pct:.2f}% used; volume free {_human(float(str(rep['free_bytes'])))}"
    )
    return "\n".join(lines)


def _print_progress(i: int, total: int, rel: str) -> None:
    if i == total or i % 25 == 0 or total <= 25:
        print(f"[{i}/{total}] {rel}", flush=True)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Build, verify or report on a data-root manifest. Never downloads or deletes."
    )
    ap.add_argument("command", choices=["build", "verify", "report"])
    ap.add_argument("--data-root", default=None, help="data root (else env MICROGRID_DATA_DIR)")
    ap.add_argument("--budget-gb", type=float, default=DEFAULT_BUDGET_GB)
    args = ap.parse_args(argv)
    try:
        root = resolve_data_root(args.data_root)
        mpath = root / MANIFEST_NAME
        if args.command == "build":
            previous = read_manifest(mpath) if mpath.exists() else None
            m = build_manifest(root, previous=previous, progress=_print_progress)
            write_manifest(m, mpath, root=root)
            print(f"wrote {mpath} ({len(m.files)} files)")
            for d in m.skipped_dirs:
                print(f"skipped symlinked directory (not followed): {d}")
            rc = 0
        elif args.command == "verify":
            if not mpath.exists():
                raise CatalogError(f"no manifest at {mpath}; run 'build' first")
            listed = read_manifest(mpath)
            rep = verify_manifest(root, listed, progress=_print_progress)
            for label, names in (("missing", rep.missing), ("modified", rep.modified), ("not in manifest", rep.extra)):
                for n in names:
                    print(f"{label}: {n}")
            if arrived := arrival_checks(listed.files.values()):
                print(arrived)
            print("OK" if rep.ok else "MISMATCH")
            rc = 0 if rep.ok else 1
        else:
            rc = 0
        print(format_disk_report(disk_report(root, budget_gb=args.budget_gb)))
        return rc
    except CatalogError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except (OSError, RuntimeError) as exc:  # unreadable file, permission problem, symlink loop: never a traceback
        where = f" ({getattr(exc, 'filename', None)})" if getattr(exc, "filename", None) else ""
        print(f"error: filesystem problem{where}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
