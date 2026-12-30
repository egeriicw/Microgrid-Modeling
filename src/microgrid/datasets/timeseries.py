"""Fetch the time series of single models from the OEDI store, reduce each at once and keep only the result (S1-8).

NREL publishes one 15-minute file per model, 2 to 7 MB each. This module fetches them one by one, hands each to a
``reduce`` function (``microgrid.profiles`` has the one for hourly energy) and deletes the raw file. What is kept goes
into part files, ``<data root>/hourly/<year>/<release folder>/upgrade=0/state=XX/part-00000.parquet`` and so on, with
one row group per model. Fetching, checksums, temporary files, the manifest and its lock are those of ``oedi``.

  * The manifest entry of a part lists its models and, for each, the source file's size, checksum and the date it was
    fetched. ``oedi_hourly`` in the manifest says which models the state has in the store and whether all are here.
  * Resume is per part: a run that is cut off loses at most the ``batch`` models it was working on.
  * A passing fault is retried. A model that still fails, or cannot be reduced, is reported and left out; the state is
    then not complete, and the next run tries it again. If a whole batch fails by passing faults, the store is out of
    reach: the run ends there and reports how many models it did not try.
  * One run at a time per state, enforced by a lock on the state's folder.
"""

from __future__ import annotations

import errno
import fcntl
import json
import os
import random
import re
import time
import urllib.error
import urllib.parse
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from microgrid.datasets.manifest import FileEntry, Manifest, _human, arrival_checks, sha256_file
from microgrid.datasets.oedi import (
    STORE_URL,
    Log,
    OediError,
    Opener,
    RemoteObject,
    Selection,
    _download_one,
    _free_bytes,
    _need_root,
    _new_part,
    _read_or_empty,
    _relative_path,
    _remove_stale_parts,
    _update_manifest,
    _urlopen,
    list_objects,
)
from microgrid.datasets.pathsafety import is_inside

HOURLY_FOLDER = "hourly"  # under the data root
RAW_FOLDER = "raw.tmp"  # in the state's folder while a run is going
SERIES_FOLDER = "timeseries_individual_buildings/by_state/upgrade=0/"
ATTEMPTS = 5
FIRST_WAIT_S = 1.0  # doubled after each attempt, with up to half as much again at random
MAX_WORKERS = 16
KEPT_SHARE = 0.10  # of the raw size, for the disk check only; DC keeps 2% (homes) and 8% (commercial)
_STATES_FIELD = "oedi_hourly"  # our top-level field in the manifest: state folder -> its models, and if all are here
_FACTS_FIELD = "oedi_hourly_facts"  # our top-level field in the manifest: state folder -> model -> facts about it
_PART_FIELD = "hourly"  # our field in the entry of a part file
_NAME = re.compile(r"(?P<model>[1-9][0-9]*)-0\.parquet")
_RAW_LEFTOVER = re.compile(r"[0-9]+-0\.parquet|\.[0-9]+-0\.parquet\.[0-9a-f]{32}\.part")
_PART_FILE = re.compile(r"\.?part-[0-9]+\.parquet(\..*)?")  # or a temporary name of one
_DISK_FULL = (errno.ENOSPC, errno.EDQUOT)

_NOTE = b"note"  # in the schema metadata of a reduced table: something about this model worth keeping
_DETAILS = b"details"  # the same in figures: a JSON object

Reducer = Callable[[Path, str], pa.Table]  # (raw file, model id) -> the rows to keep


@dataclass(frozen=True)
class Source:
    """Where one model's rows came from."""

    model_id: str
    url: str
    size: int
    etag: str
    sha256: str  # of the raw file, which is not kept
    fetched: str  # date, UTC
    checked: str = ""  # how the raw file was compared with the store: "md5", "size only", or "" if not recorded
    note: str = ""  # what the reduction had to say about this model, if anything
    details: Mapping[str, Any] = field(default_factory=dict)  # the same in figures


@dataclass(frozen=True)
class Part:
    path: str  # relative to the data root
    entry: FileEntry
    sources: tuple[Source, ...]  # in the order of the file's row groups
    settings: Mapping[str, Any] = field(default_factory=dict)  # the reduction's; empty if none were recorded


@dataclass(frozen=True)
class SeriesState:
    models: tuple[str, ...]  # all models the store has for the state
    complete: bool  # whether all of them are here


@dataclass(frozen=True)
class SeriesResult:
    downloaded: int
    skipped: int
    bytes_downloaded: int
    complete: bool
    failed: dict[str, str] = field(default_factory=dict)  # model id -> why
    not_tried: int = 0  # models left when the store could no longer be reached


def series_prefix(sel: Selection) -> str:
    return f"{sel.release_prefix}{SERIES_FOLDER}state={sel.state}/"


def series_folder(sel: Selection) -> str:
    """The state's folder relative to the data root, with a slash at the end."""
    return f"{HOURLY_FOLDER}/{sel.layout.folder}upgrade=0/state={sel.state}/"


def list_models(sel: Selection, *, opener: Opener = _urlopen) -> dict[str, RemoteObject]:
    """The state's files in the store by model id, in the order of the ids' numbers."""
    prefix = series_prefix(sel)
    found: dict[str, RemoteObject] = {}
    for obj in list_objects(prefix, opener=opener)[0]:
        name = obj.key.removeprefix(prefix)
        if not name:  # the folder's own entry
            continue
        match = _NAME.fullmatch(name)
        if match is None:
            raise OediError(f"unexpected file {name!r} under {prefix}; has the layout changed?")
        if obj.size == 0:
            raise OediError(f"the store lists an empty (zero-byte) file: {obj.key}")
        found[match["model"]] = obj
    if not found:
        folders = list_objects(sel.release_prefix + SERIES_FOLDER, delimiter="/", opener=opener)[1]
        states = sorted(f.rstrip("/").rsplit("state=", 1)[-1] for f in folders if "/state=" in f)
        raise OediError(f"no time series for state {sel.state} in {sel}; available: {' '.join(states) or 'none'}")
    return dict(sorted(found.items(), key=lambda kv: int(kv[0])))


def recorded_state(sel: Selection, root: Path) -> SeriesState | None:
    """Which models the state has and whether all are here, as recorded in the manifest; None if never downloaded."""
    states = _read_or_empty(Path(root)).extra.get(_STATES_FIELD, {})
    raw = states.get(series_folder(sel)) if isinstance(states, dict) else states
    if raw is None:
        return None
    if isinstance(raw, dict) and isinstance(raw.get("complete"), bool) and isinstance(raw.get("models"), list):
        if raw["models"] and all(isinstance(m, str) for m in raw["models"]):
            return SeriesState(tuple(raw["models"]), raw["complete"])
    raise OediError(f"the manifest at {root} has an unreadable record of the hourly data of {sel}")


def recorded_facts(sel: Selection, root: Path) -> dict[str, dict[str, Any]]:
    """Model id -> what ``download_series`` was told about the model; without the models nothing is recorded for."""
    states = _read_or_empty(Path(root)).extra.get(_FACTS_FIELD, {})
    facts = states.get(series_folder(sel), {}) if isinstance(states, dict) else None
    if not isinstance(facts, dict) or not all(isinstance(f, dict) for f in facts.values()):
        raise OediError(f"the manifest at {root} has an unreadable record of the models of {sel}")
    return facts


def recorded_parts(sel: Selection, root: Path) -> list[Part]:
    """The state's part files as recorded in the manifest. Does not look at the files."""
    return _parts_of(_read_or_empty(Path(root)), sel)


def _parts_of(manifest: Manifest, sel: Selection) -> list[Part]:
    folder, parts = series_folder(sel), []
    for rel, entry in sorted(manifest.files.items()):
        if not rel.startswith(folder) or _PART_FIELD not in entry.extra:
            continue
        try:
            record = entry.extra[_PART_FIELD]
            prefix = record["source"]
            sources = tuple(Source(url=f"{prefix}{m['model_id']}-0.parquet", **m) for m in record["models"])
            settings = dict(record.get("settings", {}))
        except (KeyError, TypeError, ValueError) as exc:
            raise OediError(f"the manifest has an unreadable record of {rel}: {type(exc).__name__} {exc}") from exc
        parts.append(Part(rel, entry, sources, settings))
    return parts


def check_part(root: Path, part: Part) -> None:
    """Raise unless the file is exactly what the manifest says."""
    path = Path(root) / part.path
    if not path.is_file():
        raise OediError(f"{part.path} is missing; run the download again")
    if path.stat().st_size != part.entry.size or sha256_file(path) != part.entry.sha256:
        raise OediError(f"{part.path} was changed since it was written; move it away and run the download again")


@contextmanager
def _state_lock(folder: Path) -> Iterator[None]:
    """Held by the run that works on the state. The lock is on the folder itself, so it leaves no file behind."""
    fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise OediError(f"another run is working on {folder}") from None
        yield
    finally:
        os.close(fd)


def _refuse_links(folder: Path) -> None:
    """Refuse a link where this module writes or deletes: it would do so wherever the link leads."""
    for path in folder.iterdir():
        if path.is_symlink() and (path.name == RAW_FOLDER or _PART_FILE.fullmatch(path.name)):
            raise OediError(f"{path} is a link, not a file or folder of the download; remove it and run this again")


def _clear_raw(raw: Path) -> None:
    """Remove the raw files of a run (this one, or one that was killed), and their folder if nothing else is in it."""
    if raw.is_symlink() or not raw.is_dir():
        return
    for path in raw.iterdir():
        if _RAW_LEFTOVER.fullmatch(path.name) and not path.is_dir():
            path.unlink()
    if not any(raw.iterdir()):
        raw.rmdir()


def _disk_full(exc: BaseException) -> bool:
    return any(isinstance(e, OSError) and e.errno in _DISK_FULL for e in (exc, exc.__cause__))


def _may_pass(exc: OediError) -> bool:
    """Whether trying again could help. Not if the store says that the file is not there or not ours to read."""
    cause = exc.__cause__
    if isinstance(cause, urllib.error.HTTPError):
        return cause.code in (408, 429) or cause.code >= 500
    return not _disk_full(exc)


def _with_retries[T](action: Callable[[], T], sleep: Callable[[float], None]) -> T:
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return action()
        except OediError as exc:
            if attempt == ATTEMPTS or not _may_pass(exc):
                raise
            sleep(FIRST_WAIT_S * 2 ** (attempt - 1) * (1 + random.random() / 2))
    raise AssertionError("unreachable")


def _write_part(path: Path, tables: Iterable[pa.Table]) -> None:
    """One row group per table, written under a temporary name and renamed into place."""
    tables = list(tables)
    schema = tables[0].schema
    floats = [f.name for f in schema if pa.types.is_floating(f.type)]
    times = [f.name for f in schema if pa.types.is_timestamp(f.type)]
    _remove_stale_parts([path])  # of a run that was killed
    with _new_part(path) as (tmp, out):
        with pq.ParquetWriter(
            out,
            schema,
            compression="zstd",
            compression_level=9,
            use_dictionary=[f.name for f in schema if f.name not in floats + times],
            column_encoding=dict.fromkeys(floats, "BYTE_STREAM_SPLIT") | dict.fromkeys(times, "DELTA_BINARY_PACKED"),
        ) as writer:
            for table in tables:
                writer.write_table(table, row_group_size=len(table))
        out.flush()
        os.fsync(out.fileno())
        os.replace(tmp, path)


def _with_state(manifest: Manifest, sel: Selection, state: SeriesState) -> Manifest:
    states = manifest.extra.get(_STATES_FIELD, {})
    if not isinstance(states, dict):
        raise OediError(f"the manifest has an unreadable {_STATES_FIELD!r} field")
    states = {**states, series_folder(sel): {"complete": state.complete, "models": list(state.models)}}
    return replace(manifest, extra={**manifest.extra, _STATES_FIELD: dict(sorted(states.items()))})


def _with_facts(manifest: Manifest, sel: Selection, facts: Mapping[str, Mapping[str, Any]]) -> Manifest:
    states = manifest.extra.get(_FACTS_FIELD, {})
    if not isinstance(states, dict):
        raise OediError(f"the manifest has an unreadable {_FACTS_FIELD!r} field")
    known = states.get(series_folder(sel), {}) | {m: dict(f) for m, f in facts.items()}
    states = {**states, series_folder(sel): dict(sorted(known.items(), key=lambda kv: int(kv[0])))}
    return replace(manifest, extra={**manifest.extra, _FACTS_FIELD: dict(sorted(states.items()))})


def _part_entry(sel: Selection, path: Path, sources: Sequence[Source], settings: Mapping[str, Any]) -> FileEntry:
    models = [{k: v for k, v in asdict(s).items() if k != "url" and v not in ("", {})} for s in sources]
    record: dict[str, Any] = {"source": STORE_URL + series_prefix(sel), "models": models}
    if settings:
        record["settings"] = dict(settings)
    return FileEntry(path.stat().st_size, sha256_file(path), path.stat().st_mtime_ns, {_PART_FIELD: record})


def _present(sel: Selection, root: Path, listed: dict[str, RemoteObject], log: Log) -> tuple[set[str], list[str]]:
    """(models that are here, recorded parts that are gone). A part or source that changed stops the run."""
    here: set[str] = set()
    gone: list[str] = []
    replaced: list[str] = []
    for part in recorded_parts(sel, root):
        if not (root / part.path).exists():
            log(f"{part.path} is missing; its {len(part.sources)} models are fetched again")
            gone.append(part.path)
            continue
        check_part(root, part)
        for s in part.sources:
            obj = listed.get(s.model_id)
            if obj is not None and (obj.size, obj.etag) != (s.size, s.etag):
                replaced.append(s.model_id)
            here.add(s.model_id)
    if replaced:
        raise OediError(
            f"the store has replaced the files of {len(replaced)} models since they were fetched "
            f"({', '.join(replaced[:5])}); move {root / series_folder(sel)} away and download the state anew"
        )
    return here, gone


def _choose(listed: dict[str, RemoteObject], models: Sequence[str] | None, limit: int | None) -> list[str]:
    if models is not None:
        absent = sorted(set(models) - set(listed))
        if absent or not models:
            what = f"has no time series for {len(absent)} of the models asked for: {', '.join(absent[:5])}"
            raise OediError(f"the store {what}" if absent else "the list of models is empty")
    chosen = [m for m in listed if models is None or m in set(models)]
    return chosen if limit is None else chosen[:limit]


@dataclass(frozen=True)
class _Failure:
    why: str
    out_of_reach: bool  # a fault that could have passed, but did not within all attempts


def download_series(
    sel: Selection,
    root: Path,
    reduce: Reducer,
    *,
    settings: Mapping[str, Any] | None = None,
    facts: Mapping[str, Mapping[str, Any]] | None = None,
    models: Sequence[str] | None = None,
    limit: int | None = None,
    workers: int = 8,
    batch: int = 50,
    opener: Opener = _urlopen,
    log: Log = print,
    sleep: Callable[[float], None] = time.sleep,
) -> SeriesResult:
    """Fetch and reduce the state's models that are not here yet: all, or those in ``models``, or the first ``limit``.

    ``reduce`` is called from several threads. Every table it returns must have the same columns. The manifest records
    its ``settings`` with every part, and the ``facts`` about each model that is asked for or already here.
    """
    root = _need_root(root)
    if (limit is not None and limit < 1) or batch < 1 or not 1 <= workers <= MAX_WORKERS:
        raise OediError(f"limit and batch must be 1 or more, and workers 1 to {MAX_WORKERS}")
    listed = _with_retries(lambda: list_models(sel, opener=opener), sleep)
    chosen = _choose(listed, models, limit)
    folder = root / series_folder(sel)
    if not is_inside(root, folder):  # for example through a symlinked folder
        raise OediError(f"{folder} is outside the data root {root}; refusing")
    folder.mkdir(parents=True, exist_ok=True)
    with _state_lock(folder):
        _refuse_links(folder)
        raw = folder / RAW_FOLDER
        _clear_raw(raw)
        here, gone = _present(sel, root, listed, log)
        chosen_set = set(chosen)
        todo = [m for m in chosen if m not in here]
        size = sum(listed[m].size for m in todo)
        log(f"{sel}: {len(listed)} models in the store, {len(chosen)} chosen, {len(chosen) - len(todo)} already here")
        log(f"to fetch: {len(todo)} files, {size:,} bytes ({_human(size)}); raw files are deleted once reduced")
        need = int(size * KEPT_SHARE) + workers * max((listed[m].size for m in todo), default=0)
        if need > _free_bytes(root):
            free = _human(_free_bytes(root))
            raise OediError(f"not enough disk space at {root}: need about {_human(need)}, free {free}")

        def start(m: Manifest) -> Manifest:
            kept = {rel: e for rel, e in m.files.items() if rel not in gone}
            state = SeriesState(tuple(listed), complete=not set(listed) - here)
            told = {i: f for i, f in (facts or {}).items() if i in here or i in chosen_set}
            m = _with_facts(m, sel, told) if told else m
            return _with_state(replace(m, files=kept), sel, state)

        _update_manifest(root, start)

        def fetch(model: str) -> tuple[Source, pa.Table] | _Failure:
            """The model's source and rows, or why it failed."""
            obj, dest = listed[model], raw / f"{model}-0.parquet"
            try:
                entry = _with_retries(lambda: _download_one(obj, dest, opener), sleep)
                table = reduce(dest, model)
            except (ValueError, OSError, pa.ArrowException) as exc:  # OediError is a ValueError
                if _disk_full(exc):
                    raise
                return _Failure(str(exc), isinstance(exc, OediError) and _may_pass(exc))
            finally:
                dest.unlink(missing_ok=True)
            url = STORE_URL + urllib.parse.quote(obj.key)
            today = datetime.now(UTC).date().isoformat()
            labels = dict(table.schema.metadata or {})
            note = labels.pop(_NOTE, b"").decode()
            details = json.loads(labels.pop(_DETAILS, b"{}"))
            source = Source(model, url, obj.size, obj.etag, entry.sha256, today, obj.checked, note, details)
            return source, table.replace_schema_metadata(labels)

        failed: dict[str, str] = {}
        done = bytes_done = not_tried = 0
        began = time.monotonic()
        pool = ThreadPoolExecutor(workers)
        try:
            for i in range(0, len(todo), batch):
                group = todo[i : i + batch]
                results = dict(zip(group, pool.map(fetch, group), strict=True))
                good = [r for r in results.values() if not isinstance(r, _Failure)]
                bad = {m: r for m, r in results.items() if isinstance(r, _Failure)}
                failed.update({m: r.why for m, r in bad.items()})
                for model, failure in bad.items():
                    log(f"model {model} failed: {failure.why}")
                for source, _ in good:
                    if source.note:
                        log(f"model {source.model_id}: {source.note}")
                if not good:
                    if all(f.out_of_reach for f in bad.values()) and i + batch < len(todo):
                        not_tried = len(todo) - i - batch
                        log(f"nothing arrives any more; stopping with {not_tried} models not tried")
                        break
                    continue
                _store_part(sel, root, good, settings or {})
                here.update(s.model_id for s, _ in good)
                done += len(good)
                bytes_done += sum(s.size for s, _ in good)
                rate = bytes_done / max(time.monotonic() - began, 1e-9)
                log(f"{done + len(failed)} of {len(todo)} models, {_human(bytes_done)}, {_human(rate)}/s")
        finally:
            pool.shutdown(wait=True, cancel_futures=True)
            _clear_raw(raw)
        complete = not set(listed) - here
        _update_manifest(root, lambda m: _with_state(m, sel, SeriesState(tuple(listed), complete)))
        if arrived := arrival_checks(p.entry for p in recorded_parts(sel, root)):
            log(f"sources of the models here, {arrived}")
    return SeriesResult(done, len(chosen) - len(todo), bytes_done, complete, failed, not_tried)


def _store_part(sel: Selection, root: Path, good: list[tuple[Source, pa.Table]], settings: Mapping[str, Any]) -> None:
    # A file of this name that the manifest does not know is what a run left that was killed before recording it.
    numbers = [int(Path(p.path).stem.removeprefix("part-")) for p in recorded_parts(sel, root)]
    number = next(n for n in range(len(numbers) + 1) if n not in numbers)
    rel = f"{series_folder(sel)}part-{number:05d}.parquet"
    _write_part(root / rel, [t for _, t in good])
    entry = _part_entry(sel, root / rel, [s for s, _ in good], settings)
    _update_manifest(root, lambda m: replace(m, files={**m.files, rel: entry}))


def dictionary_path(sel: Selection) -> str:
    """The release's column dictionary, relative to the data root, where ``oedi`` puts it."""
    return _relative_path(f"{sel.release_prefix}data_dictionary.tsv")
