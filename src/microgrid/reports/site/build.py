"""Make the site: a stock report for each place, its hourly load, and the pages that show them."""

from __future__ import annotations

import datetime
import json
import os
import shutil
import subprocess
import tempfile
from collections.abc import Callable, Sequence
from functools import lru_cache
from importlib.resources import files
from pathlib import Path
from typing import Any

from microgrid.datasets.catalog import CatalogError
from microgrid.datasets.pathsafety import is_inside
from microgrid.profiles import ProfileError
from microgrid.reference import load_places
from microgrid.reports.document import render
from microgrid.reports.errors import ReportError
from microgrid.reports.output import write_report
from microgrid.reports.site import pages
from microgrid.reports.site.hourly import HourlyLoad, NoHourly, hourly_load
from microgrid.reports.site.pages import Page
from microgrid.reports.stock_report import RELEASES, WEATHER, StockReport, build_stock_report
from microgrid.stock import DEFAULT_RESAMPLES, DEFAULT_SEED, StockTable, build_stock_table

MARKER = "site.json"  # says that a folder holds a site made here, and which files are its own
MADE_BY = "python -m microgrid.reports site"
ASSETS = ("style.css", "site.js")


def build_site(
    data_root: Path | str,
    out: Path | str,
    *,
    places: Sequence[str] = (),
    all_places: bool = False,
    states: Sequence[str] = (),
    census_vintage: int,
    seed: int = DEFAULT_SEED,
    resamples: int = DEFAULT_RESAMPLES,
    date: datetime.date | None = None,
    overwrite: bool = False,
    allow_in_repository: bool = False,
    say: Callable[[str], None] = lambda message: None,
) -> list[Path]:
    """Write the site to the folder ``out`` and return its files. Nothing is written unless every page could be made.

    A site is made whole in a folder beside ``out`` and then put in its place, so ``out`` never has parts of two sites.

    ``places`` are keys of ``outside/places.yaml``; ``all_places`` takes them all. ``overwrite`` replaces an earlier
    site. ``allow_in_repository`` lets ``out`` be in a git repository, but never where git tracks files. ``say`` is told
    of the progress.
    """
    root, folder = Path(os.path.abspath(data_root)), Path(out)
    _check_folder(folder, root, overwrite, allow_in_repository)
    keys = list(dict.fromkeys(load_places(root) if all_places else places))
    wanted = [(f"place-{k}", {"place": k}) for k in keys]
    wanted += [(f"state-{s.lower()}", {"state": s}) for s in dict.fromkeys(states)]
    if not wanted:
        raise ReportError("give at least one place or state")

    @lru_cache(maxsize=len(RELEASES))  # the tables of one state
    def stock_table(part: str, state: str) -> StockTable:
        return build_stock_table(*RELEASES[part], WEATHER, state, root)

    reports: dict[str, StockReport] = {}
    made = []
    for stem, where in wanted:
        report = build_stock_report(
            root,
            place=where.get("place"),
            state=where.get("state"),
            census_vintage=census_vintage,
            seed=seed,
            resamples=resamples,
            date=date,
        )
        data = without_folder(report.data, root)
        report = StockReport(data, render(data["title"], data["sections"]))
        name = data["place"]["name"]
        hourly = _hourly_or_why_not(data, root, stock_table)
        reports[stem] = report
        made.append(Page(stem, data, hourly))
        without = "" if isinstance(hourly, HourlyLoad) else f", with no hourly charts: {hourly.reason}"
        say(f"made {name}{without}")

    content = {"index.html": pages.home(made), "method.html": pages.method(made)}
    content |= {p.file: pages.place(p, made) for p in made}
    assets = files("microgrid.reports.site") / "assets"
    content |= {name: (assets / name).read_text(encoding="utf-8") for name in ASSETS}
    names = [*content, *(f"data/{stem}{end}" for stem in reports for end in (".md", ".json"))]

    old = _check_folder(folder, root, overwrite, allow_in_repository)  # again, as this took a while
    place = Path(os.path.realpath(folder))  # so that a link to a folder stays one
    taken = [n for n in (*names, MARKER) if n not in old and n != MARKER and os.path.lexists(place / n)]
    if taken:
        raise ReportError(f"cannot write {folder / taken[0]}: it is there already and is not a file of the site")
    place.parent.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(dir=place.parent, prefix=f".{place.name}.", suffix=".tmp"))
    try:
        new = work / "new"
        (new / "data").mkdir(parents=True)
        marker = json.dumps({"made_by": MADE_BY, "files": sorted(names)}, indent=1) + "\n"
        for name, text in (content | {MARKER: marker}).items():
            (new / name).write_text(text, encoding="utf-8", newline="")
        for stem, report in reports.items():
            write_report(report, new / "data" / f"{stem}.md", root)
        _swap(new, place, work / "old", {*old, MARKER})
    finally:
        if not (work / "old").exists():  # else it has files that could not be moved to the new site
            shutil.rmtree(work, ignore_errors=True)
    return [folder / name for name in names]


def _hourly_or_why_not(
    data: dict[str, Any], root: Path, stock_table: Callable[[str, str], StockTable]
) -> HourlyLoad | NoHourly:
    """A store that cannot be read costs a place its hourly charts, and no more."""
    try:
        return hourly_load(data, root, stock_table)
    except (ProfileError, CatalogError) as exc:
        return NoHourly(
            f"The hourly data of {data['place']['name']} is damaged or unfinished, so no hourly chart is shown. What "
            f"was found: {without_folder(str(exc), root)}. The other parts of this page do not use that data."
        )


def without_folder(value: Any, root: Path) -> Any:
    """The same data, in which no text names the folder of the data on this computer: files are named from there."""
    if isinstance(value, dict):
        return {k: without_folder(v, root) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [without_folder(v, root) for v in value]
    if isinstance(value, str):
        for name in sorted({os.path.abspath(root), os.path.realpath(root)} - {os.sep}, key=len, reverse=True):
            value = value.replace(name + os.sep, "").replace(name, "the data folder")
    return value


def _swap(new: Path, folder: Path, aside: Path, own: set[str]) -> None:
    """Put the site ``new`` in the place of ``folder``, whose files other than the site's ``own`` stay there."""
    if not folder.exists():
        os.rename(new, folder)
        return
    shutil.copymode(folder, new)
    os.rename(folder, aside)
    try:
        os.rename(new, folder)
    except BaseException:
        os.rename(aside, folder)
        raise
    try:
        _move_others(aside, folder, own)
    except OSError as exc:
        raise ReportError(
            f"the new site is in {folder}, but other files that were there could not be moved back: {exc}. They are in "
            f"{aside}"
        ) from exc
    shutil.rmtree(aside, ignore_errors=True)


def _move_others(old: Path, new: Path, own: set[str], above: str = "") -> None:
    for entry in list(os.scandir(old)):
        name, to = above + entry.name, new / entry.name
        if entry.is_dir(follow_symlinks=False) and to.is_dir():
            _move_others(Path(entry.path), to, own, f"{name}/")
        elif name not in own:
            os.rename(entry.path, to)


def own_files(folder: Path) -> list[str] | None:
    """The files of the site in ``folder`` as its marker lists them, or None if no site made here is there."""
    try:
        marker = json.loads((folder / MARKER).read_text(encoding="utf-8"))
        names = marker["files"] if marker["made_by"] == MADE_BY else None
    except (OSError, ValueError, KeyError, TypeError):
        return None
    if not isinstance(names, list) or not all(isinstance(n, str) and is_inside(folder, folder / n) for n in names):
        return None
    return names


def _check_folder(folder: Path, root: Path, overwrite: bool, allow_in_repository: bool) -> list[str]:
    """Refuse a folder that is not free for a site. Returns the files of the site that is there."""
    if is_inside(root, folder):
        raise ReportError(f"cannot write {folder}: it is inside the data root, which is only read")
    if is_inside(folder, root):
        raise ReportError(f"cannot write {folder}: the data root is inside it")
    _check_git(folder, allow_in_repository)
    if not os.path.lexists(folder):
        return []
    if not folder.is_dir():
        raise ReportError(f"cannot write {folder}: it is not a folder")
    if not any(folder.iterdir()):
        return []
    old = own_files(folder)
    if old is None:
        raise ReportError(f"cannot write {folder}: it has files that are not a site made here; choose another folder")
    if not overwrite:
        raise ReportError(f"cannot write {folder}: there is a site already (--force replaces it)")
    return old


def _check_git(folder: Path, allow: bool) -> None:
    """Refuse a folder in which git tracks files, and any other in a git repository unless that is allowed."""
    real = Path(os.path.realpath(folder))
    here = next(p for p in (real, *real.parents) if p.is_dir())
    if not any((p / ".git").exists() for p in (here, *here.parents)):
        return
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}  # which could name another repository
    command = ["git", "-C", str(here), "--literal-pathspecs", "ls-files", "-z", "--", str(real)]
    try:
        done = subprocess.run(command, capture_output=True, check=False, env=env)
    except OSError as exc:
        raise ReportError(f"cannot write {folder}: it is in a git repository, and git gives no answer") from exc
    if done.returncode:
        raise ReportError(f"cannot write {folder}: it is in a git repository, and git gives no answer about it")
    if done.stdout:
        raise ReportError(f"cannot write {folder}: git tracks files in it; choose another folder")
    if not allow:
        raise ReportError(
            f"cannot write {folder}: it is in a git repository; choose a folder outside it, or give "
            "--allow-in-repository"
        )
