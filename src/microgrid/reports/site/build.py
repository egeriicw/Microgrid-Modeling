"""Make the site: a stock report for each place, its hourly load, and the pages that show them."""

from __future__ import annotations

import datetime
import json
import os
from collections.abc import Callable, Sequence
from functools import lru_cache
from importlib.resources import files
from pathlib import Path

from microgrid.datasets.pathsafety import is_inside
from microgrid.profiles import ProfileError
from microgrid.reference import load_places
from microgrid.reports.errors import ReportError
from microgrid.reports.output import _write, write_report
from microgrid.reports.site import pages
from microgrid.reports.site.hourly import hourly_load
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
    say: Callable[[str], None] = lambda message: None,
) -> list[Path]:
    """Write the site to the folder ``out`` and return its files. Nothing is written unless every page could be made.

    ``places`` are keys of ``outside/places.yaml``; ``all_places`` takes them all. ``overwrite`` replaces an earlier
    site. ``say`` is told of the progress.
    """
    root, folder = Path(data_root), Path(out)
    old = _check_folder(folder, root, overwrite)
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
        try:
            hourly = hourly_load(report.data, root, stock_table)
        except ProfileError as exc:
            raise ReportError(str(exc)) from exc
        reports[stem] = report
        made.append(Page(stem, report.data, hourly))
        say(f"made {report.data['place']['name']}")

    content = {"index.html": pages.home(made), "method.html": pages.method(made)}
    content |= {p.file: pages.place(p, made) for p in made}
    assets = files("microgrid.reports.site") / "assets"
    content |= {name: (assets / name).read_text(encoding="utf-8") for name in ASSETS}
    names = [*content, *(f"data/{stem}{end}" for stem in reports for end in (".md", ".json"))]

    (folder / "data").mkdir(parents=True, exist_ok=True)
    marker = json.dumps({"made_by": MADE_BY, "files": sorted({*names, *old})}, indent=1) + "\n"
    _write(folder / MARKER, marker)  # first, so that a run that is cut short can be repeated
    for name, text in content.items():
        _write(folder / name, text)
    for stem, report in reports.items():
        write_report(report, folder / "data" / f"{stem}.md", root, overwrite=True)
    for name in set(old) - set(names):
        (folder / name).unlink(missing_ok=True)
    _write(folder / MARKER, json.dumps({"made_by": MADE_BY, "files": sorted(names)}, indent=1) + "\n")
    return [folder / name for name in names]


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


def _check_folder(folder: Path, root: Path, overwrite: bool) -> list[str]:
    """Refuse a folder that is not free for a site. Returns the files of the site that is there."""
    if is_inside(root, folder):
        raise ReportError(f"cannot write {folder}: it is inside the data root, which is only read")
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
