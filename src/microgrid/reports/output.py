"""Write a report and its JSON file, without replacing anything that is not an earlier report."""

from __future__ import annotations

import json
import os
from pathlib import Path

from microgrid.datasets.outputs import ALLOW_OPTION, GitState, git_state, replacement
from microgrid.datasets.pathsafety import is_inside
from microgrid.reports.errors import ReportError
from microgrid.reports.stock_report import TITLE, StockReport
from microgrid.stock.output import check_destination


def check_output(path: Path, data_root: Path, *, overwrite: bool = False, allow_in_repository: bool = False) -> None:
    """Refuse a name that cannot be written, or that would replace something else than a report.

    ``allow_in_repository`` lets the report be in a git repository, but it never replaces a file that git tracks.
    """
    if path.suffix != ".md":
        raise ReportError(f"cannot write {path}: the name must end in .md")
    if is_inside(data_root, path):
        raise ReportError(f"cannot write {path}: it is inside the data root, which is only read")
    beside = path.with_suffix(".json")
    if path.parent.is_dir():
        for file in (path, beside):
            _check_git(file, allow_in_repository)
    check_destination(beside, overwrite=overwrite, allow_in_repository=True)  # its folder, and whether it exists
    if os.path.lexists(path) and not overwrite:
        raise ReportError(f"cannot write {path}: it exists already (--force replaces it)")
    for there, start in ((path, f"# {TITLE}: "), (beside, f'"title": "{TITLE}: ')):
        if os.path.lexists(there) and not (there.is_file() and start.encode() in there.read_bytes()[:200]):
            raise ReportError(f"cannot write {there}: what is there is not a stock report; choose another name")


def _check_git(path: Path, allow: bool) -> None:
    state = git_state(path.parent.resolve() / path.name)
    if state in (GitState.TRACKED, GitState.UNKNOWN):
        raise ReportError(f"cannot write {path}: it is a file that git keeps, or git cannot say; choose another name")
    if state is GitState.UNTRACKED and not allow:
        raise ReportError(
            f"cannot write {path}: it is in a git repository, where it could be committed by accident; choose a folder "
            f"outside it, or give {ALLOW_OPTION}"
        )


def write_report(
    report: StockReport, path: Path, data_root: Path, *, overwrite: bool = False, allow_in_repository: bool = False
) -> tuple[Path, Path]:
    """The Markdown to ``path`` and the data to the .json file of the same name. Returns both paths."""
    check_output(path, data_root, overwrite=overwrite, allow_in_repository=allow_in_repository)
    beside = path.with_suffix(".json")
    data = json.dumps(report.data, indent=1, ensure_ascii=False, allow_nan=False) + "\n"
    for file, content in ((beside, data), (path, report.markdown)):
        with replacement(file) as out:
            out.write(content.encode("utf-8"))
    return path, beside
