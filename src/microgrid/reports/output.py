"""Write a report and its JSON file, without replacing anything that is not an earlier report."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from microgrid.datasets.pathsafety import is_inside
from microgrid.reports.errors import ReportError
from microgrid.reports.stock_report import TITLE, StockReport
from microgrid.stock.output import check_destination


def check_output(path: Path, data_root: Path, *, overwrite: bool = False) -> None:
    """Refuse a name that cannot be written, or that would replace something else than a report."""
    if path.suffix != ".md":
        raise ReportError(f"cannot write {path}: the name must end in .md")
    if is_inside(data_root, path):
        raise ReportError(f"cannot write {path}: it is inside the data root, which is only read")
    beside = path.with_suffix(".json")
    check_destination(beside, overwrite=overwrite)  # its folder, git, and whether it exists
    if os.path.lexists(path) and not overwrite:
        raise ReportError(f"cannot write {path}: it exists already (--force replaces it)")
    for there, start in ((path, f"# {TITLE}: "), (beside, f'"title": "{TITLE}: ')):
        if os.path.lexists(there) and not (there.is_file() and start.encode() in there.read_bytes()[:200]):
            raise ReportError(f"cannot write {there}: what is there is not a stock report; choose another name")


def write_report(report: StockReport, path: Path, data_root: Path, *, overwrite: bool = False) -> tuple[Path, Path]:
    """The Markdown to ``path`` and the data to the .json file of the same name. Returns both paths."""
    check_output(path, data_root, overwrite=overwrite)
    beside = path.with_suffix(".json")
    data = json.dumps(report.data, indent=1, ensure_ascii=False, allow_nan=False) + "\n"
    _write(beside, data)
    _write(path, report.markdown)
    return path, beside


def _write(path: Path, content: str) -> None:
    """Through a temporary file, so that a failed run leaves no half-written report under the final name."""
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as out:
            out.write(content)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
