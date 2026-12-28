"""Print a summary, and write it to a file together with where it came from."""

from __future__ import annotations

import json
import os
import subprocess
import tempfile
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pandas as pd

from microgrid.stock.design import SAMPLE_DESIGNS
from microgrid.stock.errors import StockError
from microgrid.stock.marks import KnownProblem, warning_line, warning_mark, warnings_on
from microgrid.stock.summary import LEFT_OUT, SAMPLING_ONLY, SHARES, TOO_FEW, TOTAL, UNDEFINED, Summary
from microgrid.stock.table import Provenance

FORMATS = (".csv", ".json")
MODELLED = "These figures are modelled, not metered: NREL simulated example buildings. None is a reading from a meter."
WARNED = (
    "Warnings about the data. A figure marked with a warning's number has that problem, or part of what it covers has."
)
NO_WARNING = "No warning is on file for this data. That does not mean that the data has no problems."


def format_summary(summary: Summary, provenance: Provenance, problems: Sequence[KnownProblem] | None = None) -> str:
    """Text for a person: one block per figure.

    ``problems``: what is known to be wrong with the data of this state or place. Those that touch a figure shown are
    printed first, and the figures are marked. None if nobody looked; the text then says nothing about them.
    """
    p, m, t = provenance, summary.method, summary.table
    whole = sum(f.rows for f in p.files)
    used = f"{m['rows']:,} of {whole:,} rows" if m["rows"] != whole and p.files else f"{m['rows']:,} rows"
    lines = [
        f"{p.product} {p.release}, weather {p.weather}, state {p.state}: "
        f"{used} from {len(p.files)} file(s), {m['models']:,} models",
        *(f"Filter: {f}" for f in _filters(summary, p)),
        f"Weights count {summary.basis}. Imported through {p.profile} version {p.profile_version}, "
        f"ontology version {p.ontology_version}. Range seed {m['seed']}.",
        MODELLED,
    ]
    groups = t[list(summary.by)].agg(" / ".join, axis=1) if summary.by else pd.Series(TOTAL, index=t.index)
    everything = " / ".join([TOTAL] * max(1, len(summary.by)))
    marks = [""] * len(t)
    if problems is not None:
        wholes = [name == everything for name in groups]
        touched = [_touching(row, summary, w, problems) for w, (_, row) in zip(wholes, t.iterrows(), strict=True)]
        numbers = {i: n for n, i in enumerate(sorted({i for found in touched for i in found}), 1)}
        marks = [warning_mark([numbers[i] for i in found]) for found in touched]
        lines += ["", WARNED, *(warning_line(n, problems[i]) for i, n in numbers.items())] if numbers else [NO_WARNING]
    mark_of = pd.Series(marks, index=t.index, dtype=object)
    for _, block in t.groupby([t["measure"].fillna(""), "figure"], sort=False):
        first = block.iloc[0]
        names = list(groups[block.index])
        ranges = [_range(row, m, name == everything) for name, (_, row) in zip(names, block.iterrows(), strict=True)]
        carrying = [
            f"{n:,.0f}" + " (carried by few models)" * few
            for n, few in zip(block["effective_models"], block["carried_by_few_models"].astype(bool), strict=True)
        ]
        shown = pd.DataFrame(
            {
                first["unit"]: _marked([_number(v) for v in block["value"]], list(mark_of[block.index])),
                "range (sampling only)": ranges,
                "models": [f"{n:,}" for n in block["models"]],
                "models carrying the figure": carrying,
                "rows with filled-in values": [f"{n:,}" for n in block["estimated_rows"]],
            },
            index=names,
        )
        title = first["figure"].replace("_", " ")
        lines += ["", title if first["figure"] in ("count", "share_of_count") else f"{first['measure']}: {title}"]
        lines.append(shown.to_string())
    return "\n".join([*lines, "", *_notes(summary, provenance)])


def _touching(row: pd.Series, summary: Summary, whole: bool, problems: Sequence[KnownProblem]) -> list[int]:
    """The positions of the problems that touch a figure."""
    if row["figure"] in SHARES and whole:
        return []  # always 1
    measure = None if pd.isna(row["measure"]) else str(row["measure"])
    groups = {c: str(row[c]) for c in summary.by}
    return warnings_on(list(enumerate(problems)), groups, str(row["figure"]), measure)


def _marked(numbers: list[str], marks: list[str]) -> list[str]:
    """Each number with its mark. The column is set flush right, so numbers without one are padded to stay in line."""
    width = max(map(len, marks))
    return [number + mark.ljust(width) for number, mark in zip(numbers, marks, strict=True)]


def _filters(summary: Summary, provenance: Provenance) -> tuple[str, ...]:
    return provenance.filters if summary.filters is None else summary.filters


def _notes(summary: Summary, provenance: Provenance) -> list[str]:
    notes = [*summary.notes, *provenance.notes()]
    whole = sum(f.rows for f in provenance.files)
    if provenance.files and summary.method["rows"] != whole and not _filters(summary, provenance):
        notes.insert(
            0,
            f"{summary.method['rows']:,} rows were summarised but the files have {whole:,}, and the reason was not "
            "recorded. These are not figures for the whole state."
            + (
                " The ranges may be too narrow, because it is not known which models could have been drawn."
                * SAMPLE_DESIGNS[provenance.product].floor_area_allocated
            ),
        )
    return notes


def _number(v: float) -> str:
    if pd.isna(v):
        return "undefined"
    return f"{v:,.0f}" if abs(v) >= 1000 else f"{v:,.4g}"


def _range(row: pd.Series, method: dict[str, Any], whole: bool) -> str:
    if row["figure"] in SHARES and whole:
        return ""  # always 1
    if row["range"] != SAMPLING_ONLY:
        return no_range_reason(row, method)
    text = _ends(row, "held_fixed" in method)
    if row["range_too_narrow"]:
        text += f"; {too_narrow_reason(row)}"
    return text


def no_range_reason(row: pd.Series, method: dict[str, Any]) -> str:
    """Why a figure has no range, in words."""
    if row["range"] == TOO_FEW:
        return f"no range: fewer than {method['min_models']} models"
    return "no range: it cannot be worked out in every repeat" if row["range"] == UNDEFINED else str(row["range"])


def too_narrow_reason(row: pd.Series) -> str:
    """Why a figure is marked ``range_too_narrow``, in words."""
    share = row["single_model_share"]
    return f"too narrow: about {share:.0%} of its variation is missing (groups of {max(LEFT_OUT)} models or fewer)"


def fixed_by_allocation(row: pd.Series) -> bool:
    """Whether this is a floor area, or a share of it, that NREL set in advance, given that floor area is held."""
    return row["figure"] in ("total", "share_of_total") and row["measure"] == "floor_area" and row["low"] == row["high"]


def _ends(row: pd.Series, allocated: bool) -> str:
    if row["low"] == row["high"] and not row["range_too_narrow"]:
        if allocated and (row["figure"] == "count" or fixed_by_allocation(row)):
            return "fixed by NREL's allocation (no sampling range)"
        if not allocated and row["figure"] == "count":
            return "fixed by NREL's weights (no sampling range)"
    text = f"{_number(row['low'])} to {_number(row['high'])}"
    value = row["value"]
    if row["figure"] in SHARES or not value:
        return text
    # Against the size of the figure, so that the low end of a negative one is still marked as lower.
    return text + " ({:+.1%}/{:+.1%})".format(*((row[end] - value) / abs(value) for end in ("low", "high")))


def check_destination(path: Path, *, overwrite: bool = False, formats: tuple[str, ...] = FORMATS) -> None:
    """Refuse a name that cannot be written, or that would replace something."""
    if path.suffix.lower() not in formats:
        raise StockError(f"cannot write {path}: the name must end in one of {list(formats)}")
    if not path.parent.is_dir():
        raise StockError(f"cannot write {path}: its folder does not exist")
    if _in_git(path):
        raise StockError(f"cannot write {path}: it is a file that git keeps, or git cannot say; choose another name")
    if os.path.lexists(path) and not overwrite:
        raise StockError(f"cannot write {path}: it exists already (--force replaces it)")


def _in_git(path: Path) -> bool:
    """Whether git tracks this file. Yes also where the folder is in a git work tree and git gives no answer."""
    folder = path.parent.resolve()
    if not any((p / ".git").exists() for p in (folder, *folder.parents)):
        return False
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}  # which could name another repository
    command = ["git", "-C", str(folder), "--literal-pathspecs", "ls-files", "--error-unmatch", "--", path.name]
    try:
        return subprocess.run(command, capture_output=True, check=False, env=env).returncode != 1  # 1: not tracked
    except OSError:
        return True


def write_summary(summary: Summary, provenance: Provenance, path: Path | str, *, overwrite: bool = False) -> None:
    """Write every figure at full precision. A JSON file holds the provenance beside the figures; a CSV file holds it in
    lines before the header that start with ``#`` (``pandas.read_csv(path, comment="#")`` skips them).

    An existing file is replaced only with ``overwrite``, and one that git tracks never.
    """
    path = Path(path)
    check_destination(path, overwrite=overwrite)
    about = {
        "provenance": provenance.to_dict(),
        "filters": list(_filters(summary, provenance)),
        "basis": summary.basis,
        "by": list(summary.by),
        "measures": list(summary.measures),
        "method": summary.method,
        "notes": _notes(summary, provenance),
    }
    if path.suffix.lower() == ".json":
        rows = summary.table.astype(object)
        figures = rows.where(rows.notna(), None).to_dict(orient="records")
        text = json.dumps(about | {"figures": figures}, indent=1, allow_nan=False) + "\n"
    else:
        head = [f"# {key}: {json.dumps(value)}" for key, value in about.items()]
        text = "\n".join(head) + "\n" + summary.table.to_csv(index=False, lineterminator="\n")
    _write(path, text)


def _write(path: Path, text: str) -> None:
    replace_file(path, lambda tmp: tmp.write_text(text, encoding="utf-8", newline=""))


def replace_file(path: Path, write: Callable[[Path], object]) -> None:
    """Through a temporary file, so that a failed run leaves no half-written result under the final name."""
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix="." + path.name + ".", suffix=".tmp")
    try:
        os.close(fd)
        write(Path(tmp))
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
