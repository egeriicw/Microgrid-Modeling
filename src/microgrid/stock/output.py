"""Print a summary, and write it to a file together with where it came from."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any

import pandas as pd

from microgrid.stock.errors import StockError
from microgrid.stock.summary import SAMPLING_ONLY, Summary
from microgrid.stock.table import Provenance

FORMATS = (".csv", ".json")


def format_summary(summary: Summary, provenance: Provenance) -> str:
    """Text for a person: one block for the count, then one per measure."""
    p, m = provenance, summary.method
    lines = [
        f"{p.product} {p.release}, weather {p.weather}, state {p.state}: "
        f"{sum(f.rows for f in p.files):,} rows from {len(p.files)} file(s), {m['models']:,} models",
        f"Weights count {summary.basis}. Imported through {p.profile} version {p.profile_version}, "
        f"ontology version {p.ontology_version}. Range seed {m['seed']}.",
    ]
    t = summary.table
    groups = t[list(summary.by)].agg(" / ".join, axis=1) if summary.by else pd.Series("(all)", index=t.index)
    for measure in (None, *summary.measures):
        block = t[t["measure"].isna() if measure is None else t["measure"] == measure]
        shown: dict[str, Any] = {}
        for unit, rows in block.groupby("unit", sort=False):
            keys = groups[rows.index]
            shown[str(unit)] = pd.Series([_number(v) for v in rows["value"]], index=keys)
            shown["5th to 95th" + " " * len(shown)] = pd.Series([_range(r) for _, r in rows.iterrows()], index=keys)
        first = block.drop_duplicates(list(summary.by)) if summary.by else block.iloc[:1]
        for name in ("rows", "models", "effective_models", "estimated_rows"):
            shown[name.replace("_", " ")] = pd.Series([f"{v:,.0f}" for v in first[name]], index=groups[first.index])
        table = pd.DataFrame(shown).rename_axis(None)
        lines += ["", measure or "count", table.to_string()]
    return "\n".join([*lines, "", *summary.notes])


def _number(v: float) -> str:
    if pd.isna(v):
        return "undefined"
    return f"{v:,.0f}" if abs(v) >= 1000 else f"{v:,.4g}"


def _range(row: pd.Series) -> str:
    if row["range"] != SAMPLING_ONLY:
        return str(row["range"])
    text = f"{_number(row['low'])} to {_number(row['high'])}"
    if row["figure"] == "share_of_count" or not row["value"]:
        return text
    return text + " ({:+.1%}/{:+.1%})".format(*(row[end] / row["value"] - 1 for end in ("low", "high")))


def check_format(path: Path) -> None:
    if path.suffix.lower() not in FORMATS:
        raise StockError(f"cannot write {path}: the name must end in one of {list(FORMATS)}")


def write_summary(summary: Summary, provenance: Provenance, path: Path | str) -> None:
    """Write every figure at full precision. A JSON file holds the provenance beside the figures; a CSV file holds it in
    lines before the header that start with ``#`` (``pandas.read_csv(path, comment="#")`` skips them).
    """
    path = Path(path)
    check_format(path)
    about = {
        "provenance": provenance.to_dict(),
        "basis": summary.basis,
        "by": list(summary.by),
        "measures": list(summary.measures),
        "method": summary.method,
        "notes": list(summary.notes),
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
    """Through a temporary file, so that a failed run leaves no half-written result under the final name."""
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix="." + path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as out:
            out.write(text)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
