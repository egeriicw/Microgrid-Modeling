"""How one figure of a summary is shown: rounding, units, its range and its marks.

A figure cell is a dictionary, ready for JSON: ``text`` as shown; ``value``, ``low`` and ``high`` at full precision in
``unit_of_value``; ``unit``, the one it is shown in; and ``source``, which says which figure of which summary it is.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from typing import Any

import pandas as pd

from microgrid.reference.data_warnings import PER_BUILDING, PER_FLOOR_AREA
from microgrid.stock import Summary
from microgrid.stock.output import fixed_by_allocation, no_range_reason, too_narrow_reason
from microgrid.stock.summary import SAMPLING_ONLY, SHARES

ROUNDING_RULE = (
    "Figures are rounded to three significant digits, or to fewer where the range is wide: the last digit shown is "
    "never finer than the second digit of the range's width. A figure without a range is rounded to two. Census "
    "counts, NREL's count of homes, and numbers of rows and models are whole numbers. The ratio of the two home counts "
    "has three digits. The JSON file beside this report has every figure unrounded."
)
# (unit in the summary, whether the figure is a total) -> (unit shown, how many of the former make one of the latter)
_SHOWN: dict[tuple[str, bool], tuple[str, float]] = {
    ("kWh", True): ("GWh", 1e6),
    ("ft2", True): ("million ft2", 1e6),
}
NO_RANGE, FEW_MODELS, TOO_NARROW = "no range", "few models", "too narrow"
FIXED = "fixed"


def round_together(value: float, *ends: float, digits: int = 3) -> tuple[str, ...]:
    """A value and the ends of its range as text, all to the same decimal place (see ``ROUNDING_RULE``)."""
    places = []
    if value:
        places.append(math.floor(math.log10(abs(value))) + 1 - digits)
    if ends and (width := max(ends) - min(ends)) > 0:
        places.append(math.floor(math.log10(width)) - 1)
    if not places:
        return tuple("0" for _ in (value, *ends))
    place = max(places)
    if value:  # a value is never rounded away
        place = min(place, math.floor(math.log10(abs(value))))
    return tuple(f"{round(x, -place) + 0.0:,.{max(0, -place)}f}" for x in (value, *ends))


def figure_cell(
    summary: Summary,
    part: str,
    figure: str,
    measure: str | None,
    group: str | None = None,
    factor: float | None = None,
    words: str = "",
) -> dict[str, Any]:
    """One figure of ``summary``. ``part`` names the summary's half of the report. ``factor`` multiplies it. ``words``
    are shown after the figure and before its marks."""
    row = _find(summary, figure, measure, group)
    by = summary.by[0] if summary.by else None
    source = {"part": part, "by": by, "group": group, "figure": figure, "measure": measure}
    values = {k: None if pd.isna(row[k]) else float(row[k]) for k in ("value", "low", "high")}
    if factor is not None:
        values = {k: None if v is None else v * factor for k, v in values.items()}
    unit, divisor = _SHOWN.get((str(row["unit"]), figure == "total"), (str(row["unit"]), 1.0))
    if figure in SHARES:
        unit, divisor = "%", 0.01
    whole = group is None or group == _whole(summary)
    marks = [] if figure in SHARES and whole else _marks(row, summary)
    cell: dict[str, Any] = {
        "text": _text(values, unit, divisor, _is_fixed(row, summary), [m["kind"] for m in marks], words),
        **values,
        "unit_of_value": str(row["unit"]),
        "unit": unit,
        "marks": marks,
        "source": source,
    }
    if figure in SHARES and whole:
        cell["text"] = "100%"
    if factor is not None:
        cell["scaled_by"] = factor
    return cell


def measures_behind(figure: str, measure: str | None) -> set[str]:
    """The measures that a figure is worked out from, as the register of data warnings names them."""
    if figure in ("count", "share_of_count"):
        return {"weight"}
    assert measure is not None
    own = "annual_energy" if measure.startswith("annual_energy.all_fuels.") else measure  # the sum of every fuel
    return {own} | {"mean": {"weight"}, "per_floor_area": {"floor_area"}}.get(figure, set())


def ratio_of(figure: str) -> str | None:
    """Which ratio a figure is, as the register of data warnings names them; None if it is not one."""
    return {"mean": PER_BUILDING, "per_floor_area": PER_FLOOR_AREA}.get(figure)


def mark_warnings(cell: dict[str, Any], numbers: Sequence[int]) -> dict[str, Any]:
    """The cell with a mark that points to the data warnings of those numbers in section 2."""
    if not numbers:
        return cell
    return cell | {"text": f"{cell['text']} [{warning_words(numbers)}]", "data_warnings": list(numbers)}


def warning_words(numbers: Sequence[int]) -> str:
    return f"warning{'s' if len(numbers) > 1 else ''} {', '.join(map(str, numbers))}"


def models_in(summary: Summary, group: str | None = None) -> int:
    return int(_find(summary, "count", None, group)["models"])


def _find(summary: Summary, figure: str, measure: str | None, group: str | None) -> pd.Series:
    t = summary.table
    keep = t["figure"] == figure
    keep &= t["measure"].isna() if measure is None else t["measure"] == measure
    if summary.by:
        keep &= t[summary.by[0]] == group
    found = t[keep]
    if len(found) != 1:
        raise AssertionError(f"{len(found)} figures for {figure}, {measure}, {group}; expected one")
    return found.iloc[0]


def _whole(summary: Summary) -> str | None:
    return str(summary.table[summary.by[0]].iloc[-1]) if summary.by else None


def _marks(row: pd.Series, summary: Summary) -> list[dict[str, str]]:
    """Why the range is withheld, or marked, in the words of ``microgrid.stock.format_summary``."""
    marks = []
    if row["range"] != SAMPLING_ONLY:
        marks.append({"kind": NO_RANGE, "reason": no_range_reason(row, summary.method)})
    if row["carried_by_few_models"]:
        marks.append({"kind": FEW_MODELS, "reason": "carried by few models"})
    if row["range_too_narrow"]:
        marks.append({"kind": TOO_NARROW, "reason": too_narrow_reason(row)})
    return marks


def _is_fixed(row: pd.Series, summary: Summary) -> bool:
    """Whether NREL set this figure in advance, by the same test as ``microgrid.stock.format_summary``."""
    if row["low"] != row["high"] or row["range_too_narrow"]:  # also where there is no range
        return False
    if row["figure"] == "count":
        return True
    return "held_fixed" in summary.method and fixed_by_allocation(row)


def _text(values: dict[str, float | None], unit: str, divisor: float, fixed: bool, kinds: list[str], words: str) -> str:
    value, low, high = (values[k] for k in ("value", "low", "high"))
    if value is None:
        return "undefined"
    sign = "%" if unit == "%" else ""
    if low is None or high is None:
        # "no range" says enough; section 6 has the rest.
        return f"{round_together(value / divisor, digits=2)[0]}{sign} (no range){words}"
    elif fixed:
        text = f"{round_together(value / divisor)[0]}{sign} (fixed)"
    else:
        shown = [x + sign for x in round_together(value / divisor, low / divisor, high / divisor)]
        text = "{} ({} to {})".format(*shown)
    return text + words + "".join(f" [{k}]" for k in kinds)
