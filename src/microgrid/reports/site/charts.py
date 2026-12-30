"""Charts as inline SVG. They draw figures that are given; none is worked out here except the marks on an axis.

Positions along the x axis are percentages, so a chart fits any width while its text keeps its size.
"""

from __future__ import annotations

import math
from collections.abc import Sequence
from dataclasses import dataclass
from html import escape
from typing import Any

from microgrid.reports.site.html import Cell, figure, shown, table

# (unit shown, unit of the value) -> how many of the latter make one of the former. Any other pair is refused.
_DIVISOR = {("GWh", "kWh"): 1e6, ("million ft2", "ft2"): 1e6}
RANGE_LEGEND = "Line across the end of a bar: the range, for sampling only. It is not the accuracy of the figure."
NO_RANGE_LEGEND = "A bar without that line has no range, or was fixed in advance by NREL: see its mark."
_ONE_LINE = 34  # characters of a name and its figure that fit beside each other on a phone


@dataclass(frozen=True)
class Line:
    name: str
    kind: str  # the class that styles it: homes, commercial or together
    values: Sequence[float]
    texts: Sequence[str]  # the same as shown in the table
    mark: str = ""  # of a data warning about the figures, such as " [warning 1]"


def ticks(top: float, about: int = 4) -> list[float]:
    """Round numbers from zero to the first at or above ``top``."""
    if not top > 0:
        return [0.0, 1.0]
    rough = top / about
    size = 10.0 ** math.floor(math.log10(rough))
    step = next(m * size for m in (1, 2, 2.5, 5, 10) if m * size >= rough * (1 - 1e-9))
    return [i * step for i in range(math.ceil(top / step - 1e-9) + 1)]


def warned(series: Sequence[Line]) -> str:
    """Which of the series are under a data warning, with their marks. Empty if none is."""
    named: dict[str, list[str]] = {}
    for s in series:
        if s.mark:
            named.setdefault(s.mark, []).append(s.name)
    return "; ".join(f"{' and '.join(names)}:{mark}" for mark, names in named.items())


def _divisor(cell: dict[str, Any]) -> float:
    if cell["unit"] == "%":
        return 0.01
    if cell["unit"] == cell["unit_of_value"]:
        return 1.0
    return _DIVISOR[cell["unit"], cell["unit_of_value"]]


def bars(title: str, axis: str, kind: str, rows: Sequence[tuple[str, Cell]], *, order: bool = True) -> str:
    """One bar for each figure cell, the longest first if ``order``, with its range as a line across the end."""
    drawn = [(name, cell) for name, cell in rows if isinstance(cell, dict) and cell["value"] is not None]
    if order:
        drawn.sort(key=lambda row: -row[1]["value"])
    if not drawn:
        return ""
    unit = _divisor(drawn[0][1])
    marks = ticks(max(max(c["value"], c["high"] or 0) for _, c in drawn) / unit)
    top = marks[-1]
    two = any(len(name) + len(shown(cell)) > _ONE_LINE for name, cell in drawn)
    high = 56 if two else 40
    bottom = high * len(drawn) + 4
    out = [_grid(t / top, bottom) + _x_label(t / top, bottom, _number(t)) for t in marks]
    whiskers = False
    for i, (name, cell) in enumerate(drawn):
        y = i * high + 14
        text = escape(shown(cell))
        name = escape(name)
        out.append(f'<text class="name" x="0" y="{y}">{name}</text>')
        out.append(
            f'<text class="value" x="0" y="{y + 16}">{text}</text>'
            if two
            else f'<text class="value" x="100%" y="{y}" text-anchor="end">{text}</text>'
        )
        y += 22 if two else 6
        out.append(
            f'<rect class="bar {kind}" x="0" y="{y}" width="{_percent(cell["value"] / unit / top)}" height="12">'
            f"<title>{name}: {text}</title></rect>"
        )
        low, up = cell["low"], cell["high"]
        if low is not None and up is not None and up > low:
            whiskers = True
            left, right = _percent(low / unit / top), _percent(up / unit / top)
            out.append(f'<line class="whisker" x1="{left}" x2="{right}" y1="{y + 6}" y2="{y + 6}"/>')
            out += [f'<line class="whisker" x1="{x}" x2="{x}" y1="{y + 2}" y2="{y + 10}"/>' for x in (left, right)]
    legend = ""
    if whiskers:
        plain = any(c["low"] is None or c["low"] == c["high"] for _, c in drawn)
        words = RANGE_LEGEND + (f" {NO_RANGE_LEGEND}" if plain else "")
        legend = f'<p class="legend"><span class="key whisker-key"></span>{escape(words)}</p>'
    svg = _svg(f"Bar chart. {title}. The figures are in the table below it.", bottom + 40, "".join(out), axis)
    data = table(title, ["", axis], drawn, caption=False)
    return _chart(title, legend + f'<div class="plot flat">{svg}</div>', data)


def lines(
    title: str,
    y_axis: str,
    x_axis: str,
    series: Sequence[Line],
    x_labels: Sequence[str],
    x_marks: Sequence[int],
    *,
    top: float | None = None,
    row_names: str = "",
    places: Sequence[float] | None = None,
    data: str | None = None,
    note: str = "",
    wide: bool = False,
) -> str:
    """Lines over the same points. ``x_labels`` name the points, ``x_marks`` are those named on the axis. ``places``:
    where the points are, from 0 to 1 (default evenly spread). ``data``: a table to show in place of the points' own."""
    n, height, above = len(x_labels), 220, 24
    marks = ticks(max(max(s.values) for s in series) if top is None else top)
    ceiling = marks[-1]
    at = list(places) if places is not None else [(i + 0.5) / n for i in range(n)]
    out = []
    for t in marks:
        y = _round(above + height * (1 - t / ceiling))
        out.append(f'<line class="grid" x1="0" x2="100%" y1="{y}" y2="{y}"/>')
        out.append(f'<text class="tick" x="-8" y="{_round(float(y) + 4)}" text-anchor="end">{_number(t)}</text>')
    out += [_x_label(at[i], above + height, x_labels[i]) for i in x_marks]
    paths = []
    for s in series:
        points = " ".join(
            f"{_round(1000 * x)},{_round(height * (1 - v / ceiling))}" for x, v in zip(at, s.values, strict=True)
        )
        paths.append(f'<polyline class="line {s.kind}" points="{points}"/>')
    out.append(
        f'<svg x="0" y="{above}" width="100%" height="{height}" viewBox="0 0 1000 {height}" '
        f'preserveAspectRatio="none">{"".join(paths)}</svg>'
    )
    if data is None:
        for i, name in enumerate(x_labels):
            said = "; ".join(f"{s.name} {s.texts[i]}{s.mark}" for s in series)
            out.append(
                f'<rect class="hover" x="{_percent(i / n)}" y="{above}" width="{_percent(1 / n)}" height="{height}">'
                f"<title>{escape(name)}: {escape(said)}</title></rect>"
            )
        rows = [[name, *(s.texts[i] for s in series)] for i, name in enumerate(x_labels)]
        data = table(
            f"{title}, {y_axis}", [row_names, *(s.name for s in series)], rows, caption=False, warned=warned(series)
        )
    out.append(f'<text class="axis" x="-52" y="12">{escape(y_axis)}</text>')
    svg = _svg(
        f"Line chart. {title}.{_said(series)} The figures are in the table below it.",
        above + height + 40,
        "".join(out),
        x_axis,
    )
    extra = f'<p class="note">{escape(note)}</p>' if note else ""
    return _chart(
        title,
        _legend(series) + _pointer(series) + f'<div class="plot">{svg}</div>' + extra,
        data,
        " wide" if wide else "",
    )


def columns(title: str, y_axis: str, series: Sequence[Line], x_labels: Sequence[str], total: Line) -> str:
    """Stacked columns: ``series`` from the bottom up. ``total`` is named above its highest column and in the table."""
    n, height, above = len(x_labels), 220, 40
    marks = ticks(max(total.values))
    ceiling = marks[-1]
    out = []
    for t in marks:
        y = _round(above + height * (1 - t / ceiling))
        out.append(f'<line class="grid" x1="0" x2="100%" y1="{y}" y2="{y}"/>')
        out.append(f'<text class="tick" x="-8" y="{_round(float(y) + 4)}" text-anchor="end">{_number(t)}</text>')
    for i, name in enumerate(x_labels):
        base = float(above + height)
        for k, s in enumerate(series):
            tall = height * s.values[i] / ceiling
            gap = 2 if k else 0  # of background between two parts of a column
            out.append(
                f'<rect class="bar {s.kind}" x="{_percent((i + 0.18) / n)}" y="{_round(base - tall)}" '
                f'width="{_percent(0.64 / n)}" height="{_round(max(tall - gap, 0))}">'
                f"<title>{escape(name)}: {escape(s.name)} {escape(s.texts[i] + s.mark)}</title></rect>"
            )
            base -= tall
        out.append(_x_label((i + 0.5) / n, above + height, name[:3], "tick month"))
    best = max(range(n), key=lambda i: total.values[i])
    y = _round(above + height * (1 - total.values[best] / ceiling) - 6)
    middle = (best + 0.5) / n
    x, anchor = (0.0, "start") if middle < 0.2 else (1.0, "end") if middle > 0.8 else (middle, "middle")
    text = escape(total.texts[best] + total.mark)
    out.append(f'<text class="value" x="{_percent(x)}" y="{y}" text-anchor="{anchor}">{text}</text>')
    out.append(f'<text class="axis" x="-52" y="12">{escape(y_axis)}</text>')
    every = [*series, total]
    label = f"Column chart. {title}.{_said(every)} The figures are in the table below it."
    svg = _svg(label, above + height + 40, "".join(out), "")
    rows = [[name, *(s.texts[i] for s in every)] for i, name in enumerate(x_labels)]
    data = table(f"{title}, {y_axis}", ["Month", *(s.name for s in every)], rows, caption=False, warned=warned(every))
    return _chart(title, _legend(series, "box") + _pointer(every) + f'<div class="plot">{svg}</div>', data)


def _chart(title: str, inside: str, data: str, kind: str = "") -> str:
    return (
        f'<figure class="chart{kind}"><figcaption>{escape(title)}</figcaption>{inside}'
        f"<details><summary>Show the figures as a table</summary>{data}</details></figure>"
    )


def _said(series: Sequence[Line]) -> str:
    return f" {words}." if (words := warned(series)) else ""


def _pointer(series: Sequence[Line]) -> str:
    return f'<p class="warned">{figure(words)}</p>' if (words := warned(series)) else ""


def _svg(label: str, height: int, inside: str, x_axis: str) -> str:
    named = f'<text class="axis" x="100%" y="{height - 4}" text-anchor="end">{escape(x_axis)}</text>' if x_axis else ""
    return f'<svg role="img" aria-label="{escape(label)}" width="100%" height="{height}">{inside}{named}</svg>'


def _legend(series: Sequence[Line], shape: str = "stroke") -> str:
    keys = "".join(f'<span><i class="key {shape} {s.kind}"></i>{escape(s.name)}</span>' for s in series)
    return f'<p class="legend">{keys}</p>'


def _grid(share: float, bottom: int) -> str:
    x = _percent(share)
    return f'<line class="grid" x1="{x}" x2="{x}" y1="0" y2="{bottom}"/>'


def _x_label(share: float, bottom: float, words: str, kind: str = "tick") -> str:
    anchor = "start" if share < 0.02 else "end" if share > 0.98 else "middle"
    return f'<text class="{kind}" x="{_percent(share)}" y="{bottom + 16}" text-anchor="{anchor}">{escape(words)}</text>'


def _percent(share: float) -> str:
    return f"{_round(100 * share)}%"


def _round(value: float) -> str:
    return f"{value:.2f}".rstrip("0").rstrip(".")


def _number(value: float) -> str:
    return f"{value:,.10g}"
