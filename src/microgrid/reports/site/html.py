"""Pieces of HTML: escaped text, figures with their marks, and tables."""

from __future__ import annotations

import re
from collections.abc import Sequence
from html import escape
from typing import Any

# The marks of a figure (reports/figures.py) and the ids of their entries in the key of the page.
MARK_IDS = {
    "(no range)": "mark-no-range",
    "(fixed)": "mark-fixed",
    "[few models]": "mark-few-models",
    "[too narrow]": "mark-too-narrow",
    "[state warning]": "mark-state-warning",
}
_MARK = re.compile(r"\[warnings? ([0-9, ]+)\]|" + "|".join(map(re.escape, MARK_IDS)))
# "section 6" of this report, but not "docs/x.md, section 8"
_SECTION = re.compile(r"(?<!, )\bsection ([1-7])\b")
Cell = dict[str, Any] | str


def paragraph(value: str) -> str:
    kind = ' class="caution"' if value.startswith("CAUTION") else ""
    return f"<p{kind}>{prose(value)}</p>"


def prose(value: str) -> str:
    """Escaped text, in which a section of this report is a link to it."""
    return _SECTION.sub(r'<a href="#section-\1">section \1</a>', escape(" ".join(value.split())))


def shown(cell: Cell) -> str:
    """The text of a cell as the report has it."""
    return str(cell["text"]) if isinstance(cell, dict) else str(cell)


def figure(cell: Cell, page: str = "") -> str:
    """The text of a cell, with its marks as buttons that explain them. The text itself is not changed. ``page``: where
    the warnings are, if on another page."""
    text, out, end = shown(cell), [], 0
    reasons = {m["kind"]: m["reason"] for m in cell.get("marks", ())} if isinstance(cell, dict) else {}
    for found in _MARK.finditer(text):
        out.append(escape(text[end : found.start()]))
        end = found.end()
        if found[1]:
            numbers = found[1].split(", ")
            ids = " ".join(f"warning-{n}" for n in numbers)
            out.append(f'<a class="mark warn" href="{page}#warning-{numbers[0]}" data-tip="{ids}">{found[0]}</a>')
        else:
            tip = MARK_IDS[found[0]]
            kind = found[0].strip("()[]")
            why = reasons.get(kind, "").removeprefix(f"{kind}: ") if kind != "few models" else ""  # adds nothing there
            extra = f' data-why="{escape(why)}"' if why else ""
            out.append(f'<button type="button" class="mark" data-tip="{tip}"{extra}>{found[0]}</button>')
    return "".join(out) + escape(text[end:])


def _cell(cell: Cell) -> str:
    return f'<td class="figure">{figure(cell)}</td>' if isinstance(cell, dict) else f"<td>{figure(cell)}</td>"


def table(
    title: str, columns: Sequence[str], rows: Sequence[Sequence[Cell]], *, caption: bool = True, warned: str = ""
) -> str:
    """A table that scrolls sideways in its own box where the screen is too narrow. ``warned``: which columns are under
    a data warning, with its mark, where the title is not shown."""
    head = "".join(f'<th scope="col">{escape(c)}</th>' if c else "<td></td>" for c in columns)
    body = "".join(
        f'<tr><th scope="row">{figure(row[0])}</th>' + "".join(map(_cell, row[1:])) + "</tr>" for row in rows
    )
    named = f"<caption>{escape(title)}</caption>" if caption else ""
    if warned:
        named = f'<caption class="warned">{figure(warned)}</caption>'
    return (
        f'<div class="scroll" role="region" tabindex="0" aria-label="{escape(title)}"><table>{named}'
        f"<thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>"
    )


def bullets(items: Sequence[str]) -> str:
    return "<ul>" + "".join(f"<li>{prose(item)}</li>" for item in items) + "</ul>"


def block(content: dict[str, Any]) -> str:
    """One block of a report (reports/document.py)."""
    if content["type"] == "text":
        return paragraph(content["text"])
    if content["type"] == "list":
        return bullets(content["items"])
    notes = "".join(f'<p class="note">{prose(n)}</p>' for n in content["notes"])
    return table(content["title"], content["columns"], content["rows"]) + notes
