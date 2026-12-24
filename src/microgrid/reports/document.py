"""A report as sections of blocks, and the Markdown made from them.

A section is ``{"title", "blocks"}``. A block is one of::

    {"type": "text", "text"}
    {"type": "list", "items"}
    {"type": "table", "title", "columns", "rows", "notes"}

A table's cells are texts or figure cells (``figures.py``). Everything the Markdown shows is in these blocks.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from typing import Any

Block = dict[str, Any]


def text(value: str) -> Block:
    return {"type": "text", "text": value}


def bullets(items: Sequence[str]) -> Block:
    return {"type": "list", "items": list(items)}


def table(title: str, columns: Sequence[str], rows: Sequence[Sequence[Any]], notes: Sequence[str] = ()) -> Block:
    return {"type": "table", "title": title, "columns": list(columns), "rows": [list(r) for r in rows]} | {
        "notes": list(notes)
    }


def render(title: str, sections: Sequence[dict[str, Any]]) -> str:
    parts = [f"# {escape(title)}"]
    for section in sections:
        parts.append(f"## {section['title']}")
        parts += [_block(b) for b in section["blocks"]]
    return "\n\n".join(parts) + "\n"


def escape(value: str) -> str:
    """Text on one line, in which nothing is read as Markdown or HTML."""
    return re.sub(r"([\\<|*\[\]`])", r"\\\1", " ".join(value.split()))


def _block(block: Block) -> str:
    if block["type"] == "text":
        return escape(block["text"])
    if block["type"] == "list":
        return "\n".join(f"- {escape(item)}" for item in block["items"])
    rows = [block["columns"], *block["rows"]]
    lines = ["| " + " | ".join(escape(c["text"] if isinstance(c, dict) else str(c)) for c in r) + " |" for r in rows]
    lines.insert(1, "|" + "---|" * len(block["columns"]))
    return "\n\n".join([f"**{escape(block['title'])}**", "\n".join(lines), *map(escape, block["notes"])])
