"""Reading a hand-written YAML file strictly: anything unexpected is refused, with a message saying where."""

from __future__ import annotations

import re
import reprlib
from pathlib import Path
from typing import Any

import yaml

from microgrid.reference.errors import ReferenceDataError
from microgrid.reference.files import need

_LONGEST = 200  # characters of a refused value in a message
_brief = reprlib.Repr()
_brief.maxlevel, _brief.maxstring, _brief.maxother = 3, _LONGEST, _LONGEST
_ID = re.compile(r"[a-z0-9][a-z0-9_-]*")


def shorten(raw: Any) -> str:
    """A refused value for a message. Never written out in full first: a small file can hold one of any size."""
    words = _brief.repr(raw)
    return words if len(words) <= _LONGEST else f"{words[:_LONGEST]}..."


class _Loader(yaml.SafeLoader):
    """SafeLoader that refuses a key written twice, which plain YAML settles silently by keeping the last."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> dict[Any, Any]:
        keys = [key for key, _ in node.value if isinstance(key, yaml.ScalarNode)]
        for i, key in enumerate(keys):
            if key.value in {k.value for k in keys[:i]}:
                raise ReferenceDataError(f"{shorten(key.value)} is written twice{key.start_mark}")
        return super().construct_mapping(node, deep)


def read_entries(path: Path, version: int, entries: str) -> list[Any]:
    """The list under ``entries`` in a file that holds only ``version`` and that list."""
    try:
        doc = yaml.load(need(path).read_text(encoding="utf-8"), Loader=_Loader)
    except (yaml.YAMLError, UnicodeDecodeError) as error:
        raise ReferenceDataError(f"{path}: not a readable YAML file: {error}") from error
    doc = mapping(doc, str(path), ("version", entries))
    if doc["version"] != version:
        raise ReferenceDataError(f"{path}: version must be {version}, got {shorten(doc['version'])}")
    if not isinstance(doc[entries], list) or not doc[entries]:
        raise ReferenceDataError(f"{path}: {entries} must be a list with at least one entry")
    return doc[entries]


def mapping(raw: Any, where: str, required: tuple[str, ...], optional: tuple[str, ...] = ()) -> dict[str, Any]:
    if not isinstance(raw, dict):
        raise ReferenceDataError(f"{where}: must be a set of keys and values, got {shorten(raw)}")
    unknown = [k for k in raw if k not in (*required, *optional)]
    missing = [k for k in required if k not in raw]
    if unknown or missing:
        raise ReferenceDataError(f"{where}: unknown key(s) {shorten(unknown)}, missing key(s) {missing}")
    return raw


def text(raw: Any, where: str) -> str:
    if not isinstance(raw, str) or not raw.strip():
        raise ReferenceDataError(f"{where}: must be text, got {shorten(raw)}" + (" (put it in quotes)" if raw else ""))
    return raw.strip()


def identifier(raw: Any, where: str, seen: set[str]) -> str:
    """A short name for an entry, not used before; adds it to ``seen``."""
    if not isinstance(raw, str) or not _ID.fullmatch(raw):
        raise ReferenceDataError(f"{where}: must be lower-case letters, digits, - and _, got {shorten(raw)}")
    if raw in seen:
        raise ReferenceDataError(f"{where}: {shorten(raw)} is used by two entries")
    seen.add(raw)
    return raw
