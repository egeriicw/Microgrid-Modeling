"""Profile text and tables shared by the mapping tests. All synthetic."""

from __future__ import annotations

import textwrap
from pathlib import Path

from microgrid.mapping import MappingProfile, load_profile

HEAD = """\
profile: town_survey
profile_version: 3
source: {product: town survey, release: 2024}
ontology_version: 1
unmapped_values: fail
"""


def profile_text(fields: str = "", *, patterns: str = "", head: str = HEAD, unmapped: str = "fail") -> str:
    body = textwrap.dedent(fields).strip("\n")
    text = head.replace("unmapped_values: fail", f"unmapped_values: {unmapped}")
    text += "fields:\n" + textwrap.indent(body, "  ") + "\n" if body else "fields: {}\n"
    if patterns:
        text += "family_patterns:\n" + textwrap.indent(textwrap.dedent(patterns).strip("\n"), "  ") + "\n"
    return text


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "profile.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def make(tmp_path: Path, fields: str = "", **kw: str) -> MappingProfile:
    return load_profile(write(tmp_path, profile_text(fields, **kw)))
