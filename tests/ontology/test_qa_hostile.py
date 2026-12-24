"""Hostile files and columns (independent QA review of S1-1). Rules are named in docs/stage-1-design.md section 4."""

from __future__ import annotations

import copy
from decimal import Decimal

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest
import yaml

from microgrid.ontology import Concept, OntologyError, load_ontology


def _doc() -> dict:
    return {
        "version": 1,
        "concepts": [
            {"key": "area", "label": "Area", "dtype": "number", "unit": "ft2"},
            {"key": "fuel", "label": "Fuel", "dtype": "category", "unit": None, "allowed_values": ["gas", "none"]},
        ],
        "families": [
            {
                "key": "energy",
                "label": "Energy",
                "dtype": "number",
                "unit": "kWh",
                "description": "Site energy.",
                "source_units": {"resstock": "kwh"},
                "basis": {"resstock": "dwelling_unit"},
                "fuels": [{"key": "gas", "label": "Gas"}],
                "end_uses": [{"key": "total", "label": "Total"}],
                "members": [{"fuel": "gas", "end_use": "total", "links": {"resstock": ["out.gas"]}}],
            }
        ],
    }


def _load(tmp_path, doc):
    p = tmp_path / "o.yaml"
    p.write_text(doc if isinstance(doc, str) else yaml.safe_dump(doc, sort_keys=False, allow_unicode=True), "utf-8")
    return load_ontology(p)


def _family(**kv):
    return lambda d: d["families"][0].update(kv)


def _without(part, key):
    return lambda d: d[part][0].pop(key)


def _fails(tmp_path, mutate, pattern):
    doc = copy.deepcopy(_doc())
    mutate(doc)
    with pytest.raises(OntologyError, match=pattern):
        _load(tmp_path, doc)


# --- defects: these fail until the loader or validator is fixed -------------------------------------------------------


@pytest.mark.parametrize(
    "text",
    ["a: 2020-13-45\n", "a: !!int abc\n", "a: " + "1" * 5000 + "\n", "a: " + "[" * 3000 + "]" * 3000 + "\n"],
    ids=["impossible_date", "bad_int_tag", "huge_int", "deep_nesting"],
)
def test_unreadable_yaml_value_is_an_ontology_error_naming_the_file(tmp_path, text):
    with pytest.raises(OntologyError, match="o.yaml"):
        _load(tmp_path, text)


def test_member_link_without_a_source_unit_for_its_product(tmp_path):
    """The source unit is what makes a conversion checkable; a linked product without one must not load quietly."""
    _fails(tmp_path, _family(source_units={}), "energy.*source_units")


def test_family_with_no_members(tmp_path):
    _fails(tmp_path, _family(fuels=[], end_uses=[], members=[]), "energy.*(fuels|end_uses|members)")


@pytest.mark.parametrize("twin", ["Gas", "gas\u200b"], ids=["case", "zero_width_space"])
def test_allowed_values_that_look_the_same(tmp_path, twin):
    _fails(tmp_path, lambda d: d["concepts"][1].update(allowed_values=["gas", twin]), "fuel.*allowed_values")


@pytest.mark.parametrize("value", [10**5000, Decimal("sNaN")], ids=["huge_int", "signalling_nan"])
@pytest.mark.parametrize("dtype", ["category", "text"])
def test_validate_never_raises_on_data(dtype, value):
    c = Concept("thing", "Thing", dtype, None, ("gas",) if dtype == "category" else ())
    assert sum(p.count for p in c.validate(pd.Series([value], dtype=object))) == 1


# --- coverage gaps: rules that hold today but that no earlier test would miss -----------------------------------------

UNGUARDED = {
    "empty label": (lambda d: d["concepts"][0].update(label=""), "area.*label"),
    "family key shape": (_family(key="Annual Energy"), "Annual Energy"),
    "family label": (_family(label=3), "energy.*label"),
    "family unit": (_family(unit=3), "energy.*unit"),
    "family missing unit": (_without("families", "unit"), "energy.*missing.*unit"),
    "family missing source_units": (_without("families", "source_units"), "energy.*missing.*source_units"),
    "fuel key shape": (_family(fuels=[{"key": "Gas", "label": "Gas"}]), r"energy.*fuels\[0\].*Gas"),
    "fuel label": (_family(fuels=[{"key": "gas", "label": 3}]), r"energy.*fuels\[0\].*label"),
    "fuel extra key": (_family(fuels=[{"key": "gas", "label": "Gas", "unit": "x"}]), r"energy.*fuels\[0\].*unit"),
    "fuel missing label": (_family(fuels=[{"key": "gas"}]), r"energy.*fuels\[0\].*label"),
    "member extra key": (_family(members=[{"fuel": "gas", "end_use": "total", "unit": "x"}]), "energy.*members.*unit"),
    "member missing end use": (_family(members=[{"fuel": "gas"}]), "energy.*members.*end_use"),
    "unused end use": (
        _family(end_uses=[{"key": "total", "label": "T"}, {"key": "sauna", "label": "S"}]),
        "energy.*sauna",
    ),
    "non-text top key": (lambda d: d.update({1: "x"}), "ontology.*1"),
}


@pytest.mark.parametrize("name", UNGUARDED)
def test_unguarded_rule(tmp_path, name):
    _fails(tmp_path, *UNGUARDED[name])


@pytest.mark.parametrize("raw", ["no", "on", "~", "2000", "2020-01-01", "1:30"])
def test_allowed_value_that_yaml_reads_as_something_else(tmp_path, raw):
    text = yaml.safe_dump(_doc(), sort_keys=False).replace("  - none\n", f"  - {raw}\n")
    with pytest.raises(OntologyError, match="fuel.*allowed_values"):
        _load(tmp_path, text)


def test_none_and_decades_stay_text(tmp_path):
    text = yaml.safe_dump(_doc(), sort_keys=False).replace("  - none\n", "  - none\n  - 1960s\n")
    assert _load(tmp_path, text).concept("fuel").allowed_values == ("gas", "none", "1960s")


def test_python_tags_are_refused(tmp_path):
    for tag in ("!!python/object/apply:os.getcwd []", "!!python/tuple [a]", "!!python/name:os.getcwd"):
        with pytest.raises(OntologyError, match="o.yaml"):
            _load(tmp_path, f"a: {tag}\n")


def test_family_description_is_kept(tmp_path):
    assert _load(tmp_path, _doc()).families[0].description == "Site energy."


def _concept(dtype):
    return Concept("thing", "Thing", dtype, None, ("gas", "none") if dtype == "category" else ())


@pytest.mark.parametrize(
    ("dtype", "series", "count"),
    [
        ("integer", pd.Series([True, False]), 2),
        ("integer", pd.Series([True, None], dtype="boolean"), 1),
        ("integer", pd.Series(["67", "None"]), 2),  # how the real unit and storey counts arrive
        ("integer", pd.Series(pd.to_datetime(["2020-01-01", None])), 1),
        ("integer", pd.Series([1.5], dtype="float32"), 1),
        ("number", pd.Series(["1"], dtype=pd.ArrowDtype(pa.string())), 1),
        ("code", pd.Series([11001], dtype="int64[pyarrow]"), 1),
        ("category", pd.Series(["gas", None, "x"], dtype=pd.ArrowDtype(pa.string())), 1),
        ("category", pd.Series(["gas", "x"], index=[0, 0]), 1),
        ("category", pd.Series(["gas\u00a0"]), 1),
        ("category", pd.Series([np.nan, None, pd.NA, pd.NaT], dtype=object), 0),
        ("category", pd.Series([], dtype="category"), 0),
        ("integer", pd.Series([2**64 - 1], dtype="uint64"), 0),
    ],
)
def test_columns_as_they_arrive(dtype, series, count):
    assert sum(p.count for p in _concept(dtype).validate(series)) == count


def test_same_looking_values_of_different_types_are_counted_apart():
    class Shows1:
        def __repr__(self):
            return "1"

    assert len(_concept("category").validate(pd.Series([1, Shows1()], dtype=object))) == 2
