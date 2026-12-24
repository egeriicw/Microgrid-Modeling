"""Smallest and largest allowed values: loading them, reporting values outside them, and the shipped limits."""

from __future__ import annotations

import time
from decimal import Decimal
from fractions import Fraction

import numpy as np
import pandas as pd
import pytest

from microgrid.ontology import Concept, OntologyError, load_ontology
from tests.ontology.test_loader import _doc, _load

ONT = load_ontology()


def _concept(dtype="number", **limits):
    return Concept("thing", "Thing", dtype, None, **limits)


def test_out_of_range_values_are_a_problem_of_their_own():
    got = _concept(minimum=0, maximum=10).validate(pd.Series([-1, -1, 0, 10, 10.5, None, "x"], dtype=object))
    assert [(p.kind, p.count) for p in got] == [("out_of_range", 3), ("wrong_type", 1)]
    assert "minimum 0, maximum 10" in got[0].message and "-1" in got[0].message


@pytest.mark.parametrize("v", [Decimal("-0.1"), Fraction(-1, 3), np.float32(-1), np.int64(-1), -(10**400)])
def test_every_kind_of_number_is_checked(v):
    assert [p.kind for p in _concept(minimum=0).validate(pd.Series([v], dtype=object))] == ["out_of_range"]


@pytest.mark.parametrize("dtype", ["number", "integer"])
@pytest.mark.parametrize(
    "data", [[1.0, np.nan], [2.5], [-1.0], [np.inf], [-np.inf, 1], [11.0], [0.0, 10.0], [], [np.nan], [1, 11], [1, 2]]
)
def test_a_number_column_and_the_same_values_as_objects_agree(dtype, data):
    c, s = _concept(dtype, minimum=0, maximum=10), pd.Series(data, dtype=None if data else "float64")
    assert c.validate(s) == c.validate(s.astype(object))


def test_problem_kind_is_the_verdict_on_one_value():
    c = _concept("integer", minimum=1)
    assert [c.problem_kind(v) for v in (1, None, 0, 1.5, "1")] == [
        None,
        None,
        "out_of_range",
        "wrong_type",
        "wrong_type",
    ]


def test_a_large_clean_column_is_quick():
    s = pd.Series(np.random.default_rng(0).random(2_000_000))
    start = time.perf_counter()
    assert _concept(minimum=0).validate(s) == []
    assert time.perf_counter() - start < 1  # about 0.02 s; value by value it takes seconds


def test_limits_are_loaded_and_inherited_by_family_members(tmp_path):
    doc = _doc()
    doc["concepts"][0] |= {"minimum": 0, "maximum": 1.5}
    family = doc["families"][0]
    family |= {"minimum": 0}
    family["members"][1]["minimum"] = None
    family["members"][2] |= {"minimum": -5, "maximum": 5}
    o = _load(tmp_path, doc)
    area = o.concept("floor_area")
    assert (area.minimum, area.maximum) == (0, 1.5)
    assert [(m.minimum, m.maximum) for m in o.families[0].members] == [(0, None), (None, None), (-5, 5)]
    assert o.concept("fuel").minimum is None


@pytest.mark.parametrize(
    ("limits", "message"),
    [
        ({"minimum": "0"}, "minimum must be a number"),
        ({"minimum": True}, "minimum must be a number"),
        ({"minimum": None}, "minimum must be a number"),
        ({"maximum": float("inf")}, "maximum must be a number"),
        ({"minimum": 2, "maximum": 1}, "above maximum"),
        ({"dtype": "integer", "minimum": 0.5}, "whole number"),
        ({"dtype": "code", "minimum": 1}, "only for numbers"),
    ],
)
def test_bad_limits(tmp_path, limits, message):
    doc = _doc()
    doc["concepts"][0] |= limits
    with pytest.raises(OntologyError, match=f"floor_area.*{message}"):
        _load(tmp_path, doc)


def test_shipped_limits():
    limits = {c.key: (c.minimum, c.maximum) for c in ONT.concepts if (c.minimum, c.maximum) != (None, None)}
    assert limits == {
        "floor_area": (0, None),
        "dwelling_units": (1, None),
        "stories": (1, None),
        "year_built": (1600, 2100),
        "weight": (0, None),
    }
    # Real homes with solar export more than they use, so these three hold negative values.
    free = {m.key for m in ONT.families[0].members if m.minimum is None}
    assert free == {f"annual_energy.{k}" for k in ("electricity.pv", "electricity.net", "all_fuels.net")}
    assert all(m.minimum in (0, None) and m.maximum is None for m in ONT.families[0].members)
