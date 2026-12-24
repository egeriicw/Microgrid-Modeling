"""Concept.validate reports problems in a data column and never raises on data."""

from __future__ import annotations

from decimal import Decimal

import numpy as np
import pandas as pd
import pytest

from microgrid.ontology import Concept


def _concept(dtype: str) -> Concept:
    values = ("gas", "none") if dtype == "category" else ()
    return Concept(key="thing", label="Thing", dtype=dtype, unit=None, allowed_values=values)


def _check(dtype, data):
    s = data if isinstance(data, pd.Series) else pd.Series(data, dtype=object)
    return _concept(dtype).validate(s)


@pytest.mark.parametrize(
    ("dtype", "data"),
    [
        ("category", ["gas", "none", None, "gas"]),
        ("category", pd.Series(["gas", "none"], dtype="category")),
        ("category", pd.Series(["gas", None], dtype="string")),
        ("number", pd.Series([1.5, np.nan, -2])),
        ("number", [1, 2.5, Decimal("3.1"), None]),
        ("integer", pd.Series([1, 2])),
        ("integer", pd.Series([1.0, np.nan])),  # pandas turns whole numbers with gaps into floats
        ("integer", pd.Series([1, None], dtype="Int64")),
        ("integer", [10**400]),
        ("code", ["01001", None]),
        ("text", ["", "anything"]),
        ("number", []),
    ],
)
def test_good_columns_have_no_problems(dtype, data):
    assert _check(dtype, data) == []


def test_each_unrecognised_category_value_is_reported_with_its_count():
    got = _check("category", ["Gas", "gas", "coal", "coal", "none ", None])
    assert [(p.kind, p.value, p.count) for p in got] == [
        ("unrecognised_value", "coal", 2),
        ("unrecognised_value", "Gas", 1),
        ("unrecognised_value", "none ", 1),
    ]
    assert all(p.concept == "thing" for p in got)
    assert "'coal'" in got[0].message and "2" in got[0].message


def test_category_handles_non_text_and_unhashable_values():
    got = _check("category", [1, True, True, ["gas"]])
    assert {(repr(p.value), p.count) for p in got} == {("1", 1), ("True", 2), ("['gas']", 1)}


@pytest.mark.parametrize(
    ("dtype", "data", "count"),
    [
        ("number", ["12", 3, "x"], 2),
        ("number", pd.Series([True, False]), 2),
        ("number", [1 + 2j], 1),
        ("number", pd.Series(pd.to_datetime(["2020-01-01"])), 1),
        ("number", pd.Series([1.0, np.inf, -np.inf]), 2),
        ("number", [Decimal("Infinity")], 1),
        ("integer", pd.Series([1.0, 2.5, np.inf]), 2),
        ("integer", [Decimal("1.5"), Decimal("2")], 1),
        ("integer", ["4"], 1),
        ("code", pd.Series([1001, 1003]), 2),  # a number has already lost its leading zero
        ("code", ["  ", "01001"], 1),
        ("text", [3], 1),
    ],
)
def test_wrong_type_is_one_problem_with_a_count(dtype, data, count):
    got = _check(dtype, data)
    assert [(p.kind, p.count) for p in got] == [("wrong_type", count)]
    assert "thing" in got[0].message and dtype in got[0].message


def test_wrong_type_message_shows_a_few_examples_only():
    (p,) = _check("number", [f"v{i}" for i in range(100)])
    assert "'v0'" in p.message and "'v50'" not in p.message


def test_a_frame_is_a_programming_error():
    with pytest.raises(TypeError, match="Series"):
        _concept("text").validate(pd.DataFrame({"a": [1]}))  # type: ignore[arg-type]


class _Broken:
    def __repr__(self):
        raise RuntimeError("no")

    __str__ = __repr__


class _BrokenText(str):
    def __hash__(self):
        raise RuntimeError("no")


@pytest.mark.parametrize("dtype", ["category", "number", "integer", "code", "text"])
def test_values_that_cannot_be_shown_or_compared_are_reported(dtype):
    data = [_Broken(), Decimal("sNaN")]
    got = _check(dtype, data)
    assert sum(p.count for p in got) == 2
    assert all(isinstance(p.message, str) and repr(p) for p in got)  # the report itself can be printed


def test_text_that_cannot_be_hashed_is_reported_not_raised():
    assert [p.count for p in _check("category", [_BrokenText("gas")])] == [1]


def test_quiet_decimal_nan_is_missing():
    assert _check("number", [Decimal("NaN")]) == []
