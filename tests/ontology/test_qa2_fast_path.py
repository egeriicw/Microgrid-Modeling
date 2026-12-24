"""``Concept.validate`` has a quick route for plain number columns. It has to give the verdict of the slow one."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.ontology import Concept


def both(dtype, series, **limits):
    c = Concept("thing", "Thing", dtype, None, **limits)
    return c.validate(series), c.validate(series.astype(object))


def test_random_columns_get_the_same_verdict_on_both_routes():
    rng = np.random.default_rng(0)
    pool = [0, 1, -1, -0.0, 0.5, np.nan, np.inf, -np.inf, 10, 10.5, 1e300, -1e300, 2**53, 1600, 2100, 2101, 2**62, -129]
    limits = [None, 0, -0.0, 1, 1.0, 10, 10.0, 1600, 2100]
    dtypes = ["float64", "float32", "int64", "int8", "uint64", "Int64", "Float64", "bool", "double[pyarrow]"]
    checked = 0
    for _ in range(6000):
        picked = [pool[i] for i in rng.integers(len(pool), size=rng.integers(0, 4))]
        try:
            with np.errstate(over="ignore"):
                s = pd.Series(picked, dtype=object).astype(dtypes[rng.integers(len(dtypes))])
        except (ValueError, TypeError, OverflowError):
            continue
        low, high = (limits[i] for i in rng.integers(len(limits), size=2))
        fast, slow = both(["number", "integer"][rng.integers(2)], s, minimum=low, maximum=high)
        assert fast == slow, (s.dtype, picked, low, high)
        checked += 1
    assert checked > 3000


@pytest.mark.parametrize(
    ("series", "limits"),
    [
        (pd.Series([0.1], dtype="float32"), {"maximum": 0.1}),  # as float32, 0.1 is a little above 0.1
        (pd.Series([2**53 + 1]), {"maximum": float(2**53)}),
        (pd.Series([2.0**53]), {"minimum": 2**53 + 1}),
    ],
    ids=["float32", "int64", "float64"],
)
def test_a_limit_that_is_rounded_to_the_column_type_gives_the_same_verdict(series, limits):
    """Defect: the quick route rounds before comparing and passes a value the slow route refuses. No limit in the
    shipped ontology is affected.
    """
    fast, slow = both("number", series, **limits)
    assert [p.kind for p in slow] == ["out_of_range"]
    assert fast == slow
