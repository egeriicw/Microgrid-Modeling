"""QA L1-1 (ENG-COUNTS): the engine's count rule vs the API's ``check_category_counts``, case by case.

Run in the root environment, each case is checked against the expected verdict (the API rule, written out).
Run with ``uv run --project api --extra dev pytest tests/test_qa_l1_12_counts_parity.py`` the API function is imported
and the two verdicts are compared directly.
"""

from __future__ import annotations

from typing import Any

import pytest

from microgrid.community_load.synthetic.config import config_from_dict

try:  # the API package is only installed in the api project environment
    from microgrid_api.services.compositions import CompositionError, Entry, check_category_counts
except ImportError:  # pragma: no cover - root environment
    check_category_counts = None  # type: ignore[assignment]


def F(n: Any) -> dict[str, Any]:  # noqa: N802
    return {"fixed_count": n}


def R(lo: float = 0.0, hi: float = 1.0) -> dict[str, Any]:  # noqa: N802
    return {"min_fraction": lo, "max_fraction": hi}


# (id, total, categories, accepted?)  -- accepted? is the API rule's verdict
CASES: list[tuple[str, int, dict[str, dict[str, Any]], bool]] = [
    ("fixed==total all fixed", 4, {"a": F(3), "b": F(1)}, True),
    ("fixed==total+1 all fixed", 4, {"a": F(3), "b": F(2)}, False),
    ("fixed==total-1 all fixed", 4, {"a": F(2), "b": F(1)}, False),
    ("fixed==total with ranged", 4, {"a": F(4), "b": R()}, True),
    ("fixed==total+1 with ranged", 4, {"a": F(5), "b": R()}, False),
    ("fixed==total-1 with ranged", 4, {"a": F(3), "b": R()}, True),
    ("zero counts all fixed", 4, {"a": F(0), "b": F(0)}, False),
    ("zero count plus ranged", 4, {"a": F(0), "b": R()}, True),
    ("zero count fills with other fixed", 4, {"a": F(0), "b": F(4)}, True),
    ("single fixed == total", 3, {"a": F(3)}, True),
    ("single fixed != total", 3, {"a": F(2)}, False),
    ("single ranged", 3, {"a": R()}, True),
    ("single ranged max<1", 3, {"a": R(0.0, 0.5)}, False),
    ("whole float counts", 4, {"a": F(3.0), "b": F(1.0)}, True),
    ("whole float over", 4, {"a": F(5.0), "b": R()}, False),
    ("min sum 1+1e-10 ok", 4, {"a": R(0.6, 1.0), "b": R(0.4 + 1e-10, 1.0)}, True),
    ("min sum 1+1e-8 refused", 4, {"a": R(0.6, 1.0), "b": R(0.4 + 1e-8, 1.0)}, False),
    ("max sum 1-1e-10 ok", 4, {"a": R(0.0, 0.6), "b": R(0.0, 0.4 - 1e-10)}, True),
    ("max sum 1-1e-8 refused", 4, {"a": R(0.0, 0.6), "b": R(0.0, 0.4 - 1e-8)}, False),
    ("hybrid fixed fills, ranged infeasible", 5, {"a": F(5), "b": R(0.0, 0.4)}, False),
    ("hybrid fixed fills, ranged feasible", 5, {"a": F(5), "b": R(0.2, 0.8), "c": R(0.0, 0.8)}, True),
    ("negative plus big fixed", 4, {"a": F(-1), "b": F(5)}, False),
    ("negative with ranged", 4, {"a": F(-1), "b": R()}, False),
]


def _engine_accepts(total: int, cats: dict[str, dict[str, Any]]) -> bool:
    raw = {
        "scenario": {"name": "qa"},
        "composition": {"total_buildings": total, "categories": cats},
        "ensemble": {"mode": "fixed", "max_runs": 1},
    }
    try:
        config_from_dict(raw, source="<qa>")
    except ValueError:
        return False
    return True


def _api_accepts(total: int, cats: dict[str, dict[str, Any]]) -> bool:
    assert check_category_counts is not None
    entries = tuple(
        Entry(k, v["fixed_count"], None, None)
        if "fixed_count" in v
        else Entry(k, None, v.get("min_fraction"), v.get("max_fraction"))
        for k, v in cats.items()
    )
    try:
        check_category_counts(total, entries)
    except CompositionError:
        return False
    # the API's schema refuses negative counts before this function; mirror that here
    return not any(e.fixed_count is not None and e.fixed_count < 0 for e in entries)


@pytest.mark.parametrize(("total", "cats", "accepted"), [c[1:] for c in CASES], ids=[c[0] for c in CASES])
def test_engine_verdict_matches_api_rule(total, cats, accepted):
    assert _engine_accepts(total, cats) is accepted


@pytest.mark.skipif(check_category_counts is None, reason="API package not installed in this environment")
@pytest.mark.parametrize(("total", "cats", "accepted"), [c[1:] for c in CASES], ids=[c[0] for c in CASES])
def test_engine_and_api_agree(total, cats, accepted):
    assert _engine_accepts(total, cats) is _api_accepts(total, cats) is accepted


def test_empty_category_list_disagreement_is_pinned():
    """KNOWN DISAGREEMENT: the API refuses an empty list (fixed 0 != total, no ranged); the engine accepts it."""
    assert _engine_accepts(4, {}) is True
    if check_category_counts is not None:
        assert _api_accepts(4, {}) is False


@pytest.mark.parametrize(
    ("cats", "label"),
    [
        ({"a": F(True), "b": F(True), "c": F(2)}, "booleans as counts"),
        ({"a": F(2.5), "b": F(1.5)}, "non-integer counts summing to total"),
        ({"a": F(2.5), "b": R()}, "non-integer count with ranged"),
    ],
    ids=["bool", "non-integer all fixed", "non-integer hybrid"],
)
def test_engine_refuses_non_integer_counts(cats, label):
    """The API's request schema refuses these (strict int). The engine parser should too: a count of 2.5 buildings
    or `true` buildings is not meaningful. Expected to FAIL on the current code (pre-existing gap, not new)."""
    assert _engine_accepts(4, cats) is False, label


def test_engine_refuses_string_count_with_valueerror():
    """A YAML `fixed_count: "3"` should be a clear ValueError, not a TypeError crash."""
    raw = {
        "scenario": {"name": "qa"},
        "composition": {"total_buildings": 4, "categories": {"a": F("3"), "b": R()}},
    }
    with pytest.raises(ValueError):
        config_from_dict(raw, source="<qa>")
