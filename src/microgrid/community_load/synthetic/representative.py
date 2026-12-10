"""Representative cases: which accepted variations stand for the ensemble, and the rule stated for each.

One table (``CASES``) holds each case's name, its plain-language rule and the function that selects it, so the
selection (``ensemble._build_ensemble_result``) and the rule written in the results document cannot drift apart.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

import numpy as np

from microgrid.community_load.synthetic._types import NeighborhoodResult


@dataclass(frozen=True)
class RepresentativeCase:
    name: str
    rule: str
    select: Callable[[list[NeighborhoodResult]], NeighborhoodResult]  # over a non-empty list of accepted runs


def _median(runs: list[NeighborhoodResult]) -> NeighborhoodResult:
    median_peak = float(np.median([r.peak_kw for r in runs]))
    return min(runs, key=lambda r: abs(r.peak_kw - median_peak))  # min/max keep the first on a tie


def _high_peak(runs: list[NeighborhoodResult]) -> NeighborhoodResult:
    return max(runs, key=lambda r: r.peak_kw)


def _low_load_factor(runs: list[NeighborhoodResult]) -> NeighborhoodResult:
    return min(runs, key=lambda r: r.load_factor)


CASES: tuple[RepresentativeCase, ...] = (
    RepresentativeCase(
        "median",
        "the variation whose hourly peak (peak_kw) is closest to the median hourly peak of all variations; "
        "the first in run order on a tie",
        _median,
    ),
    RepresentativeCase(
        "high_peak", "the variation with the highest hourly peak (peak_kw); the first in run order on a tie", _high_peak
    ),
    RepresentativeCase(
        "low_load_factor",
        "the variation with the lowest load factor; the first in run order on a tie",
        _low_load_factor,
    ),
)
RULES: dict[str, str] = {c.name: c.rule for c in CASES}


def select_cases(runs: list[NeighborhoodResult]) -> dict[str, NeighborhoodResult]:
    """Every case of ``CASES`` selected from the accepted ``runs`` (in run order); empty when there are none."""
    if not runs:
        return {}
    return {c.name: c.select(runs) for c in CASES}
