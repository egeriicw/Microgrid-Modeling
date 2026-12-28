"""Which figures of a summary a known problem in the data touches, and the words for it. The summary command and the
stock report both mark their figures by this.

The problems themselves are kept in ``microgrid.reference``, which this package does not import: whoever has them hands
them in, and ``KnownProblem`` says what they must offer (``reference.DataWarning`` does).
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Protocol

from microgrid.stock.summary import MISSING, SHARES, TOTAL


class Evidence(Protocol):
    @property
    def document(self) -> str: ...
    @property
    def section(self) -> str: ...


class KnownProblem(Protocol):
    @property
    def county(self) -> str | None: ...
    @property
    def text(self) -> str: ...
    @property
    def evidence(self) -> Evidence: ...
    def touches(
        self,
        building_use: str | None = None,
        measure: str | None = None,
        ratio: str | None = None,
        ratio_of: str | None = None,
    ) -> bool: ...


def measures_behind(figure: str, measure: str | None) -> set[str]:
    """The measures that a figure is worked out from, as the register of data warnings names them."""
    if figure in ("count", "share_of_count"):
        return {"weight"}
    assert measure is not None
    return {_own(measure)} | {"mean": {"weight"}, "per_floor_area": {"floor_area"}}.get(figure, set())


def _own(measure: str) -> str:
    return "annual_energy" if measure.startswith("annual_energy.all_fuels.") else measure  # the sum of every fuel


def ratio_of(figure: str) -> str | None:
    """Which ratio a figure is, as the register of data warnings names them; None if it is not one."""
    return {"mean": "per_building", "per_floor_area": "per_floor_area"}.get(figure)


def warnings_on(
    problems: Sequence[tuple[int, KnownProblem]], groups: Mapping[str, str], figure: str, measure: str | None
) -> list[int]:
    """The numbers of the problems that touch a figure. ``groups``: the concepts it is broken down by and its values.

    A problem with part of what the figure covers counts, so one on hospitals touches every construction period, and any
    share of the total. A figure on one other building use, or on one other county, is not touched.
    """
    known = {} if figure in SHARES else {c: g for c, g in groups.items() if g not in (TOTAL, MISSING)}
    use, county = known.get("building_use"), known.get("location_county", known.get("location_tract", "")[:5])
    behind, ratio = measures_behind(figure, measure), ratio_of(figure)
    divided = None if ratio is None or measure is None else _own(measure)
    return [
        n
        for n, p in problems
        if (not county or p.county in (None, county)) and any(p.touches(use, m, ratio, divided) for m in behind)
    ]


def warning_words(numbers: Sequence[int]) -> str:
    return f"warning{'s' if len(numbers) > 1 else ''} {', '.join(map(str, numbers))}"


def warning_mark(numbers: Sequence[int]) -> str:
    """What follows a figure: `` [warning 1]``, or nothing."""
    return f" [{warning_words(numbers)}]" if numbers else ""


def warning_line(number: int, problem: KnownProblem) -> str:
    return f"WARNING {number}: {problem.text} (Evidence: {problem.evidence.document}, {problem.evidence.section})"
