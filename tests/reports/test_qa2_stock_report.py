"""Second review of S1-7's fixes, on made-up data. Tests marked DEFECT in their docstring fail until fixed."""

from __future__ import annotations

import json

import pytest

from microgrid.reports import ReportError, build_stock_report
from tests.reports.helpers import write_data
from tests.reports.test_review_fixes import flags
from tests.reports.test_stock_report import FAST, section

INTENSITY = "per_floor_area"


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    folder = tmp_path_factory.mktemp("qa2") / "data"
    write_data(folder)
    places = folder / "outside" / "places.yaml"
    wrong = '  - {key: wrong, name: "Cumberland, MD", census_place: "2407125", tract_file: outside/bethesda.csv}\n'
    places.write_text(places.read_text().rstrip() + "\n" + wrong)
    return folder


@pytest.fixture(scope="module")
def state(root):
    return build_stock_report(root, state="MD", **FAST)


def test_the_name_of_one_city_with_the_tracts_of_another_is_not_explained_away(root) -> None:
    """DEFECT: all homes are Cumberland's, in Allegany County; all shops and the census count are Bethesda's. The report
    is made, and says that two places can share a name and that "these homes are included". It has no home of the city
    whose tracts are listed, so it should be refused, or say that name and tracts are of different cities.
    """
    try:
        report = build_stock_report(root, place="wrong", **FAST)
    except (ReportError, ValueError):
        return
    assert "Two places in a state can share a name" not in json.dumps(section(report, 1))


def test_marylands_energy_per_square_foot_is_not_marked_as_doubtful(state) -> None:
    """DEFECT: s1-6-outside-checks.md, section 7, finds that Maryland's low total "does not come from low energy per
    square foot" (0.91 and 1.08 of the survey's). Yet every such figure of a Maryland report carries the warning.

    Narrowed by the lead on 2026-12-28 after the final-round review (D4): only electricity per square foot was
    compared and found normal, so only that is left unmarked; gas per square foot is marked.
    """
    marked = {
        key: numbers
        for key, numbers in flags(state).items()
        if key[3] == INTENSITY and key[4] == "annual_energy.electricity.total"
    }
    assert len(marked) > 5
    assert not any(marked.values())


def test_the_total_of_maryland_is_marked_in_every_place_it_is_shown(state) -> None:
    totals = {k: n for k, n in flags(state).items() if k[0] == "commercial" and k[3] == "total"}
    assert totals and all(n == [1] for n in totals.values())
    rows = [b for b in section(state, 1)["blocks"] if b["type"] == "table"][0]["rows"]
    assert ["[warning 1]" in r[1]["text"] for r in rows] == [False, False, True, True]


@pytest.mark.parametrize("number, part", [(3, "Homes"), (4, "Commercial buildings")])
def test_all_fuels_is_the_sum_of_the_fuels_shown(state, number, part) -> None:
    """The made-up rows give only electricity and gas; NREL's own total is a column of its own in the real files."""
    table = next(b for b in section(state, number)["blocks"] if b.get("title") == f"{part}: energy by fuel")
    assert [r[0] for r in table["rows"]][-1] == "All fuels" and "NREL's own total" in " ".join(table["notes"])
    assert table["rows"][-1][1]["source"]["measure"] == "annual_energy.all_fuels.total"
