"""Final review of stage 1: places whose name and area do not fit. Made-up data. Tests marked DEFECT in their docstring
fail until fixed. Report: docs/validation/s1-final-round-review.md."""

from __future__ import annotations

import pytest

from microgrid.reports import ReportError, build_stock_report
from tests.reports.helpers import write_data
from tests.reports.test_stock_report import FAST


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    folder = tmp_path_factory.mktemp("qa3") / "data"
    write_data(folder)
    places = folder / "outside" / "places.yaml"
    more = [
        '  - {key: abroad, name: "Cleveland, OH", counties: ["24031"]}',
        '  - {key: county, name: "Montgomery County, MD", counties: ["24031"]}',
        '  - {key: town, name: "Gaithersburg, MD", counties: ["24031"]}',
    ]
    places.write_text("\n".join([places.read_text().rstrip(), *more]) + "\n")
    return folder


def test_a_city_of_one_state_with_a_county_of_another_is_refused(root):
    """DEFECT: "Cleveland, OH" with Philadelphia's county code gives a full report titled Cleveland, OH, with
    Philadelphia's figures and no caution, because the name is only looked for among the cities of the county's state.
    The name ends in a state, and it is not that of the county."""
    with pytest.raises(ReportError, match="OH"):
        build_stock_report(root, place="abroad", **FAST)


def test_a_county_named_as_one_is_accepted_without_a_caution(root):
    assert "CAUTION" not in build_stock_report(root, place="county", **FAST).markdown


def test_a_city_that_nrel_does_not_name_with_its_whole_county_is_not_passed_in_silence(root):
    """DEFECT: with a tract list, the report says that NREL has no homes under such a name. With counties it says
    nothing, so "Fairfax, VA" with the code of Fairfax County is a report on the county under the name of the city."""
    try:
        report = build_stock_report(root, place="town", **FAST)
    except ReportError:
        return
    assert "CAUTION" in report.markdown
