"""Independent review of story S1-7: the reference data the stock report rests on.

Findings: docs/validation/s1-7-report-review.md.
"""

from __future__ import annotations

import pytest

from microgrid.reference import ReferenceDataError, housing_units, load_places, match_tracts, tracts_for, warnings_for
from tests.reference.helpers import write_city, write_places, write_table


def ids(*args, **scope):
    return [w.id for w in warnings_for(*args, **scope)]


def test_the_shipped_warnings_reach_the_places_they_are_about_and_no_others():
    assert ids("comstock", "VA", county="51760") == ["comstock-va-richmond-building-count"]
    assert ids("comstock", "VA") == ["comstock-va-richmond-building-count"]
    assert ids("comstock", "VA", county="51510") == []  # Alexandria
    assert ids("comstock", "PA", county="42101") == ["comstock-pa-hospital-floor-area"]
    assert ids("comstock", "MD", county="24031") == ["comstock-md-totals"]
    for state in ("DC", "OH"):
        assert ids("comstock", state) == []
    for state in ("DC", "MD", "OH", "PA", "VA"):
        assert ids("resstock", state) == []


def test_estimates_are_read_and_not_margins(tmp_path):
    """The columns alternate, and a margin can be as large as a small count."""
    path = write_table(tmp_path, 2019, "B25002", {"0500000US39035": [100, 80, 20]})
    path.write_text(path.read_text().replace("|9", "|95"))
    write_table(tmp_path, 2019, "B25001", {"0500000US39035": [100]})
    homes = housing_units("39035", tmp_path, vintage=2019)
    assert (homes.total, homes.occupied, homes.period) == (100, 80, "2015-2019")


def test_one_vintage_is_not_answered_with_another(tmp_path):
    write_table(tmp_path, 2019, "B25001", {"0500000US39035": [100]})
    write_table(tmp_path, 2021, "B25001", {"0500000US39035": [140]})
    assert [housing_units("39035", tmp_path, vintage=v).total for v in (2019, 2021)] == [100, 140]
    with pytest.raises(ReferenceDataError, match="2020"):
        housing_units("39035", tmp_path, vintage=2020)


def test_every_row_falls_in_one_class_of_the_tract_match(tmp_path):
    import pandas as pd

    write_places(tmp_path)
    write_city(tmp_path)
    tracts = tracts_for(load_places(tmp_path)["city"], tmp_path)
    # In both lists, in the 2010 one twice, in the 2020 one, under half inside, in another county, and without a tract
    codes = ["39035000100", "39035000200", "39035000200", "39035000201", "39035000202", "39001000900", None]
    column = pd.Series(codes, dtype="string")
    match = match_tracts(column, tracts)
    assert (match.both, match.only_2010, match.only_2020, match.neither, match.missing) == (1, 2, 1, 2, 1)
    assert match.rows == len(codes) and match.matched == int(column.isin(tracts.either).sum())
