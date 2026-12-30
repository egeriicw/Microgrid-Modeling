from __future__ import annotations

import pandas as pd
import pytest

from microgrid.reference import (
    MissingFileError,
    ReferenceDataError,
    TractLists,
    gisjoin_tract_to_geoid,
    label_tracts,
    match_tracts,
)
from tests.reference.helpers import PAIRS, write_relationship


def test_label_tracts(tmp_path):
    write_relationship(tmp_path, PAIRS)
    codes = ["39035000100", "39035000200", "39035000201", "51019050100", "39035000100"]
    assert label_tracts(codes, tmp_path) == {
        "39035000100": "both",
        "39035000200": "2010 only",
        "39035000201": "2020 only",
        "51019050100": "neither",
    }


def test_missing_relationship_file_names_file_and_address(tmp_path):
    with pytest.raises(MissingFileError, match=r"tab20_tract20_tract10_natl\.txt.*https://www2\.census\.gov"):
        label_tracts(["39035000100"], tmp_path)


@pytest.mark.parametrize("bad", ["G3900350000100", "3903500010", 39035000100, None])
def test_codes_in_another_form_are_refused_not_called_neither(tmp_path, bad):
    write_relationship(tmp_path, PAIRS)
    with pytest.raises(ReferenceDataError, match="eleven digits"):
        label_tracts([bad], tmp_path)


LISTS = TractLists(frozenset({"39035000100", "39035000200"}), frozenset({"39035000100", "39035000201"}))


def test_match_counts_rows():
    column = pd.Series(
        ["39035000100", "39035000100", "39035000200", "39035000201", "39035000201", "39035000201", "39001000900", None]
    )
    got = match_tracts(column, LISTS)
    assert (got.both, got.only_2010, got.only_2020, got.neither, got.missing) == (2, 1, 3, 1, 1)
    assert got.rows == len(column) and got.matched == 6
    assert LISTS.either == {"39035000100", "39035000200", "39035000201"}


def test_match_works_on_categorical_and_arrow_text():
    for dtype in ("category", "string"):
        assert match_tracts(pd.Series(["39035000100", "39035000200"], dtype=dtype), LISTS).matched == 2


def test_match_refuses_nrel_style_codes_and_numbers():
    with pytest.raises(ReferenceDataError, match="eleven digits"):
        match_tracts(pd.Series(["G3900350000100"]), LISTS)
    with pytest.raises(ReferenceDataError, match="eleven digits"):
        match_tracts(pd.Series([39035000100]), LISTS)


def test_conversion_gives_the_form_the_shipped_profile_gives():
    from microgrid.mapping.functions import code_from_template

    raw = pd.Series(["G3900350107701"])
    template = "G##0###0######"  # as in mapping/profiles/comstock_2025_release_3.yaml, location_tract
    imported = code_from_template(raw, template=template)
    assert list(imported) == [gisjoin_tract_to_geoid(raw[0])] == ["39035107701"]
