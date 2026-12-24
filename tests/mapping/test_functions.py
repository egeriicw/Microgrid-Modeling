from __future__ import annotations

import pandas as pd
import pytest

from microgrid.mapping import MappingError, functions


def _s(*values):
    return pd.Series(list(values), dtype=object)


def _list(series):
    return [None if pd.isna(v) else v for v in series]


def test_code_from_template_keeps_marked_digits_and_leading_zeros():
    f = functions.get_transform("code_from_template")
    assert _list(f(_s("X01-002", None), template="X##-###")) == ["01002", None]
    # ? is a digit that must be there but is dropped
    assert _list(f(_s("X01, Y9876"), template="X??, Y##??")) == ["98"]


@pytest.mark.parametrize("bad", ["X01-02", "X01-0022", "x01-002", "X01-002 ", "X01-00a", "X01-00٣", "X01-002\n", 1002])
def test_code_from_template_gives_no_value_when_the_text_does_not_fit(bad):
    assert _list(functions.get_transform("code_from_template")(_s(bad), template="X##-###")) == [None]


def test_code_from_template_treats_other_characters_literally():
    f = functions.get_transform("code_from_template")
    assert _list(f(_s("a.(1", "ab(1"), template="a.(#")) == ["1", None]


def test_swap_parts():
    f = functions.get_transform("swap_parts")
    got = f(_s("OH, Cleveland", "PA, Wilkes-Barre", "VA, Falls Church", None), separator=", ")
    assert _list(got) == ["Cleveland, OH", "Wilkes-Barre, PA", "Falls Church, VA", None]
    assert _list(f(_s("a.b", "axb"), separator=".")) == ["b.a", None]
    assert _list(f(_s(), separator=", ")) == []


@pytest.mark.parametrize(
    "bad", ["Cleveland", "", "OH,Cleveland", "OH, ", ", Cleveland", "OH, A, B", "OH,  A", " OH, A", 7]
)
def test_swap_parts_gives_no_value_unless_there_are_exactly_two_clean_parts(bad):
    assert _list(functions.get_transform("swap_parts")(_s(bad), separator=", ")) == [None]


@pytest.mark.parametrize("bad", ["", None, 1])
def test_swap_parts_needs_a_separator(bad):
    with pytest.raises(MappingError, match="separator"):
        functions.get_transform("swap_parts")(_s("a, b"), separator=bad)


def test_first_non_missing():
    f = functions.get_transform("first_non_missing")
    assert _list(f(_s(None, 1, None), _s(2, 3, None), _s(9, 9, None))) == [2, 1, None]


def test_band_to_integer():
    f = functions.get_transform("band_to_integer")
    got = f(_s("3", 4, 5.0, "over_25", None, "over_30", "2.5", True, "0x3"), bands={"over_25": 26})
    assert _list(got) == [3, 4, 5, 26, None, None, None, None, None]


def test_unknown_and_duplicate_names():
    with pytest.raises(MappingError, match="'nope'.*not registered.*first_non_missing"):
        functions.get_transform("nope")
    with pytest.raises(MappingError, match="first_non_missing.*already registered"):
        functions.transform("first_non_missing")(lambda s: s)
