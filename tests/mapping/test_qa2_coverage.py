"""Second review of the import engine: guarantees that hold but that no earlier test protected. Expected values were
worked out by hand. All data synthetic.
"""

from __future__ import annotations

import csv
import io
import random

import numpy as np
import pandas as pd
import pytest

from microgrid.mapping import MappingError, functions, import_file, import_table
from microgrid.ontology import load_ontology
from tests.mapping.helpers import make

ONT = load_ontology()
HEATING = "annual_energy.electricity.heating"


def run(tmp_path, data, fields="", **kw):
    return import_table(pd.DataFrame(data), make(tmp_path, fields, **kw), ONT)


def values(result, concept):
    return [None if pd.isna(v) else v for v in result.table[concept]]


def counts(result):
    c = result.report.concepts[0]
    return (c.present, c.filled_by_default, c.estimated, c.removed_by_missing_tokens, c.partly_missing)


def test_sum_unit_token_default_estimate_and_range_together(tmp_path):
    fields = f"""
    {HEATING}:
      function: sum_fields
      inputs: [h, b]
      unit: MWh
      missing_tokens: [-9999]
      estimate_when: [2]
      default: 7
      default_is_estimate: true
    """
    data = {"h": [1.0, -3, None, -9999, -9999, 2], "b": [2.0, 1, None, -9999, 4, None]}
    r = run(tmp_path, data, fields, unmapped="report")
    # sum in kWh | below 0, not defaulted | no part: default, in kWh | both parts a code: default | one part | one part
    assert values(r, HEATING) == [3000, None, 7, 7, None, None]
    assert r.table[f"{HEATING}__estimated"].tolist() == [True, False, True, True, False, False]
    assert counts(r) == (3, 2, 3, 3, 2)
    assert [(p.kind, p.value, p.count) for p in r.report.problems] == [("out_of_range", -2.0, 1)]
    assert r.report.concepts[0].to_dict()["partly_missing"] == 2


def test_first_informative_values_tokens_estimates_and_default_together(tmp_path):
    fields = """
    heating_fuel:
      function: first_informative
      inputs: [a, b]
      args: {skip: [[None], []]}
      values: {Gas: natural_gas, Coal: other}
      missing_tokens: ["-"]
      estimate_when: [Coal]
      default: none
      default_is_estimate: true
    """
    data = {"a": ["None", "-", None, "Coal", "None"], "b": ["Gas", "Gas", None, "Gas", "-"]}
    r = run(tmp_path, data, fields, unmapped="report")
    assert values(r, "heating_fuel") == ["natural_gas", "natural_gas", "none", "other", None]
    assert r.table["heating_fuel__estimated"].tolist() == [False, False, True, True, False]
    assert counts(r) == (4, 1, 2, 2, 0)
    assert [(p.kind, p.value) for p in r.report.problems] == [("unrecognised_value", ("None", None))]


def test_estimate_when_looks_at_every_input(tmp_path):
    fields = "stories: {function: first_non_missing, inputs: [n, band], estimate_when: [over_25]}"
    r = run(tmp_path, {"n": [30, 3], "band": ["over_25", "3"]}, fields)
    assert values(r, "stories") == [30, 3]
    # Lead decision 2026-12-24: only the input that supplied the result can flag a row. Here that is n, not band.
    assert r.table["stories__estimated"].tolist() == [False, False]


def test_a_filled_row_follows_default_is_estimate_and_is_counted_once(tmp_path):
    """x is a missing code for a only. In the row where b is empty too, the value is the default, not an estimate."""
    fields = """
    stories:
      function: first_non_missing
      inputs: [a, b]
      missing_tokens: {a: [x]}
      estimate_when: [x]
      default: 1
      default_is_estimate: false
    """
    r = run(tmp_path, {"a": ["x", "3"], "b": [None, None]}, fields)
    assert values(r, "stories") == [1, 3]
    assert r.table["stories__estimated"].tolist() == [False, False]
    assert counts(r) == (2, 1, 0, 1, 0)


def test_negative_values_import_where_the_concept_has_no_minimum(tmp_path):
    fields = (
        "annual_energy.electricity.net: {from: n, unit: MWh}\nannual_energy.electricity.total: {from: t, unit: kWh}"
    )
    r = run(tmp_path, {"n": [-1.5, 0.0], "t": [0.0, -0.0]}, fields)
    assert values(r, "annual_energy.electricity.net") == [-1500, 0]
    assert r.report.problems == ()


@pytest.mark.parametrize("v", [2.0**53, -(2.0**53), -(2.0**60)])
def test_whole_number_to_text_limit_is_exact_and_holds_below_zero(v):
    f = functions.get_transform("whole_number_to_text")
    assert f(pd.Series([v])).isna().all()
    assert f(pd.Series([2.0**53 - 1])).tolist() == ["9007199254740991"]


def test_a_sum_that_cannot_be_held_gives_no_value():
    f = functions.get_transform("sum_fields")
    got = f(pd.Series([10**400, "1e500", 1], dtype=object), pd.Series([0.5, 1, 1], dtype=object))
    assert got.isna().tolist() == [True, True, False]


def test_first_informative_keeps_true_and_1_and_text_apart():
    f = functions.get_transform("first_informative")
    got = f(pd.Series([True, 1, "1"], dtype=object), pd.Series(["b"] * 3, dtype=object), skip=[[1], []])
    assert got.tolist() == [True, "b", "1"]


def test_a_missing_token_listed_twice_is_refused(tmp_path):
    with pytest.raises(MappingError, match="twice"):
        make(tmp_path, "stories: {from: a, missing_tokens: [x, x]}")


def test_a_csv_with_a_byte_order_mark_and_quotes(tmp_path):
    path = tmp_path / "t.csv"
    path.write_bytes(b'\xef\xbb\xbf"a\nb",c\n1,"x"\n')
    r = import_file(path, make(tmp_path, 'floor_area: {from: "a\\nb"}'), ONT)
    assert values(r, "floor_area") == [1]


def test_a_csv_is_either_refused_or_read_like_the_standard_reader(tmp_path):
    rng = random.Random(3)
    pieces = ["1", "2", ",", '"', '""', "\n", "\r\n", "\r", " ", "\n\n", '"x"', '"x\ny"', '"a,b"']
    profile = make(tmp_path, "model_id: {from: h}")
    path, accepted = tmp_path / "t.csv", 0
    for _ in range(1500):
        header = rng.choice(["h", "h,k"])
        text = header + "\n" + "".join(rng.choice(pieces) for _ in range(rng.randint(0, 7)))
        path.write_bytes(text.encode())
        try:
            r = import_file(path, profile, ONT)
        except MappingError:
            continue
        rows = [row for row in csv.reader(io.StringIO(text, newline="")) if row][1:]
        assert values(r, "model_id") == [row[0] if row[0].strip() else None for row in rows], repr(text)
        accepted += 1
    assert accepted > 300


@pytest.mark.parametrize("dtype", ["float64", "float32", "Float64", "double[pyarrow]", "object"])
def test_every_kind_of_gap_makes_a_sum_partly_missing(tmp_path, dtype):
    data = {"h": pd.Series([1.0, 1.0, np.nan]).astype(dtype), "b": pd.Series([2, None, None], dtype=object)}
    r = run(tmp_path, data, f"{HEATING}: {{function: sum_fields, inputs: [h, b], unit: kWh}}")
    assert values(r, HEATING) == [3, None, None]
    assert counts(r) == (1, 0, 0, 0, 1)
