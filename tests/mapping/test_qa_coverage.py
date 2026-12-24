"""Independent review of S1-2: behavior that is right today but that no other test would notice being broken.

Every expected number was worked out by hand. All data is synthetic, some of it shaped like the real source files.
"""

from __future__ import annotations

from decimal import Decimal

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from microgrid.mapping import MappingError, functions, import_file, import_table
from microgrid.ontology import load_ontology
from tests.mapping.helpers import HEAD, make

ONT = load_ontology()
FT2_PER_M2 = 10.763910416709722  # 1 / 0.3048**2


def run(tmp_path, data, fields="", **kw):
    df = data if isinstance(data, pd.DataFrame) else pd.DataFrame(data)
    return import_table(df, make(tmp_path, fields, **kw), ONT)


def values(result, concept):
    return [None if pd.isna(v) else v for v in result.table[concept]]


def row(result, concept):
    return next(c for c in result.report.concepts if c.concept == concept)


@pytest.fixture
def register(monkeypatch):
    monkeypatch.setattr(functions, "_REGISTRY", dict(functions._REGISTRY))
    return functions.transform


# --- numbers and counts -----------------------------------------------------------------------------------------------


def test_every_kind_of_gap_is_defaulted_and_blank_text_is_not_a_gap(tmp_path):
    # 4 gaps -> 100 ft2 each (not converted); "" and "  " are bad values, so they stay missing; 5 m2 is converted
    data = {"a": pd.Series([None, np.nan, pd.NA, pd.NaT, "", "  ", 5], dtype=object)}
    fields = "floor_area: {from: a, unit: m2, default: 100, default_is_estimate: true}"
    r = run(tmp_path, data, fields, unmapped="report")
    assert values(r, "floor_area") == [100, 100, 100, 100, None, None, pytest.approx(5 * FT2_PER_M2, rel=1e-15)]
    c = row(r, "floor_area")
    assert (c.present, c.missing, c.filled_by_default, c.estimated) == (5, 2, 4, 4)
    assert [p.count for p in r.report.type_problems] == [2]


@pytest.mark.parametrize("two", [Decimal("2"), np.float64(2), np.int64(2), np.float32(2), 2, "2", "2.0", "+2", "02"])
def test_every_kind_of_number_is_converted_once(tmp_path, two):
    data = {"a": pd.Series([two, None], dtype=object)}
    assert values(run(tmp_path, data, "floor_area: {from: a, unit: m2}"), "floor_area") == [2 * FT2_PER_M2, None]


def test_decimal_columns_from_parquet_are_converted(tmp_path):
    column = pa.array([Decimal("2.00"), None], type=pa.decimal128(10, 2))
    pq.write_table(pa.table({"a": column}), tmp_path / "t.parquet")
    r = import_file(tmp_path / "t.parquet", make(tmp_path, "floor_area: {from: a, unit: m2}"), ONT)
    assert values(r, "floor_area") == [2 * FT2_PER_M2, None]


def test_pattern_converts_once_and_honors_missing_tokens(tmp_path):
    patterns = """
    - family: annual_energy
      from: "{fuel}|{end_use}"
      unit: kBtu
      fuels: {e: electricity}
      end_uses: {all: total}
      unmapped_fields: fail
      missing_tokens: ["-"]
    """
    r = run(tmp_path, {"e|all": ["1000", "-"]}, patterns=patterns)
    assert values(r, "annual_energy.electricity.total") == [pytest.approx(293.0710701722222, rel=1e-15), None]


def test_the_summary_says_how_many_values_were_filled_and_estimated(tmp_path):
    fields = "stories: {from: s, default: 1, default_is_estimate: true}\nfloor_area: {from: a}"
    lines = run(tmp_path, {"s": [3, None, None], "a": [1, 2, 3]}, fields).report.summary().splitlines()
    (stories,) = [line for line in lines if line.strip().startswith("stories")]
    assert "2 filled by default" in stories and "2 estimated" in stories
    (area,) = [line for line in lines if line.strip().startswith("floor_area [")]
    assert "filled" not in area and "estimated" not in area


def test_a_constant_is_not_flagged_as_having_an_unstated_unit(tmp_path):
    assert not row(run(tmp_path, {"x": [1]}, "floor_area: {constant: 5}"), "floor_area").unit_assumed


# --- rows and columns -------------------------------------------------------------------------------------------------


def test_every_kind_of_rule_keeps_rows_in_place_when_index_labels_repeat(tmp_path):
    index = pd.MultiIndex.from_tuples([("x", 1), ("x", 1), ("a", 0)], names=["p", "q"])
    df = pd.DataFrame({"s": ["3", None, "1"], "f": ["G", "O", None], "w": [0.5, 1.5, 2.5]}, index=index)
    fields = """
    stories: {function: band_to_integer, inputs: [s], args: {bands: {}}, default: 9, default_is_estimate: true}
    heating_fuel: {from: f, values: {G: natural_gas, O: fuel_oil}}
    weight: {from: w}
    sector: {constant: residential}
    """
    r = run(tmp_path, df, fields)
    assert r.table.index.equals(index) and r.table.index.names == ["p", "q"]
    assert values(r, "stories") == [3, 9, 1]
    assert values(r, "heating_fuel") == ["natural_gas", "fuel_oil", None]
    assert values(r, "weight") == [0.5, 1.5, 2.5]


def test_reordered_rows_are_noticed_when_index_labels_repeat(tmp_path, register):
    register("backwards")(lambda s: s.iloc[::-1])
    df = pd.DataFrame({"s": ["1", "2"]}, index=[7, 7])
    with pytest.raises(MappingError, match="same rows"):
        run(tmp_path, df, "stories: {function: backwards, inputs: [s]}")


def test_a_function_cannot_change_what_is_reported(tmp_path, register):
    @register("scribble_then_fail")
    def scribble_then_fail(s):
        s.iloc[:] = "scribbled"
        return pd.Series([None] * len(s), index=s.index, dtype=object)

    r = run(tmp_path, {"s": ["real"]}, "stories: {function: scribble_then_fail, inputs: [s]}", unmapped="report")
    assert [p.value for p in r.report.unrecognised] == ["real"]


def test_a_function_result_of_the_wrong_type_is_a_type_problem(tmp_path, register):
    register("as_float")(lambda s: s.astype("float64"))
    with pytest.raises(MappingError, match="location_county: 1 rows"):
        run(tmp_path, {"s": ["11001"]}, "location_county: {function: as_float, inputs: [s]}")


def test_unused_fields_may_repeat_or_have_names_that_are_not_text(tmp_path):
    patterns = """
    - family: annual_energy
      from: "{fuel}|{end_use}"
      unit: kWh
      fuels: {e: electricity}
      end_uses: {all: total}
      unmapped_fields: fail
    """
    df = pd.DataFrame([[1.0, 2, 3, 4, 5]], columns=["e|all", "b", "b", 5, None])
    r = run(tmp_path, df, patterns=patterns)
    assert values(r, "annual_energy.electricity.total") == [1]
    assert len(r.report.unused_fields) == 4


@pytest.mark.parametrize("dtype", ["int64[pyarrow]", "double[pyarrow]", "Int64", "category"])
def test_null_is_a_gap_in_every_column_type(tmp_path, dtype):
    s = pd.Series([4, None]).astype(dtype)
    r = run(tmp_path, {"a": s}, "stories: {from: a, default: 1, default_is_estimate: false}")
    assert values(r, "stories") == [4, 1]
    assert (row(r, "stories").filled_by_default, row(r, "stories").estimated) == (1, 0)


# --- functions and profiles -------------------------------------------------------------------------------------------


def test_band_to_integer_does_not_cut_off_a_fraction(tmp_path):
    got = functions.get_transform("band_to_integer")(pd.Series([2.5, np.inf, 2.0], dtype=object), bands={})
    assert [None if pd.isna(v) else v for v in got] == [None, None, 2]


@pytest.mark.parametrize("args", ["[1]", "null", "{bands: {x: [1]}}", "{bands: {x: {y: 1}}}", "{bands: {1: 2}}"])
def test_args_hold_only_plain_values_or_one_table(tmp_path, args):
    with pytest.raises(MappingError, match="stories: args: must map names to plain values"):
        make(tmp_path, f"stories: {{function: band_to_integer, inputs: [a], args: {args}}}")


@pytest.mark.parametrize(
    "name", ["__class__", "first_non_missing.__globals__", "' first_non_missing'", "First_non_missing", "builtins.eval"]
)
def test_only_an_exact_registered_name_works(tmp_path, name):
    with pytest.raises(MappingError, match="is not registered"):
        make(tmp_path, f"stories: {{function: {name}, inputs: [a]}}")


@pytest.mark.parametrize("raw", ["{}", "null", "x"])
def test_family_patterns_must_be_a_list(tmp_path, raw):
    head = HEAD + f"family_patterns: {raw}\n"
    with pytest.raises(MappingError, match="family_patterns: must be a list"):
        make(tmp_path, "floor_area: {from: a}", head=head)


def test_a_token_may_contain_text_that_looks_like_a_placeholder(tmp_path):
    patterns = """
    - family: annual_energy
      from: "{fuel}|{end_use}"
      unit: kWh
      fuels: {"{end_use}": electricity}
      end_uses: {all: total}
      unmapped_fields: fail
    """
    r = run(tmp_path, {"{end_use}|all": [3.0]}, patterns=patterns)
    assert values(r, "annual_energy.electricity.total") == [3]


def test_file_type_does_not_depend_on_the_case_of_the_extension(tmp_path):
    (tmp_path / "T.CSV").write_text("a\n4\n")
    assert values(import_file(tmp_path / "T.CSV", make(tmp_path, "stories: {from: a}"), ONT), "stories") == [4]


# --- shapes found in the real source files ----------------------------------------------------------------------------


def test_two_codes_in_one_field_are_split(tmp_path):
    fields = """
    location_county: {function: code_from_template, inputs: [c], args: {template: "G##?###?, G????????"}}
    location_puma: {function: code_from_template, inputs: [c], args: {template: "G???????, G########"}}
    """
    r = run(tmp_path, {"c": ["G0100230, G01000405"]}, fields)
    assert values(r, "location_county") == ["01023"]
    assert values(r, "location_puma") == ["01000405"]


def test_a_field_used_by_a_rule_may_sit_inside_the_shape_of_a_pattern(tmp_path):
    # One end use built by a rule from two fields, the rest by pattern: neither field is "unmapped".
    patterns = """
    - family: annual_energy
      from: "out.{fuel}.{end_use}..kwh"
      unit: kWh
      fuels: {e: electricity}
      end_uses: {all: total}
      unmapped_fields: fail
    """
    fields = "annual_energy.electricity.heating: {function: first_non_missing, inputs: [out.e.h..kwh, out.e.hb..kwh]}"
    data = {"out.e.all..kwh": [9.0], "out.e.h..kwh": [None], "out.e.hb..kwh": [2.0]}
    r = run(tmp_path, data, fields, patterns=patterns)
    assert values(r, "annual_energy.electricity.heating") == [2]
    assert (r.report.unmapped_fields, r.report.unused_fields) == ((), ())
