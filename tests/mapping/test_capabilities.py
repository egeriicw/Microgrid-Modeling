"""What the real source tables need beyond plain renaming, and the points the independent review asked to close."""

from __future__ import annotations

import json
import time
from decimal import Decimal
from fractions import Fraction

import numpy as np
import pandas as pd
import pytest

from microgrid.mapping import MappingError, functions, import_file, import_table
from microgrid.ontology import load_ontology
from tests.mapping.helpers import make

ONT = load_ontology()
FT2_PER_M2 = 1 / 0.09290304


def run(tmp_path, data, fields="", **kw):
    return import_table(pd.DataFrame(data), make(tmp_path, fields, **kw), ONT)


def values(result, concept):
    return [None if pd.isna(v) else v for v in result.table[concept]]


def row(result, concept):
    return next(c for c in result.report.concepts if c.concept == concept)


def call(name, *columns, **args):
    out = functions.get_transform(name)(*(pd.Series(list(c), dtype=object) for c in columns), **args)
    return [None if pd.isna(v) else v for v in out]


# --- 1. sums ----------------------------------------------------------------------------------------------------------


def test_sum_fields():
    assert call("sum_fields", [1, 1.5, None, None], [2, "0.5", 3, None]) == [3, 2.0, None, None]
    assert call("sum_fields", [1, None, None], [2, 3, None], missing_as_zero=True) == [3, 3, None]
    big = 2**60 + 1
    assert call("sum_fields", [big], [str(big)]) == [2 * big]
    assert call("sum_fields", [Decimal("0.5")], [Fraction(1, 4)]) == [0.75]
    assert call("sum_fields", [1, True, 1], ["x", 1, "1,000"], missing_as_zero=True) == [None, None, None]
    with pytest.raises(MappingError, match="missing_as_zero"):
        call("sum_fields", [1], missing_as_zero="yes")


def test_sum_fields_of_number_columns_follows_the_same_rules():
    a, b = pd.Series([1.0, np.nan, np.nan]), pd.Series([0.5, 2.0, np.nan])
    f = functions.get_transform("sum_fields")
    assert f(a, b).fillna(-1).tolist() == [1.5, -1, -1]
    assert f(a, b, missing_as_zero=True).fillna(-1).tolist() == [1.5, 2, -1]


def test_a_row_with_only_some_parts_is_missing_and_counted_but_does_not_stop_the_import(tmp_path):
    fields = """
    annual_energy.electricity.heating: {function: sum_fields, inputs: [h, b], unit: MWh, default: 0, default_is_estimate: true}
    """
    r = run(tmp_path, {"h": [1.0, 2.0, None], "b": [0.5, None, None]}, fields)
    concept = "annual_energy.electricity.heating"
    assert values(r, concept) == [1500, None, 0]  # the default is only for rows with no part at all
    assert (row(r, concept).partly_missing, row(r, concept).missing) == (1, 1)
    assert "1 missing because only some of their source fields have a value" in r.report.summary()


def test_a_part_that_is_not_a_number_still_stops_the_import(tmp_path):
    fields = "annual_energy.electricity.heating: {function: sum_fields, inputs: [h, b], unit: kWh}"
    with pytest.raises(MappingError, match="'about 3'"):
        run(tmp_path, {"h": [1.0, 2.0], "b": ["about 3", 1.0]}, fields)


# --- 2. whole number to text ------------------------------------------------------------------------------------------


def test_whole_number_to_text():
    good = [7, 7.0, np.int64(123), Decimal("12"), "0042", "5.0", 10**17, 2**60 + 1, None]
    assert call("whole_number_to_text", good) == [
        "7", "7", "123", "12", "0042", "5", "100000000000000000", str(2**60 + 1), None,
    ]  # fmt: skip
    # above 2**53 a float may already have lost its last digits, so it cannot be trusted as an identifier
    assert call("whole_number_to_text", [1.5, True, "x", "", np.inf, 2.0**53 + 2, "1.5"]) == [None] * 7


def test_model_id_from_a_whole_number_column(tmp_path):
    r = run(tmp_path, {"id": [123, 100000]}, "model_id: {function: whole_number_to_text, inputs: [id]}")
    assert values(r, "model_id") == ["123", "100000"]


# --- 3. first informative field, then a table; missing tokens per field -----------------------------------------------

SHARED = """
heating_system:
  function: first_informative
  inputs: [shared, own]
  args: {skip: [[None, Cooling Only], []]}
  values: {Shared Boiler: boiler, Furnace: furnace, None: none}
"""


def test_first_informative_then_translate(tmp_path):
    data = {"shared": ["None", "Cooling Only", "Shared Boiler", None], "own": ["Furnace", "None", "Shared", "Furnace"]}
    r = run(tmp_path, data, SHARED)
    assert values(r, "heating_system") == ["furnace", "none", "boiler", "furnace"]
    assert row(r, "heating_system").rule == "function"


def test_a_function_result_not_in_the_table_is_unrecognised(tmp_path):
    data = {"shared": ["None", "None"], "own": ["Stove", "Furnace"]}
    with pytest.raises(MappingError, match="'Stove'.*first_informative.*values table"):
        run(tmp_path, data, SHARED)
    r = run(tmp_path, data, SHARED, unmapped="report")
    assert [(p.value, p.count) for p in r.report.unrecognised] == [("Stove", 1)]


def test_a_row_with_nothing_informative_is_unrecognised(tmp_path):
    with pytest.raises(MappingError, match="'None'.*first_informative.*gave no value"):
        run(tmp_path, {"shared": ["None"], "own": [None]}, SHARED)


@pytest.mark.parametrize("skip", ["[[a]]", "[[a], [b], [c]]", "x", "[a, b]", "{x: a}"])
def test_first_informative_needs_one_list_per_input(tmp_path, skip):
    with pytest.raises(MappingError, match="heating_system.*skip"):
        make(tmp_path, SHARED.replace("[[None, Cooling Only], []]", skip))


def test_values_after_a_function_are_checked_at_load(tmp_path):
    with pytest.raises(MappingError, match="heating_system.*'oven'"):
        make(tmp_path, SHARED.replace("furnace", "oven"))


def test_missing_tokens_per_field(tmp_path):
    fields = """
    stories: {function: first_non_missing, inputs: [a, b], missing_tokens: {a: [0, None], b: [-9999]}}
    """
    r = run(tmp_path, {"a": [0, "None", 3], "b": [5, -9999, 0]}, fields)
    assert values(r, "stories") == [5, None, 3]
    assert row(r, "stories").removed_by_missing_tokens == 3
    with pytest.raises(MappingError, match="stories.*missing_tokens.*'c'"):
        make(tmp_path, fields.replace("b: [-9999]", "c: [-9999]"))


# --- 4. fields a pattern should leave alone ---------------------------------------------------------------------------

PATTERN = """
- family: annual_energy
  from: "use.{fuel}.{end_use}.kwh"
  unit: kWh
  fuels: {elec: electricity, gas: natural_gas}
  end_uses: {all: total, heat: heating}
  unmapped_fields: fail
  ignore: [use.elec.all.jan.kwh]
"""
ENERGY = {"use.elec.all.kwh": [5.0], "use.gas.heat.kwh": [2.0], "use.gas.all.kwh": [3.0], "use.elec.all.jan.kwh": [1.0]}


def test_ignored_fields(tmp_path):
    r = run(tmp_path, ENERGY, patterns=PATTERN)
    assert r.report.ignored_fields == ("use.elec.all.jan.kwh",)
    assert "use.elec.all.jan.kwh" in r.report.unused_fields
    assert r.report.unmapped_fields == ()


def test_an_ignored_field_must_exist_and_must_need_ignoring(tmp_path):
    with pytest.raises(MappingError, match="ignore.*'use.elec.all.jan.kwh'"):
        run(tmp_path, {k: v for k, v in ENERGY.items() if "jan" not in k}, patterns=PATTERN)
    with pytest.raises(MappingError, match="ignore.*'use.elec.all.kwh'.*mapped"):
        make(tmp_path, patterns=PATTERN.replace("[use.elec.all.jan.kwh]", "[use.elec.all.kwh]"))
    with pytest.raises(MappingError, match="ignore.*'other'.*does not fit"):
        make(tmp_path, patterns=PATTERN.replace("[use.elec.all.jan.kwh]", "[other]"))


def test_absent_pairs(tmp_path):
    r = run(tmp_path, ENERGY, patterns=PATTERN)
    assert r.report.absent_pairs == (("annual_energy.electricity.heating", "use.elec.heat.kwh"),)
    assert r.report.to_dict()["absent_pairs"] == [
        {"concept": "annual_energy.electricity.heating", "field": "use.elec.heat.kwh"}
    ]
    assert "use.elec.heat.kwh" in r.report.summary()
    with pytest.raises(MappingError, match="use.elec.heat.kwh"):
        run(tmp_path, ENERGY, patterns=PATTERN + "  absent_pairs: fail\n")
    make(tmp_path, patterns=PATTERN + "  absent_pairs: report\n")


def test_a_pair_filled_through_another_pattern_is_not_absent(tmp_path):
    second = (
        PATTERN.replace("kwh", "mwh")
        .replace("kWh", "MWh")
        .replace("all: total, ", "")
        .replace("gas: natural_gas", "g2: natural_gas")
    )
    second = second.replace("  ignore: [use.elec.all.jan.mwh]\n", "")
    data = ENERGY | {"use.elec.heat.mwh": [1.0]}
    with pytest.raises(MappingError, match="'g2'"):
        run(tmp_path, data, patterns=PATTERN + second)
    r = run(tmp_path, data, patterns=PATTERN + second.replace(", g2: natural_gas", ""))
    assert r.report.absent_pairs == ()


# --- 5 and 6. units on functions, numeric missing codes ---------------------------------------------------------------


def test_unit_on_a_function(tmp_path):
    fields = (
        "floor_area: {function: first_non_missing, inputs: [a, b], unit: m2, default: 5, default_is_estimate: false}"
    )
    r = run(tmp_path, {"a": [None, 1.0, None], "b": ["2", 9.0, None]}, fields)
    assert values(r, "floor_area") == [2 * FT2_PER_M2, FT2_PER_M2, 5]
    assert (row(r, "floor_area").source_unit, row(r, "floor_area").unit_assumed) == ("m2", False)


@pytest.mark.parametrize("dtype", ["int64", "float64", "Int64", "object", "double[pyarrow]"])
def test_numeric_missing_codes(tmp_path, dtype):
    s = pd.Series([-9999, 3, -9999]).astype(dtype)
    r = run(tmp_path, {"a": s}, "stories: {from: a, missing_tokens: [-9999]}")
    assert values(r, "stories") == [None, 3, None]
    assert row(r, "stories").removed_by_missing_tokens == 2


def test_a_number_code_and_a_text_code_are_different(tmp_path):
    data = {"a": pd.Series([9, "9", True], dtype=object)}
    r = run(tmp_path, data, "tenure: {from: a, missing_tokens: [9]}", unmapped="report")
    assert {repr(p.value) for p in r.report.unrecognised} == {"'9'", "True"}
    r = run(tmp_path, data, "tenure: {from: a, missing_tokens: ['9']}", unmapped="report")
    assert {repr(p.value) for p in r.report.unrecognised} == {"9", "True"}


def test_removing_a_code_from_whole_numbers_keeps_every_digit(tmp_path):
    big = 2**62 + 1
    assert values(run(tmp_path, {"a": [big, -1]}, "stories: {from: a, missing_tokens: [-1]}"), "stories") == [big, None]


def test_tokens_that_never_occur_are_mentioned(tmp_path):
    fields = """
    stories: {from: s, missing_tokens: [None, n/a]}
    floor_area: {from: a, unit: ft2}
    """
    r = run(tmp_path, {"s": ["None", "2"], "a": [1, 2]}, fields)
    assert r.report.never_seen == (("stories", "missing_tokens", "n/a"),)
    assert row(r, "stories").removed_by_missing_tokens == 1
    assert "stories: missing_tokens 'n/a' never occurred" in r.report.summary()
    assert "1 removed by missing_tokens" in r.report.summary()


def test_a_pattern_token_is_unseen_only_if_no_field_has_it(tmp_path):
    r = run(tmp_path, ENERGY | {"use.gas.all.kwh": ["-"]}, patterns=PATTERN + "  missing_tokens: ['-', x]\n")
    assert r.report.never_seen == (("use.{fuel}.{end_use}.kwh", "missing_tokens", "x"),)


# --- 7. estimates row by row ------------------------------------------------------------------------------------------


def test_estimate_when(tmp_path):
    fields = """
    stories:
      function: band_to_integer
      inputs: [s]
      args: {bands: {"15_25": 20, over_25: 30}}
      estimate_when: ["15_25", over_25]
      default: 1
      default_is_estimate: true
    dwelling_units: {from: u, estimate_when: [-1, 4], missing_tokens: [None], default: 1, default_is_estimate: false}
    weight: {from: w}
    """
    data = {"s": ["3", "15_25", "over_25", None], "u": [4, 2, "None", 4], "w": [1, 1, 1, 1]}
    r = run(tmp_path, data, fields)
    assert values(r, "stories") == [3, 20, 30, 1]
    assert r.table["stories__estimated"].tolist() == [False, True, True, True]
    assert r.table["dwelling_units__estimated"].tolist() == [True, False, False, True]
    assert r.table["stories__estimated"].dtype == bool
    assert "weight__estimated" not in r.table
    assert r.report.never_seen == (("dwelling_units", "estimate_when", -1),)
    for c in r.report.concepts:
        assert c.estimated == (r.table[f"{c.concept}__estimated"].sum() if f"{c.concept}__estimated" in r.table else 0)


def test_a_filled_row_gets_the_column_even_when_the_default_is_not_an_estimate(tmp_path):
    r = run(tmp_path, {"u": [None, 2]}, "dwelling_units: {from: u, default: 1, default_is_estimate: false}")
    assert r.table["dwelling_units__estimated"].tolist() == [False, False]


def test_a_row_that_ends_up_missing_is_not_an_estimate(tmp_path):
    r = run(tmp_path, {"f": ["Coal", "Coal"]}, "heating_fuel: {from: f, estimate_when: [Coal]}", unmapped="report")
    assert row(r, "heating_fuel").estimated == 0
    assert "heating_fuel__estimated" not in r.table


@pytest.mark.parametrize(
    ("rule", "message"),
    [
        ("{from: a, estimate_when: [x], missing_tokens: [x]}", "estimate_when.*missing_tokens"),
        ("{function: first_non_missing, inputs: [a], is_estimate: true, estimate_when: [x]}", "is_estimate"),
        ("{from: a, estimate_when: x}", "estimate_when"),
        ("{constant: 1, estimate_when: [x]}", "unknown key"),
        ("{from: a, missing_tokens: [true]}", "missing_tokens"),
        ("{from: a, missing_tokens: {}}", "missing_tokens"),
        ("{from: a, missing_tokens: [.nan]}", "missing_tokens"),
        ("{from: a, estimate_when: [15_25]}", "15_25.*quotes"),
        ("{from: a, estimate_when: [1:30]}", "1:30.*quotes"),
        ("{constant: 0}", "constant.*range"),
        ("{from: a, default: 1000000000000000000000, default_is_estimate: true}", "too large"),
    ],
)
def test_bad_settings(tmp_path, rule, message):
    with pytest.raises(MappingError, match=f"(?s){message}"):
        make(tmp_path, f"stories: {rule}")


# --- 8. range ---------------------------------------------------------------------------------------------------------


def test_values_out_of_range(tmp_path):
    data = {"a": [-5.0, 2.0, -5.0], "y": [0, 1950, 9999]}
    fields = "floor_area: {from: a, unit: m2}\nyear_built: {from: y}"
    with pytest.raises(MappingError) as e:
        run(tmp_path, data, fields)
    for part in ("floor_area: 2 rows", "-5.0 m2", "(2 rows)", "minimum 0 ft2", "9999", "maximum 2100"):
        assert part in str(e.value)
    r = run(tmp_path, data, fields, unmapped="report")
    assert values(r, "year_built") == [None, 1950, None]
    assert [(p.concept, p.count) for p in r.report.range_problems] == [("floor_area", 2), ("year_built", 2)]
    assert [(p["concept"], p["count"]) for p in r.report.to_dict()["range_problems"]] == [
        ("floor_area", 2),
        ("year_built", 2),
    ]


# --- the review's notes -----------------------------------------------------------------------------------------------


def test_bad_values_are_listed_one_by_one_up_to_a_limit(tmp_path):
    bad = ["x0"] * 5 + [f"x{i}" for i in range(100)]
    with pytest.raises(MappingError) as e:
        run(tmp_path, {"a": bad, "f": bad}, "floor_area: {from: a}\nheating_fuel: {from: f}")
    text = str(e.value)
    assert "'x0' is not a valid number (6 rows)" in text
    assert text.count("and 80 further distinct values in 80 rows") == 2
    assert len(text.splitlines()) < 60
    assert sum(p.count for p in e.value.problems) == 210 and len(e.value.problems) == 200

    r = run(tmp_path, {"a": bad, "f": bad}, "floor_area: {from: a}\nheating_fuel: {from: f}", unmapped="report")
    assert len(r.report.unrecognised) == 100 and len(r.report.problems) == 200
    d = r.report.to_dict()
    assert json.loads(json.dumps(d, allow_nan=False)) == d
    (area,) = d["type_problems"]
    assert (area["count"], len(area["values"]), area["values"][0]) == (105, 20, {"value": "x0", "count": 6})
    assert (area["further_values"], area["further_rows"]) == (80, 80)
    assert len(d["unrecognised_values"]) == 20
    assert d["unrecognised_values_not_shown"] == [{"concept": "heating_fuel", "values": 80, "rows": 80}]
    assert r.report.summary().count("and 80 further distinct values in 80 rows") == 2


def test_a_very_long_value_does_not_flood_the_message(tmp_path):
    with pytest.raises(MappingError) as e:
        run(tmp_path, {"f": ["z" * 100_000]}, "heating_fuel: {from: f}")
    assert len(str(e.value)) < 1000
    assert e.value.problems[0].value == "z" * 100_000


@pytest.mark.parametrize("concept", ["model_id", "location_state"])
def test_blank_text_is_missing_for_text_and_codes(tmp_path, concept):
    r = run(tmp_path, {"a": ["", "  ", "\t", "DC", None]}, f"{concept}: {{from: a}}")
    assert values(r, concept) == [None, None, None, "DC", None]
    assert row(r, concept).missing == 4
    r = run(tmp_path, {"a": ["", "DC"]}, f"{concept}: {{from: a, default: XX, default_is_estimate: true}}")
    assert values(r, concept) == ["XX", "DC"]


def test_blank_input_to_a_code_function_is_missing(tmp_path):
    fields = 'location_state: {function: code_from_template, inputs: [a], args: {template: "##"}}'
    assert values(run(tmp_path, {"a": [" ", "11"]}, fields), "location_state") == [None, "11"]


@pytest.mark.parametrize(
    "big", ["9" * 30, 2**63, -(2**70), 1e300, "1e30", "9" * 5000, "1e99999999999", Fraction(10**30)]
)
def test_one_number_too_large_is_a_reported_problem(tmp_path, big):
    df = {"n": pd.Series([big, 2], dtype=object)}
    r = run(tmp_path, df, "stories: {from: n}", unmapped="report")
    assert values(r, "stories") == [None, 2]
    assert [(p.kind, p.count) for p in r.report.problems] == [("too_large", 1)]
    with pytest.raises(MappingError, match="stories.*too large"):
        run(tmp_path, df, "stories: {from: n}")


@pytest.mark.parametrize("s", [pd.Series([1e300, 2.0]), pd.Series([2**64 - 1, 2], dtype="uint64")])
def test_a_number_column_with_one_number_too_large(tmp_path, s):
    r = run(tmp_path, {"n": s}, "stories: {from: n}", unmapped="report")
    assert values(r, "stories") == [None, 2]
    assert [(p.kind, p.value) for p in r.report.problems] == [("too_large", s[0])]


@pytest.mark.parametrize("big", [1e308, Decimal("1e308"), 10**400, "1e400"])
@pytest.mark.parametrize("dtype", [object, "float64"])
def test_a_number_too_large_to_convert_is_a_reported_problem(tmp_path, big, dtype):
    if dtype == "float64" and big != 1e308:
        pytest.skip("not a float")
    r = run(tmp_path, {"a": pd.Series([big, 1.0], dtype=dtype)}, "floor_area: {from: a, unit: m2}", unmapped="report")
    assert values(r, "floor_area") == [None, FT2_PER_M2]
    assert [(p.kind, p.value) for p in r.report.problems] == [("too_large", big)]


@pytest.mark.parametrize(
    "text", ["9007199254740993.0", "9007199254740993", "+9007199254740993.000", "9007199254740993e0"]
)
def test_whole_number_text_is_read_exactly(tmp_path, text):
    assert values(run(tmp_path, {"n": [text]}, "stories: {from: n}"), "stories") == [9007199254740993]


def test_the_same_table_cannot_hold_true_and_1(tmp_path):
    with pytest.raises(MappingError, match="keys True and 1 .*same"):
        make(tmp_path, "tenure: {from: a, values: {true: owner, 1: renter}}")


def test_problems_found_while_importing_a_file_name_the_file(tmp_path):
    path = tmp_path / "homes.csv"
    path.write_text("f\nCoal\n")
    with pytest.raises(MappingError, match="homes.csv.*(?s:.)*'Coal'") as e:
        import_file(path, make(tmp_path, "heating_fuel: {from: f}"), ONT)
    assert [p.value for p in e.value.problems] == ["Coal"]


@pytest.mark.parametrize(
    "text",
    [
        'a,note\n1,x\n2,"y\n',
        'a,note\n1,"cut\n2,"x\n',  # quotes balance, and a row would still vanish into the first note
        'a,note\n1,"x"y\n',
        'a,note\n1,x\n2,"y',
    ],
)
def test_broken_quoting_in_a_csv_stops_the_import(tmp_path, text):
    path = tmp_path / "t.csv"
    path.write_text(text)
    with pytest.raises(MappingError, match="t.csv.*quot"):
        import_file(path, make(tmp_path, "floor_area: {from: a}"), ONT)


def test_proper_quoting_in_a_csv(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text('a,note\r\n1,"say ""hi"", you"\r\n\r\n"2","line\r\nbreak"\r\n3,5" pipe\r\n4,""\r\n')
    r = import_file(path, make(tmp_path, "floor_area: {from: a}\nmodel_id: {from: note}"), ONT)
    assert values(r, "floor_area") == [1, 2, 3, 4]
    assert values(r, "model_id") == ['say "hi", you', "line\r\nbreak", '5" pipe', None]


def test_one_bad_value_among_many_distinct_numbers_is_quick(tmp_path):
    n = 200_000
    a = pd.Series(np.random.default_rng(0).random(n), dtype=object)
    a[7] = "bad"
    profile = make(tmp_path, "floor_area: {from: a, unit: m2}", unmapped="report")
    start = time.perf_counter()
    r = import_table(pd.DataFrame({"a": a}), profile, ONT)
    seconds = time.perf_counter() - start
    assert [p.value for p in r.report.problems] == ["bad"]
    assert seconds < 10  # about 1 s; asking about each distinct value separately took minutes
