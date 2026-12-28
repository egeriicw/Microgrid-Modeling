"""Rules settled in the second review of the import engine, beyond what test_qa2_defects.py pins."""

from __future__ import annotations

import csv
import inspect

import numpy as np
import pandas as pd
import pytest

from microgrid.mapping import MappingError, functions, import_file, import_table, importer
from microgrid.ontology import load_ontology
from tests.mapping.helpers import make

ONT = load_ontology()
HEATING = "annual_energy.electricity.heating"


def run(tmp_path, data, fields="", **kw):
    return import_table(pd.DataFrame(data), make(tmp_path, fields, **kw), ONT)


def values(result, concept):
    return [None if pd.isna(v) else v for v in result.table[concept]]


def flags(result, concept="stories"):
    name = f"{concept}__estimated"
    return result.table[name].tolist() if name in result.table else [False] * len(result.table)


# --- sums and identifiers ---------------------------------------------------------------------------------------------


def test_a_partly_missing_row_and_a_bad_part_are_told_apart(tmp_path):
    data = {
        "h": pd.Series([1, None, None, "x"], dtype=object),
        "b": pd.Series([None, "2", "9" * 500, None], dtype=object),
    }
    r = run(tmp_path, data, f"{HEATING}: {{function: sum_fields, inputs: [h, b], unit: kWh}}", unmapped="report")
    assert r.report.concepts[0].partly_missing == 2
    assert [p.value for p in r.report.problems] == [(None, "9" * 500), ("x", None)]


@pytest.mark.parametrize(
    ("dtype", "limit"),
    [("float16", 2**11), ("float32", 2**24), ("Float32", 2**24), ("float[pyarrow]", 2**24), ("float64", 2**53)],
)
def test_whole_number_to_text_stops_where_the_column_type_stops_being_exact(tmp_path, dtype, limit):
    ids = pd.Series([limit - 1, limit, -limit]).astype(dtype)
    r = run(tmp_path, {"id": ids}, "model_id: {function: whole_number_to_text, inputs: [id]}", unmapped="report")
    assert values(r, "model_id") == [str(limit - 1), None, None]


def test_whole_number_to_text_knows_single_precision_inside_an_object_column():
    f = functions.get_transform("whole_number_to_text")
    s = pd.Series([np.float32(2**24), np.float64(2**24)], dtype=object)
    assert [None if pd.isna(v) else v for v in f(s)] == [None, "16777216"]


# --- numbers and yes/no in a profile ----------------------------------------------------------------------------------


@pytest.mark.parametrize("raw", ["010", "-010", "08", "007.5", "0x1F", "0b11", "0o17", "0O17", "00", "01e3"])
@pytest.mark.parametrize(
    "fields",
    [
        "stories: {{constant: {0}}}",
        "stories: {{from: a, default: {0}, default_is_estimate: true}}",
        "stories: {{from: a, missing_tokens: [{0}]}}",
        "stories: {{from: a, missing_tokens: {{a: [{0}]}}}}",
        "stories: {{from: a, estimate_when: [{0}]}}",
        "tenure: {{from: a, values: {{{0}: owner}}}}",
        "stories: {{function: first_informative, inputs: [a], args: {{skip: [[{0}]]}}}}",
    ],
)
def test_numbers_that_yaml_may_read_as_another_number_need_quotes(tmp_path, fields, raw):
    with pytest.raises(MappingError, match=f"{raw}.*quotes"):
        make(tmp_path, fields.format(raw))


def test_ordinary_numbers_and_quoted_codes_are_fine(tmp_path):
    fields = """
    stories: {from: a, missing_tokens: [0, 0.5, -0.5, 10, "010", "0x1F", 0a, 0-10, 1e+3], default: 10, default_is_estimate: true}
    """
    assert len(make(tmp_path, fields).rules[0].missing_tokens) == 9


@pytest.mark.parametrize("word", ["No", "yes", "true", "off"])
def test_yes_and_no_in_a_skip_list_need_quotes(tmp_path, word):
    fields = "location_state: {{function: first_informative, inputs: [a], args: {{skip: [[{}]]}}}}"
    with pytest.raises(MappingError, match="args.*quotes"):
        make(tmp_path, fields.format(word))
    make(tmp_path, fields.format(f"'{word}'"))


@pytest.mark.parametrize("word", ["yes", "No", "ON", "off"])
def test_yes_and_no_as_a_key_need_quotes(tmp_path, word):
    """YAML reads them as true and false, which never match the text in a file."""
    fields = "tenure: {{from: a, values: {{{}: owner, x: renter}}}}"
    with pytest.raises(MappingError, match=f"{word} .*quotes"):
        make(tmp_path, fields.format(word))
    assert make(tmp_path, fields.format(f"'{word}'")).rules[0].values[0] == (word, "owner")


def test_true_and_false_as_keys_are_for_a_column_of_true_and_false(tmp_path):
    fields = "tenure: {from: f, values: {true: owner, false: renter}}"
    assert values(run(tmp_path, {"f": [True, False]}, fields), "tenure") == ["owner", "renter"]
    with pytest.raises(MappingError, match="(?s)'true' in 'f' is not in the profile's values table"):
        run(tmp_path, {"f": ["true", "false"]}, fields)


@pytest.mark.parametrize(
    "setting", ["missing_tokens: [-1, -1.0]", "missing_tokens: {a: [2, 2.0]}", "estimate_when: [3, 3.0]"]
)
def test_one_number_in_two_forms_is_listed_twice(tmp_path, setting):
    with pytest.raises(MappingError, match="twice"):
        make(tmp_path, f"stories: {{from: a, {setting}}}")


# --- estimates come only from a value that was used -------------------------------------------------------------------


@pytest.mark.parametrize("rule", ["first_non_missing", "first_informative"])
def test_only_the_input_that_gave_the_result_can_make_it_an_estimate(tmp_path, rule):
    args = ", args: {skip: [[skipped], []]}" if rule == "first_informative" else ""
    fields = f"stories: {{function: {rule}, inputs: [a, b], estimate_when: [5, skipped]{args}}}"
    r = run(tmp_path, {"a": pd.Series([5, 3, None, None], dtype=object), "b": [1, 5, 5, 2]}, fields)
    assert values(r, "stories") == [5, 3, 5, 2]
    assert flags(r) == [True, False, True, False]
    # the first input's 5 is a missing code, so it is discarded and says nothing about the result
    fields = fields.replace("estimate_when", "missing_tokens: {a: [5]}, estimate_when")
    r = run(tmp_path, {"a": pd.Series([5, 5], dtype=object), "b": [1, 5]}, fields)
    assert flags(r) == [False, True]


def test_a_skipped_value_does_not_make_the_result_an_estimate(tmp_path):
    fields = "stories: {function: first_informative, inputs: [a, b], args: {skip: [[x], []]}, estimate_when: [x]}"
    r = run(tmp_path, {"a": ["x"], "b": ["3"]}, fields)
    assert (values(r, "stories"), flags(r)) == ([3], [False])
    assert r.report.never_seen == ()  # it did occur; it just did not count


def test_every_part_of_a_sum_is_used(tmp_path):
    fields = f"{HEATING}: {{function: sum_fields, inputs: [h, b], unit: kWh, estimate_when: [2]}}"
    assert flags(run(tmp_path, {"h": [1, 2, 1], "b": [2, 1, 1]}, fields), HEATING) == [True, True, False]


def test_overlap_is_refused_only_where_the_value_can_never_be_used(tmp_path):
    rule = "stories: {{function: first_non_missing, inputs: [a, b], missing_tokens: {}, estimate_when: [x]}}"
    make(tmp_path, rule.format("{a: [x]}"))
    for tokens in ("{a: [x], b: [x]}", "[x]"):
        with pytest.raises(MappingError, match="estimate_when.*missing_tokens"):
            make(tmp_path, rule.format(tokens))


# --- a number in the profile, text in the source ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "rule",
    [
        "{from: a, missing_tokens: [-9999]}",
        "{from: a, missing_tokens: {a: [-9999]}}",
        "{from: a, estimate_when: [-9999]}",
        "{function: first_informative, inputs: [a], args: {skip: [[-9999]]}}",
    ],
)
@pytest.mark.parametrize("text", ["-9999", "-9999.0"])
def test_a_number_that_stands_in_the_source_as_text_stops_the_import(tmp_path, rule, text):
    with pytest.raises(MappingError, match=f"stories.*-9999.*'{text}'.*quotes"):
        run(tmp_path, {"a": ["3", text]}, f"stories: {rule}", unmapped="report")


def test_the_same_in_a_csv_and_through_a_pattern(tmp_path):
    (tmp_path / "t.csv").write_text("use.e.all\n1\n-9999\n")
    pattern = """
    - family: annual_energy
      from: "use.{fuel}.{end_use}"
      unit: kWh
      fuels: {e: electricity}
      end_uses: {all: total}
      unmapped_fields: fail
      missing_tokens: [-9999]
    """
    with pytest.raises(MappingError, match="t.csv.*-9999.*quotes"):
        import_file(tmp_path / "t.csv", make(tmp_path, patterns=pattern), ONT)
    quoted = make(tmp_path, patterns=pattern.replace("[-9999]", "['-9999']"))
    assert values(import_file(tmp_path / "t.csv", quoted, ONT), "annual_energy.electricity.total") == [1, None]


def test_no_false_alarm_when_the_number_does_occur_or_the_text_is_another_number(tmp_path):
    data = {"a": pd.Series([9, "9", 1], dtype=object)}
    assert values(run(tmp_path, data, "stories: {from: a, missing_tokens: [9]}"), "stories") == [None, 9, 1]
    r = run(tmp_path, {"a": ["99", "n9"]}, "model_id: {from: a, missing_tokens: [9]}")
    assert r.report.never_seen == (("model_id", "missing_tokens", 9),)


# --- patterns ---------------------------------------------------------------------------------------------------------


def test_ignoring_a_field_that_is_read_is_an_error(tmp_path):
    pattern = """
    - family: annual_energy
      from: "use.{fuel}.{end_use}"
      unit: kWh
      fuels: {elec: electricity}
      end_uses: {all: total}
      unmapped_fields: fail
      ignore: [use.elec.heat]
    """
    data = {"use.elec.all": [3.0], "use.elec.heat": [2.0]}
    with pytest.raises(MappingError, match="ignore.*'use.elec.heat'"):
        run(tmp_path, data, f"{HEATING}: {{from: use.elec.heat, unit: kWh}}", patterns=pattern)


# --- CSV --------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("text", ["a,b", "a,b\n", "a,b\r\n", '\ufeffa,"b"', 'a,"b\nc"'])
def test_a_header_alone_is_a_table_without_rows(tmp_path, text):
    (tmp_path / "t.csv").write_text(text, encoding="utf-8", newline="")
    r = import_file(tmp_path / "t.csv", make(tmp_path, "floor_area: {from: a}"), ONT)
    assert (len(r.table), r.report.rows_in) == (0, 0)


@pytest.mark.parametrize("quote", ['"', ""])
def test_cells_up_to_the_limit_are_read_and_longer_ones_say_so(tmp_path, monkeypatch, quote):
    path, before = tmp_path / "t.csv", csv.field_size_limit()
    path.write_text(f'a,shape\n1,{quote}{"x" * 3_000_000}{quote}\n"2",y\n')
    profile = make(tmp_path, "floor_area: {from: a}\nmodel_id: {from: shape}")
    assert [len(v) for v in import_file(path, profile, ONT).table["model_id"]] == [3_000_000, 1]
    monkeypatch.setattr(importer, "MAX_CELL", 2_000_000)
    with pytest.raises(MappingError, match="t.csv.*longer than 2,000,000 characters"):
        import_file(path, profile, ONT)
    assert csv.field_size_limit() == before


def test_a_row_past_the_read_block_says_what_the_limit_is(tmp_path, monkeypatch):
    monkeypatch.setattr(importer, "_CSV_BLOCK", 1000)
    (tmp_path / "t.csv").write_text("a,b\n1,x\n" + "2," + "y" * 5000 + "\n3,z\n")
    with pytest.raises(MappingError, match="t.csv.*row.*longer than 1,000 bytes"):
        import_file(tmp_path / "t.csv", make(tmp_path, "floor_area: {from: a}"), ONT)


# --- notes ------------------------------------------------------------------------------------------------------------


def test_notes_appear_where_they_apply(tmp_path):
    fields = f"{HEATING}: {{function: sum_fields, inputs: [h, b], unit: kWh}}\nfloor_area: {{from: a, unit: ft2}}"
    r = run(tmp_path, {"h": [-1.0], "b": [2.0], "a": ["1.1"]}, fields)
    assert values(r, HEATING) == [1]  # a negative part passes, because the limit is on the sum
    notes = "\n".join(r.report.notes)
    assert f"{HEATING}: the allowed range applies to the result, not to each part" in notes
    assert "floor_area: number text with decimals is rounded to the nearest float" in notes
    assert r.report.to_dict()["notes"] == list(r.report.notes)
    assert all(n in r.report.summary() for n in r.report.notes)
    assert run(tmp_path, {"a": ["1", "2.0"]}, "floor_area: {from: a, unit: ft2}").report.notes == ()


def test_a_sum_without_an_allowed_range_has_no_note(tmp_path):
    fields = "annual_energy.electricity.net: {function: sum_fields, inputs: [h, b], unit: kWh}"
    assert run(tmp_path, {"h": [-1.0], "b": [0.5]}, fields).report.notes == ()


def test_the_blank_line_note_is_for_csv_files_with_one_column(tmp_path):
    (tmp_path / "one.csv").write_text("a\n1\n\n2\n")
    (tmp_path / "two.csv").write_text("a,b\n1,\n")
    profile = make(tmp_path, "floor_area: {from: a, unit: ft2}")
    r = import_file(tmp_path / "one.csv", profile, ONT)
    assert len(r.table) == 2 and any("blank line" in n for n in r.report.notes)
    assert import_file(tmp_path / "two.csv", profile, ONT).report.notes == ()


def test_the_module_says_what_it_leaves_alone():
    text = inspect.getdoc(importer) or ""
    assert all(w in text for w in ("not its parts", "nearest float", "blank line"))
