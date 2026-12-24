"""Second review of the import engine: each test here pins a defect and fails until it is fixed. All data synthetic."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.mapping import MappingError, import_file, import_table
from microgrid.ontology import load_ontology
from tests.mapping.helpers import make

ONT = load_ontology()
HEATING = "annual_energy.electricity.heating"


def run(tmp_path, data, fields="", **kw):
    return import_table(pd.DataFrame(data), make(tmp_path, fields, **kw), ONT)


@pytest.mark.parametrize("args", ["", ", args: {missing_as_zero: true}"], ids=["strict", "missing_as_zero"])
@pytest.mark.parametrize("bad", ["about 3", True, np.inf], ids=str)
def test_an_unusable_part_beside_a_missing_part_is_not_passed_off_as_partly_missing(tmp_path, bad, args):
    """The row holds a value that cannot be added. It must be reported as such, and stop a ``fail`` import, exactly as
    it does when the other part is present.
    """
    data = {"h": [1.0, None], "b": pd.Series([1, bad], dtype=object)}
    fields = f"{HEATING}: {{function: sum_fields, inputs: [h, b], unit: kWh{args}}}"
    r = run(tmp_path, data, fields, unmapped="report")
    assert sum(p.count for p in r.report.problems) == 1
    assert r.report.concepts[0].partly_missing == 0
    with pytest.raises(MappingError):
        run(tmp_path, data, fields)


def test_a_single_precision_identifier_that_may_have_lost_digits_is_refused(tmp_path):
    # float32 holds whole numbers exactly only up to 2**24: 16777217 arrives as 16777216, another building's number
    ids = pd.Series([16777217, 5], dtype="float32")
    r = run(tmp_path, {"id": ids}, "model_id: {function: whole_number_to_text, inputs: [id]}", unmapped="report")
    assert [None if pd.isna(v) else v for v in r.table["model_id"]] == [None, "5"]


def test_single_precision_parts_are_added_in_double_precision(tmp_path):
    data = {"h": pd.Series([1e8], dtype="float32"), "b": pd.Series([1.0], dtype="float32")}
    r = run(tmp_path, data, f"{HEATING}: {{function: sum_fields, inputs: [h, b], unit: kWh}}")
    assert r.table[HEATING].tolist() == [100_000_001.0]


@pytest.mark.parametrize(
    "rule",
    ["{constant: 010}", "{from: a, default: 010, default_is_estimate: false}", "{from: a, missing_tokens: [010]}"],
)
def test_a_number_with_a_leading_zero_is_not_read_as_octal(tmp_path, rule):
    """YAML 1.1 reads 010 as 8. The loader already refuses 15_25 and 1:30 for the same reason."""
    with pytest.raises(MappingError, match="010.*quotes"):
        make(tmp_path, f"stories: {rule}")


def test_estimate_when_and_missing_tokens_overlap_is_refused_in_the_per_field_form_too(tmp_path):
    with pytest.raises(MappingError, match="estimate_when.*missing_tokens"):
        make(tmp_path, "stories: {from: a, missing_tokens: {a: [x]}, estimate_when: [x]}")


def test_a_skip_list_does_not_take_an_unquoted_no_as_false(tmp_path):
    """The other lists of source values refuse this. Here the text "No" is then never skipped and becomes the result."""
    with pytest.raises(MappingError):
        make(tmp_path, "location_state: {function: first_informative, inputs: [a, b], args: {skip: [[No], []]}}")


def test_the_same_number_listed_twice_in_two_forms_is_refused(tmp_path):
    with pytest.raises(MappingError, match="twice"):
        make(tmp_path, "stories: {from: a, missing_tokens: [1, 1.0]}")


def test_a_long_quoted_cell_is_not_broken_quoting(tmp_path):
    """A building outline written as text easily passes 131,072 characters, the csv module's default limit."""
    path = tmp_path / "t.csv"
    path.write_text('a,outline\n1,"' + "1 2, " * 30_000 + '"\n2,x\n')
    r = import_file(path, make(tmp_path, "floor_area: {from: a}"), ONT)
    assert r.table["floor_area"].tolist() == [1, 2]


def test_a_field_that_a_rule_reads_is_not_reported_as_ignored(tmp_path):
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
    try:
        r = run(tmp_path, data, f"{HEATING}: {{from: use.elec.heat, unit: kWh}}", patterns=pattern)
    except MappingError:
        return  # refusing the contradiction is as good
    assert set(r.report.ignored_fields) <= set(r.report.unused_fields)
