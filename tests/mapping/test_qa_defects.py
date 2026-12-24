"""Independent review of S1-2: each test here pins a defect and fails until it is fixed. All data is synthetic."""

from __future__ import annotations

import json
from fractions import Fraction

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from microgrid.mapping import MappingError, import_file, import_table, load_profile
from microgrid.ontology import load_ontology
from tests.mapping.helpers import HEAD, make, profile_text, write

ONT = load_ontology()


def _nan_beside_a_null(kind: str) -> pd.Series:
    """1.0, not-a-number, null. Nullable and Arrow columns keep the last two apart; both mean "no value"."""
    if kind == "arrow":
        return pd.Series(pd.arrays.ArrowExtensionArray(pa.array([1.0, float("nan"), None], type=pa.float64())))
    mask = np.array([False, False, True])
    return pd.Series(pd.arrays.FloatingArray(np.array([1.0, np.nan, 0.0]), mask))


@pytest.mark.parametrize("kind", ["arrow", "nullable"])
def test_nan_in_a_nullable_column_is_counted_as_missing(tmp_path, kind):
    r = import_table(pd.DataFrame({"a": _nan_beside_a_null(kind)}), make(tmp_path, "floor_area: {from: a}"), ONT)
    assert r.table["floor_area"].isna().tolist() == [False, True, True]
    assert (r.report.concepts[0].present, r.report.concepts[0].missing) == (1, 2)


@pytest.mark.parametrize("kind", ["arrow", "nullable"])
def test_nan_in_a_nullable_column_gets_the_default(tmp_path, kind):
    fields = "floor_area: {from: a, default: 9, default_is_estimate: true}"
    r = import_table(pd.DataFrame({"a": _nan_beside_a_null(kind)}), make(tmp_path, fields), ONT)
    assert r.table["floor_area"].tolist() == [1.0, 9.0, 9.0]
    assert r.report.concepts[0].filled_by_default == 2


@pytest.mark.parametrize("kind", ["arrow", "nullable"])
def test_nan_in_a_nullable_column_does_not_crash_a_whole_number_concept(tmp_path, kind):
    r = import_table(pd.DataFrame({"a": _nan_beside_a_null(kind)}), make(tmp_path, "stories: {from: a}"), ONT)
    assert r.table["stories"].isna().tolist() == [False, True, True]


def test_every_kind_of_number_the_ontology_accepts_is_converted(tmp_path):
    # A Fraction passes validation as a number, so leaving it unconverted gives a wrong area with no warning.
    df = pd.DataFrame({"a": pd.Series([Fraction(1, 2), 0.5], dtype=object)})
    area = import_table(df, make(tmp_path, "floor_area: {from: a, unit: m2}"), ONT).table["floor_area"]
    assert area[0] == area[1] == pytest.approx(5.381955208354861, rel=1e-15)


def test_a_number_too_large_to_convert_is_a_mapping_error(tmp_path):
    with pytest.raises(MappingError, match="floor_area"):
        import_table(pd.DataFrame({"a": ["9" * 400]}), make(tmp_path, "floor_area: {from: a, unit: m2}"), ONT)


def test_whole_number_text_with_a_decimal_point_keeps_every_digit(tmp_path):
    r = import_table(pd.DataFrame({"n": ["9007199254740993.0"]}), make(tmp_path, "stories: {from: n}"), ONT)
    assert int(r.table["stories"][0]) == 9007199254740993


@pytest.mark.parametrize(
    "value",
    ["2024-13-45", "9" * 5000, "[" * 3000 + "]" * 3000, "!!bool x", "!!int x", "!!timestamp x"],
    ids=["impossible-date", "huge-number", "deep-nesting", "bool-tag", "int-tag", "timestamp-tag"],
)
def test_a_profile_value_yaml_cannot_read_is_a_mapping_error_naming_the_file(tmp_path, value):
    head = HEAD.replace("release: 2024", f"release: {value}")
    with pytest.raises(MappingError, match="profile.yaml"):
        load_profile(write(tmp_path, profile_text("floor_area: {from: a}", head=head)), ONT)


def test_one_source_field_cannot_feed_two_concepts_through_two_patterns(tmp_path):
    # Within one pattern this is refused at load. Across two it counts the same energy twice, in two units.
    patterns = """
    - family: annual_energy
      from: "{fuel}.{end_use}"
      unit: MWh
      fuels: {x.elec: electricity}
      end_uses: {all: total}
      unmapped_fields: fail
    - family: annual_energy
      from: "x.{fuel}.{end_use}"
      unit: kWh
      fuels: {elec: natural_gas}
      end_uses: {all: total}
      unmapped_fields: fail
    """
    with pytest.raises(MappingError, match=r"x\.elec\.all"):
        import_table(pd.DataFrame({"x.elec.all": [1.0]}), make(tmp_path, patterns=patterns), ONT)


def test_a_fuel_and_end_use_the_pattern_covers_but_the_source_lacks_is_mentioned(tmp_path):
    # Gas heating is named by the pattern's tables and is in the ontology, but the source has no such field. Without a
    # word in the report, gas heating is just not in the output.
    patterns = """
    - family: annual_energy
      from: "{fuel}|{end_use}"
      unit: kWh
      fuels: {e: electricity, g: natural_gas}
      end_uses: {all: total, heat: heating}
      unmapped_fields: fail
    """
    df = pd.DataFrame({"e|all": [5.0], "g|all": [7.0], "e|heat": [2.0]})
    try:
        report = import_table(df, make(tmp_path, patterns=patterns), ONT).report
    except MappingError as exc:
        said = str(exc)
    else:
        said = json.dumps(report.to_dict()) + report.summary()
    assert "annual_energy.natural_gas.heating" in said or "g|heat" in said


def test_a_csv_whose_last_quote_is_never_closed_does_not_lose_rows(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text('a,note\n1,"cut\n2,x\n3,y\n')  # three records in, one row out
    with pytest.raises(MappingError, match="t.csv"):
        import_file(path, make(tmp_path, "floor_area: {from: a}"), ONT)


def test_a_csv_header_that_is_not_utf8_is_a_mapping_error(tmp_path):
    path = tmp_path / "t.csv"
    path.write_bytes(b"a,b\xff\n1,2\n")
    with pytest.raises(MappingError, match="t.csv"):
        import_file(path, make(tmp_path, "floor_area: {from: a}"), ONT)
