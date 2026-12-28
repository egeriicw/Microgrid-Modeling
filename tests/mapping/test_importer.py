"""Applying a profile to a table: nothing dropped, filled or guessed without the report saying so."""

from __future__ import annotations

import json
import time

import numpy as np
import pandas as pd
import pytest

from microgrid.mapping import MappingError, functions, import_file, import_table
from microgrid.ontology import load_ontology
from tests.mapping.helpers import make

ONT = load_ontology()


def run(tmp_path, data, fields="", **kw):
    df = data if isinstance(data, pd.DataFrame) else pd.DataFrame(data)
    return import_table(df, make(tmp_path, fields, **kw), ONT)


def values(result, concept):
    return [None if pd.isna(v) else v for v in result.table[concept]]


def row(result, concept):
    return next(c for c in result.report.concepts if c.concept == concept)


# --- each kind of rule ------------------------------------------------------------------------------------------------


def test_rename_and_unit_conversion(tmp_path):
    r = run(tmp_path, {"a": [100.0, None, 1.0], "w": [1, 2, 3]}, "floor_area: {from: a, unit: m2}\nweight: {from: w}")
    assert r.table["floor_area"].tolist()[::2] == [100 * (1 / 0.09290304), 1 / 0.09290304]
    assert np.isnan(r.table["floor_area"][1])
    assert r.table.dtypes.astype(str).to_dict() == {"floor_area": "float64", "weight": "float64"}
    assert (row(r, "floor_area").source_unit, row(r, "floor_area").unit) == ("m2", "ft2")


def test_same_unit_leaves_values_bit_identical(tmp_path):
    x = np.random.default_rng(0).random(1000) * 1e5
    r = run(tmp_path, {"a": x}, "floor_area: {from: a, unit: ft2}")
    assert (r.table["floor_area"].to_numpy() == x).all()


def test_an_unstated_unit_is_pointed_out(tmp_path):
    r = run(tmp_path, {"a": [1.0], "s": [2]}, "floor_area: {from: a}\nstories: {from: s}")
    assert row(r, "floor_area").unit_assumed and not row(r, "stories").unit_assumed
    assert "floor_area: no source unit stated, taken as ft2" in r.report.summary()


def test_value_translation(tmp_path):
    fields = "heating_fuel: {from: f, values: {Gas: natural_gas, 'None': none}}"
    r = run(tmp_path, {"f": ["Gas", "None", None]}, fields)
    assert values(r, "heating_fuel") == ["natural_gas", "none", None]
    assert list(r.table["heating_fuel"].cat.categories) == list(ONT.concept("heating_fuel").allowed_values)


def test_value_translation_keeps_true_and_1_apart(tmp_path):
    fields = "tenure: {from: f, values: {true: owner, 0: renter}}"
    r = run(tmp_path, {"f": pd.Series([True, 0, 0.0, 1], dtype=object)}, fields, unmapped="report")
    assert values(r, "tenure") == ["owner", "renter", "renter", None]


def test_a_value_table_is_complete_even_for_values_that_happen_to_be_allowed(tmp_path):
    with pytest.raises(MappingError, match="'propane'.*1 row"):
        run(tmp_path, {"f": ["Gas", "propane"]}, "heating_fuel: {from: f, values: {Gas: natural_gas}}")


def test_constant(tmp_path):
    r = run(tmp_path, {"x": [1, 2]}, "sector: {constant: residential}\nstories: {constant: 2, is_estimate: true}")
    assert values(r, "sector") == ["residential"] * 2
    assert (row(r, "sector").estimated, row(r, "stories").estimated) == (0, 2)
    assert row(r, "sector").source_fields == ()


def test_function(tmp_path):
    fields = """
    location_county: {function: code_from_template, inputs: [c], args: {template: "X##-###"}}
    stories: {function: band_to_integer, inputs: [s], args: {bands: {over_25: 26}}, is_estimate: true}
    dwelling_units: {function: first_non_missing, inputs: [u1, u2], missing_tokens: [None], default: 1, default_is_estimate: false}
    """
    data = {"c": ["X01-002", None], "s": ["3", "over_25"], "u1": ["None", "None"], "u2": ["12", "None"]}
    r = run(tmp_path, data, fields)
    assert values(r, "location_county") == ["01002", None]
    assert values(r, "stories") == [3, 26]
    assert values(r, "dwelling_units") == [12, 1]
    assert r.table.dtypes.astype(str).to_dict() == {
        "location_county": "string",
        "stories": "Int64",
        "stories__estimated": "bool",
        "dwelling_units": "Int64",
        "dwelling_units__estimated": "bool",
    }
    assert (row(r, "stories").estimated, row(r, "dwelling_units").filled_by_default) == (2, 1)
    assert row(r, "dwelling_units").source_fields == ("u1", "u2")


@pytest.fixture
def register(monkeypatch):
    monkeypatch.setattr(functions, "_REGISTRY", dict(functions._REGISTRY))
    return functions.transform


@pytest.mark.parametrize(
    ("body", "message"),
    [
        (lambda s: s.iloc[:-1] if len(s) else s, "same rows"),
        (lambda s: s.iloc[::-1], "same rows"),
        (lambda s: s.tolist() if len(s) else s, "Series"),
        (lambda s: 1 / 0 if len(s) else s, "ZeroDivisionError"),
        (lambda s: s.fillna("9"), "missing"),  # fills a gap itself instead of leaving it to `default`
    ],
)
def test_a_misbehaving_function_stops_the_import(tmp_path, register, body, message):
    register("odd")(body)
    with pytest.raises(MappingError, match=f"stories.*odd.*{message}"):
        run(tmp_path, {"s": ["1", "2", None]}, "stories: {function: odd, inputs: [s]}")


def test_a_function_cannot_change_the_source(tmp_path, register):
    @register("scribble")
    def scribble(s):
        s.iloc[:] = "7"
        return s

    df = pd.DataFrame({"s": ["1", "2"]})
    run(tmp_path, df, "stories: {function: scribble, inputs: [s]}")
    assert df["s"].tolist() == ["1", "2"]


def test_a_function_cannot_change_the_profile(tmp_path, register):
    @register("greedy")
    def greedy(s, *, table):
        return s.map(lambda v: table.pop("x", None))

    profile = make(tmp_path, "stories: {function: greedy, inputs: [s], args: {table: {x: 4}}}")
    for _ in range(2):
        assert values(import_table(pd.DataFrame({"s": ["a"]}), profile, ONT), "stories") == [4]


def test_an_estimating_function_with_a_default_counts_each_row_once(tmp_path):
    fields = (
        "stories: {function: first_non_missing, inputs: [s], is_estimate: true, default: 1, default_is_estimate: %s}"
    )
    data = {"s": [3, 4, None]}
    assert row(run(tmp_path, data, fields % "true"), "stories").estimated == 3
    assert row(run(tmp_path, data, fields % "false"), "stories").estimated == 2


def test_function_rows_without_a_result_are_reported_and_never_defaulted(tmp_path):
    fields = """
    stories: {function: band_to_integer, inputs: [s], args: {bands: {}}, default: 1, default_is_estimate: true}
    """
    data = {"s": ["3", "tall", "tall", None]}
    with pytest.raises(MappingError, match="'tall'.*band_to_integer.*2 rows"):
        run(tmp_path, data, fields)
    r = run(tmp_path, data, fields, unmapped="report")
    assert values(r, "stories") == [3, None, None, 1]
    assert [(p.value, p.count) for p in r.report.unrecognised] == [("tall", 2)]


# --- stopping and reporting -------------------------------------------------------------------------------------------


def test_every_missing_source_field_is_listed(tmp_path):
    fields = "floor_area: {from: a}\nstories: {from: b}\nsector: {from: c}\ndwelling_units: {function: first_non_missing, inputs: [a, d]}"
    with pytest.raises(MappingError, match="not in the source.*'b', 'c', 'd'"):
        run(tmp_path, {"a": [1]}, fields)


BAD = {"f": ["gas", "Coal", "Coal", "natural_gas "], "s": ["residential", "industrial", None, "residential"]}
BAD_FIELDS = "heating_fuel: {from: f, values: {gas: natural_gas}}\nsector: {from: s}"


def test_fail_lists_every_unrecognised_value_of_every_concept(tmp_path):
    with pytest.raises(MappingError) as e:
        run(tmp_path, BAD, BAD_FIELDS)
    for part in ("'Coal'", "(2 rows)", "'natural_gas '", "'industrial'", "heating_fuel", "sector"):
        assert part in str(e.value)


def test_report_makes_them_missing_and_lists_them(tmp_path):
    r = run(tmp_path, BAD, BAD_FIELDS, unmapped="report")
    assert values(r, "heating_fuel") == ["natural_gas", None, None, None]
    assert values(r, "sector") == ["residential", None, None, "residential"]
    got = {(p.concept, p.value, p.count) for p in r.report.unrecognised}
    assert got == {("heating_fuel", "Coal", 2), ("heating_fuel", "natural_gas ", 1), ("sector", "industrial", 1)}


def test_an_unrecognised_value_is_not_covered_up_by_the_default(tmp_path):
    fields = "heating_fuel: {from: f, default: other, default_is_estimate: true}"
    r = run(tmp_path, {"f": ["propane", "Coal", None]}, fields, unmapped="report")
    assert values(r, "heating_fuel") == ["propane", None, "other"]
    assert (row(r, "heating_fuel").filled_by_default, row(r, "heating_fuel").missing) == (1, 1)


@pytest.mark.parametrize("value", ["residential ", " residential", "Residential", ""])
def test_near_misses_are_not_accepted(tmp_path, value):
    with pytest.raises(MappingError, match="sector"):
        run(tmp_path, {"s": [value]}, "sector: {from: s}")


def test_type_problems_follow_the_same_setting(tmp_path):
    data = {"a": ["1200", "1,200", "about 5", None], "c": [1001, 1002, 1003, 1004], "n": [1.0, 2.5, 3.0, np.inf]}
    fields = "floor_area: {from: a, unit: m2}\nlocation_county: {from: c}\nstories: {from: n}"
    with pytest.raises(MappingError) as e:
        run(tmp_path, data, fields)
    for part in ("'1,200'", "'about 5'", "location_county: 4 rows", "2.5"):
        assert part in str(e.value)
    r = run(tmp_path, data, fields, unmapped="report")
    assert values(r, "floor_area") == [1200 * (1 / 0.09290304), None, None, None]
    assert values(r, "location_county") == [None] * 4
    assert values(r, "stories") == [1, None, 3, None]
    assert {(p.concept, p.count) for p in r.report.type_problems} == {
        ("floor_area", 2),
        ("location_county", 4),
        ("stories", 2),
    }


@pytest.mark.parametrize("bad", [True, "nan", "inf", "1e999", " 5", "5 ", "1_000", "٣", "", 2 + 1j, [1]])
def test_things_that_are_not_numbers(tmp_path, bad):
    df = pd.DataFrame({"a": pd.Series([bad, 5.0], dtype=object)})
    with pytest.raises(MappingError, match="floor_area: 1 rows"):
        run(tmp_path, df, "floor_area: {from: a, unit: m2}")


def test_number_text_is_read_as_a_number(tmp_path):
    big = 9007199254740993  # not representable as a float
    r = run(tmp_path, {"n": ["3", "4.0", "+1", str(big)]}, "stories: {from: n}")
    assert values(r, "stories") == [3, 4, 1, big]


def test_large_whole_numbers_beside_a_gap_keep_every_digit(tmp_path):
    big = 2**62 + 1
    assert values(run(tmp_path, {"n": pd.array([big, None], "Int64")}, "stories: {from: n}"), "stories") == [big, None]


def test_missing_tokens(tmp_path):
    fields = """
    stories: {from: s, missing_tokens: [None, n/a], default: 2, default_is_estimate: true}
    vintage: {from: v, missing_tokens: ["?"]}
    """
    r = run(tmp_path, {"s": ["None", "n/a", "5"], "v": ["?", "1960s", None]}, fields)
    assert values(r, "stories") == [2, 2, 5]
    assert values(r, "vintage") == [None, "1960s", None]
    assert row(r, "stories").filled_by_default == 2
    with pytest.raises(MappingError, match="'None'"):
        run(tmp_path, {"s": ["None"]}, "stories: {from: s}")


def test_defaults_are_in_the_concepts_unit(tmp_path):
    fields = "floor_area: {from: a, unit: m2, default: 1000, default_is_estimate: true}"
    assert values(run(tmp_path, {"a": [None, np.nan]}, fields), "floor_area") == [1000, 1000]


# --- family patterns --------------------------------------------------------------------------------------------------

PATTERN = """
- family: annual_energy
  from: "use.{fuel}.{end_use}..mwh"
  unit: MWh
  fuels: {elec: electricity, gas: natural_gas}
  end_uses: {all: total, hot_water: water_heating}
  unmapped_fields: fail
"""
ENERGY = {
    "use.elec.all..mwh": [1.0, 2.0],
    "use.gas.all..mwh": [3.0, None],
    "use.gas.hot_water..mwh": [0.5, 0.25],
    "use.elec.all..mwh.savings": [9.0, 9.0],
    "use.elec.all..kwh": [9.0, 9.0],
}


def test_a_pattern_maps_a_family_of_fields(tmp_path):
    r = run(tmp_path, ENERGY, patterns=PATTERN)
    assert {c: values(r, c) for c in r.table} == {
        "annual_energy.electricity.total": [1000, 2000],
        "annual_energy.natural_gas.total": [3000, None],
        "annual_energy.natural_gas.water_heating": [500, 250],
    }
    c = row(r, "annual_energy.natural_gas.total")
    assert (c.rule, c.source_fields, c.source_unit) == ("pattern", ("use.gas.all..mwh",), "MWh")
    assert set(r.report.unused_fields) == {"use.elec.all..mwh.savings", "use.elec.all..kwh"}


def test_a_pattern_that_matches_nothing(tmp_path):
    with pytest.raises(MappingError, match="use.{fuel}.{end_use}..mwh.*matches no source field"):
        run(tmp_path, {"use.elec.all..kwh": [1.0]}, patterns=PATTERN)


def test_two_source_fields_landing_on_one_concept(tmp_path):
    text = PATTERN.replace("hot_water: water_heating", "hot_water: water_heating, dhw: water_heating")
    with pytest.raises(MappingError) as e:
        run(tmp_path, ENERGY | {"use.gas.dhw..mwh": [1.0, 1.0]}, patterns=text)
    for part in ("natural_gas.water_heating", "'use.gas.hot_water..mwh'", "'use.gas.dhw..mwh'"):
        assert part in str(e.value)


def test_two_patterns_landing_on_one_concept(tmp_path):
    second = PATTERN.replace("..mwh", "..kwh").replace("MWh", "kWh").replace("gas: natural_gas", "elec2: natural_gas")
    data = ENERGY | {"use.elec2.hot_water..kwh": [1.0, 1.0]}
    with pytest.raises(MappingError, match="annual_energy.electricity.total.*use.elec.all..mwh.*use.elec.all..kwh"):
        run(tmp_path, data, patterns=PATTERN + second)


def test_a_table_entry_that_matches_no_field(tmp_path):
    with pytest.raises(MappingError, match="'dhw'"):
        run(tmp_path, ENERGY, patterns=PATTERN.replace("all: total", "all: total, dhw: heating"))


@pytest.mark.parametrize("extra", ["use.elec.sauna..mwh", "use.coal.all..mwh", "use.elec.x.y..mwh"])
def test_a_field_that_fits_the_pattern_but_is_not_in_its_tables(tmp_path, extra):
    data = ENERGY | {extra: [1.0, 1.0]}
    with pytest.raises(MappingError, match=extra):
        run(tmp_path, data, patterns=PATTERN)
    r = run(tmp_path, data, patterns=PATTERN.replace("unmapped_fields: fail", "unmapped_fields: report"))
    assert r.report.unmapped_fields == (extra,)
    assert extra in r.report.summary()


def test_a_combination_the_ontology_does_not_have_is_unmapped(tmp_path):
    text = PATTERN.replace("all: total", "all: total, bbq: grill")
    data = ENERGY | {"use.gas.bbq..mwh": [1.0, 1.0], "use.elec.bbq..mwh": [1.0, 1.0]}
    with pytest.raises(MappingError, match="use.elec.bbq..mwh"):
        run(tmp_path, data, patterns=text)


def test_a_field_with_its_own_rule_is_not_unmapped(tmp_path):
    data = ENERGY | {"use.elec.sauna..mwh": [1.0, 1.0]}
    fields = "annual_energy.electricity.spa_heater: {from: use.elec.sauna..mwh, unit: MWh}"
    assert values(run(tmp_path, data, fields, patterns=PATTERN), "annual_energy.electricity.spa_heater") == [1000, 1000]


def test_tokens_may_contain_the_separator(tmp_path):
    text = """
    - family: annual_energy
      from: "{fuel}_{end_use}_kwh"
      unit: kWh
      fuels: {natural_gas: natural_gas}
      end_uses: {hot_water: water_heating}
      unmapped_fields: fail
    """
    r = run(tmp_path, {"natural_gas_hot_water_kwh": [7.0]}, patterns=text)
    assert values(r, "annual_energy.natural_gas.water_heating") == [7]


# --- the report -------------------------------------------------------------------------------------------------------


def test_report_reproduces_a_hand_count(tmp_path):
    #         stories: 2 given, "None" and a gap filled by default (estimated), "tall" is not a number
    #         fuel:    3 given, Coal twice not in the table
    df = pd.DataFrame(
        {"s": ["1", "2", "None", None, "tall"], "f": ["G", "Coal", "G", "Coal", "G"], "x": range(5), "y": range(5)}
    )
    fields = """
    stories: {from: s, missing_tokens: [None], default: 1, default_is_estimate: true}
    heating_fuel: {from: f, values: {G: natural_gas}}
    sector: {constant: residential}
    """
    r = run(tmp_path, df, fields, unmapped="report")
    d = r.report.to_dict()
    assert json.loads(json.dumps(d, allow_nan=False)) == d
    assert (d["profile"], d["profile_version"], d["ontology_version"]) == ("town_survey", 3, 1)
    assert d["source"] == {"product": "town survey", "release": 2024}
    assert (d["rows_in"], d["rows_out"], len(r.table)) == (5, 5, 5)
    keys = (
        "rule",
        "source_fields",
        "present",
        "missing",
        "filled_by_default",
        "estimated",
        "share_present",
        "share_missing",
    )
    got = {c["concept"]: tuple(c[k] for k in keys) for c in d["concepts"]}
    assert got == {
        "stories": ("rename", ["s"], 4, 1, 2, 2, 0.8, 0.2),
        "heating_fuel": ("values", ["f"], 3, 2, 0, 0, 0.6, 0.4),
        "sector": ("constant", [], 5, 0, 0, 0, 1.0, 0.0),
    }
    assert [(p["concept"], p["value"], p["count"]) for p in d["unrecognised_values"]] == [("heating_fuel", "Coal", 2)]
    assert [(p["concept"], p["count"]) for p in d["type_problems"]] == [("stories", 1)]
    assert (d["unused_field_count"], d["unused_fields"]) == (2, ["x", "y"])
    text = r.report.summary()
    for part in ("town_survey", "5 rows in, 5 rows out", "'Coal'", "tall", "2 source fields not used"):
        assert part in text


def test_unused_field_names_are_limited_but_the_count_is_not(tmp_path):
    df = pd.DataFrame(0, index=[0], columns=[f"c{i}" for i in range(500)])
    r = run(tmp_path, df, "weight: {from: c0}")
    d = r.report.to_dict()
    assert d["unused_field_count"] == 499
    assert 0 < len(d["unused_fields"]) < 499


def test_odd_values_still_give_plain_json(tmp_path):
    odd = [np.int64(3), np.nan, np.inf, pd.Timestamp("2020-01-01"), [1, 2], b"x", True]
    r = run(tmp_path, {"s": pd.Series(odd, dtype=object)}, "sector: {from: s}", unmapped="report")
    d = r.report.to_dict()
    assert json.loads(json.dumps(d, allow_nan=False)) == d
    assert len(d["unrecognised_values"]) == 6


def test_rows_order_and_index_are_kept_and_the_source_is_untouched(tmp_path):
    df = pd.DataFrame({"s": ["None", "2", "3"], "f": ["Coal", "propane", None]}, index=[7, 7, 1])
    before = df.copy(deep=True)
    fields = (
        "stories: {from: s, missing_tokens: [None], default: 9, default_is_estimate: true}\nheating_fuel: {from: f}"
    )
    r = run(tmp_path, df, fields, unmapped="report")
    pd.testing.assert_frame_equal(df, before)
    assert r.table.index.tolist() == [7, 7, 1]
    assert values(r, "stories") == [9, 2, 3]
    assert values(r, "heating_fuel") == [None, "propane", None]


def test_no_rows(tmp_path):
    r = run(
        tmp_path,
        pd.DataFrame({"a": pd.Series([], dtype=float)}),
        "floor_area: {from: a}\nsector: {constant: residential}",
    )
    assert (len(r.table), list(r.table)) == (0, ["floor_area", "sector"])
    assert row(r, "floor_area").to_dict()["share_present"] is None


def test_constants_only_keep_the_row_count(tmp_path):
    assert len(run(tmp_path, {"a": [1, 2, 3]}, "sector: {constant: residential}").table) == 3


@pytest.mark.parametrize("dtype", ["category", "string", "Int64", "Float64", "int32", "float32"])
def test_source_column_types(tmp_path, dtype):
    s = pd.Series(["1", "2"] if dtype in ("category", "string") else [1, 2]).astype(dtype)
    r = run(tmp_path, {"a": s}, "stories: {from: a}\nfloor_area: {from: a, unit: m2, missing_tokens: ['9']}")
    assert values(r, "stories") == [1, 2]
    assert values(r, "floor_area") == [1 / 0.09290304, 2 * (1 / 0.09290304)]


def test_a_source_field_that_appears_twice(tmp_path):
    df = pd.DataFrame([[1, 2]], columns=["a", "a"])
    with pytest.raises(MappingError, match="more than once.*'a'"):
        run(tmp_path, df, "floor_area: {from: a}")


def test_ontology_version_is_checked_again_at_import(tmp_path):
    import dataclasses

    profile = make(tmp_path, "floor_area: {from: a}")
    with pytest.raises(MappingError, match="version"):
        import_table(pd.DataFrame({"a": [1]}), profile, dataclasses.replace(ONT, version=2))


# --- files ------------------------------------------------------------------------------------------------------------


def test_csv_keeps_codes_as_text_and_only_empty_cells_are_missing(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("fips,area,fuel,note\n01001,10.5,None,x\n,,,\n00002,3,NA,y\n", encoding="utf-8-sig")
    fields = "location_county: {from: fips}\nfloor_area: {from: area}\nheating_fuel: {from: fuel, values: {None: none, NA: other}}"
    r = import_file(path, make(tmp_path, fields), ONT)
    assert values(r, "location_county") == ["01001", None, "00002"]
    assert values(r, "floor_area") == [10.5, None, 3]
    assert values(r, "heating_fuel") == ["none", None, "other"]
    assert r.report.unused_fields == ("note",)


@pytest.mark.parametrize("line", ["1,2,3", "1"])
def test_a_csv_row_of_the_wrong_length_stops_the_import(tmp_path, line):
    path = tmp_path / "t.csv"
    path.write_text(f"a,b\n1,2\n{line}\n")
    with pytest.raises(MappingError, match="t.csv"):
        import_file(path, make(tmp_path, "floor_area: {from: a}"), ONT)


def test_csv_blank_lines_and_quoted_line_breaks_are_not_rows(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a\n1\n\n3\n")
    assert values(import_file(path, make(tmp_path, "floor_area: {from: a}"), ONT), "floor_area") == [1, 3]
    lines = "".join(f'"note\nmore",{i}\n' for i in range(100_000))  # several read blocks
    path.write_text("n,a\n" + lines)
    r = import_file(path, make(tmp_path, "floor_area: {from: a}"), ONT)
    assert r.table["floor_area"].tolist() == list(range(100_000))


def test_parquet_whole_numbers_beside_a_gap_keep_every_digit(tmp_path):
    big = 2**62 + 1
    pd.DataFrame({"n": pd.array([big, None], "Int64")}).to_parquet(tmp_path / "t.parquet")
    r = import_file(tmp_path / "t.parquet", make(tmp_path, "stories: {from: n}"), ONT)
    assert values(r, "stories") == [big, None]


def test_a_csv_field_that_appears_twice(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text("a,a\n1,2\n")
    with pytest.raises(MappingError, match="more than once"):
        import_file(path, make(tmp_path, "floor_area: {from: a}"), ONT)


def test_parquet_reads_only_what_is_needed_and_reports_the_rest(tmp_path, monkeypatch):
    import pyarrow.parquet as pq

    path = tmp_path / "n=ZZ" / "t.parquet"  # a folder name that looks like a partition of a real field
    path.parent.mkdir()
    df = pd.DataFrame(
        {"in.a": [1.0, 2.0, 3.0], "in.a..ft2": [3.0, 4.0, 5.0], "n": [2, 5, 1], "z": ["p", "q", "r"]}
    ).set_index("n")
    df.to_parquet(path)
    asked = []
    real = pq.read_table
    monkeypatch.setattr(pq, "read_table", lambda *a, **k: asked.append(k["columns"]) or real(*a, **k))
    r = import_file(path, make(tmp_path, "floor_area: {from: in.a}\nstories: {from: n}"), ONT)
    assert asked == [["in.a", "n"]]
    assert values(r, "floor_area") == [1, 2, 3]
    assert values(r, "stories") == [2, 5, 1]
    assert r.report.unused_fields == ("in.a..ft2", "z")


@pytest.mark.parametrize("suffix", ["csv", "parquet"])
def test_constants_only_from_a_file_keep_the_row_count(tmp_path, suffix):
    path = tmp_path / f"t.{suffix}"
    df = pd.DataFrame({"a": [1, 2, 3], "b": [1, 2, 3]})
    df.to_csv(path, index=False) if suffix == "csv" else df.to_parquet(path)
    assert len(import_file(path, make(tmp_path, "sector: {constant: residential}"), ONT).table) == 3


def test_parquet_and_table_give_the_same_result(tmp_path):
    df = pd.DataFrame(ENERGY)
    df.to_parquet(tmp_path / "t.parquet")
    profile = make(tmp_path, patterns=PATTERN)
    a, b = import_file(tmp_path / "t.parquet", profile, ONT), import_table(df, profile, ONT)
    pd.testing.assert_frame_equal(a.table, b.table)
    assert a.report == b.report


def test_files_that_cannot_be_read(tmp_path):
    profile = make(tmp_path, "floor_area: {from: a}")
    for name, content in (("t.shp", b"x"), ("t.csv", b""), ("t.parquet", b"junk"), ("bad.csv", b"a\n\xff\xfe\n")):
        (tmp_path / name).write_bytes(content)
        with pytest.raises(MappingError, match=name):
            import_file(tmp_path / name, profile, ONT)
    with pytest.raises(MappingError, match="absent.csv"):
        import_file(tmp_path / "absent.csv", profile, ONT)


# --- size -------------------------------------------------------------------------------------------------------------


def test_a_wide_table_imports_in_reasonable_time(tmp_path):
    rows = 20_000
    rng = np.random.default_rng(1)
    family = ONT.families[0]
    data = {f"o.{c.key.split('.', 1)[1]}..kwh": rng.random(rows) for c in family.members}
    data |= {f"fill.{i}": rng.random(rows) for i in range(1500 - len(data) - 2)}
    data |= {"fuel": rng.choice(["Gas", "Oil"], rows), "area": rng.random(rows)}
    df = pd.DataFrame(data)
    assert df.shape == (rows, 1500)
    patterns = (
        '- family: annual_energy\n  from: "o.{fuel}.{end_use}..kwh"\n  unit: kWh\n  unmapped_fields: fail\n'
        "  fuels: {" + ", ".join(f"{k}: {k}" for k, _ in family.fuels) + "}\n"
        "  end_uses: {" + ", ".join(f"{k}: {k}" for k, _ in family.end_uses) + "}\n"
    )
    fields = "heating_fuel: {from: fuel, values: {Gas: natural_gas, Oil: fuel_oil}}\nfloor_area: {from: area, unit: m2}"
    profile = make(tmp_path, fields, patterns=patterns)
    start = time.perf_counter()
    r = import_table(df, profile, ONT)
    seconds = time.perf_counter() - start
    print(f"wide table: {seconds:.2f} s")
    assert r.table.shape == (rows, len(family.members) + 2)
    assert seconds < 30  # about 1 s on a development machine; the ceiling only catches a change in kind


# --- files that would fill the memory (S1-SEC-03) -------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("ending", "limit", "words"),
    [
        (".csv", "MAX_FILE_BYTES", "bytes;"),
        (".csv", "MAX_ROWS", "lines;"),
        (".parquet", "MAX_FILE_BYTES", "bytes;"),
        (".parquet", "MAX_ROWS", "rows;"),
        (".parquet", "MAX_UNPACKED_BYTES", "bytes when unpacked;"),
    ],
)
def test_a_file_too_large_is_refused_before_it_is_read(tmp_path, monkeypatch, ending, limit, words):
    import microgrid.mapping.importer as module

    path, df = tmp_path / f"big{ending}", pd.DataFrame({"a": range(50)})
    df.to_csv(path, index=False) if ending == ".csv" else df.to_parquet(path)
    monkeypatch.setattr(module, limit, 20)
    for name in ("_read_csv", "_read_parquet", "_csv_fields", "_parquet_fields"):
        monkeypatch.setattr(module, name, lambda *a: pytest.fail("was read"))
    with pytest.raises(MappingError, match=f"big{ending}.*{words} more than 20 are not read"):
        import_file(path, None, None)
