"""Every way a profile can be wrong is caught when it is loaded, before any data is read."""

from __future__ import annotations

import dataclasses

import pytest

from microgrid.mapping import MappingError, load_profile
from tests.mapping.helpers import HEAD, make, profile_text, write

AREA = "floor_area: {from: area, unit: ft2}"
PATTERN = """
- family: annual_energy
  from: "{fuel}|{end_use}"
  unit: kWh
  fuels: {elec: electricity, gas: natural_gas}
  end_uses: {all: total, heat: heating}
  unmapped_fields: fail
"""


def test_a_valid_profile_loads_and_is_frozen(tmp_path):
    p = make(tmp_path, AREA, patterns=PATTERN)
    assert (p.name, p.version, p.ontology_version, p.unmapped_values) == ("town_survey", 3, 1, "fail")
    assert dict(p.source) == {"product": "town survey", "release": 2024}
    assert [(r.concept, r.kind, r.inputs, r.unit) for r in p.rules] == [("floor_area", "rename", ("area",), "ft2")]
    assert p.patterns[0].fuels == (("elec", "electricity"), ("gas", "natural_gas"))
    with pytest.raises(dataclasses.FrozenInstanceError):
        p.name = "x"  # type: ignore[misc]


@pytest.mark.parametrize("key", ["profile", "profile_version", "source", "ontology_version", "unmapped_values"])
def test_missing_top_level_key(tmp_path, key):
    head = "".join(line + "\n" for line in HEAD.splitlines() if not line.startswith(key + ":"))
    with pytest.raises(MappingError, match=f"missing required.*'{key}'"):
        make(tmp_path, AREA, head=head)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (("profile: town_survey", "profile: ''"), "profile"),
        (("profile_version: 3", "profile_version: true"), "profile_version"),
        (("profile_version: 3", "profile_version: 0"), "profile_version"),
        (("ontology_version: 1", "ontology_version: 2"), "ontology_version.*2"),
        (("ontology_version: 1", "ontology_version: true"), "ontology_version"),
        (("unmapped_values: fail", "unmapped_values: ignore"), "unmapped_values.*'ignore'"),
        (("source: {product: town survey, release: 2024}", "source: {}"), "source"),
        (("source: {product: town survey, release: 2024}", "source: {release: [1]}"), "source"),
        (("source: {product: town survey, release: 2024}", "source: {release: .nan}"), "source"),
        (("profile: town_survey", "profile: town_survey\nnotes: x"), "unknown key.*notes"),
        (("profile: town_survey", "profile: town_survey\nprofile: b"), "'profile' is written twice"),
    ],
)
def test_bad_top_level(tmp_path, change, message):
    with pytest.raises(MappingError, match=message):
        make(tmp_path, AREA, head=HEAD.replace(*change))


@pytest.mark.parametrize(
    ("fields", "message"),
    [
        # the concept
        ("floor_aria: {from: a}", "'floor_aria' is not in the ontology"),
        ("annual_energy.electricity.nonsense: {from: a}", "not in the ontology"),
        ("floor_area: {from: a}\nfloor_area: {from: b}", "'floor_area' is written twice"),
        # exactly one kind of rule
        ("floor_area: {unit: ft2}", "floor_area.*exactly one of"),
        ("floor_area: {from: a, constant: 3}", "floor_area.*exactly one of"),
        ("floor_area: a", "floor_area.*mapping"),
        ("floor_area: {from: a, units: ft2}", "floor_area.*unknown key.*units"),
        ("floor_area: {from: 7}", "floor_area: from"),
        # units
        ("floor_area: {from: a, unit: acre}", "floor_area.*'acre'.*'ft2'"),
        ("floor_area: {from: a, unit: kWh}", "floor_area.*'kWh'.*'ft2'"),
        ("floor_area: {from: a, unit: FT2}", "floor_area.*'FT2'"),
        ("sector: {from: a, unit: ft2}", "sector.*unit"),
        ("floor_area: {constant: 5, unit: m2}", "floor_area.*unknown key.*unit"),
        # value tables
        ("sector: {from: a, values: {Home: house}}", "sector.*'house'"),
        ("sector: {from: a, values: {}}", "sector.*values"),
        ("sector: {from: a, values: {null: commercial}}", "sector.*values"),
        ("sector: {from: a, values: {A: commercial, A: residential}}", "'A' is written twice"),
        ("floor_area: {from: a, values: {big: 9000}}", "floor_area.*values.*categor"),
        ("sector: {constant: residential, values: {a: residential}}", "sector.*unknown key.*values"),
        ("sector: {from: a, values: {Home: residential}, missing_tokens: [Home]}", "sector.*'Home'.*missing_tokens"),
        # constants
        ("sector: {constant: industrial}", "sector.*constant.*industrial"),
        ("sector: {constant: null}", "sector.*constant"),
        ("location_state: {constant: 11}", "location_state.*constant"),
        # functions
        ("stories: {function: os.system, inputs: [a]}", "stories.*'os.system'.*not registered"),
        ("stories: {function: first_non_missing}", "stories.*missing required.*inputs"),
        ("stories: {function: first_non_missing, inputs: []}", "stories.*inputs"),
        ("stories: {function: first_non_missing, inputs: [a, a]}", "stories.*inputs.*twice"),
        ("stories: {function: band_to_integer, inputs: [a, b], args: {bands: {x: 1}}}", "stories.*band_to_integer"),
        ("stories: {function: band_to_integer, inputs: [a], args: {bandz: {x: 1}}}", "stories.*bandz"),
        ("stories: {function: band_to_integer, inputs: [a], args: {bands: {x: many}}}", "stories.*many"),
        ("location_county: {function: code_from_template, inputs: [a], args: {template: G}}", "location_county.*#"),
        ("stories: {from: a, inputs: [a]}", "stories.*unknown key.*inputs"),
        ("stories: {from: a, args: {x: 1}}", "stories.*unknown key.*args"),
        # defaults and estimates
        ("stories: {from: a, default: 1}", "stories.*default_is_estimate"),
        ("stories: {from: a, default_is_estimate: true}", "stories.*default_is_estimate"),
        ("stories: {from: a, default: 1, default_is_estimate: maybe}", "stories.*true or false"),
        ("stories: {from: a, default: 1.5, default_is_estimate: true}", "stories.*default.*1.5"),
        ("stories: {from: a, default: null, default_is_estimate: true}", "stories.*default"),
        ("stories: {constant: 1, default: 1, default_is_estimate: true}", "stories.*unknown key.*default"),
        ("stories: {from: a, is_estimate: true}", "stories.*unknown key.*is_estimate"),
        # missing tokens
        ("stories: {from: a, missing_tokens: None}", "stories.*missing_tokens"),
        ("stories: {from: a, missing_tokens: [true]}", "stories.*missing_tokens"),
        ("stories: {from: a, missing_tokens: []}", "stories.*missing_tokens"),
    ],
)
def test_bad_rule(tmp_path, fields, message):
    with pytest.raises(MappingError, match=message):
        make(tmp_path, fields)


def test_no_rules_at_all(tmp_path):
    with pytest.raises(MappingError, match="no rules"):
        make(tmp_path)


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (("family: annual_energy", "family: yearly_energy"), "'yearly_energy' is not a concept family"),
        (("unit: kWh", "unit: ft2"), "'ft2'.*'kWh'"),
        (("  unit: kWh\n", ""), "missing required.*unit"),
        (("  unmapped_fields: fail\n", ""), "missing required.*unmapped_fields"),
        (("unmapped_fields: fail", "unmapped_fields: skip"), "unmapped_fields.*'skip'"),
        (("unmapped_fields: fail", "unmapped_fields: fail\n  regex: x"), "unknown key.*regex"),
        (("{fuel}|{end_use}", "{fuel}|total"), "exactly once"),
        (("{fuel}|{end_use}", "{fuel}|{end_use}|{fuel}"), "exactly once"),
        (("{fuel}|{end_use}", "{fuel}{end_use}"), "separat"),
        (("{fuel}|{end_use}", "{fuel}|{end_use}{x}"), "brace"),
        (("elec: electricity", "elec: electric"), "fuels.*'electric'"),
        (("heat: heating", "heat: warmth"), "end_uses.*'warmth'"),
        (("{all: total, heat: heating}", "{}"), "end_uses"),
        (("{elec: electricity, gas: natural_gas}", "{1: electricity}"), "fuels"),
    ],
)
def test_bad_pattern(tmp_path, change, message):
    assert change[0] in PATTERN
    with pytest.raises(MappingError, match=message):
        make(tmp_path, AREA, patterns=PATTERN.replace(*change))


def test_pattern_tables_that_give_one_field_two_meanings(tmp_path):
    # "elec|gas" + "c" and "elec" + "gas|c" are the same field name
    text = PATTERN.replace("gas: natural_gas", "'elec|gas': natural_gas")
    text = text.replace("{all: total, heat: heating}", "{c: total, 'gas|c': heating}")
    with pytest.raises(MappingError, match=r"'elec\|gas\|c'.*more than one"):
        make(tmp_path, AREA, patterns=text)


def test_a_concept_reached_by_a_rule_and_a_pattern(tmp_path):
    with pytest.raises(MappingError, match="annual_energy.electricity.total.*two rules"):
        make(tmp_path, "annual_energy.electricity.total: {from: e, unit: kWh}", patterns=PATTERN)


def test_yaml_merge_keys_are_refused(tmp_path):
    fields = "floor_area: &x {from: a}\nweight: {<<: *x}"
    with pytest.raises(MappingError, match="merge"):
        make(tmp_path, fields)


def test_unreadable_files(tmp_path):
    with pytest.raises(MappingError, match="cannot read"):
        load_profile(tmp_path / "absent.yaml")
    with pytest.raises(MappingError, match="not valid YAML"):
        load_profile(write(tmp_path, "a: [1"))
    with pytest.raises(MappingError, match="mapping"):
        load_profile(write(tmp_path, "- a"))


def test_yaml_cannot_construct_python_objects(tmp_path):
    with pytest.raises(MappingError, match="not valid YAML"):
        load_profile(write(tmp_path, profile_text("sector: !!python/object/apply:os.getcwd []")))


def test_the_message_names_the_file(tmp_path):
    with pytest.raises(MappingError, match="profile.yaml"):
        make(tmp_path, "floor_aria: {from: a}")
