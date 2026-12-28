"""The ``hourly_energy`` family: what each column of the hourly store means (S1-9), and the loader's rules for a family
that has a counterpart."""

from __future__ import annotations

import copy

import pytest

from microgrid.ontology import OntologyError, load_ontology, parse_ontology

ONT = load_ontology()
FAMILY = next(f for f in ONT.families if f.key == "hourly_energy")
BOTH = {"resstock": "dwelling_unit", "comstock": "building"}
# column without "hourly_energy." -> the products that have it
COLUMNS = {
    "electricity.total": BOTH,
    "electricity.heating": BOTH,
    "electricity.cooling": BOTH,
    "electricity.water_heating": BOTH,
    "electricity.other_uses": BOTH,
    "electricity.net": BOTH,
    "electricity.pv": BOTH,
    "natural_gas.total": BOTH,
    "natural_gas.heating": BOTH,
    "natural_gas.water_heating": BOTH,
    "natural_gas.other_uses": BOTH,
    "fuel_oil.total": BOTH,
    "propane.total": BOTH,
    "district_heating.total": {"comstock": "building"},
    "district_cooling.total": {"comstock": "building"},
}


def test_members_and_what_one_model_stands_for():
    assert {c.key.removeprefix("hourly_energy."): dict(c.basis) for c in FAMILY.members} == COLUMNS


def test_unit_and_limits():
    assert {(c.unit, c.dtype) for c in FAMILY.members} == {("kWh per hour", "number")}
    below_zero = {c.key for c in FAMILY.members if c.minimum is None}
    assert below_zero == {"hourly_energy.electricity.net", "hourly_energy.electricity.pv"}
    assert ONT.concept("hourly_energy.electricity.pv").maximum == 0


def test_each_is_linked_to_the_annual_concept_of_the_same_meaning_or_says_what_it_is_the_rest_of():
    annual = {c.key: c for f in ONT.families if f.key == "annual_energy" for c in f.members}
    rest = {}
    for c in FAMILY.members:
        if c.key.endswith(".other_uses"):
            assert c.counterpart is None
            rest[c.key] = c.total_minus
        else:
            assert c.counterpart == c.key.replace("hourly_", "annual_") and c.total_minus == ()
            assert dict(c.basis) == dict(annual[c.counterpart].basis)
        assert (c.links.resstock, c.links.comstock) == ((), ())  # an annual file has no field for it
    heat = ("heating", "water_heating")
    assert rest == {
        "hourly_energy.electricity.other_uses": tuple(
            f"hourly_energy.electricity.{u}" for u in ("heating", "cooling", "water_heating")
        ),
        "hourly_energy.natural_gas.other_uses": tuple(f"hourly_energy.natural_gas.{u}" for u in heat),
    }


@pytest.mark.parametrize("words", ["begins", "Eastern Standard Time", "not multiplied by its weight", "2018"])
def test_the_definition_says_which_hour_which_clock_and_how_much_stock(words):
    assert words in FAMILY.description


def test_every_member_has_a_definition_of_its_own():
    assert all(c.description for c in FAMILY.members)


def test_the_annual_family_comes_first_and_has_no_counterpart():
    assert [f.key for f in ONT.families] == ["annual_energy", "hourly_energy"]
    assert all(c.counterpart is None and c.total_minus == () for c in ONT.families[0].members)


# --- the loader's rules --------------------------------------------------------------------------------------------


def terms(*keys):
    return [{"key": k, "label": k.capitalize()} for k in keys]


def doc():
    year = {
        "key": "year",
        "label": "Year",
        "dtype": "number",
        "unit": "kWh",
        "source_units": {"resstock": "kwh", "comstock": "kwh"},
        "basis": dict(BOTH),
        "fuels": terms("gas"),
        "end_uses": terms("total", "heat"),
        "members": [
            {"fuel": "gas", "end_use": "total", "links": {"resstock": ["t"], "comstock": ["t"]}},
            {"fuel": "gas", "end_use": "heat", "links": {"resstock": ["h"]}},
        ],
    }
    hour = {
        "key": "hour",
        "label": "Hour",
        "dtype": "number",
        "unit": "kWh per hour",
        "counterpart": "year",
        "basis": dict(BOTH),
        "fuels": terms("gas"),
        "end_uses": terms("total", "heat", "rest"),
        "members": [
            {"fuel": "gas", "end_use": "total"},
            {"fuel": "gas", "end_use": "heat"},
            {"fuel": "gas", "end_use": "rest", "total_minus": ["heat"]},
        ],
    }
    concept = {"key": "weight", "label": "Weight", "dtype": "number", "unit": None}
    return {"version": 1, "concepts": [concept], "families": [year, hour]}


def test_products_follow_from_the_counterpart_and_a_rest_needs_all_its_parts():
    o = parse_ontology(doc())
    assert dict(o.concept("hour.gas.total").basis) == BOTH
    assert (
        dict(o.concept("hour.gas.heat").basis)
        == dict(o.concept("hour.gas.rest").basis)
        == {"resstock": "dwelling_unit"}
    )
    assert o.concept("hour.gas.heat").counterpart == "year.gas.heat"
    assert o.concept("hour.gas.rest").total_minus == ("hour.gas.heat",)


def hour(**changes):
    return lambda d: d["families"][1].update(changes)


def member(i, **changes):
    return lambda d: d["families"][1]["members"][i].update(changes)


@pytest.mark.parametrize(
    ("change", "match"),
    [
        (hour(counterpart="month"), "hour.*counterpart.*month"),
        (lambda d: d["families"].reverse(), "hour.*counterpart.*year"),  # must come after the family it names
        (hour(source_units={"resstock": "kwh"}), "hour.*source_units"),
        (member(0, links={"resstock": ["x"]}), "hour.*links"),
        (lambda d: d["families"][1]["members"][2].pop("total_minus"), "hour.gas.rest.*total_minus"),
        (member(1, total_minus=["total"]), "hour.gas.heat.*total_minus"),
        (member(2, total_minus=[]), "hour.gas.rest.*total_minus"),
        (member(2, total_minus=["heat", "heat"]), "duplicate"),
        (member(2, total_minus=["total"]), "hour.gas.rest.*total_minus.*total"),
        (member(2, total_minus=["cool"]), "hour.gas.rest.*total_minus.*cool"),
        (hour(basis={"resstock": "dwelling_unit"}), "hour.*basis.*comstock"),
        (hour(basis={"resstock": "building", "comstock": "building"}), "hour.*basis.*year"),
        (lambda d: d["families"][0]["members"][1].update(total_minus=["heat"]), "year.*total_minus"),
    ],
)
def test_a_family_with_a_counterpart_that_does_not_fit_is_refused(change, match):
    d = copy.deepcopy(doc())
    change(d)
    with pytest.raises(OntologyError, match=match):
        parse_ontology(d)
