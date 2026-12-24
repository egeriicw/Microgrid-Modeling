"""Ontology loader: the shipped file is usable, and every kind of bad file fails loudly naming the offending key."""

from __future__ import annotations

import copy
import dataclasses

import pytest
import yaml

from microgrid.ontology import Ontology, OntologyError, load_ontology


def _doc() -> dict:
    return {
        "version": 1,
        "concepts": [
            {"key": "floor_area", "label": "Floor area", "dtype": "number", "unit": "ft2"},
            {
                "key": "fuel",
                "label": "Fuel",
                "dtype": "category",
                "unit": None,
                "allowed_values": ["gas", "none"],
                "description": "Main fuel.",
                "links": {"resstock": ["in.fuel"], "comstock": [], "bedes": []},
                "basis": {"resstock": "dwelling_unit"},
            },
        ],
        "families": [
            {
                "key": "annual_energy",
                "label": "Annual energy",
                "dtype": "number",
                "unit": "kWh",
                "source_units": {"resstock": "kwh", "comstock": "kwh"},
                "basis": {"resstock": "dwelling_unit"},
                "fuels": [{"key": "electricity", "label": "Electricity"}, {"key": "gas", "label": "Gas"}],
                "end_uses": [{"key": "total", "label": "Total"}, {"key": "heating", "label": "Space heating"}],
                "members": [
                    {"fuel": "electricity", "end_use": "total", "links": {"resstock": ["out.e.total"]}},
                    {"fuel": "gas", "end_use": "heating"},
                    {"fuel": "gas", "end_use": "total"},
                ],
            }
        ],
    }


def _load(tmp_path, doc) -> Ontology:
    p = tmp_path / "o.yaml"
    p.write_text(doc if isinstance(doc, str) else yaml.safe_dump(doc, sort_keys=False))
    return load_ontology(p)


def test_loads_concepts_with_all_their_parts(tmp_path):
    o = _load(tmp_path, _doc())
    assert o.version == 1
    fuel = o.concept("fuel")
    assert (fuel.label, fuel.dtype, fuel.unit) == ("Fuel", "category", None)
    assert fuel.allowed_values == ("gas", "none")
    assert fuel.description == "Main fuel."
    assert fuel.links.resstock == ("in.fuel",) and fuel.links.comstock == () and fuel.links.bedes == ()
    area = o.concept("floor_area")
    assert (area.unit, area.allowed_values, area.description, area.links.resstock) == ("ft2", (), "", ())


def test_loaded_objects_are_frozen(tmp_path):
    o = _load(tmp_path, _doc())
    for obj, field in ((o, "version"), (o.concept("fuel"), "label"), (o.concept("fuel").links, "resstock")):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(obj, field, "x")


def test_unknown_concept_lookup_names_the_key(tmp_path):
    with pytest.raises(OntologyError, match="'roof_colour'.*floor_area"):
        _load(tmp_path, _doc()).concept("roof_colour")


def test_family_members_are_concepts_keyed_by_fuel_and_end_use(tmp_path):
    o = _load(tmp_path, _doc())
    c = o.concept("annual_energy.electricity.total")
    assert (c.dtype, c.unit, c.links.resstock) == ("number", "kWh", ("out.e.total",))
    assert c.label == "Annual energy: Electricity, Total"
    fam = o.families[0]
    assert fam.fuels == (("electricity", "Electricity"), ("gas", "Gas"))
    assert dict(fam.source_units) == {"resstock": "kwh", "comstock": "kwh"}
    with pytest.raises(OntologyError, match="annual_energy.electricity.heating"):
        o.concept("annual_energy.electricity.heating")  # a combination the file does not list


# --- bad files: (what to break, text the error must contain) -------------------------------------------------------


def _c(i, **kv):
    return lambda d: d["concepts"][i].update(kv)


def _f(**kv):
    return lambda d: d["families"][0].update(kv)


def _drop(i, key):
    return lambda d: d["concepts"][i].pop(key)


BAD = {
    "unknown top key": (lambda d: d.update(extra=1), "extra"),
    "missing concepts": (lambda d: d.pop("concepts"), "concepts"),
    "empty concepts": (lambda d: d.update(concepts=[]), "concepts"),
    "missing families": (lambda d: d.pop("families"), "families"),
    "missing version": (lambda d: d.pop("version"), "version"),
    "unsupported version": (lambda d: d.update(version=2), "version.*2"),
    "boolean version": (lambda d: d.update(version=True), "version.*True"),
    "unknown concept key": (_c(0, colour="red"), "floor_area.*colour"),
    "missing key": (_drop(0, "key"), r"concepts\[0\].*key"),
    "missing label": (_drop(0, "label"), "floor_area.*label"),
    "missing dtype": (_drop(0, "dtype"), "floor_area.*dtype"),
    "missing unit": (_drop(0, "unit"), "floor_area.*unit"),
    "blank label": (_c(0, label=" "), "floor_area.*label"),
    "bad unit": (_c(0, unit=3), "floor_area.*unit"),
    "bad key shape": (_c(0, key="Floor Area"), "Floor Area"),
    "dotted key": (_c(0, key="a.b"), "a.b"),
    "concept not a mapping": (lambda d: d["concepts"].append("x"), r"concepts\[2\]"),
    "duplicate concept": (_c(1, key="floor_area"), "duplicate.*floor_area"),
    "bad dtype": (_c(0, dtype="float"), "floor_area.*dtype.*float"),
    "unhashable dtype": (_c(0, dtype=["number"]), "floor_area.*dtype"),
    "category without values": (_drop(1, "allowed_values"), "fuel.*allowed_values"),
    "category with empty values": (_c(1, allowed_values=[]), "fuel.*allowed_values"),
    "values not a list": (_c(1, allowed_values="gas"), "fuel.*allowed_values"),
    "duplicate allowed value": (_c(1, allowed_values=["gas", "none", "gas"]), "fuel.*duplicate.*gas"),
    "non-text allowed value": (_c(1, allowed_values=["gas", 1960]), "fuel.*allowed_values.*1960"),
    "padded allowed value": (_c(1, allowed_values=["gas "]), "fuel.*allowed_values.*'gas '"),
    "values on a non-category": (_c(0, allowed_values=["a"]), "floor_area.*allowed_values"),
    "bad description": (_c(0, description=3), "floor_area.*description"),
    "unknown link product": (_c(1, links={"energyplus": ["x"]}), "fuel.*energyplus"),
    "links not a mapping": (_c(1, links=["x"]), "fuel.*links"),
    "link product not a list": (_c(1, links={"resstock": "in.x"}), "fuel.*resstock"),
    "category with a unit": (_c(1, unit="kWh"), "fuel.*unit"),
    "whole-number float version": (lambda d: d.update(version=1.0), "version.*1.0"),
    "definition of an unlisted value": (_c(1, definitions={"coal": "x"}), "fuel.*definitions.*coal"),
    "blank definition": (_c(1, definitions={"gas": ""}), "fuel.*definitions.gas"),
    "definitions on a non-category": (_c(0, definitions={}), "floor_area.*definitions"),
    "link without a basis": (lambda d: d["concepts"][1].pop("basis"), "fuel.*basis.*resstock"),
    "unknown basis": (_c(1, basis={"resstock": "campus"}), "fuel.*basis.*campus"),
    "basis for an unlinked product": (
        _c(1, basis={"resstock": "building", "comstock": "building"}),
        "fuel.*basis.*comstock",
    ),
    "family link without a basis": (lambda d: d["families"][0].pop("basis"), "annual_energy.*basis.*resstock"),
    "several fields without a relation": (_c(1, links={"resstock": ["a", "b"]}), "fuel.*resstock.*relation"),
    "unknown relation": (
        _c(1, links={"resstock": {"relation": "average", "fields": ["a", "b"]}}),
        "fuel.*relation.*average",
    ),
    "sum of one field": (_c(1, links={"resstock": {"relation": "sum", "fields": ["a"]}}), "fuel.*sum"),
    "split of two fields": (_c(1, links={"resstock": {"relation": "split", "fields": ["a", "b"]}}), "fuel.*split"),
    "relation on bedes": (_c(1, links={"bedes": {"relation": "sum", "fields": ["a", "b"]}}), "fuel.*bedes"),
    "duplicate link": (_c(1, links={"resstock": ["in.x", "in.x"]}), "fuel.*duplicate.*in.x"),
    "unknown family key": (_f(colour=1), "annual_energy.*colour"),
    "family clashes with concept": (_f(key="fuel"), "duplicate.*fuel"),
    "category family": (_f(dtype="category"), "annual_energy.*dtype"),
    "duplicate fuel": (_f(fuels=[{"key": "gas", "label": "a"}, {"key": "gas", "label": "b"}]), "duplicate.*gas"),
    "unknown member fuel": (_f(members=[{"fuel": "coal", "end_use": "total"}]), "annual_energy.*coal"),
    "unknown member end use": (_f(members=[{"fuel": "gas", "end_use": "sauna"}]), "annual_energy.*sauna"),
    "duplicate member": (_f(members=[{"fuel": "gas", "end_use": "total"}] * 2), "duplicate.*gas.total"),
    "field counted by two members": (
        _f(
            members=[
                {"fuel": "electricity", "end_use": "total", "links": {"resstock": ["out.x"]}},
                {"fuel": "gas", "end_use": "heating", "links": {"resstock": ["out.x"]}},
            ]
        ),
        "annual_energy.*out.x.*electricity.total.*gas.heating",
    ),
    "no fuels": (_f(fuels=[]), "annual_energy.*fuels"),
    "no end uses": (_f(end_uses=[]), "annual_energy.*end_uses"),
    "no members": (_f(members=[]), "annual_energy.*members"),
    "unused fuel": (_f(members=[{"fuel": "gas", "end_use": "total"}]), "annual_energy.*electricity"),
    "bad source unit": (_f(source_units={"resstock": 1}), "annual_energy.*resstock"),
    "unknown source unit product": (_f(source_units={"other": "kwh"}), "annual_energy.*other"),
}


@pytest.mark.parametrize("name", BAD)
def test_bad_file_fails_loudly(tmp_path, name):
    mutate, pattern = BAD[name]
    doc = copy.deepcopy(_doc())
    mutate(doc)
    with pytest.raises(OntologyError, match=pattern):
        _load(tmp_path, doc)


@pytest.mark.parametrize("text", ["", "- a\n", "a: [\n"])
def test_not_a_yaml_mapping(tmp_path, text):
    with pytest.raises(OntologyError):
        _load(tmp_path, text)


def test_repeated_yaml_key_is_not_silently_overwritten(tmp_path):
    text = yaml.safe_dump(_doc(), sort_keys=False).replace("  unit: ft2\n", "  unit: ft2\n  unit: m2\n")
    with pytest.raises(OntologyError, match="unit"):
        _load(tmp_path, text)


def test_missing_and_undecodable_files(tmp_path):
    with pytest.raises(OntologyError, match="nope.yaml"):
        load_ontology(tmp_path / "nope.yaml")
    (tmp_path / "bin.yaml").write_bytes(b"\xff\xfe\x00\xd8")
    with pytest.raises(OntologyError, match="bin.yaml"):
        load_ontology(tmp_path / "bin.yaml")


# --- how several source fields relate, what a row is, and what an ambiguous value means ----------------------------


def test_relation_between_linked_fields_is_explicit(tmp_path):
    doc = _doc()
    doc["concepts"][1]["links"] = {
        "resstock": {"relation": "first_present", "fields": ["in.a", "in.b"]},
        "comstock": {"relation": "split", "fields": ["in.pair"]},
    }
    doc["concepts"][1]["basis"] = {"resstock": "dwelling_unit", "comstock": "building"}
    doc["families"][0]["members"][1]["links"] = {"resstock": {"relation": "sum", "fields": ["out.x", "out.y"]}}
    o = _load(tmp_path, doc)
    links = o.concept("fuel").links
    assert (links.resstock, links.resstock_relation) == (("in.a", "in.b"), "first_present")
    assert (links.comstock, links.comstock_relation) == (("in.pair",), "split")
    assert o.concept("annual_energy.gas.heating").links.resstock_relation == "sum"
    assert o.concept("annual_energy.electricity.total").links.resstock_relation is None


def test_basis_says_what_a_value_describes(tmp_path):
    o = _load(tmp_path, _doc())
    assert dict(o.concept("fuel").basis) == {"resstock": "dwelling_unit"}
    assert o.concept("floor_area").basis == ()
    assert dict(o.families[0].basis) == {"resstock": "dwelling_unit"}
    assert dict(o.concept("annual_energy.electricity.total").basis) == {"resstock": "dwelling_unit"}
    assert o.concept("annual_energy.gas.heating").basis == ()  # links to no product


def test_definitions_and_member_descriptions(tmp_path):
    doc = _doc()
    doc["concepts"][1]["definitions"] = {"none": "Not heated."}
    doc["families"][0]["members"][0]["description"] = "Everything."
    o = _load(tmp_path, doc)
    assert o.concept("fuel").definitions == (("none", "Not heated."),)
    assert o.concept("annual_energy.electricity.total").description == "Everything."


# --- files that YAML reads differently from how they look ----------------------------------------------------------


@pytest.mark.parametrize("twin", ["GAS", "g as", "\uff47as", "ga\u00ads", "gas\ufe0f"])
def test_values_that_only_look_different_are_refused(tmp_path, twin):
    doc = _doc()
    doc["concepts"][1]["allowed_values"] = ["gas", twin]
    with pytest.raises(OntologyError, match="fuel.*allowed_values.*look the same"):
        _load(tmp_path, doc)


def test_value_with_nothing_visible_is_refused(tmp_path):
    doc = _doc()
    doc["concepts"][1]["allowed_values"] = ["gas", "\u200b"]
    with pytest.raises(OntologyError, match="fuel.*allowed_values"):
        _load(tmp_path, doc)


def test_merge_keys_are_refused(tmp_path):
    text = "base: &b {version: 1}\ndoc:\n  <<: *b\n"
    with pytest.raises(OntologyError, match="merge"):
        _load(tmp_path, text)


@pytest.mark.parametrize("text", ["a: !!bool abc\n", "a: !!timestamp abc\n", "version: 0x" + "f" * 6000 + "\n"])
def test_any_reader_failure_is_an_ontology_error_naming_the_file(tmp_path, text):
    with pytest.raises(OntologyError, match="o.yaml"):
        _load(tmp_path, text)


def test_content_errors_name_the_file(tmp_path):
    doc = _doc()
    doc["concepts"][0]["dtype"] = "float"
    with pytest.raises(OntologyError, match="o.yaml.*floor_area.*dtype"):
        _load(tmp_path, doc)
