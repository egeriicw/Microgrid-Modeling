"""The hourly store, its reader and the ontology's ``hourly_energy`` family say the same thing (S1-9)."""

from __future__ import annotations

import dataclasses

import pyarrow as pa
import pytest

import microgrid.profiles.concepts as module
from microgrid.ontology import load_ontology
from microgrid.profiles import ProfileError, load_profile, load_profiles, load_weighted_total
from microgrid.profiles.reader import check_stored_units
from microgrid.profiles.reduce import HourlyReducer, kept_columns
from tests.profiles import helpers as h
from tests.profiles.test_store import IDS, TOTAL, root, store  # noqa: F401  (fixtures)

ONT = load_ontology()
PRODUCTS = ("resstock", "comstock")


@pytest.fixture
def ontology(monkeypatch):
    """Let the package see a changed ontology."""

    def use(change):
        family = ONT.families[1]
        members = tuple(m for c in family.members if (m := change(c)) is not None)
        changed = dataclasses.replace(ONT, families=(ONT.families[0], dataclasses.replace(family, members=members)))
        monkeypatch.setattr(module, "load_ontology", lambda: changed)
        module.hourly_concepts.cache_clear()

    yield use
    monkeypatch.undo()
    module.hourly_concepts.cache_clear()


@pytest.mark.parametrize("product", PRODUCTS)
def test_the_store_keeps_exactly_the_ontology_s_hourly_concepts_in_its_order(product):
    expected = [c.key for c in ONT.families[1].members if product in dict(c.basis)]
    assert list(kept_columns(product, h.RELEASE[product], "amy2018")) == expected


def test_units_and_definitions_come_from_the_ontology(root):  # noqa: F811
    one = load_profile("12", "comstock", "DC", root)
    many = load_profiles(IDS_TEXT, "resstock", "DC", root)
    total = load_weighted_total(dict.fromkeys(IDS_TEXT, 2.0), "resstock", "DC", root, columns=[TOTAL])
    for got, columns in ((one, one.data), (many, many.values), (total, total.data)):
        assert set(got.units) == set(got.definitions) == set(columns)
        for column in columns:
            concept = ONT.concept(column)
            assert got.units[column] == concept.unit
            assert concept.description in got.definitions[column]
            assert ONT.families[1].description in got.definitions[column]


IDS_TEXT = [str(i) for i in IDS]


def test_a_changed_definition_in_the_ontology_reaches_the_reader(root, ontology):  # noqa: F811
    ontology(lambda c: dataclasses.replace(c, description="New words."))
    assert load_profile("12", "resstock", "DC", root).definitions[TOTAL].startswith("New words.")


def test_a_column_the_ontology_does_not_have_is_refused(root, ontology):  # noqa: F811
    ontology(lambda c: None if c.key == TOTAL else c)
    with pytest.raises(ProfileError, match=f"{TOTAL}.*ontology"):
        load_profiles(None, "resstock", "DC", root)
    with pytest.raises(ProfileError, match=f"{TOTAL}.*ontology"):
        HourlyReducer("resstock", h.RELEASE["resstock"], "amy2018", "DC", h.dictionary("resstock"))


def test_an_ontology_concept_the_store_does_not_keep_is_refused(ontology):
    extra = dataclasses.replace(ONT.families[1].members[0], key="hourly_energy.electricity.lighting")
    ontology(lambda c: dataclasses.replace(extra) if c.key.endswith("electricity.pv") else c)
    with pytest.raises(ProfileError, match="electricity.(lighting|pv).*ontology"):
        kept_columns("resstock", h.RELEASE["resstock"], "amy2018")


def test_another_meaning_of_other_uses_is_refused(ontology):
    ontology(lambda c: dataclasses.replace(c, total_minus=c.total_minus[:1]) if c.total_minus else c)
    with pytest.raises(ProfileError, match="other_uses.*ontology"):
        kept_columns("resstock", h.RELEASE["resstock"], "amy2018")


def test_a_stored_unit_that_is_not_the_ontology_s_is_refused():
    def schema(metadata):
        return pa.schema([pa.field(TOTAL, pa.float32(), metadata=metadata)])

    check_stored_units("part", schema({"unit": "kWh"}), [TOTAL], "resstock")
    for metadata in ({"unit": "MWh"}, {}, None):
        with pytest.raises(ProfileError, match=f"{TOTAL}.*kWh"):
            check_stored_units("part", schema(metadata), [TOTAL], "resstock")
