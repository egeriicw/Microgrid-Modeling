from __future__ import annotations

import datetime
from pathlib import Path

import pytest

from microgrid.reference import ReferenceDataError, load_warnings, warnings_for

ROOT = Path(__file__).parents[2]
RICHMOND, HOSPITALS, MARYLAND = (
    "comstock-va-richmond-building-count",
    "comstock-pa-hospital-floor-area",
    "comstock-md-totals",
)


def ids(*args, **kwargs):
    return [w.id for w in warnings_for(*args, **kwargs)]


def test_shipped_register():
    register = load_warnings()
    assert [w.id for w in register] == [RICHMOND, HOSPITALS, MARYLAND]
    for w in register:
        assert w.added == datetime.date(2026, 12, 24)
        document = (ROOT / w.evidence.document).read_text().splitlines()
        assert f"## {w.evidence.section}" in document


@pytest.mark.parametrize(
    ("entry", "figures"),
    [
        (RICHMOND, ["14,148", "6,260", "2.3", "0.64", "148", "815", "185"]),
        (HOSPITALS, ["237 million", "86%", "31%", "17%", "3-4%"]),
        (MARYLAND, ["54%", "26%", "20%", "45%"]),
    ],
)
def test_shipped_figures_are_in_the_warning(entry, figures):
    text = next(w.text for w in load_warnings() if w.id == entry)
    assert all(f in text for f in figures)


def test_matching():
    assert ids("comstock", "VA", county="51760") == [RICHMOND]
    assert ids("comstock", "VA", county="51510") == []
    assert ids("comstock", "VA") == [RICHMOND]  # a state report includes Richmond
    assert ids("resstock", "VA", county="51760") == []
    assert ids("comstock", "VA", county="51760", measure="weight") == [RICHMOND]
    assert ids("comstock", "VA", county="51760", measure="annual_energy.electricity.total") == []
    assert ids("comstock", "VA", county="51760", measure="floor_area") == [RICHMOND]
    assert ids("comstock", "PA") == [HOSPITALS]
    assert ids("comstock", "PA", measure="annual_energy.natural_gas.total") == [HOSPITALS]
    assert ids("comstock", "PA", measure="weight") == []
    assert ids("comstock", "PA", county="42101", building_use="health_care", measure="floor_area") == [HOSPITALS]
    assert ids("comstock", "PA", building_use="office") == []
    assert ids("comstock", "MD", county="24031", building_use="office", measure="annual_energy") == [MARYLAND]
    assert ids("comstock", "OH") == ids("comstock", "DC") == []


@pytest.mark.parametrize(
    "query",
    [
        {"product": "ComStock"},
        {"state": "Virginia"},
        {"county": "760"},
        {"county": "42101"},
        {"building_use": "hospital"},
        {"measure": "buildings"},
        {"measure": "building_use"},
    ],
)
def test_a_misspelt_question_is_refused_not_answered_with_nothing(query):
    with pytest.raises(ReferenceDataError):
        warnings_for(**{"product": "comstock", "state": "VA"} | query)


ENTRY = """version: 1
warnings:
  - id: a
    scope: {product: comstock, state: VA, measure: annual_energy}
    text: Something is wrong.
    evidence: {document: docs/x.md, section: 1. Here}
    added: 2026-01-02
"""


def _load(tmp_path, text):
    (tmp_path / "w.yaml").write_text(text)
    return load_warnings(tmp_path / "w.yaml")


def test_a_family_covers_its_members(tmp_path):
    register = _load(tmp_path, ENTRY)
    assert ids("comstock", "VA", measure="annual_energy.electricity.total", register=register) == ["a"]
    assert ids("comstock", "VA", measure="floor_area", register=register) == []
    assert register[0].county is None


def test_a_warning_can_name_several_measures(tmp_path):
    register = _load(tmp_path, ENTRY.replace("measure: annual_energy", "measure: [weight, floor_area]"))
    assert register[0].measures == ("weight", "floor_area")
    assert ids("comstock", "VA", measure="floor_area", register=register) == ["a"]
    assert ids("comstock", "VA", measure="annual_energy", register=register) == []


def test_what_a_warning_touches(tmp_path):
    (w,) = _load(tmp_path, ENTRY.replace("measure:", "building_use: office, measure:"))
    assert w.touches() and w.touches("office", "annual_energy.electricity.total") and w.touches(None, "annual_energy")
    assert not w.touches("education") and not w.touches("office", "weight")


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("text:", "colour: red\n    text:", "colour"),
        ("state: VA,", "state: VA, city: x,", "city"),
        ("section: 1. Here", "section: 1. Here, page: 2", "page"),
        ("    evidence: {document: docs/x.md, section: 1. Here}\n", "", "evidence"),
        ("{document: docs/x.md, section: 1. Here}", "null", "evidence"),
        (", section: 1. Here", "", "section"),
        ("docs/x.md", "''", "document"),
        ("Something is wrong.", "''", "text"),
        ("product: comstock", "product: cbecs", "cbecs"),
        ("state: VA", "state: XX", "XX"),
        ("state: VA,", "", "state"),
        ("state: VA,", "state: VA, county: '42101',", "42101"),
        ("state: VA,", "state: VA, county: 51760,", "quotes"),
        ("measure: annual_energy", "measure: energy", "energy"),
        ("measure: annual_energy", "building_use: hospital", "hospital"),
        ("measure: annual_energy", "measure: null", "measure"),
        ("measure: annual_energy", "measure: []", "at least one"),
        ("measure: annual_energy", "measure: [weight, energy]", "energy"),
        ("measure: annual_energy", "measure: [weight, weight]", "twice"),
        ("2026-01-02", "yesterday", "added"),
        ("id: a", "id: A b", "id"),
        ("version: 1", "version: 3", "version"),
        ("id: a", "id: a\n    id: b", "written twice"),
    ],
)
def test_strict_loader(tmp_path, old, new, message):
    assert old in ENTRY
    with pytest.raises(ReferenceDataError, match=message):
        _load(tmp_path, ENTRY.replace(old, new, 1))


def test_repeated_id_is_refused(tmp_path):
    with pytest.raises(ReferenceDataError, match="'a'"):
        _load(tmp_path, ENTRY + ENTRY.split("warnings:\n")[1])


def test_the_register_is_packaged():
    import tomllib

    data = tomllib.loads((ROOT / "pyproject.toml").read_text())["tool"]["setuptools"]["package-data"]
    assert data["microgrid.reference"] == ["*.yaml"]
