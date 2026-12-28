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
        (RICHMOND, ["14,148", "6,260", "2.3", "0.64", "148", "815", "185", "2,650", "11,700", "4,605", "14.3"]),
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
    assert ids("comstock", "VA", county="51760", measure="annual_energy.electricity.total") == [RICHMOND]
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


RATIOS = ("per_floor_area", "per_building")


@pytest.mark.parametrize(
    ("written", "marked"),
    [("", RATIOS), ("ratios: none, ", ()), ("ratios: [per_building], ", ("per_building",)), (None, RATIOS)],
)
def test_a_warning_says_whether_ratios_are_doubtful_too(tmp_path, written, marked):
    new = "ratios: [per_floor_area, per_building], " if written is None else written
    (w,) = _load(tmp_path, ENTRY.replace("measure:", new + "measure:"))
    energy = "annual_energy.electricity.total"
    assert w.touches(measure=energy) and w.touches("office", energy)  # a total, whatever is said of ratios
    assert tuple(r for r in RATIOS if w.touches("office", energy, r)) == marked
    assert not w.touches(None, "weight", "per_building")


def test_too_much_of_one_use_shifts_the_ratio_of_a_group_that_mixes_it_with_others(tmp_path):
    (w,) = _load(tmp_path, ENTRY.replace("measure:", "building_use: office, ratios: none, measure:"))
    energy = "annual_energy.electricity.total"
    assert w.touches(None, energy, "per_floor_area")
    assert not w.touches("office", energy, "per_floor_area") and not w.touches("retail", energy, "per_floor_area")


def test_what_each_shipped_warning_says_of_energy_per_square_foot():
    """Section 7 of the outside checks: normal in Richmond, and for electricity, the only one compared, in Maryland.
    Doubtful in the health care row of Pennsylvania, which mixes hospitals with clinics (section 5 of the final review
    of stage 1)."""
    energy, gas = "annual_energy.electricity.total", "annual_energy.natural_gas.total"
    richmond, hospitals, maryland = load_warnings()
    for w in (richmond, maryland):
        assert w.touches(None, energy) and not w.touches(None, energy, "per_floor_area")
        assert "per square foot" in w.text.lower()
    for fuel in (gas, "annual_energy.propane.total", "annual_energy", "annual_energy.electricity.heating"):
        assert maryland.touches("office", fuel, "per_floor_area") and maryland.touches(None, fuel, "per_floor_area")
    assert maryland.touches(None, energy, "per_building")  # the evidence says nothing of it
    assert hospitals.touches("health_care", energy) and hospitals.touches(None, energy, "per_floor_area")
    assert all(hospitals.touches("health_care", fuel, "per_floor_area") for fuel in (energy, gas))
    assert not hospitals.touches("office", gas, "per_floor_area")
    assert "not in doubt" not in hospitals.text and all(f in hospitals.text for f in ("18 to 23%", "5 to 6%"))
    assert richmond.touches(None, energy, "per_building")  # its small warehouses distort the count


NORMAL = "normal_ratios: {per_floor_area: [annual_energy.electricity.total]}, "


def test_a_ratio_can_be_normal_for_one_measure_and_doubtful_for_the_others(tmp_path):
    energy, gas, area = "annual_energy.electricity.total", "annual_energy.natural_gas.total", "floor_area"
    (w,) = _load(tmp_path, ENTRY.replace(", measure: annual_energy", ", " + NORMAL.rstrip(", ")))
    assert w.normal_ratios == (("per_floor_area", energy),)
    assert w.touches(None, energy) and w.touches(None, energy, "per_building")
    assert not w.touches(None, energy, "per_floor_area") and w.touches(None, gas, "per_floor_area")
    # The floor area that a ratio is divided by does not bring the doubt back.
    assert not w.touches(None, area, "per_floor_area", energy) and w.touches(None, area, "per_floor_area", gas)


def test_too_much_of_one_use_shifts_a_normal_ratio_too(tmp_path):
    energy = "annual_energy.electricity.total"
    (w,) = _load(tmp_path, ENTRY.replace("measure:", "building_use: office, " + NORMAL + "measure:"))
    assert w.touches(None, energy, "per_floor_area") and not w.touches("office", energy, "per_floor_area")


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
        ("measure: annual_energy", "measure: annual_energy, ratios: []", "ratios.*none"),
        ("measure: annual_energy", "measure: annual_energy, ratios: normal", "ratios.*normal"),
        ("measure: annual_energy", "measure: annual_energy, ratios: [per_home]", "ratios.*per_home"),
        ("measure: annual_energy", "measure: annual_energy, ratios: [none]", "ratios.*none"),
        ("measure: annual_energy", "measure: annual_energy, ratios: [per_building, per_building]", "twice"),
        ("measure: annual_energy", "measure: annual_energy, ratios: null", "ratios"),
        ("measure:", "normal_ratios: {per_home: [weight]}, measure:", "normal_ratios.*per_home"),
        ("measure:", "normal_ratios: none, measure:", "normal_ratios.*none"),
        ("measure:", "normal_ratios: {per_floor_area: [energy]}, measure:", "normal_ratios.*energy"),
        ("measure:", "normal_ratios: {per_floor_area: []}, measure:", "normal_ratios.*at least one"),
        ("measure:", "ratios: [per_building], " + NORMAL + "measure:", "normal_ratios.*per_floor_area is not"),
        ("measure: annual_energy", "measure: " + "x" * 5000, r"^.{0,400}$"),
        ("state: VA", "state: " + "x" * 5000, r"^.{0,400}$"),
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
