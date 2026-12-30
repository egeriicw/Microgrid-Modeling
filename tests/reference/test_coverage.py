"""The shipped benchmark of how much of commercial sales ComStock should reach, and the names of the states."""

from __future__ import annotations

from pathlib import Path

import pytest

from microgrid.reference import ReferenceDataError, commercial_coverage, state_name
from microgrid.reference.states import STATE_FIPS

ROOT = Path(__file__).parents[2]


def test_the_shipped_benchmark_says_what_its_evidence_says():
    found = commercial_coverage()
    assert {f: (b.expected_share, b.noise, b.year) for f, b in found.items()} == {
        "electricity": (0.68, 0.15, 2018),
        "natural_gas": (0.48, 0.15, 2018),
    }
    for fuel, b in found.items():
        assert (b.product, b.sector, b.fuel) == ("comstock", "commercial", fuel)
        document = (ROOT / b.evidence.document).read_text()
        assert f"## {b.evidence.section}" in document.splitlines()
        assert "Expected ComStock / EIA if ComStock were exact: electricity 0.68, gas 0.48." in document
        assert "treat differences under about 15% as\nnoise" in document


ENTRY = """version: 1
benchmarks:
  - id: a
    product: comstock
    sector: commercial
    fuel: electricity
    year: 2018
    expected_share: 0.5
    noise: 0.1
    text: Something.
    evidence: {document: docs/x.md, section: 1. Here}
    added: 2026-01-02
"""


def load(tmp_path, text):
    (tmp_path / "c.yaml").write_text(text)
    return commercial_coverage(tmp_path / "c.yaml")


def test_a_register_of_ones_own(tmp_path):
    assert load(tmp_path, ENTRY)["electricity"].expected_share == 0.5


@pytest.mark.parametrize(
    "old, new, match",
    [
        ("product: comstock", "product: resstock", "product"),
        ("sector: commercial", "sector: industrial", "sector"),
        ("fuel: electricity", "fuel: coal", "fuel"),
        ("year: 2018", 'year: "2018"', "year"),
        ("expected_share: 0.5", "expected_share: 68", "expected_share"),
        ("expected_share: 0.5", "expected_share: 0", "expected_share"),
        ("expected_share: 0.5", "expected_share: true", "expected_share"),
        ("noise: 0.1", "noise: .nan", "noise"),
        ("    noise: 0.1\n", "", "missing"),
        ("document: docs/x.md", "document: /etc/x.md", "document"),
        ("added: 2026-01-02", "added: soon", "added"),
        ("version: 1", "version: 2", "version"),
    ],
)
def test_a_wrong_entry_is_refused(tmp_path, old, new, match):
    assert old in ENTRY
    with pytest.raises(ReferenceDataError, match=match):
        load(tmp_path, ENTRY.replace(old, new))


def test_two_entries_for_one_fuel_are_refused(tmp_path):
    second = ENTRY.split("benchmarks:\n")[1].replace("id: a", "id: b")
    with pytest.raises(ReferenceDataError, match="electricity"):
        load(tmp_path, ENTRY + second)


def test_every_state_has_a_name():
    names = {code: state_name(code) for code in STATE_FIPS}
    assert len(set(names.values())) == len(STATE_FIPS) == 52  # fifty states, DC and Puerto Rico
    assert (names["MD"], names["DC"], names["OH"]) == ("Maryland", "District of Columbia", "Ohio")
    assert (names["NC"], names["VA"], names["WV"]) == ("North Carolina", "Virginia", "West Virginia")
    with pytest.raises(ReferenceDataError, match="Maryland"):
        state_name("Maryland")
