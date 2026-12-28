"""The known problems with the data that ``python -m microgrid.stock`` prints before the figures and marks them with."""

from __future__ import annotations

import datetime
from dataclasses import replace

import pytest

import microgrid.stock.__main__ as command
from microgrid.reference import DataWarning, Evidence, ReferenceDataError, load_warnings
from microgrid.reference.data_warnings import RATIOS
from microgrid.stock.marks import measures_behind, ratio_of, warning_line, warning_mark, warnings_on
from tests.stock.helpers import write_shops

COUNT = DataWarning(
    id="count",
    product="comstock",
    state="MD",
    county="24003",
    building_use=None,
    measures=("weight",),
    text="Too many buildings.",
    evidence=Evidence("docs/x.md", "8. Counts"),
    added=datetime.date(2026, 12, 28),
    ratios=("per_building",),
)
WARNING = "WARNING 1: Too many buildings. (Evidence: docs/x.md, 8. Counts)"
ELEC = "annual_energy.electricity.total"


@pytest.fixture
def go(tmp_path, capsys, monkeypatch):
    root = tmp_path / "data"
    root.mkdir()
    write_shops(root)

    def run(*extra, known=(COUNT,)):
        monkeypatch.setattr(command, "warnings_for", lambda product, state: list(known))
        base = ["--product", "comstock", "--release", "2025_release_3", "--weather", "amy2018", "--state", "MD"]
        base = [] if "--table" in extra else base
        assert command.main([*base, "--data-root", str(root), "--measure", ELEC, *map(str, extra)]) == 0
        return capsys.readouterr().out

    return run


def block(out: str, title: str) -> dict[str, str]:
    """Group -> its line in the block of a figure."""
    lines = out.split(f"\n\n{title}\n")[1].split("\n\n")[0].splitlines()[1:]
    return {line.split()[0]: line for line in lines}


def test_the_warning_comes_before_the_figures_with_its_evidence(go):
    out = go()
    assert out.count(WARNING) == 1 and out.index(WARNING) < out.index("\ncount\n")
    assert out.count("modelled, not metered") == 1 and out.index("not metered") < out.index("\ncount\n")


def test_only_the_figures_it_touches_are_marked(go):
    out = go()
    assert "10 [warning 1]" in block(out, "count")["(all)"]
    assert "[warning 1]" in block(out, f"{ELEC}: mean")["(all)"]
    for title in ("share of count", f"{ELEC}: total", f"{ELEC}: per floor area"):
        assert "warning" not in block(out, title)["(all)"], title


def test_in_a_breakdown_by_county_the_other_counties_are_not_marked(go):
    count, share = (block(go("--by", "location_county"), title) for title in ("count", "share of count"))
    assert "warning" not in count["24001"]
    assert "8 [warning 1]" in count["24003"] and "10 [warning 1]" in count["(all)"]
    assert "[warning 1]" in share["24001"]  # a share of a total that is wrong
    tracts = block(go("--by", "location_tract"), "count")
    assert ["warning" in tracts[t] for t in sorted(tracts) if t != "(all)"] == [False, True]


def test_numbers_stay_in_line_where_some_are_marked(go):
    lines = block(go("--by", "location_county"), "count")
    ends = {name: line.replace(" [warning 1]", " " * 12).index(n, 5) + len(n) for name, line, n in (
        ("24001", lines["24001"], "2 "), ("24003", lines["24003"], "8 "), ("(all)", lines["(all)"], "10 ")
    )}  # fmt: skip
    assert len(set(ends.values())) == 1


def test_a_place_without_the_county_has_no_warning_and_says_what_that_means(go):
    out = go("--county", "24001")
    assert "WARNING" not in out and "[warning" not in out
    assert "No warning is on file for this data. That does not mean that the data has no problems." in out
    assert WARNING in go("--county", "24003")


def test_a_saved_table_of_a_county_has_the_warnings_of_that_county(go, tmp_path):
    for county, there in (("24001", False), ("24003", True)):
        saved = tmp_path / f"{county}.parquet"
        go("--county", county, "--save-table", saved)
        assert (WARNING in go("--table", saved)) == there


def test_a_warning_about_nothing_shown_is_left_out_and_the_rest_are_numbered_without_it(go):
    gas = replace(COUNT, id="gas", measures=("annual_energy.natural_gas.total",), text="Gas is odd.", ratios=())
    out = go(known=(gas, COUNT))
    assert "Gas is odd" not in out and WARNING in out
    out = go("--measure", "annual_energy.natural_gas.total", known=(gas, COUNT))
    assert "WARNING 1: Gas is odd." in out and "WARNING 2: Too many buildings." in out
    assert "[warning 1]" in block(out, "annual_energy.natural_gas.total: total")["(all)"]
    assert "[warning 2]" in block(out, "annual_energy.natural_gas.total: mean")["(all)"]


def test_a_register_that_cannot_be_read_stops_the_command(tmp_path, capsys, monkeypatch):
    write_shops(tmp_path)

    def broken(product, state):
        raise ReferenceDataError("warnings.yaml: broken")

    monkeypatch.setattr(command, "warnings_for", broken)
    base = ["--product", "comstock", "--release", "2025_release_3", "--weather", "amy2018", "--state", "MD"]
    assert command.main([*base, "--data-root", str(tmp_path)]) == 2
    assert capsys.readouterr().err == "error: warnings.yaml: broken\n"


def test_the_shipped_register_is_used(tmp_path, capsys):
    write_shops(tmp_path)
    base = ["--product", "comstock", "--release", "2025_release_3", "--weather", "amy2018", "--state", "MD"]
    assert command.main([*base, "--data-root", str(tmp_path)]) == 0
    out = capsys.readouterr().out
    shipped = next(w for w in load_warnings() if w.id == "comstock-md-totals")
    assert warning_line(1, shipped) in out and "10 [warning 1]" in out


def test_a_problem_with_one_use_does_not_touch_another():
    hospitals = replace(COUNT, county=None, building_use="health_care", measures=("floor_area",), ratios=())
    known = [(3, hospitals)]
    assert warnings_on(known, {"building_use": "health_care"}, "total", "floor_area") == [3]
    assert warnings_on(known, {"building_use": "office"}, "total", "floor_area") == []
    assert warnings_on(known, {"building_use": "office"}, "share_of_total", "floor_area") == [3]
    for mixed in ({}, {"vintage": "1970s"}, {"building_use": "(all)"}, {"building_use": "(missing)"}):
        assert warnings_on(known, mixed, "total", "floor_area") == [3]


def test_the_words_for_ratios_are_those_of_the_register():
    assert {ratio_of(f) for f in ("mean", "per_floor_area")} == set(RATIOS)
    assert ratio_of("total") is None and ratio_of("count") is None
    assert measures_behind("mean", ELEC) == {ELEC, "weight"}
    assert [warning_mark(n) for n in ([], [2], [1, 3])] == ["", " [warning 2]", " [warnings 1, 3]"]
