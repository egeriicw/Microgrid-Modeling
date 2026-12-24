"""python -m microgrid.reports"""

from __future__ import annotations

import json
import runpy
import sys

import pytest

from microgrid.reports.__main__ import main
from tests.reports.helpers import write_data


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    folder = tmp_path_factory.mktemp("cli") / "data"
    write_data(folder)
    return folder


@pytest.fixture
def go(root, capsys):
    def run(*extra, where=("--place", "montgomery"), vintage=("--census-vintage", "2015-2019")):
        code = main(["stock", *where, *vintage, "--data-root", str(root), *map(str, extra)])
        captured = capsys.readouterr()
        return code, captured.out, captured.err

    return run


def test_writes_the_report_and_its_json(go, tmp_path):
    out = tmp_path / "report.md"
    code, printed, err = go("--out", out, "--seed", 7)
    assert (code, err) == (0, "")
    doc = json.loads((tmp_path / "report.json").read_text())
    assert doc["options"]["seed"] == 7 and doc["place"]["key"] == "montgomery"
    assert out.read_text().startswith("# Building stock report: Montgomery County, MD\n")
    assert str(out) in printed and str(tmp_path / "report.json") in printed
    assert "same name ending in .json" in out.read_text()  # where the full figures and checksums are
    assert sorted(p.name for p in tmp_path.iterdir()) == ["report.json", "report.md"]


def test_a_state_and_the_scaling_option(go, tmp_path):
    out = tmp_path / "md.md"
    assert go("--out", out, "--scale-homes-to-census", where=("--state", "MD"))[0] == 0
    assert "SCALED" in out.read_text()


@pytest.mark.parametrize("vintage", ["2019", "2015-2018", "2019-2015", "latest"])
def test_the_vintage_is_five_years(go, tmp_path, vintage):
    with pytest.raises(SystemExit) as stop:
        go("--out", tmp_path / "r.md", vintage=("--census-vintage", vintage))
    assert stop.value.code == 2


@pytest.mark.parametrize("leave_out", ["where", "vintage"])
def test_place_and_vintage_are_required(go, tmp_path, leave_out):
    with pytest.raises(SystemExit):
        go("--out", tmp_path / "r.md", **{leave_out: ()})


def test_an_existing_report_is_replaced_only_with_force(go, tmp_path):
    out = tmp_path / "report.md"
    assert go("--out", out)[0] == 0
    before = out.read_text()
    code, _, err = go("--out", out, "--seed", 3)
    assert code == 2 and "--force" in err and out.read_text() == before
    assert go("--out", out, "--seed", 3, "--force")[0] == 0 and out.read_text() != before


@pytest.mark.parametrize("name", ["notes.md", "notes.json"])
def test_force_does_not_replace_a_file_that_is_not_a_report(go, tmp_path, name):
    mine = tmp_path / name
    mine.write_text("mine")
    code, _, err = go("--out", tmp_path / "notes.md", "--force")
    assert code == 2 and "not a stock report" in err and mine.read_text() == "mine"


@pytest.mark.parametrize("name, match", [("report.txt", ".md"), ("no/folder/report.md", "folder")])
def test_a_bad_name_is_refused(go, tmp_path, name, match):
    code, _, err = go("--out", tmp_path / name)
    assert code == 2 and err.startswith("error: ") and match in err


def test_nothing_is_written_into_the_data_folder(go, root):
    code, _, err = go("--out", root / "report.md")
    assert code == 2 and "data root" in err and not (root / "report.md").exists()


def test_a_refusal_writes_nothing(go, tmp_path):
    code, out, err = go("--out", tmp_path / "r.md", where=("--place", "atlantis"))
    assert (code, out) == (2, "") and "atlantis" in err and not list(tmp_path.iterdir())


def test_runs_as_a_module(monkeypatch):
    monkeypatch.delitem(sys.modules, "microgrid.reports.__main__", raising=False)
    monkeypatch.setattr(sys, "argv", ["reports", "--help"])
    with pytest.raises(SystemExit) as stop:
        runpy.run_module("microgrid.reports", run_name="__main__")
    assert stop.value.code == 0
