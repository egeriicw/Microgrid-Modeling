"""python -m microgrid.stock"""

from __future__ import annotations

import csv
import json
import runpy
import sys

import pytest

from microgrid.stock.__main__ import main
from tests.stock.helpers import county_file, state_folder, write_shops


@pytest.fixture
def go(tmp_path, capsys):
    root = tmp_path / "data"
    root.mkdir()
    write_shops(root)

    def run(*extra):
        base = ["--product", "comstock", "--release", "2025_release_3", "--weather", "amy2018", "--state", "MD"]
        code = main([*base, "--data-root", str(root), *map(str, extra)])
        captured = capsys.readouterr()
        return code, captured.out, captured.err

    run.root = root
    return run


def test_prints_a_table_with_its_basis_and_limits(go):
    code, out, err = go("--by", "building_use", "--measure", "annual_energy.electricity.total", "--min-models", 1)
    assert (code, err) == (0, "")
    # weights 2 + 3 + 5; 2*100 + 3*100 + 5*40 kWh
    for text in ("buildings", "office", "(all)", "10", "700", "sampling only", "2 models", "seed"):
        assert text in out, text


def test_too_few_models_is_the_default_for_a_small_table(go):
    code, out, _ = go("--by", "building_use")
    assert code == 0 and "too few models" in out


def test_json_carries_provenance_and_method(go, tmp_path):
    out = tmp_path / "out.json"
    code, printed, _ = go("--by", "building_use", "--by", "vintage", "--seed", 9, "--resamples", 50, "--out", out)
    assert code == 0 and str(out) in printed
    doc = json.loads(out.read_text())
    assert doc["provenance"]["profile"] == "comstock_2025_release_3" and doc["provenance"]["state"] == "MD"
    assert len(doc["provenance"]["files"]) == 2 and len(doc["provenance"]["files"][0]["sha256"]) == 64
    assert (doc["method"]["seed"], doc["method"]["resamples"]) == (9, 50)
    assert doc["basis"] == "buildings" and doc["notes"]
    first = doc["figures"][0]
    assert first["vintage"] == "before_1960" and first["low"] is None and first["range"] == "too few models"


def test_csv_carries_provenance_in_comment_lines(go, tmp_path):
    out = tmp_path / "out.csv"
    assert go("--by", "building_use", "--out", out)[0] == 0
    lines = out.read_text().splitlines()
    head = [x for x in lines if x.startswith("# ")]
    assert any("sha256" in x for x in head) and any("sampling only" in x for x in head)
    rows = list(csv.DictReader(x for x in lines if not x.startswith("#")))
    assert rows[0]["figure"] == "count" and float(rows[0]["value"]) == 10


@pytest.mark.parametrize(
    "extra, match",
    [
        (["--by", "colour"], "colour"),
        (["--measure", "stories"], "stories"),
        (["--out", "out.xlsx"], "out.xlsx"),
        (["--out", "no/such/folder/out.csv"], "folder"),
        (["--state", "VA"], "VA"),
        (["--seed", "-1"], "seed"),
    ],
)
def test_a_refusal_ends_with_an_error(go, extra, match):
    code, out, err = go(*extra)
    assert (code, out) == (2, "") and err.startswith("error: ") and match in err


def test_a_damaged_file_ends_with_an_error_and_writes_nothing(go, tmp_path):
    (state_folder(go.root, "comstock") / county_file("G2400010")).write_text("x")
    out = tmp_path / "out.json"
    code, _, err = go("--out", out)
    assert code == 2 and "G2400010" in err and not out.exists()


def test_nothing_is_written_into_the_data_folder(go):
    out = go.root / "out.csv"
    code, _, err = go("--out", out)
    assert code == 2 and "data root" in err and not out.exists()


def test_runs_as_a_module(monkeypatch):
    monkeypatch.delitem(sys.modules, "microgrid.stock.__main__")
    monkeypatch.setattr(sys, "argv", ["stock", "--help"])
    with pytest.raises(SystemExit) as stop:
        runpy.run_module("microgrid.stock", run_name="__main__")
    assert stop.value.code == 0
