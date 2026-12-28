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
    for text in (
        "buildings",
        "office",
        "(all)",
        "10",
        "700",
        "range (sampling only)",
        "3 rows from 2 file(s), 2 models",
        "seed",
    ):
        assert text in out, text


def test_too_few_models_is_the_default_for_a_small_table(go):
    code, out, _ = go("--by", "building_use")
    assert code == 0 and "no range: fewer than 30 models" in out and "too few models" not in out


def test_json_carries_provenance_and_method(go, tmp_path):
    out = tmp_path / "out.json"
    code, printed, _ = go("--by", "building_use", "--by", "vintage", "--seed", 9, "--resamples", 250, "--out", out)
    assert code == 0 and str(out) in printed
    doc = json.loads(out.read_text())
    assert doc["provenance"]["profile"] == "comstock_2025_release_3" and doc["provenance"]["state"] == "MD"
    assert len(doc["provenance"]["files"]) == 2 and len(doc["provenance"]["files"][0]["sha256"]) == 64
    assert (doc["method"]["seed"], doc["method"]["resamples"]) == (9, 250)
    assert doc["basis"] == "buildings" and doc["notes"]
    first = doc["figures"][0]
    assert (first["vintage"], first["low"], first["range"]) == ("before_1960", None, "too few models")
    assert doc["method"]["name"] == "models within strata, floor area held fixed"


def test_the_limit_for_single_models_can_be_set(go):
    """Both models are in one stratum, which leaves out half of its variation; a county with one model leaves out all."""
    options = ("--measure", "annual_energy.electricity.total", "--min-models", 1, "--county", "24001")
    assert "too narrow: about 100% of its variation is missing (groups of 3 models or fewer)" in go(*options)[1]
    assert "too narrow: about" not in go(*options, "--max-single-model-share", 1)[1]
    code, _, err = go(*options, "--max-single-model-share", 2)
    assert code == 2 and "max_single_model_share" in err


def test_csv_carries_provenance_in_comment_lines(go, tmp_path):
    out = tmp_path / "out.csv"
    assert go("--by", "building_use", "--out", out)[0] == 0
    lines = out.read_text().splitlines()
    head = [x for x in lines if x.startswith("# ")]
    assert any("sha256" in x for x in head) and any("accuracy of the figure" in x for x in head)
    rows = list(csv.DictReader(x for x in lines if not x.startswith("#")))
    assert rows[0]["figure"] == "count" and float(rows[0]["value"]) == 10


@pytest.mark.parametrize(
    "extra, match",
    [
        (["--by", "colour"], "colour"),
        (["--measure", "stories"], "stories"),
        (["--out", "out.xlsx"], "out.xlsx"),
        (["--out", "no/such/folder/out.csv"], "folder"),
        (["--state", "VA"], "download first"),
        (["--state", "XX"], "'XX' is not a state code"),
        (["--seed", "-1"], "seed"),
        (["--resamples", "100"], "at least 200"),
        (["--county", "24999"], "24999"),
    ],
)
def test_a_refusal_ends_with_an_error(go, extra, match):
    code, out, err = go(*extra)
    assert (code, out) == (2, "") and err.startswith("error: ") and match in err


def test_a_wrong_state_code_is_not_answered_with_download_first(go):
    assert "download" not in go("--state", "XX")[2]
    assert go("--state", "md")[0] == 0  # as the downloader takes it


def test_a_county_is_summarised_and_named(go, tmp_path):
    out = tmp_path / "out.json"
    code, printed, _ = go("--county", "24003", "--out", out)
    assert code == 0 and "2 of 3 rows" in printed and "Filter: only census county 24003" in printed
    doc = json.loads(out.read_text())
    assert doc["filters"] == ["only census county 24003"] and doc["figures"][0]["value"] == 8
    code, printed, _ = go("--county", "24003", "--county", "24001")
    assert code == 0 and "Filter: only census county 24001, 24003" in printed and " 3 rows" in printed


def test_an_existing_file_is_replaced_only_with_force(go, tmp_path):
    out = tmp_path / "out.csv"
    out.write_text("mine")
    code, _, err = go("--out", out)
    assert code == 2 and "--force" in err and out.read_text() == "mine"
    assert go("--out", out, "--force")[0] == 0 and out.read_text() != "mine"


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
