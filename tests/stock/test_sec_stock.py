"""Security review of stage 1: stock tables passed between people. Each test fails until its finding is fixed.

See docs/security/s1-security-review.md.
"""

from __future__ import annotations

import csv
import json
import os
import subprocess
from dataclasses import replace

import pyarrow.parquet as pq
import pytest

from microgrid.stock import StockError, summarize, write_summary
from microgrid.stock.__main__ import main
from microgrid.stock.output import check_destination
from tests.stock.test_saved_table import whole

KEY = b"microgrid.stock_table"


def test_a_text_that_a_spreadsheet_would_run_is_made_harmless_in_csv(tmp_path) -> None:
    """S1-SEC-06: a value that starts with = is a formula in Excel."""
    stock = whole()
    table = stock.table.assign(location_place="=1+1")
    path = tmp_path / "out.csv"
    summary = summarize(replace(stock, table=table), by=["location_place"], measures=["floor_area"], resamples=200)
    write_summary(summary, stock.provenance, path)
    cells = [c for row in csv.reader(line for line in path.open() if line[0] != "#") for c in row]
    assert not [c for c in cells if c.startswith("=")]


def test_a_saved_table_cannot_send_control_codes_to_the_terminal(tmp_path, capsys) -> None:
    """S1-SEC-06: texts of a saved table's metadata are printed as they are."""
    path = tmp_path / "t.parquet"
    whole().save(path)
    table = pq.read_table(path)
    about = json.loads(table.schema.metadata[KEY])
    about["provenance"]["filters"] = ["\x1b]0;owned\x07\x1b[2Jonly this"]
    about["subset_kinds"] = ["place"]
    pq.write_table(table.replace_schema_metadata({**table.schema.metadata, KEY: json.dumps(about).encode()}), path)
    # Changed by the lead on 2026-12-28: since the final-round review (D5) a saved table whose description was edited
    # is refused, so the command exits 2. The refusal itself must not carry the control codes either.
    assert main(["--table", str(path), "--measure", "floor_area", "--resamples", "200"]) == 2
    printed = capsys.readouterr()
    assert "\x1b" not in printed.out + printed.err


def test_asking_git_about_a_folder_does_not_run_a_program_of_that_folder(tmp_path, monkeypatch) -> None:
    """S1-SEC-02: git runs what core.fsmonitor in the folder's own .git/config names."""
    repo, ran = tmp_path / "shared", tmp_path / "ran"
    repo.mkdir()
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}

    def git(*command: str) -> None:
        subprocess.run(["git", "-C", str(repo), *command], check=True, capture_output=True, env=env)

    git("init", "-q")
    (repo / "a.txt").write_text("a")
    git("add", "a.txt")
    hook = repo / ".git" / "watch.sh"
    hook.write_text(f"#!/bin/sh\necho ran >> '{ran}'\n")
    hook.chmod(0o755)
    git("config", "core.fsmonitor", str(hook))
    ran.unlink(missing_ok=True)
    check_destination(repo / "out.csv", allow_in_repository=True)
    assert not ran.exists()


def test_figures_are_not_written_untracked_into_a_repository(tmp_path) -> None:
    """S1-SEC-01: the site refuses a folder in a git repository, the summaries and reports do not."""
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True, capture_output=True)
    with pytest.raises(StockError):
        check_destination(tmp_path / "out.json")
