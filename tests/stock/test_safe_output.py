"""Fixes of the first security review in the stock command (S1-15): where it writes, what it writes and prints."""

from __future__ import annotations

import csv
import json
import subprocess
from dataclasses import replace
from io import StringIO

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from microgrid.stock import StockError, load_stock_table, summarize, write_summary
from microgrid.stock.__main__ import main
from microgrid.stock.output import _harmless, check_destination, printable
from microgrid.stock.store import save_stock_table
from tests.stock.test_saved_table import KEY, rewrite, whole

PV = "annual_energy.electricity.pv"


@pytest.fixture
def repo(tmp_path):
    folder = tmp_path / "repo"
    folder.mkdir()
    subprocess.run(["git", "init", "-q", str(folder)], check=True, capture_output=True)
    return folder


@pytest.fixture
def saved(tmp_path):
    path = tmp_path / "t.parquet"
    whole().save(path)
    return path


# --- not into a repository ----------------------------------------------------------------------------------------------


def test_results_go_into_a_repository_only_when_allowed_and_never_over_a_tracked_file(repo, saved, capsys):
    out, table = repo / "o.csv", repo / "t.parquet"
    command = ["--table", str(saved), "--measure", "floor_area", "--resamples", "200"]
    for where in (["--out", str(out)], ["--save-table", str(table)]):
        assert main([*command, *where]) == 2
        assert "--allow-in-repository" in capsys.readouterr().err
    assert not out.exists() and not table.exists()
    assert main([*command, "--out", str(out), "--save-table", str(table), "--allow-in-repository"]) == 0
    assert out.exists() and load_stock_table(table).provenance == whole().provenance
    subprocess.run(["git", "-C", str(repo), "add", "-f", "o.csv", "t.parquet"], check=True, capture_output=True)
    for where in (["--out", str(out)], ["--save-table", str(table)]):
        assert main([*command, *where, "--allow-in-repository", "--force"]) == 2
        assert "git keeps" in capsys.readouterr().err


def test_git_is_asked_without_running_the_folders_program(repo, tmp_path):
    """As test_sec_stock has it, but with the flag that a folder in a repository now needs."""
    ran, hook = tmp_path / "ran", repo / ".git/watch.sh"
    hook.write_text(f"#!/bin/sh\necho ran >> '{ran}'\n")
    hook.chmod(0o755)
    subprocess.run(["git", "-C", str(repo), "config", "core.fsmonitor", str(hook)], check=True)
    check_destination(repo / "out.csv", allow_in_repository=True)
    with pytest.raises(StockError):
        check_destination(repo / "out.csv")
    assert not ran.exists()


# --- spreadsheets -------------------------------------------------------------------------------------------------------


def test_texts_are_made_harmless_and_numbers_stay_as_they_are():
    table = pd.DataFrame(
        {
            "group": ["=1+1", "+1", "-1", "@x", "\tx", "\rx", "a=1", None, "<1940"],
            "category": pd.Categorical(["-a", "b"] * 4 + ["b"]),
            "mixed": ["-a", -1.5, None, -2, "=b", 1, 2, 3, 4],
            "value": [-1.5, 2.0, None, -1e-9, 5, 6, 7, 8, 9],
            "whole": range(-4, 5),
        }
    )
    got = _harmless(table)
    assert list(got["group"][:7]) == ["'=1+1", "'+1", "'-1", "'@x", "'\tx", "'\rx", "a=1"]
    assert got["group"].isna().tolist() == table["group"].isna().tolist() and got["group"][8] == "<1940"
    assert set(got["category"]) == {"'-a", "b"}
    assert list(got["mixed"][:5]) == ["'-a", -1.5, None, -2, "'=b"]
    pd.testing.assert_frame_equal(got[["value", "whole"]], table[["value", "whole"]])


def test_negative_figures_are_numbers_in_the_file(tmp_path):
    stock = whole()
    stock = replace(stock, table=stock.table.assign(**{PV: -1.0 * stock.table["floor_area"]}))
    summary = summarize(stock, measures=[PV], resamples=200)
    write_summary(summary, stock.provenance, tmp_path / "o.csv")
    got = pd.read_csv(tmp_path / "o.csv", comment="#")
    assert (got["value"] < 0).any()
    pd.testing.assert_series_equal(got["value"], summary.table["value"].astype(float), check_exact=True)


def test_the_lines_above_the_table_have_no_formula_and_the_same_content(tmp_path):
    stock = whole()
    filters = ("a,=1+1,b;@x, +y,-3", "=1")
    stock = replace(stock, provenance=replace(stock.provenance, filters=filters))
    write_summary(summarize(stock, measures=["floor_area"], resamples=200), stock.provenance, tmp_path / "o.csv")
    lines = [x for x in (tmp_path / "o.csv").read_text().splitlines() if x.startswith("# ")]
    about = {x[2:].split(": ", 1)[0]: json.loads(x.split(": ", 1)[1]) for x in lines}
    assert tuple(about["provenance"]["filters"]) == filters
    for delimiter in ",;":
        cells = [c.strip() for row in csv.reader(StringIO("\n".join(lines)), delimiter=delimiter) for c in row]
        assert not [c for c in cells if c.startswith(("=", "+", "@")) or c.startswith("-3")]


# --- the terminal -------------------------------------------------------------------------------------------------------


def test_control_characters_are_not_printed():
    assert printable("a\x1b[2Jb\x07\x9b1m\x7f\r\u202ec\n\td é") == "a?[2Jb??1m???c\n\td é"


def test_an_error_about_a_saved_table_has_no_control_codes(saved, capsys):
    rewrite(saved, lambda about: about["provenance"].update(ontology_version="\x1b]0;owned\x07"))
    assert main(["--table", str(saved)]) == 2
    err = capsys.readouterr().err
    assert "owned" in err and "\x1b" not in err and "\x07" not in err


def test_a_filter_cannot_look_like_a_line_of_its_own(saved, capsys):
    rewrite(saved, lambda about: about["provenance"].update(filters=["x\nNo warning is on file"]))
    rewrite(saved, lambda about: about.update(subset_kinds=["place"]))
    assert main(["--table", str(saved), "--measure", "floor_area", "--resamples", "200"]) == 0
    assert "\nNo warning is on file\n" not in capsys.readouterr().out


# --- the digest of the rows ---------------------------------------------------------------------------------------------


def change_rows(path, change):
    table = pq.read_table(path)
    pq.write_table(change(table).replace_schema_metadata(table.schema.metadata), path)


def doubled(table: pa.Table) -> pa.Table:
    i = table.schema.get_field_index("weight")
    return table.set_column(i, table.schema.field(i), pc.multiply(table["weight"], 2.0))


def test_changed_rows_are_refused_also_when_other_versions_are_accepted(saved):
    for change in (
        doubled,
        lambda t: t.take(list(range(1, len(t))) + [0]),  # another order
        lambda t: t.rename_columns(
            ["floor_area" if c == "weight" else "weight" if c == "floor_area" else c for c in t.column_names]
        ),
    ):
        whole().save(saved, overwrite=True)
        change_rows(saved, change)
        for accept in (False, True):
            with pytest.raises(StockError, match="rows.*changed after it was saved"):
                load_stock_table(saved, accept_other_versions=accept)


def test_the_same_rows_written_in_another_way_are_accepted(saved):
    """The digest is of what the rows say, not of the file's bytes: compression and chunks do not matter."""
    table = pq.read_table(saved)
    pq.write_table(table, saved, compression="gzip", row_group_size=7, use_dictionary=False)
    pd.testing.assert_frame_equal(load_stock_table(saved).table, whole().table)


def as_before(path):
    def change(about):
        about["format"] = 1
        del about["rows_sha256"]

    rewrite(path, change)


def test_a_table_saved_before_there_was_a_digest_must_be_accepted(saved, capsys):
    as_before(saved)
    with pytest.raises(StockError, match="cannot be checked.*accept-other-versions"):
        load_stock_table(saved)
    pd.testing.assert_frame_equal(load_stock_table(saved, accept_other_versions=True).table, whole().table)
    command = ["--table", str(saved), "--measure", "floor_area", "--resamples", "200"]
    assert main(command) == 2
    assert main([*command, "--accept-other-versions"]) == 0


def test_a_table_that_lost_its_digest_is_refused(saved):
    rewrite(saved, lambda about: about.pop("rows_sha256"))
    with pytest.raises(StockError, match="t.parquet"):
        load_stock_table(saved, accept_other_versions=True)


def test_a_table_with_gaps_of_every_kind_is_the_same_after_saving(tmp_path):
    made = whole()
    n = len(made.table)
    gaps = made.table.assign(
        a=[None if i % 3 else "é" for i in range(n)],
        b=[float("nan") if i % 2 else -0.0 for i in range(n)],
        c=pd.array([None if i % 5 else i for i in range(n)], dtype="Int64"),
        d=pd.array([None if i % 5 else True for i in range(n)], dtype="boolean"),
        e=[None] * n,
        f=[""] * n,
    )
    save_stock_table(replace(made, table=gaps), tmp_path / "g.parquet")
    assert len(load_stock_table(tmp_path / "g.parquet").table) == n
    assert KEY in pq.read_schema(tmp_path / "g.parquet").metadata
