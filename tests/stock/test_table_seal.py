"""The digest over a saved table's description, versions, sizes, and what the output says of a loaded table (S1-16)."""

from __future__ import annotations

import json
import subprocess
from dataclasses import replace

import pyarrow.parquet as pq
import pytest

import microgrid.stock.store as module
from microgrid.stock import StockError, format_summary, load_stock_table, summarize, write_summary
from microgrid.stock.__main__ import main
from tests.stock.helpers import ELEC
from tests.stock.test_saved_table import KEY, rewrite, whole

QUICK = ["--measure", "floor_area", "--resamples", "200"]


@pytest.fixture
def saved(tmp_path):
    path = tmp_path / "t.parquet"
    whole().in_counties(["24001"]).save(path)
    return path


@pytest.mark.parametrize(
    "change",
    [
        lambda a: a["provenance"].update(state="ME"),
        lambda a: a["provenance"].update(product="resstock"),
        lambda a: a["provenance"].update(release="2025_release_2"),
        lambda a: a["provenance"].update(filters=["only census county 24003"]),
        lambda a: a["provenance"].update(completeness_checked=not a["provenance"]["completeness_checked"]),
        lambda a: a.update(subset_kinds=["model"]),
        lambda a: a["range_basis"].update(too_wide=True),
        lambda a: a.update(note="harmless"),
    ],
)
@pytest.mark.parametrize("accept", [False, True])
def test_a_changed_description_is_refused_whatever_is_accepted(saved, change, accept):
    rewrite(saved, change, seal=False)
    with pytest.raises(StockError, match="description.*changed after it was saved"):
        load_stock_table(saved, accept_other_versions=accept)


def test_a_changed_description_for_pandas_is_refused(saved):
    table = pq.read_table(saved)
    meta = dict(table.schema.metadata)
    meta[b"pandas"] = meta[b"pandas"].replace(b'"weight"', b'"wejght"')
    pq.write_table(table.replace_schema_metadata(meta), saved)
    with pytest.raises(StockError, match="changed"):
        load_stock_table(saved)


@pytest.mark.parametrize("accept", [False, True])
def test_a_table_cannot_lose_its_digest_or_pass_for_an_older_one(saved, accept):
    table = pq.read_table(saved)
    meta = dict(table.schema.metadata)
    del meta[module._DIGEST_KEY]
    pq.write_table(table.replace_schema_metadata(meta), saved)
    with pytest.raises(StockError, match="no digest of its description"):
        load_stock_table(saved, accept_other_versions=accept)
    meta = dict(table.schema.metadata)
    meta[KEY] = meta[KEY].replace(b'"format": 2', b'"format": 1')
    pq.write_table(table.replace_schema_metadata(meta), saved)
    with pytest.raises(StockError, match="changed"):
        load_stock_table(saved, accept_other_versions=accept)


def test_the_output_says_exactly_what_differs(saved, tmp_path, capsys):
    rewrite(saved, lambda a: a["provenance"].update(ontology_version=7, profile_version=9))
    assert main(["--table", str(saved), "--accept-other-versions", *QUICK]) == 0
    out = capsys.readouterr().out
    assert "another version: ontology version 7, and this program has version 1; and mapping profile" in out
    assert "comstock_2025_release_3 version 9, and this program has version 1" in out
    loaded = load_stock_table(saved, accept_other_versions=True)
    write_summary(summarize(loaded, [], [ELEC], resamples=200), loaded.provenance, tmp_path / "o.json")
    assert "another version" in json.loads((tmp_path / "o.json").read_text())["notes"][0]


def test_a_table_of_this_version_has_no_such_caution(saved):
    loaded = load_stock_table(saved)
    assert "another version" not in format_summary(summarize(loaded, [], [ELEC], resamples=200), loaded.provenance)


def test_a_profile_this_program_does_not_have_is_refused_even_so(saved, capsys):
    rewrite(saved, lambda a: a["provenance"].update(profile="gone"))
    assert main(["--table", str(saved), "--accept-other-versions", *QUICK]) == 2
    assert "mapping profile 'gone', which this program does not have" in capsys.readouterr().err


def test_a_table_from_before_there_were_digests_says_so(saved):
    table = pq.read_table(saved)
    meta = {k: v for k, v in table.schema.metadata.items() if k != module._DIGEST_KEY}
    meta[KEY] = meta[KEY].replace(b'"format": 2', b'"format": 1')
    pq.write_table(table.replace_schema_metadata(meta), saved)
    with pytest.raises(StockError, match="accept"):
        load_stock_table(saved)
    assert load_stock_table(saved, accept_other_versions=True).load_remarks == (module.NOT_COMPARED, module.NO_DIGEST)


def test_the_command_says_that_a_loaded_table_is_not_compared_with_the_downloads(saved, capsys):
    assert main(["--table", str(saved), "--county", "24001", *QUICK]) == 0
    assert "a loaded table is not compared with the downloads again" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        main(["--help"])
    assert "not compared with the downloads again" in " ".join(capsys.readouterr().out.split())
    assert whole().load_remarks == ()


def test_control_codes_in_a_filter_of_an_unchanged_table_do_not_reach_the_terminal(tmp_path, capsys):
    stock_table = whole()
    codes = "\x1b]0;owned\x07\x1b[2Jonly this"
    here = (stock_table.table["location_county"] == "24001").to_numpy()
    stock_table.subset(here, codes, kind="place").save(tmp_path / "t.parquet")
    assert main(["--table", str(tmp_path / "t.parquet"), *QUICK]) == 0
    out = capsys.readouterr().out
    assert "only this" in out and "\x1b" not in out


@pytest.mark.parametrize(
    ("limit", "words"), [("MAX_FILE_BYTES", "bytes;"), ("MAX_ROWS", "rows;"), ("MAX_UNPACKED_BYTES", "unpacked;")]
)
def test_a_table_too_large_is_refused_before_its_rows_are_read(saved, monkeypatch, limit, words):
    monkeypatch.setattr(module, limit, 5)
    monkeypatch.setattr(module.pq, "read_table", lambda *a, **k: pytest.fail("was read"))
    with pytest.raises(StockError, match=words):
        load_stock_table(saved)


def test_a_table_is_saved_in_a_repository_only_if_allowed(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True, capture_output=True)
    with pytest.raises(StockError, match="git repository"):
        whole().save(tmp_path / "t.parquet")
    whole().save(tmp_path / "t.parquet", allow_in_repository=True)
    assert replace(load_stock_table(tmp_path / "t.parquet"), load_remarks=()).provenance == whole().provenance
