"""What a person reads: the printed summary, the notes, and the files written."""

from __future__ import annotations

import json
import subprocess

import pytest

from microgrid.stock import Provenance, SourceFile, StockError, StockTable, format_summary, summarize, write_summary
from tests.stock.helpers import AREA, ELEC, RELEASES, stock
from tests.stock.test_summary import USE, random_stock

PV = "annual_energy.electricity.pv"
FIXED = "fixed by NREL's weights (no sampling range)"


def provenance(product="resstock", rows=60, **changes):
    files = (SourceFile("f", 1, "0" * 64, rows),)
    return Provenance(product, RELEASES[product], "amy2018", "MD", "p", 1, 1, files, **changes)


def homes(n=60, **changes):
    use = ("office", "retail")
    return [
        {"model_id": str(i), "weight": 253.9, USE: use[i % 2], AREA: 10.0, ELEC: 1.0 + i} | changes for i in range(n)
    ]


def line(text, title, group):
    """The printed line of a group in the block with this title."""
    block = text.split(f"\n\n{title}\n")[1].split("\n\n")[0].splitlines()
    (found,) = [x for x in block if x.startswith(group)]
    return found


def printed(rows, product="resstock", by=(USE,), measures=(ELEC,), **options):
    p = provenance(product, len(rows), completeness_checked=True)
    return format_summary(summarize(stock(rows, product), by, measures, resamples=200, **options), p)


def test_the_words_of_the_review_are_used():
    text = printed(homes())
    assert "range (sampling only)" in text and "5th to 95th  " not in text and "effective models" not in text
    assert "models carrying the figure" in text and "rows with filled-in values" in text
    assert "if this is far below models, a few models carry the figure" in text
    assert (
        "These ranges answer one question: how much could the figure move if NREL had happened to draw other models? "
        "They leave out errors in the models, the weights and the source data, which may be larger. Do not read them as "
        "the accuracy of the figure."
    ) in text
    headers = [x for x in text.splitlines() if "range (sampling only)" in x]
    assert len(headers) == 6 and not any(" rows  " in h or h.split("models")[0].endswith("rows ") for h in headers)


def test_a_count_that_cannot_vary_is_called_fixed_and_the_share_of_all_is_empty():
    text = printed(homes())
    assert FIXED in line(text, "count", "(all)") and FIXED not in line(text, "count", "office")
    assert line(text, "share of count", "(all)").split() == ["(all)", "1", "60", "60", "0"]
    assert " to " in line(text, "share of count", "office")
    com = printed(homes(), "comstock")
    assert line(com, "share of count", "(all)").split() == ["(all)", "1", "60", "60", "0"]
    assert "fixed by NREL's allocation (no sampling range)" in line(com, "count", "(all)") and FIXED not in com


def test_too_few_models_and_few_effective_models():
    rows = homes(40)
    rows[0]["weight"] = 1e5
    text = printed(rows, min_models=30)
    assert "no range: fewer than 30 models" in line(text, "count", "office")
    assert "(carried by few models)" in line(text, "count", "(all)")
    assert " to " in line(text, "count", "(all)")
    assert "(carried by few models)" not in line(text, "count", "retail")


def test_every_header_and_file_of_a_subset_names_its_filter(tmp_path):
    whole = StockTable(stock(homes()), provenance(), ())
    part = whole.subset(whole.table[USE] == "office", "only offices")
    s, may_vary = (
        summarize(part),
        "For part of a state, the number of models that fall in it may also vary; this is not",
    )
    text = format_summary(s, part.provenance)
    assert "30 of 60 rows from 1 file(s), 30 models\nFilter: only offices\n" in text
    assert may_vary in text and FIXED in text
    assert may_vary not in format_summary(summarize(whole), whole.provenance)
    # The filter comes from the table that was summarised, even if the wrong provenance is given.
    assert "Filter: only offices" in format_summary(s, whole.provenance)
    assert "Filter" not in format_summary(summarize(whole), part.provenance)
    for ending in ("json", "csv"):
        write_summary(s, whole.provenance, tmp_path / f"o.{ending}")
    doc = json.loads((tmp_path / "o.json").read_text())
    assert doc["filters"] == ["only offices"] and doc["method"]["rows"] == 30
    assert '# filters: ["only offices"]' in (tmp_path / "o.csv").read_text()


def test_rows_left_out_without_a_description_are_pointed_out(tmp_path):
    s, p = summarize(stock(homes()[:40])), provenance()
    text = format_summary(s, p)
    assert "40 of 60 rows" in text and "not figures for the whole state" in text
    write_summary(s, p, tmp_path / "o.json")
    assert any("not figures for the whole state" in n for n in json.loads((tmp_path / "o.json").read_text())["notes"])


def test_unchecked_completeness_is_in_print_and_files(tmp_path):
    s, p = summarize(stock(homes())), provenance()
    assert "Completeness was not checked" in format_summary(s, p)
    write_summary(s, p, tmp_path / "o.csv")
    assert "Completeness was not checked" in (tmp_path / "o.csv").read_text()
    assert "Completeness" not in format_summary(s, provenance(completeness_checked=True))


def test_percentages_of_a_negative_figure():
    rows = [{"model_id": str(i), "weight": 1.0, PV: -float(i % 5)} for i in range(60)]
    text = printed(rows, by=(), measures=[PV])
    assert "(-" in line(text, f"{PV}: total", "(all)") and "%/+" in line(text, f"{PV}: total", "(all)")


# --- where a file may be written ----------------------------------------------------------------------------------------


def write(path, **options):
    s = summarize(random_stock(1), resamples=200)
    write_summary(s, provenance("comstock", 160), path, **options)


def test_an_existing_file_is_replaced_only_on_request(tmp_path):
    path = tmp_path / "o.csv"
    path.write_text("mine")
    with pytest.raises(StockError, match="exists already"):
        write(path)
    assert path.read_text() == "mine"
    write(path, overwrite=True)
    assert path.read_text().startswith("# provenance")
    link = tmp_path / "link.csv"
    link.symlink_to(tmp_path / "nowhere.csv")
    with pytest.raises(StockError, match="exists already"):
        write(link)


def test_a_file_that_git_tracks_is_never_replaced(tmp_path, monkeypatch):
    def git(*args):
        subprocess.run(["git", "-C", str(tmp_path), *args], check=True, capture_output=True)

    git("init")
    (tmp_path / "sub").mkdir()
    tracked = tmp_path / "sub" / "kept.csv"
    tracked.write_text("mine")
    git("add", "sub/kept.csv")
    with pytest.raises(StockError, match="git keeps"):
        write(tracked, overwrite=True)
    tracked.unlink()  # deleted in the work tree, still tracked
    with pytest.raises(StockError, match="git keeps"):
        write(tracked)
    write(tmp_path / "sub" / "new.csv", allow_in_repository=True)
    git("init", "other")
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "other" / ".git"))  # as in a git hook; this one does not track it
    with pytest.raises(StockError, match="git keeps"):
        write(tracked)
    monkeypatch.setenv("PATH", "")
    with pytest.raises(StockError, match="git cannot say"):
        write(tmp_path / "sub" / "other.csv")
