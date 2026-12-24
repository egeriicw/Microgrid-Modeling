"""Independent review of S1-5: defects in the stock table and its printed summaries. Synthetic data only."""

from __future__ import annotations

import re

import pytest

from microgrid.datasets import oedi
from microgrid.stock import Provenance, StockError, build_stock_table, format_summary, summarize
from microgrid.stock.__main__ import main
from tests.stock.helpers import RELEASES, county_file, state_folder, stock, write_shops
from tests.test_datasets_oedi import FakeStore

PV = "annual_energy.electricity.pv"
FIRST, SECOND = county_file("G2400010"), county_file("G2400030")


def cut_off_download(tmp_path, *, dictionaries_first):
    """The downloader's own result when the connection is lost at Maryland's second county.

    ``dictionaries_first``: another state was downloaded before, so the release's dictionaries are already there.
    """
    source, root = tmp_path / "source", tmp_path / "data"
    source.mkdir()
    root.mkdir()
    write_shops(source)
    release = oedi.select("comstock", RELEASES["comstock"], "amy2018", "MD")
    objects = {release.state_prefix + c: (state_folder(source, "comstock") / c).read_bytes() for c in (FIRST, SECOND)}
    objects |= {release.release_prefix + n: b"x" for n in oedi.DICTIONARY_FILES}
    other = oedi.select("comstock", RELEASES["comstock"], "amy2018", "VA")
    objects[other.state_prefix + "county=G5100010/VA_G5100010_upgrade0.parquet"] = b"x"
    store = FakeStore(objects)
    store.fail = {release.state_prefix + SECOND: 503}
    if dictionaries_first:
        oedi.download(other, root, opener=store, log=lambda _: None)
    with pytest.raises(oedi.OediError):
        oedi.download(release, root, opener=store, log=lambda _: None)
    return root


def test_a_cut_off_first_download_is_refused(tmp_path):
    """Caught only because the dictionaries are downloaded last."""
    root = cut_off_download(tmp_path, dictionaries_first=False)
    with pytest.raises(StockError, match="missing.*dictionary"):
        build_stock_table("comstock", RELEASES["comstock"], "amy2018", "MD", root)


def test_a_cut_off_download_of_a_second_state_is_refused_or_said(tmp_path, capsys):
    """One of two counties is there. The state's totals are too low, and neither exit code nor output says so."""
    root = cut_off_download(tmp_path, dictionaries_first=True)
    args = ["--product", "comstock", "--release", RELEASES["comstock"], "--weather", "amy2018", "--state", "MD"]
    code = main([*args, "--data-root", str(root)])
    out = capsys.readouterr().out
    said = re.search(r"complete|never downloaded|not checked|counties", out, re.IGNORECASE)
    assert code == 2 or said, f"exit code {code} for half a state, with no word about it:\n{out}"


def test_printed_percentages_of_a_negative_figure_have_the_right_sign():
    """Solar generation is negative. The low end is below the value, so its difference must not print as +x%."""
    rows = [{"model_id": str(i), "weight": 1.0, PV: -float(i % 5)} for i in range(60)]
    summary = summarize(stock(rows), measures=[PV])
    total = summary.table[summary.table["figure"] == "total"].iloc[0]
    assert total["low"] < total["value"] < total["high"] < 0
    printed = re.findall(r"\(([+-])[\d.]+%/([+-])[\d.]+%\)", format_summary(summary, a_provenance()).split(PV)[1])
    assert printed and set(printed) == {("-", "+")}


def a_provenance():
    return Provenance("resstock", RELEASES["resstock"], "amy2018", "MD", "resstock_2025_release_1", 1, 1, ())


def test_a_summary_of_some_rows_does_not_print_the_row_count_of_the_whole_state(tmp_path):
    """summarize() allows a part of the table. Its header then gives the files' rows as if all had been used."""
    write_shops(tmp_path)
    whole = build_stock_table("comstock", RELEASES["comstock"], "amy2018", "MD", tmp_path)
    part = summarize(whole.table[whole.table["location_county"] == "24001"], min_models=1)
    assert part.table["rows"].iloc[0] == 1
    header = format_summary(part, whole.provenance).splitlines()[0]
    assert re.search(r"\b1 (of|row)", header), f"one row was summarised, but the header says: {header}"
