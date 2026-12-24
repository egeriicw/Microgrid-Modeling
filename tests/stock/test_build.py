"""The stock table: finding, checking, importing and stacking one state's files."""

from __future__ import annotations

import pandas as pd
import pytest

import microgrid.stock.table as module
from microgrid.mapping import load_profile, shipped
from microgrid.ontology import load_ontology
from microgrid.stock import StockError, build_stock_table
from tests.stock.helpers import (
    RELEASES,
    county_file,
    record,
    release_folder,
    shop,
    state_folder,
    write_release,
    write_shops,
)


def build(root, product="comstock", state="MD"):
    return build_stock_table(product, RELEASES[product], "amy2018", state, root)


@pytest.fixture
def root(tmp_path):
    write_shops(tmp_path)
    return tmp_path


def test_files_are_stacked_in_ontology_terms(root):
    stock = build(root)
    assert list(stock.table["model_id"]) == ["12", "12", "13"]
    assert list(stock.table["weight"]) == [2.0, 3.0, 5.0]
    assert list(stock.table["location_county"]) == ["24001", "24003", "24003"]
    assert list(stock.table.index) == [0, 1, 2]
    assert set(stock.table["product"]) == {"comstock"}
    assert set(stock.table["release"]) == {"2025_release_3"} and set(stock.table["weather"]) == {"amy2018"}


def test_every_concept_gets_an_estimate_flag_and_gaps_are_false(root):
    """Only the second file has a stories__estimated column; no file has one for any other concept."""
    t = build(root).table
    assert t["stories__estimated"].dtype == bool
    assert list(t["stories__estimated"]) == [False, False, True]
    concepts = [c for c in t if "__" not in c and c not in ("product", "release", "weather")]
    assert len(concepts) > 40
    for c in concepts:
        assert t[f"{c}__estimated"].dtype == bool
        assert c == "stories" or not t[f"{c}__estimated"].any()


def test_provenance_and_reports(root):
    stock = build(root)
    p = stock.provenance
    assert (p.product, p.release, p.weather, p.state) == ("comstock", "2025_release_3", "amy2018", "MD")
    assert (p.profile, p.profile_version, p.ontology_version) == ("comstock_2025_release_3", 1, 1)
    assert [f.path.rsplit("/", 1)[1] for f in p.files] == [
        "MD_G2400010_upgrade0.parquet",
        "MD_G2400030_upgrade0.parquet",
    ]
    assert [f.rows for f in p.files] == [1, 2]
    from microgrid.datasets.manifest import sha256_file

    assert [f.sha256 for f in p.files] == [sha256_file(root / f.path) for f in p.files]
    assert [r.rows_in for r in stock.reports] == [1, 2]
    combined = stock.combined_report()
    assert (combined["files"], combined["rows_in"], combined["rows_out"]) == (2, 3, 3)
    assert combined["concepts"]["stories"] == {
        "present": 3,
        "missing": 0,
        "filled_by_default": 0,
        "estimated": 1,
    }


def test_a_state_in_one_file(tmp_path):
    write_release(tmp_path, "resstock", {"MD_upgrade0.parquet": [{}, {"bldg_id": 8}]})
    assert list(build(tmp_path, "resstock").table["model_id"]) == ["7", "8"]


# --- refusals: the manifest ---------------------------------------------------------------------------------------------


def refused(root, match, product="comstock", state="MD"):
    with pytest.raises(StockError, match=match):
        build(root, product, state)


def test_a_missing_file_is_refused(root):
    (state_folder(root, "comstock") / county_file("G2400010")).unlink()
    refused(root, "missing: oedi.*G2400010")


def test_a_changed_file_is_refused(root):
    path = state_folder(root, "comstock") / county_file("G2400030")
    path.write_bytes(path.read_bytes() + b"x")
    refused(root, "G2400030")


def test_a_file_that_is_not_in_the_manifest_is_refused(root):
    source = state_folder(root, "comstock") / county_file("G2400010")
    extra = state_folder(root, "comstock") / county_file("G2400050")
    extra.parent.mkdir()
    extra.write_bytes(source.read_bytes())
    refused(root, "G2400050")


def test_a_county_folder_that_is_a_link_is_refused(root, tmp_path_factory):
    """It would not be looked into, so its county would be left out without a word."""
    (state_folder(root, "comstock") / "county=G2400070").symlink_to(tmp_path_factory.mktemp("elsewhere"))
    refused(root, "G2400070")


def test_a_recorded_file_that_is_not_a_baseline_table_is_refused(root):
    (state_folder(root, "comstock") / "county=G2400010" / "MD_G2400010_upgrade1.parquet").write_text("x")
    record(root)
    refused(root, "upgrade1")


def test_no_manifest_no_state_no_root(root, tmp_path):
    refused(root, "VA", state="VA")
    refused(tmp_path / "nowhere", "nowhere")
    refused(root, "resstock", product="resstock")
    (root / "manifest.json").unlink()
    refused(root, "download first")


def test_an_unknown_dataset_is_refused(root):
    with pytest.raises(StockError, match="2024_release_9"):
        build_stock_table("comstock", "2024_release_9", "amy2018", "MD", root)


# --- refusals: the import -----------------------------------------------------------------------------------------------


def test_an_unrecognised_value_is_refused(tmp_path):
    a = "G2400010"
    write_release(tmp_path, "comstock", {county_file(a): [shop(a, **{"in.heating_fuel": "Peat"})]})
    refused(tmp_path, "Peat")


def test_a_problem_a_lenient_profile_only_reports_is_refused(tmp_path, monkeypatch):
    a = "G2400010"
    write_release(tmp_path, "comstock", {county_file(a): [shop(a, **{"in.heating_fuel": "Peat"})]})
    text = (shipped._FOLDER / "comstock_2025_release_3.yaml").read_text()
    lenient = tmp_path / "lenient.yaml"
    lenient.write_text(text.replace("unmapped_values: fail", "unmapped_values: report"))
    monkeypatch.setattr(module, "shipped_profiles", lambda: ("lenient",))
    monkeypatch.setattr(module, "load_shipped_profile", lambda name, o=None: load_profile(lenient, o))
    refused(tmp_path, "Peat")


def test_a_lost_row_is_refused(root, monkeypatch):
    real = module.import_file

    def lossy(*args):
        result = real(*args)
        return type(result)(result.table.iloc[1:], result.report)

    monkeypatch.setattr(module, "import_file", lossy)
    refused(root, "rows")


def test_files_with_different_concepts_are_refused(root, monkeypatch):
    real, seen = module.import_file, []

    def uneven(*args):
        result = real(*args)
        seen.append(1)
        table = result.table.drop(columns="vintage") if len(seen) == 2 else result.table
        return type(result)(table, result.report)

    monkeypatch.setattr(module, "import_file", uneven)
    refused(root, "vintage")


def test_rows_of_another_state_are_refused(tmp_path):
    a = "G2400010"
    write_release(tmp_path, "comstock", {county_file(a): [shop(a), shop(a, **{"in.state": "VA"})]})
    refused(tmp_path, "VA")


def test_a_state_without_rows_is_refused(tmp_path):
    a = "G2400010"
    write_release(tmp_path, "comstock", {county_file(a): [shop(a)]})
    path = state_folder(tmp_path, "comstock") / county_file(a)
    pd.read_parquet(path).iloc[:0].to_parquet(path)
    record(tmp_path)
    refused(tmp_path, "no rows")


def test_a_dataset_without_a_profile_is_refused(root, monkeypatch):
    monkeypatch.setattr(module, "shipped_profiles", lambda: ("resstock_2025_release_1",))
    refused(root, "profile")


def test_the_dictionaries_are_checked_too(root):
    (release_folder(root, "comstock") / "data_dictionary.tsv").write_text("changed")
    refused(root, "data_dictionary")


def test_concepts_follow_the_ontology_given(root):
    ontology = load_ontology()
    assert build_stock_table("comstock", "2025_release_3", "amy2018", "md", root, ontology=ontology).table.shape[0] == 3
