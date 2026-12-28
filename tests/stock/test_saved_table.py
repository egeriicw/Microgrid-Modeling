"""A stock table saved as Parquet and read back (S1-9). Synthetic data only."""

from __future__ import annotations

import json
from dataclasses import replace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import microgrid.stock.store as module
from microgrid.ontology import load_ontology
from microgrid.stock import StockError, StockTable, build_stock_table, format_summary, load_stock_table, summarize
from microgrid.stock.__main__ import main
from tests.stock.helpers import AREA, ELEC, KWH_FIELD, RELEASES, county_file, shop, write_release, write_shops
from tests.stock.test_subsets import whole as synthetic

COUNTY, USE = "location_county", "building_use"
KEY = b"microgrid.stock_table"


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    root = tmp_path_factory.mktemp("data")
    shops = {
        county_file(c): [
            shop(c, bldg_id=100 * k + i, weight=1.5 + i / 7, **{KWH_FIELD: 100.0 * (i % 5 + 1) / 3, **BAND[i % 3]})
            for i in range(20)
        ]
        for k, c in enumerate(("G2400010", "G2400030"))
    }
    write_release(root, "comstock", shops)
    homes = [
        {
            "bldg_id": i,
            "weight": 250.7,
            KWH_FIELD: 77.7 * (i + 1),
            "in.county_and_puma": f"G24000{1 + 2 * (i % 2)}0, G24001004",
        }
        for i in range(30)
    ]
    write_release(root, "resstock", {"MD_upgrade0.parquet": homes})
    return root


BAND = [{}, {"in.number_stories": "over_25"}, {"in.vintage": "1970 to 1979"}]


def whole():
    made = synthetic()
    return replace(made, provenance=replace(made.provenance, profile="comstock_2025_release_3"))


def build(root, product):
    return build_stock_table(product, RELEASES[product], "amy2018", "MD", root)


def round_trip(stock_table, tmp_path):
    path = tmp_path / "saved.parquet"
    stock_table.save(path)
    return load_stock_table(path)


def assert_same(a: StockTable, b: StockTable):
    pd.testing.assert_frame_equal(a.table, b.table)
    assert (a.provenance, a.reports, a.subset_kinds) == (b.provenance, b.reports, b.subset_kinds)
    assert (a.range_basis.known, a.range_basis.too_wide) == (b.range_basis.known, b.range_basis.too_wide)
    for by in ((), (USE,), (COUNTY, "vintage")):
        x, y = (summarize(s, by, [ELEC, AREA], min_models=1, resamples=250, seed=5) for s in (a, b))
        pd.testing.assert_frame_equal(x.table, y.table, check_exact=True)
        assert replace(x, table=None) == replace(y, table=None)
        assert format_summary(x, a.provenance) == format_summary(y, b.provenance)


# --- the same table and the same summary --------------------------------------------------------------------------------


@pytest.mark.parametrize("county", [None, "24003"])
@pytest.mark.parametrize("product", ["comstock", "resstock"])
def test_a_loaded_table_summarises_as_the_built_one(root, tmp_path, product, county):
    built = build(root, product)
    if county:
        built = built.in_counties([county])
    loaded = round_trip(built, tmp_path)
    assert_same(built, loaded)
    assert loaded.combined_report() == built.combined_report() and loaded.combined_report()["rows_in"] in (40, 30)
    p = loaded.provenance
    assert (p.product, p.release, p.weather, p.state) == (product, RELEASES[product], "amy2018", "MD")
    assert all(len(f.sha256) == 64 for f in p.files)
    assert loaded.subset_kinds == (("place",) if county else ())
    assert p.filters == ((f"only census county {county}",) if county else ())


def subsets(t: StockTable) -> dict[str, StockTable]:
    seventies, here = t.table["vintage"] == "1970s", t.table[COUNTY] == "24001"
    return {
        "model": t.subset(seventies, "1970s"),
        "place then model": t.in_counties(["24001"]).subset(
            t.table["vintage"][here.to_numpy()].reset_index(drop=True) == "1970s", "1970s"
        ),
        "model then place": t.subset(seventies, "1970s").in_counties(["24001"]),
        "too wide": t.subset(t.table["heating_fuel"] == "electricity", "electric"),
        "neither": t.subset(seventies & here, "both at once"),
    }


@pytest.mark.parametrize(
    ("which", "kinds"),
    [
        ("model", ("model",)),
        ("place then model", ("place", "model")),
        ("model then place", ("model", "place")),
        ("too wide", ("model",)),
        ("neither", (None,)),
    ],
)
def test_a_subset_keeps_what_its_ranges_must_know(tmp_path, which, kinds):
    part = subsets(whole())[which]
    loaded = round_trip(part, tmp_path)
    assert_same(part, loaded)
    assert loaded.subset_kinds == kinds
    if part.range_basis.table is not None:
        pd.testing.assert_frame_equal(part.range_basis.table, loaded.range_basis.table)
        assert (part.range_basis.kept == loaded.range_basis.kept).all()
    assert_same(part.in_counties(["24001"]), loaded.in_counties(["24001"]))  # and can be narrowed further


def test_categories_that_do_not_occur_and_their_order_are_kept(root, tmp_path):
    loaded = round_trip(build(root, "comstock"), tmp_path)
    assert list(loaded.table[USE].cat.categories) == list(load_ontology().concept(USE).allowed_values)


# --- versions -----------------------------------------------------------------------------------------------------------


def rewrite(path, change, *, seal=True):
    """The file with its description changed, and with ``seal`` a digest that fits, as if it had been saved so."""
    table = pq.read_table(path)
    about = json.loads(table.schema.metadata[KEY])
    change(about)
    metadata = {**table.schema.metadata, KEY: json.dumps(about).encode()}
    if seal:
        metadata[module._DIGEST_KEY] = module.description_digest(metadata).encode()
    pq.write_table(table.replace_schema_metadata(metadata), path)


@pytest.mark.parametrize(
    ("key", "words"),
    [("ontology_version", "ontology version 7"), ("profile_version", "comstock_2025_release_3 version 7")],
)
def test_a_table_of_another_version_is_refused_unless_accepted(root, tmp_path, key, words):
    path = tmp_path / "old.parquet"
    build(root, "comstock").save(path)
    rewrite(path, lambda about: about["provenance"].update({key: 7}))
    with pytest.raises(StockError, match=f"{words}.*(?s:.*)version 1.*accept"):
        load_stock_table(path)
    loaded = load_stock_table(path, accept_other_versions=True)
    assert getattr(loaded.provenance, key) == 7  # and every output says so


def test_a_profile_that_is_no_longer_there_is_refused_in_any_case(root, tmp_path):
    path = tmp_path / "old.parquet"
    build(root, "comstock").save(path)
    rewrite(path, lambda about: about["provenance"].update(profile="gone"))
    for accept in (False, True):
        with pytest.raises(StockError, match="gone"):
            load_stock_table(path, accept_other_versions=accept)


# --- files that are not a saved table -------------------------------------------------------------------------------------


def test_other_files_are_refused(root, tmp_path):
    path = tmp_path / "x.parquet"
    with pytest.raises(StockError, match="x.parquet"):
        load_stock_table(path)
    path.write_text("no")
    with pytest.raises(StockError, match="x.parquet"):
        load_stock_table(path)
    build(root, "comstock").table.to_parquet(path)
    with pytest.raises(StockError, match="not a saved stock table"):
        load_stock_table(path)


@pytest.mark.parametrize(
    "change",
    [
        lambda a: a.update(format=3),
        lambda a: a.pop("provenance"),
        lambda a: a.update(rows=3),
        lambda a: a["provenance"].pop("files"),
        lambda a: a["provenance"].update(colour=1),
    ],
)
def test_a_damaged_description_is_refused(root, tmp_path, change):
    path = tmp_path / "x.parquet"
    build(root, "comstock").save(path)
    rewrite(path, change)
    with pytest.raises(StockError, match="x.parquet"):
        load_stock_table(path)


def test_damaged_data_never_gives_other_figures(root, tmp_path):
    """One byte changed at many places: refused, or a byte that carries no data."""
    path, built, refused = tmp_path / "x.parquet", build(root, "comstock"), 0
    built.save(path)
    good = path.read_bytes()
    for i in range(0, len(good), len(good) // 40):
        path.write_bytes(good[:i] + bytes([good[i] ^ 0xFF]) + good[i + 1 :])
        try:
            loaded = load_stock_table(path)
        except StockError:
            refused += 1
            continue
        pd.testing.assert_frame_equal(loaded.table, built.table)
        assert (loaded.provenance, loaded.reports) == (built.provenance, built.reports)
    assert refused >= 10


def test_a_table_changed_by_hand_is_not_saved(tmp_path):
    part = whole().subset(whole().table["vintage"] == "1970s", "1970s")
    changed = replace(part, table=part.table.assign(weight=1.0))
    with pytest.raises(StockError, match="changed"):
        changed.save(tmp_path / "x.parquet")


# --- where it may be written ----------------------------------------------------------------------------------------------


def test_the_downloaded_files_are_never_written_to(root, tmp_path):
    stock_table = build(root, "comstock")
    before = sorted(p for p in root.rglob("*"))
    link = tmp_path / "link"
    link.symlink_to(root / "oedi" / "2025")
    for folder in (root / "oedi", root / "oedi" / "2025", link):
        for overwrite in (False, True):
            with pytest.raises(StockError, match="oedi"):
                stock_table.save(folder / "x.parquet", overwrite=overwrite)
    victim = next((root / "oedi").rglob("*.parquet"))
    content = victim.read_bytes()
    with pytest.raises(StockError, match="oedi"):
        stock_table.save(victim, overwrite=True)
    assert victim.read_bytes() == content and sorted(root.rglob("*")) == before


def test_a_downloaded_folder_that_is_itself_a_link_is_not_written_to(root, tmp_path):
    other = tmp_path / "root"
    other.mkdir()
    (other / "manifest.json").write_text("{}")
    (tmp_path / "disk").mkdir()
    (other / "oedi").symlink_to(tmp_path / "disk")
    with pytest.raises(StockError, match="oedi"):
        build(root, "comstock").save(other / "oedi" / "x.parquet")


def test_names_and_existing_files(root, tmp_path):
    stock_table = build(root, "comstock")
    with pytest.raises(StockError, match=".parquet"):
        stock_table.save(tmp_path / "x.csv")
    with pytest.raises(StockError, match="folder"):
        stock_table.save(tmp_path / "no" / "x.parquet")
    path = tmp_path / "x.parquet"
    stock_table.save(str(path))
    with pytest.raises(StockError, match="exists"):
        stock_table.save(path)
    stock_table.save(path, overwrite=True)
    assert [p.name for p in tmp_path.iterdir()] == ["x.parquet"]


def test_a_failed_write_leaves_nothing(root, tmp_path, monkeypatch):
    monkeypatch.setattr(module.pq, "write_table", lambda *a, **k: (_ for _ in ()).throw(pa.ArrowInvalid("full")))
    with pytest.raises(StockError, match="full"):
        build(root, "comstock").save(tmp_path / "x.parquet")
    assert list(tmp_path.iterdir()) == []


# --- command --------------------------------------------------------------------------------------------------------------


@pytest.fixture
def go(tmp_path, capsys):
    root = tmp_path / "data"
    root.mkdir()
    write_shops(root)
    source = ["--product", "comstock", "--release", "2025_release_3", "--weather", "amy2018", "--state", "MD"]
    source += ["--data-root", str(root)]

    def run(*options, source=source):
        try:
            code = main([*source, *map(str, options)])
        except SystemExit as stop:
            code = stop.code
        captured = capsys.readouterr()
        return code, captured.out, captured.err

    run.root = root
    return run


def test_the_command_saves_a_table_and_summarises_it_later(go, tmp_path, monkeypatch):
    monkeypatch.delenv("MICROGRID_DATA_DIR", raising=False)
    path = tmp_path / "md.parquet"
    options = ("--by", USE, "--min-models", 1)
    code, built, err = go("--county", "24003", "--save-table", path, *options)
    assert (code, err) == (0, "") and f"wrote {path}" in built
    code, loaded, err = go("--table", path, *options, source=[])
    assert (code, err) == (0, "") and loaded.count(module.NOT_COMPARED + "\n") == 1
    assert loaded.replace(module.NOT_COMPARED + "\n", "").strip() == built.rpartition("\nwrote")[0].strip()
    assert go("--table", path, "--state", "MD", source=[])[0] == 0
    code, _, err = go("--table", path, "--state", "VA", source=[])
    assert code == 2 and "MD" in err and "VA" in err


def test_the_command_asks_for_a_source(go):
    code, _, err = go(source=["--product", "comstock", "--state", "MD"])
    assert code == 2 and "--release" in err and "--weather" in err and "--table" in err


def test_the_command_refuses_before_the_work(go, tmp_path):
    for path in (go.root / "oedi" / "x.parquet", tmp_path / "x.csv"):
        code, out, err = go("--save-table", path)
        assert (code, out) == (2, "") and err.startswith("error: ") and not path.exists()
    path = tmp_path / "x.parquet"
    path.write_text("mine")
    assert go("--save-table", path)[0] == 2 and path.read_text() == "mine"
    assert go("--save-table", path, "--force")[0] == 0


def test_the_command_needs_to_be_told_to_accept_another_version(go, tmp_path):
    path = tmp_path / "x.parquet"
    assert go("--save-table", path)[0] == 0
    rewrite(path, lambda about: about["provenance"].update(ontology_version=7))
    code, _, err = go("--table", path, source=[])
    assert code == 2 and "--accept-other-versions" in err
    code, out, _ = go("--table", path, "--accept-other-versions", source=[])
    assert code == 0 and "ontology version 7" in out
