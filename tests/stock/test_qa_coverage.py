"""Independent review of S1-5: behaviour that holds and that no earlier test pinned. Synthetic data only."""

from __future__ import annotations

import json
import shutil

import numpy as np
import pandas as pd
import pytest

from microgrid.stock import (
    MISSING,
    TOTAL,
    Provenance,
    StockError,
    build_stock_table,
    format_summary,
    summarize,
    write_summary,
)
from tests.stock.helpers import (
    AREA,
    ELEC,
    GAS,
    RELEASES,
    county_file,
    figure,
    record,
    release_folder,
    state_folder,
    stock,
    write_shops,
)
from tests.stock.test_summary import HOMES, USE, random_stock, run

NET = "annual_energy.electricity.net"
FLOATS = ["value", "low", "high", "effective_models"]


# --- summaries ----------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("key", [USE, "weight", "vintage", AREA])
def test_an_estimate_in_any_column_used_counts_once(key):
    """The grouping, the weight and the floor area are used too, not only the measure."""
    t = stock([r | {"vintage": "1970s"} for r in HOMES])
    t[f"{key}__estimated"] = [True, True, False, False]
    t[f"{ELEC}__estimated"] = [False, True, True, False]
    s = run(t, by=(USE, "vintage"))
    assert figure(s, "count", building_use=TOTAL, vintage=TOTAL)["estimated_rows"] == 3


@pytest.mark.parametrize(
    "change",
    [
        lambda t: t.assign(model_id=t["model_id"].astype(int)),
        lambda t: t.assign(model_id=t["model_id"].astype(float)),
        lambda t: t.assign(model_id=t["model_id"].astype("category")),
        lambda t: t.assign(**{USE: pd.Categorical(t[USE], ["warehouse", "school", "office", "retail", "other"])}),
        lambda t: t.convert_dtypes(dtype_backend="pyarrow"),
        lambda t: t.convert_dtypes(),
        lambda t: t.set_axis([0] * len(t)),
        lambda t: t.sample(frac=1, random_state=4),
        lambda t: t[t.columns[::-1]],
    ],
    ids=[
        "int id",
        "float id",
        "category id",
        "unused categories",
        "arrow",
        "nullable",
        "same index",
        "rows",
        "columns",
    ],
)
def test_storage_types_and_order_do_not_change_a_figure(change):
    t = random_stock(1)
    pd.testing.assert_frame_equal(run(t).table, run(change(t)).table, rtol=1e-12)


def test_identifiers_with_leading_zeros_are_different_models():
    rows = [r | {"model_id": m} for r, m in zip(HOMES, ["7", "07", "007", "7"], strict=True)]
    assert run(rows).method["models"] == 3


def test_the_order_of_groupings_and_measures_does_not_change_a_group():
    t, keys = random_stock(5), [USE, "vintage", "figure", "measure"]
    a = run(t, by=(USE, "vintage"), measures=(ELEC, GAS)).table
    b = run(t, by=("vintage", USE), measures=(GAS, ELEC)).table
    a, b = (x[a.columns].fillna({"measure": ""}).sort_values(keys, ignore_index=True) for x in (a, b))
    pd.testing.assert_frame_equal(a, b, rtol=1e-12)


def test_crossed_groups_follow_the_ontology_with_missing_last_at_each_level():
    t = run(random_stock(1), by=(USE, "vintage"), measures=()).table
    counts = t[t["figure"] == "count"]
    expected = [(u, v) for u in ("office", "retail", "school", MISSING) for v in ("1970s", "1980s", MISSING)]
    assert list(zip(counts[USE], counts["vintage"], strict=True)) == [*expected, (TOTAL, TOTAL)]


def test_a_measure_with_negative_values_keeps_its_sign_and_an_ordered_range():
    rng = np.random.default_rng(0)
    values = rng.normal(-5, 10, 60)
    s = summarize(stock([{"model_id": str(i), "weight": 2.0, NET: v} for i, v in enumerate(values)]), measures=[NET])
    row = figure(s, "total", NET)
    assert row["value"] == pytest.approx(2 * values.sum()) and row["low"] < row["value"] < row["high"]
    assert 1 <= row["effective_models"] <= 60


def test_a_group_absent_from_some_resamples_has_a_count_range_but_no_mean_range():
    rows = [{"model_id": str(i), "weight": 1.0, USE: "office" if i < 2 else "retail", ELEC: 1.0} for i in range(40)]
    s = run(rows, product="resstock")
    count, mean = figure(s, "count", building_use="office"), figure(s, "mean", ELEC, building_use="office")
    assert (count["low"], count["range"]) == (0, "sampling only")
    assert mean["value"] == 1 and pd.isna(mean["low"]) and mean["range"] == "undefined in some resamples"


@pytest.mark.parametrize("models, label", [(29, "too few models"), (30, "sampling only")])
def test_the_default_limit_is_30_models_inclusive(models, label):
    rows = [{"model_id": str(i), "weight": 1.0, ELEC: float(i)} for i in range(models)]
    assert set(summarize(stock(rows), measures=[ELEC]).table["range"]) == {label}


def test_the_same_model_in_two_states_is_one_model():
    both = pd.concat([stock(HOMES, location_state=s) for s in ("DC", "MD")])
    row = figure(run(both, by=()), "count")
    assert (row["value"], row["rows"], row["models"]) == (200, 8, 4)


def test_effective_models_of_the_total_adds_up_a_model_s_groups_first():
    """Model 1 has 1 + 1 and model 2 has 2, so the two are equally large in the total: 2, not 16 / 6."""
    rows = [{"model_id": m, "weight": w, USE: u} for m, w, u in (("1", 1.0, "office"), ("1", 1.0, "retail"))]
    s = run([*rows, {"model_id": "2", "weight": 2.0, USE: "retail"}], measures=(), product="comstock")
    assert figure(s, "count", building_use=TOTAL)["effective_models"] == pytest.approx(2)


def test_a_printed_range_shows_the_low_end_first():
    rows = [{"model_id": m, "weight": 1.0, ELEC: v} for m, v in (("a", 0.0), ("b", 10.0))]
    text = format_summary(run(rows, by=()), Provenance("resstock", "r", "w", "MD", "p", 1, 1, ()))
    assert "0 to 20 (-100.0%/+100.0%)" in text


def test_the_written_method_is_complete(tmp_path):
    """The seed alone does not reproduce a range: numpy may change its random stream."""
    s, path = run(seed=8), tmp_path / "out.json"
    write_summary(s, Provenance("resstock", "r", "w", "MD", "p", 1, 1, ()), path)
    method = json.loads(path.read_text())["method"]
    assert method == s.method and (method["seed"], method["numpy"]) == (8, np.__version__)


# --- files --------------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("ending", ["csv", "json"])
def test_a_written_file_gives_back_every_figure_exactly(tmp_path, ending):
    """Including the difference between "too few models" and "undefined", which are both empty in the numbers."""
    t = random_stock(7, "resstock")
    t.loc[t[USE] == "school", AREA] = 0.0
    t.loc[t.index[0], USE] = "lodging"
    s = run(t, min_models=2)
    assert {"too few models", "undefined in some resamples", "sampling only"} == set(s.table["range"])
    p, path = Provenance("comstock", "r", "w", "MD", "p", 1, 1, ()), tmp_path / f"out.{ending}"
    write_summary(s, p, path)
    if ending == "csv":
        back = pd.read_csv(path, comment="#")
    else:
        back = pd.DataFrame(json.loads(path.read_text())["figures"]).astype(dict.fromkeys(FLOATS, float))
    assert list(back.columns) == list(s.table.columns)
    for c in FLOATS:
        np.testing.assert_array_equal(back[c].to_numpy(), s.table[c].to_numpy())
    for c in (USE, "figure", "unit", "range", "rows", "models", "estimated_rows"):
        assert list(back[c]) == list(s.table[c]), c


def build(root, state="MD"):
    return build_stock_table("comstock", RELEASES["comstock"], "amy2018", state, root)


@pytest.fixture
def root(tmp_path):
    write_shops(tmp_path)
    return tmp_path


def test_tables_with_fewer_columns_and_another_release_beside_it_are_not_read(root):
    expected = build(root)
    full = state_folder(root, "comstock")
    basic = root / full.relative_to(root).as_posix().replace("/full/", "/basic/")
    shutil.copytree(full, basic)
    for path in list(basic.rglob("*.parquet")):
        path.rename(path.with_name(path.stem + "_basic.parquet"))
    release = release_folder(root, "comstock")
    shutil.copytree(release, release.with_name("comstock_amy2018_release_2"))
    record(root)
    got = build(root)
    assert got.provenance == expected.provenance
    pd.testing.assert_frame_equal(got.table, expected.table)


def test_an_upgrade_table_that_is_not_in_the_manifest_is_refused(root):
    path = state_folder(root, "comstock") / county_file("G2400010")
    shutil.copy(path, path.with_name("MD_G2400010_upgrade12.parquet"))
    with pytest.raises(StockError, match="not in the manifest.*upgrade12"):
        build(root)


def test_a_damaged_table_that_the_manifest_agrees_with_is_refused(root):
    path = state_folder(root, "comstock") / county_file("G2400010")
    path.write_bytes(path.read_bytes()[:2000])
    record(root)
    with pytest.raises(StockError, match="G2400010"):
        build(root)


@pytest.mark.parametrize("which", ["file", "state folder"])
def test_data_that_is_a_link_to_outside_the_root_is_refused(root, tmp_path_factory, which):
    path = state_folder(root, "comstock")
    path = path / county_file("G2400010") if which == "file" else path
    elsewhere = tmp_path_factory.mktemp("elsewhere") / "moved"
    shutil.move(path, elsewhere)
    path.symlink_to(elsewhere)
    with pytest.raises(StockError, match="outside the data root"):
        build(root)
