"""Command, store and reader together, on a fake store (S1-8)."""

from __future__ import annotations

import csv
import io
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from microgrid.datasets.manifest import MANIFEST_NAME, read_manifest, write_manifest
from microgrid.datasets.oedi import select
from microgrid.datasets.timeseries import recorded_parts
from microgrid.profiles import LeftOut, ProfileError, load_profile, load_profiles, load_weighted_total
from microgrid.profiles.__main__ import main
from microgrid.profiles.reduce import annual_fields
from tests.profiles import helpers as h
from tests.test_datasets_oedi import FakeStore

BASE = "nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/2025/"
TOTAL = "hourly_energy.electricity.total"
IDS = (7, 12, 103)


def raw_bytes(product: str, model: int) -> bytes:
    out = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(h.frame(product, model, seed=model), preserve_index=False), out)
    return out.getvalue()


@pytest.fixture(scope="module")
def store() -> FakeStore:
    return FakeStore(
        {
            f"{BASE}{h.FOLDER[p]}/timeseries_individual_buildings/by_state/upgrade=0/state=DC/{m}-0.parquet": raw_bytes(
                p, m
            )
            for p in ("resstock", "comstock")
            for m in IDS
        }
    )


def put_dictionary(root: Path, product: str) -> None:
    path = root / f"oedi/2025/{h.FOLDER[product]}/data_dictionary.tsv"
    path.parent.mkdir(parents=True)
    with open(path, "w", newline="") as fh:
        out = csv.writer(fh, delimiter="\t")
        out.writerow(["field_name", "field_location", "data_type", "units", "field_description"])
        out.writerows([n, "metadata", "float", u, ""] for n, u in h.dictionary(product).items())


def run(store: FakeStore, root: Path, product: str = "resstock", *args: str) -> int:
    base = ["--product", product, "--release", h.RELEASE[product], "--weather", "amy2018", "--state", "DC"]
    return main([*base, "--data-root", str(root), *args], opener=store)


@pytest.fixture(scope="module")
def root(store, tmp_path_factory) -> Path:
    root = tmp_path_factory.mktemp("data")
    for p in ("resstock", "comstock"):
        put_dictionary(root, p)
        h.put_annual(root, p, "DC", IDS)
        assert run(store, root, p) == 0
    return root


def test_one_model_has_hourly_data_units_and_provenance(root) -> None:
    p = load_profile("12", "comstock", "DC", root)
    assert p.data.shape == (8760, 15) and p.data.index.name == "hour_beginning"
    assert set(p.units.values()) == {"kWh per hour"} and set(p.units) == set(p.data.columns)
    source = p.provenance.sources[0]
    assert source.model_id == "12" and source.url.endswith("/12-0.parquet") and len(source.sha256) == 64
    assert "Eastern Standard Time" in p.provenance.time_convention
    assert (p.provenance.release, p.provenance.weather, p.provenance.basis) == ("2025_release_3", "amy2018", "building")
    raw = h.frame("comstock", 12, seed=12)[h.column("comstock", "electricity", "total")].to_numpy(float)
    np.testing.assert_allclose(p.data[TOTAL], raw.reshape(8760, 4).sum(axis=1), rtol=1e-6)


def test_many_models_come_as_one_array_per_column_in_the_order_asked(root) -> None:
    many = load_profiles(["103", "7"], "resstock", "DC", root, columns=[TOTAL])
    assert many.model_ids == ("103", "7") and many.values[TOTAL].shape == (2, 8760)
    assert many.provenance.basis == "dwelling_unit"
    for i, m in enumerate(many.model_ids):
        assert many.provenance.sources[i].model_id == m
        np.testing.assert_array_equal(many.values[TOTAL][i], load_profile(m, "resstock", "DC", root).data[TOTAL])


def test_all_models_by_default(root) -> None:
    assert load_profiles(None, "resstock", "DC", root, columns=[TOTAL]).model_ids == ("7", "12", "103")


def test_a_model_that_was_not_downloaded(root) -> None:
    with pytest.raises(ProfileError, match="999.*python -m microgrid.profiles"):
        load_profile("999", "resstock", "DC", root)


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (("resstock", "MD"), "no hourly profiles"),
        (("nothing", "DC"), "nothing"),
    ],
)
def test_a_state_or_product_that_is_not_there(root, args, message) -> None:
    with pytest.raises(ProfileError, match=message):
        load_profile("7", *args, root)


def test_unknown_columns_repeats_and_empty_requests_are_refused(root) -> None:
    with pytest.raises(ProfileError, match="steam"):
        load_profiles(["7"], "resstock", "DC", root, columns=["hourly_energy.steam.total"])
    with pytest.raises(ProfileError, match="district"):
        load_profiles(["7"], "resstock", "DC", root, columns=["hourly_energy.district_heating.total"])
    with pytest.raises(ProfileError, match="twice"):
        load_profiles(["7", "7"], "resstock", "DC", root)
    with pytest.raises(ProfileError, match="empty"):
        load_profiles([], "resstock", "DC", root)
    with pytest.raises(ProfileError, match="list"):
        load_profiles("7", "resstock", "DC", root)


def test_a_part_that_was_changed_is_refused(store, tmp_path) -> None:
    put_dictionary(tmp_path, "resstock")
    h.put_annual(tmp_path, "resstock", "DC", IDS)
    assert run(store, tmp_path) == 0
    (part,) = (tmp_path / "hourly").rglob("part-*.parquet")
    part.write_bytes(part.read_bytes() + b"x")
    with pytest.raises(ProfileError, match="changed"):
        load_profile("7", "resstock", "DC", tmp_path)


# --- the command ---


def test_list_prints_count_and_size_and_fetches_nothing(store, tmp_path, capsys) -> None:
    store.gets.clear()
    assert run(store, tmp_path, "resstock", "--list") == 0
    out = capsys.readouterr().out
    size = sum(len(v) for k, v in store.objects.items() if "resstock" in k)
    assert "3 models" in out and f"{size:,} bytes" in out
    assert store.gets == [] and list(tmp_path.iterdir()) == []


def test_limit_and_models_file(store, tmp_path, capsys) -> None:
    put_dictionary(tmp_path, "resstock")
    h.put_annual(tmp_path, "resstock", "DC", IDS)
    assert run(store, tmp_path, "resstock", "--limit", "1") == 0
    assert "not complete" in capsys.readouterr().out
    ids = tmp_path / "ids.txt"
    ids.write_text("103\n\n12\n")
    assert run(store, tmp_path, "resstock", "--models-file", str(ids)) == 0
    assert "the state is complete" in capsys.readouterr().out
    assert load_profiles(None, "resstock", "DC", tmp_path, columns=[TOTAL]).model_ids == ("7", "12", "103")


def test_the_dictionary_must_have_been_downloaded(store, tmp_path, capsys) -> None:
    assert run(store, tmp_path) == 2
    assert "microgrid.datasets.oedi" in capsys.readouterr().err
    assert not (tmp_path / MANIFEST_NAME).exists()


def test_a_model_that_fails_gives_exit_code_1(tmp_path, store, capsys) -> None:
    put_dictionary(tmp_path, "resstock")
    h.put_annual(tmp_path, "resstock", "DC", IDS)
    broken = FakeStore(store.objects)
    broken.fail[next(k for k in store.objects if "resstock" in k and k.endswith("/12-0.parquet"))] = 404
    assert run(broken, tmp_path) == 1
    assert "failed: 12" in capsys.readouterr().out


def test_a_second_run_with_only_a_bad_model_left_still_gives_the_list_and_code_1(tmp_path, store, capsys) -> None:
    put_dictionary(tmp_path, "resstock")
    h.put_annual(tmp_path, "resstock", "DC", IDS)
    broken = FakeStore(store.objects)
    broken.fail[next(k for k in store.objects if "resstock" in k and k.endswith("/12-0.parquet"))] = 404
    assert run(broken, tmp_path) == 1
    capsys.readouterr()
    assert run(broken, tmp_path) == 1
    assert "failed: 12" in capsys.readouterr().out


def test_the_annual_tables_must_have_been_downloaded(store, tmp_path, capsys) -> None:
    put_dictionary(tmp_path, "comstock")
    assert run(store, tmp_path, "comstock") == 2
    assert "annual tables" in capsys.readouterr().err
    assert not (tmp_path / MANIFEST_NAME).exists()


def test_the_store_and_the_reader_say_where_a_model_was_simulated(root) -> None:
    com = load_profiles(["12", "7"], "comstock", "DC", root, columns=[TOTAL]).provenance
    assert [dict(s) for s in com.simulated] == [
        {
            "as_simulated_state_name": "Illinois",
            "as_simulated_nhgis_county_gisjoin": "G1700310",
            "as_simulated_weather_file_2018": "x.epw",
        }
    ] * 2
    text = " ".join(com.cautions)
    assert "2 were simulated in another state than DC" in text
    assert "2 of these 2 models were simulated in Central time or further west" in text
    assert all(words in text for words in ("Eastern Standard Time", "Pepco", "[verify", "1.00067"))
    res = load_profile("12", "resstock", "DC", root).provenance
    assert res.simulated[0]["weather_file_city"] == "Richmond"
    assert "Eastern Standard Time" in " ".join(res.cautions) and "Pepco" not in " ".join(res.cautions)


@pytest.mark.parametrize(
    ("county", "late"),
    [("G1800970", 0), ("G1800890", 2), ("G2600450", 0), ("G2601090", 2), ("G4801410", 2), ("G9900010", None)],
)  # Marion and Lake in Indiana, Eaton and Menominee in Michigan, El Paso in Texas, and no such county
def test_the_caution_counts_the_models_simulated_in_another_time_zone_not_in_a_split_state(
    store, tmp_path, county, late
) -> None:
    put_dictionary(tmp_path, "comstock")
    h.put_annual(tmp_path, "comstock", "DC", IDS, county)
    assert run(store, tmp_path, "comstock") == 0
    text = " ".join(load_profiles(["12", "7"], "comstock", "DC", tmp_path, columns=[TOTAL]).provenance.cautions)
    assert (f"{late} of these 2 models were simulated in Central time or further west" in text) is (late is not None)
    assert ("It is not recorded where" in text) is (late is None)


def test_a_store_without_records_of_the_simulation_is_read_and_filled_in_by_the_next_run(store, tmp_path) -> None:
    put_dictionary(tmp_path, "comstock")
    h.put_annual(tmp_path, "comstock", "DC", IDS)
    assert run(store, tmp_path, "comstock") == 0
    before = {p: p.read_bytes() for p in (tmp_path / "hourly").rglob("*.parquet")}
    manifest = read_manifest(tmp_path / MANIFEST_NAME)
    del manifest.extra["oedi_hourly_facts"]
    write_manifest(manifest, tmp_path / MANIFEST_NAME)
    old = load_profile("7", "comstock", "DC", tmp_path).provenance
    assert old.simulated == ({},) and "not recorded where" in " ".join(old.cautions)
    store.gets.clear()
    assert run(store, tmp_path, "comstock") == 0
    assert store.gets == [] and before == {p: p.read_bytes() for p in (tmp_path / "hourly").rglob("*.parquet")}
    assert load_profile("7", "comstock", "DC", tmp_path).provenance.simulated[0]


def test_the_manifest_records_the_limit_for_negative_consumption(store, tmp_path) -> None:
    put_dictionary(tmp_path, "resstock")
    h.put_annual(tmp_path, "resstock", "DC", IDS)
    sel = select("resstock", "2025_release_1", "amy2018", "DC")
    assert run(store, tmp_path, "resstock", "--limit", "1") == 0
    assert run(store, tmp_path, "resstock", "--negative-kwh", "0.5") == 0
    assert [p.settings for p in recorded_parts(sel, tmp_path)] == [
        {"negative_kwh_allowed": 1.0},
        {"negative_kwh_allowed": 0.5},
    ]
    assert run(store, tmp_path, "resstock", "--negative-kwh", "nan") == 2


# --- a weighted total ---


def test_a_weighted_total_is_the_sum_of_weight_times_profile(root) -> None:
    weights = {"103": 2.5, "7": 0.0, "12": 1000.0}
    total = load_weighted_total(weights, "comstock", "DC", root, columns=[TOTAL])
    many = load_profiles(list(weights), "comstock", "DC", root, columns=[TOTAL])
    expected = np.array([2.5, 0, 1000]) @ many.values[TOTAL].astype(float)
    np.testing.assert_allclose(total.data[TOTAL], expected, rtol=1e-12)
    assert (
        list(total.data) == [TOTAL] and total.data.index.equals(many.hours) and total.units == {TOTAL: "kWh per hour"}
    )
    assert (total.models, total.weight) == (3, 1002.5) and total.provenance == many.provenance


@pytest.mark.parametrize("bad", [-1, float("nan"), float("inf"), None, "x"])
def test_a_weighted_total_refuses_a_weight_that_is_none(root, bad) -> None:
    with pytest.raises(ProfileError, match="weight of model 12"):
        load_weighted_total({"7": 1.0, "12": bad}, "comstock", "DC", root)


def test_a_weighted_total_never_leaves_a_model_out(root) -> None:
    with pytest.raises(ProfileError, match="999"):
        load_weighted_total({"7": 1.0, "999": 1.0}, "comstock", "DC", root)
    with pytest.raises(ProfileError, match="empty"):
        load_weighted_total({}, "comstock", "DC", root)


# --- models that the download refused ---


def _annual_electricity(root: Path, product: str, kwh: dict[int, float]) -> None:
    """Put a year's electricity of each model into every annual table of the product."""
    (name,) = annual_fields(product, h.RELEASE[product], "amy2018")["annual_energy.electricity.total"]
    for path in (root / "oedi/2025" / h.FOLDER[product]).rglob("*_upgrade0.parquet"):
        rows = pd.read_parquet(path)
        h.write(path, rows.assign(**{name: rows["bldg_id"].map(kwh).astype(float)}))


@pytest.mark.parametrize("product", ["resstock", "comstock"])
def test_a_refused_model_can_be_left_out_by_name_and_its_share_is_reported(store, tmp_path, product) -> None:
    put_dictionary(tmp_path, product)
    h.put_annual(tmp_path, product, "DC", (*IDS, 999))
    _annual_electricity(tmp_path, product, {7: 100.0, 12: 300.0, 103: 0.0, 999: 50.0})
    assert run(store, tmp_path, product) == 0
    weights = {"7": 2.0, "12": 1.0, "999": 1.0}
    total = load_weighted_total(weights, product, "DC", tmp_path, columns=[TOTAL], leave_out=["999"])
    rest = load_weighted_total({"7": 2.0, "12": 1.0}, product, "DC", tmp_path, columns=[TOTAL])
    pd.testing.assert_frame_equal(total.data, rest.data)
    assert (total.models, total.weight) == (2, 3.0)
    assert total.left_out == LeftOut(("999",), pytest.approx(0.25), pytest.approx(50 / 550))
    assert rest.left_out is None
    first = total.provenance.cautions[0]
    assert "999" in first and "25.000%" in first and "9.091%" in first and "Not in these figures" in first
    assert total.provenance.cautions[1:] == rest.provenance.cautions


def test_only_a_model_that_has_a_weight_and_no_profile_can_be_left_out(root) -> None:
    def ask(leave_out, **weights):
        load_weighted_total({"7": 1.0} | weights, "comstock", "DC", root, leave_out=leave_out)

    with pytest.raises(ProfileError, match="55.*no weight"):
        ask(["55"])
    with pytest.raises(ProfileError, match="12.*is stored"):
        ask(["12"], **{"12": 1.0})
    with pytest.raises(ProfileError, match="list"):
        ask("12", **{"12": 1.0})
    with pytest.raises(ProfileError, match="empty"):
        load_weighted_total({"999": 1.0}, "comstock", "DC", root, leave_out=["999"])
    with pytest.raises(ProfileError, match="cannot read out.electricity.total.*annual tables"):  # needed for the share
        ask(["999"], **{"999": 1.0})


def test_the_error_for_a_missing_model_says_what_to_do_if_the_download_refused_it(root) -> None:
    with pytest.raises(ProfileError, match="for model 999;.*refused.*leave_out"):
        load_weighted_total({"7": 1.0, "999": 1.0}, "comstock", "DC", root)
