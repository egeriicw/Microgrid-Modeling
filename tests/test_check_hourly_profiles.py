"""scripts/check_hourly_profiles.py on two made-up models of each product."""

from __future__ import annotations

import dataclasses
import io
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import scripts.check_hourly_profiles as script
from microgrid.profiles.reduce import annual_fields
from tests.profiles import helpers as h
from tests.profiles.test_store import BASE, put_dictionary, run
from tests.test_datasets_oedi import FakeStore

IDS = (7, 12)
STEP = {"resstock": 0.29307107, "comstock": 1 / 0.36}


def annual_row(product: str, df: pd.DataFrame) -> dict[str, float]:
    """The annual table's figures for a file: the year's sums, rounded as NREL rounds them."""
    row = {}
    for concept, fields in annual_fields(product, h.RELEASE[product], "amy2018").items():
        names = [f if f in df else f.partition("..")[0] for f in fields]
        ratio = script.BTU_RATIO if product == "comstock" and ".electricity." not in concept else 1
        kwh = sum(df[n].astype(float).sum() for n in names if n in df) / ratio
        row[concept] = round(kwh / STEP[product]) * STEP[product]
    return row


@pytest.fixture(scope="module", params=["resstock", "comstock"])
def data(request, tmp_path_factory):
    product, root, objects, rows = request.param, tmp_path_factory.mktemp("d"), {}, []
    for m in IDS:
        df = h.frame(product, m, seed=m)
        out = io.BytesIO()
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), out)
        folder = f"{BASE}{h.FOLDER[product]}/timeseries_individual_buildings/by_state/upgrade=0/state=MD/"
        objects[f"{folder}{m}-0.parquet"] = out.getvalue()
        row = {"model_id": str(m), "weight": 2.0} | annual_row(product, df)
        rows += [row | {"location_county": c} for c in ("24001", "24003" if m == 7 else "24001")]  # ComStock repeats
    put_dictionary(root, product)
    h.put_annual(root, product, "MD", IDS)
    assert run(FakeStore(objects), root, product, "--state", "MD") == 0
    return SimpleNamespace(product=product, root=root, table=pd.DataFrame(rows))


def check(data, monkeypatch, table: pd.DataFrame, *args: str) -> int:
    monkeypatch.setattr(script, "build_stock_table", lambda *a: SimpleNamespace(table=table))
    return script.main(["--data-root", str(data.root), "--state", "MD", "--product", data.product, *args])


def test_matching_data_passes(data, monkeypatch, capsys) -> None:
    assert check(data, monkeypatch, data.table) == 0
    out = capsys.readouterr().out
    assert "ALL CHECKS PASSED" in out and "2 models" in out and "Eastern Standard Time" in out
    assert ("as published" in out) == (data.product == "comstock")  # a known difference is always shown


@pytest.mark.parametrize("concept", ["electricity.total", "natural_gas.water_heating", "propane.total"])
def test_a_figure_two_rounding_steps_off_fails_and_names_the_model(data, monkeypatch, capsys, concept) -> None:
    table = data.table.copy()
    table.loc[table["model_id"] == "12", f"annual_energy.{concept}"] += 2 * STEP[data.product]
    assert check(data, monkeypatch, table) == 1
    assert "model 12" in capsys.readouterr().out


def test_the_known_ratio_is_expected_exactly(data, monkeypatch) -> None:
    monkeypatch.setattr(script, "expected_ratio", lambda product, fuel: 1.0)
    assert check(data, monkeypatch, data.table) == (1 if data.product == "comstock" else 0)


def test_a_model_that_is_not_stored_fails_unless_partial(data, monkeypatch) -> None:
    table = pd.concat([data.table, data.table[:1].assign(model_id="99")])
    assert check(data, monkeypatch, table) == 1
    assert check(data, monkeypatch, table, "--partial") == 0


def test_a_known_state_total_must_match(data, monkeypatch) -> None:
    monkeypatch.setitem(script.KNOWN_ELECTRICITY, (data.product, "MD"), 1)
    assert check(data, monkeypatch, data.table) == 1


def test_a_state_that_was_never_downloaded_fails(data, monkeypatch, capsys, tmp_path) -> None:
    monkeypatch.setattr(script, "build_stock_table", lambda *a: SimpleNamespace(table=data.table))
    assert script.main(["--data-root", str(tmp_path), "--state", "MD", "--product", data.product]) == 1
    assert "FAILED" in capsys.readouterr().out


def test_the_ratio_is_that_of_the_two_btus() -> None:
    assert script.BTU_RATIO == pytest.approx(1.000669467, abs=1e-9)
    assert np.isclose(script.expected_ratio("resstock", "natural_gas"), 1)


def test_one_county_is_checked_with_its_own_models_and_weights(data, monkeypatch, capsys) -> None:
    table = pd.concat([data.table, data.table[:1].assign(model_id="99", location_county="24005")])
    assert check(data, monkeypatch, table, "--county", "24003") == 0
    out = capsys.readouterr().out
    assert "1 of them stand for this place" in out
    assert check(data, monkeypatch, table, "--county", "24005") == 1  # its model is not stored
    assert "every model of the annual table is stored (1 are not" in capsys.readouterr().out
    assert check(data, monkeypatch, table, "--county", "24999") == 1


def test_both_products_together_give_one_more_peak(data, monkeypatch, capsys) -> None:
    monkeypatch.setattr(
        script,
        "_check",
        lambda sel, *a: pd.Series([1000.0, 3000.0], pd.DatetimeIndex(["2018-01-01 00", "2018-01-01 01"])),
    )
    assert script.main(["--data-root", str(data.root), "--state", "MD"]) == 0
    out = capsys.readouterr().out
    assert "together" in out and "Mon 01 Jan 2018 01:00  6.0 MW" in out


def test_what_was_stored_as_zero_is_taken_off_before_comparing(tmp_path, monkeypatch, capsys) -> None:
    df = h.frame("resstock", 7, seed=7)
    uses = [h.column("resstock", "electricity", u) for u in (*h.RES_USES["electricity"], "total", "net", "pv")]
    df.loc[20:23, uses] = np.float32(0)
    for u in ("cooling", "total", "net"):
        df.loc[20:23, h.column("resstock", "electricity", u)] = np.float32(-0.24)  # 0.96 kWh: beyond the tolerance
    out = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), out)
    key = f"{BASE}{h.FOLDER['resstock']}/timeseries_individual_buildings/by_state/upgrade=0/state=MD/7-0.parquet"
    put_dictionary(tmp_path, "resstock")
    h.put_annual(tmp_path, "resstock", "MD", (7,))
    assert run(FakeStore({key: out.getvalue()}), tmp_path, "resstock", "--state", "MD") == 0
    table = pd.DataFrame([{"model_id": "7", "weight": 2.0} | annual_row("resstock", df)])
    assert check(SimpleNamespace(product="resstock", root=tmp_path), monkeypatch, table) == 0
    assert "0.96" in capsys.readouterr().out


def test_a_refused_model_must_be_named_and_is_then_said_to_be_left_out(data, monkeypatch, capsys) -> None:
    table = pd.concat([data.table, data.table[:1].assign(model_id="99")])
    assert check(data, monkeypatch, table) == 1
    capsys.readouterr()
    refused = ("--refused", f"{data.product}:99")
    assert check(data, monkeypatch, table, *refused, "--county", "24001") == 0
    assert "LEFT OUT of all that follows" in capsys.readouterr().out
    assert check(data, monkeypatch, table, "--refused", f"{data.product}:7") == 1  # it is stored
    assert check(data, monkeypatch, table, "--refused", f"{data.product}:55") == 1  # there is no such model
    with pytest.raises(SystemExit):
        check(data, monkeypatch, table, "--refused", "99")


def _one_refused(tmp_path, product: str) -> SimpleNamespace:
    """A whole state of two models, of which the download refused model 7."""
    objects, rows = {}, []
    folder = f"{BASE}{h.FOLDER[product]}/timeseries_individual_buildings/by_state/upgrade=0/state=MD/"
    for m in IDS:
        df = h.frame(product, m, seed=m)
        rows.append({"model_id": str(m), "weight": 2.0, "location_county": "24001"} | annual_row(product, df))
        if m == 7:
            df[h.column(product, "propane", "total")] += np.float32(1)
        out = io.BytesIO()
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), out)
        objects[f"{folder}{m}-0.parquet"] = out.getvalue()
    put_dictionary(tmp_path, product)
    h.put_annual(tmp_path, product, "MD", IDS)
    assert run(FakeStore(objects), tmp_path, product, "--state", "MD") == 1
    return SimpleNamespace(product=product, root=tmp_path, table=pd.DataFrame(rows))


@pytest.mark.parametrize("product", ["resstock", "comstock"])
def test_a_whole_state_passes_without_the_models_named_as_refused(tmp_path, monkeypatch, capsys, product) -> None:
    data = _one_refused(tmp_path, product)
    assert check(data, monkeypatch, data.table) == 1
    assert "[FAILED] the download is recorded as complete" in capsys.readouterr().out
    assert check(data, monkeypatch, data.table, "--refused", f"{product}:7") == 0
    assert "[ok] the download is recorded as complete but for the models named as refused: 7" in capsys.readouterr().out


def test_a_model_missing_beside_the_refused_ones_still_fails(tmp_path, monkeypatch, capsys) -> None:
    """Also one that the annual table does not have, so that nothing else notices it."""
    data = _one_refused(tmp_path, "resstock")
    listed = script.recorded_state
    monkeypatch.setattr(
        script, "recorded_state", lambda *a: dataclasses.replace(listed(*a), models=(*listed(*a).models, "99"))
    )
    assert check(data, monkeypatch, data.table, "--refused", "resstock:7") == 1
    assert "[FAILED] the download is recorded as complete (also missing: 99)" in capsys.readouterr().out


def test_a_download_that_never_ended_is_not_excused_by_a_refused_model(tmp_path, monkeypatch) -> None:
    data = _one_refused(tmp_path, "resstock")
    listed = script.recorded_state
    monkeypatch.setattr(script, "recorded_state", lambda *a: dataclasses.replace(listed(*a), models=("12",)))
    assert check(data, monkeypatch, data.table, "--refused", "resstock:7") == 1
