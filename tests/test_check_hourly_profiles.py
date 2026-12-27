"""scripts/check_hourly_profiles.py on two made-up models of each product."""

from __future__ import annotations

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
        rows += [{"model_id": str(m), "weight": 2.0} | annual_row(product, df)] * 2  # ComStock repeats its models
    put_dictionary(root, product)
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
