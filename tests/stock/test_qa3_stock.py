"""Final review of stage 1: ranges by place, and the saved table. Synthetic data only. Tests marked DEFECT in their
docstring fail until fixed. Report: docs/validation/s1-final-round-review.md."""

from __future__ import annotations

import json
from dataclasses import replace

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

from microgrid.stock import StockError, format_summary, load_stock_table, summarize
from microgrid.stock.design import SAMPLE_DESIGNS
from tests.stock.helpers import AREA, ELEC, figure
from tests.stock.test_by_place import COUNTY, homes_in
from tests.stock.test_saved_table import whole

KEY = b"microgrid.stock_table"
POOL = list(SAMPLE_DESIGNS["comstock"].strata)


def literal_range(rows: pd.DataFrame, seed: int, resamples: int = 4000) -> np.ndarray:
    """The approved method written out for one place: each pool keeps its floor area, and its models are drawn again."""
    rows = rows.assign(area=rows["weight"] * rows[AREA], energy=rows["weight"] * rows[ELEC])
    rng, total = np.random.default_rng(seed), np.zeros(resamples)
    for _, pool in rows.groupby(POOL):
        models = pool.groupby("model_id")[["area", "energy"]].sum().to_numpy()
        drawn = models[rng.integers(0, len(models), (resamples, len(models)))].sum(axis=1)
        total += pool["area"].sum() * drawn[:, 1] / drawn[:, 0]
    return np.percentile(total, [5, 95])


def test_the_range_of_a_county_in_a_breakdown_is_that_of_the_method_written_out():
    rng = np.random.default_rng(4)
    models = pd.DataFrame({"model_id": range(60), AREA: rng.uniform(1e3, 9e3, 60)}).astype({"model_id": "string"})
    models[ELEC] = models[AREA] * rng.lognormal(2.5, 0.5, 60)
    stock_table = whole()
    parts = [
        models.sample(40, random_state=k).assign(**{COUNTY: c, "location_tract": f"{c}000100"})
        for k, c in enumerate(("24001", "24003", "24005"))
    ]
    first = stock_table.table.iloc[0]
    rows = pd.concat(parts, ignore_index=True).assign(weight=lambda t: rng.uniform(1, 5, len(t)))
    pools = pd.to_numeric(rows["model_id"]) % 3  # three pools; most models stand in two or three counties
    rows = rows.assign(**{c: first[c] for c in ("product", "release", "weather", *POOL)}).assign(**{POOL[2]: pools})
    got = summarize(rows, [COUNTY], [AREA, ELEC], min_models=1, resamples=4000)
    for county, own in rows.groupby(COUNTY):
        row = figure(got, "total", ELEC, **{COUNTY: county})
        low, high = literal_range(own, seed=9)
        assert row["high"] - row["low"] == pytest.approx(high - low, rel=0.08)
        assert [row["low"], row["high"]] == pytest.approx([low, high], rel=0.02)


def test_a_breakdown_of_homes_by_place_says_that_its_ranges_are_wider_than_with_the_place_alone():
    """DEFECT: NREL does not leave the number of homes in a county to chance (over Ohio's 88 counties it varies 0.03
    times as much as chance would), but the breakdown prints plus or minus 3.1% on Cuyahoga's count and 4.1% on its
    electricity, where --county gives none and 2.6%. Only a document says so, not the output."""
    s = summarize(homes_in(["24001", "24003"] * 30), [COUNTY], [ELEC], resamples=200)
    assert any("wide" in note and "place" in note for note in s.notes)


def swap(path, old: str, new: str) -> None:
    """Change the description kept in the file, as a fault on the disk or a careless edit would."""
    table = pq.read_table(path)
    meta = dict(table.schema.metadata)
    assert meta[KEY].decode().count(old) >= 1
    meta[KEY] = meta[KEY].decode().replace(old, new).encode()
    json.loads(meta[KEY])
    pq.write_table(table.replace_schema_metadata(meta), path)


def test_a_saved_table_whose_category_names_are_damaged_is_refused(tmp_path):
    """DEFECT: rows of a value that is not in the damaged list lose it without a word. In the real DC table one changed
    byte turns "lodging" into another word, and 60 million ft2 of lodging become "(missing)"."""
    stock_table = whole()
    rows = stock_table.table
    use = rows["building_use"].astype("category")
    replace(stock_table, table=rows.assign(building_use=use)).save(tmp_path / "t.parquet")
    swap(tmp_path / "t.parquet", '"office"', '"offide"')
    with pytest.raises(StockError):
        load_stock_table(tmp_path / "t.parquet")


def test_a_saved_table_whose_state_does_not_fit_its_rows_is_refused(tmp_path):
    """DEFECT: the state in the description decides which data warnings are shown. With "MD" changed to "ME", Maryland's
    warning disappears. A build refuses rows of another state; loading does not look."""
    stock_table = whole()
    replace(stock_table, table=stock_table.table.assign(location_state="MD")).save(tmp_path / "t.parquet")
    swap(tmp_path / "t.parquet", '"state": "MD"', '"state": "ME"')
    with pytest.raises(StockError):
        load_stock_table(tmp_path / "t.parquet")


def test_a_table_accepted_with_another_version_says_so_in_the_output(tmp_path):
    """DEFECT: with --accept-other-versions the output names the file's version, but not that it is another one."""
    made = whole()
    made = replace(made, provenance=replace(made.provenance, ontology_version=99))
    made.save(tmp_path / "t.parquet")
    loaded = load_stock_table(tmp_path / "t.parquet", accept_other_versions=True)
    text = format_summary(summarize(loaded, [], [ELEC], min_models=1, resamples=200), loaded.provenance)
    assert "other version" in text or "another version" in text
