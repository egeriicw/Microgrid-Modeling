"""Loader memory (launch plan D2, story L1-3): narrow reads, a bounded cache, no shared mutable cached objects.

Real ResStock files are 35,040 rows x about 190 columns; the engine needs two of them (time stamp and the total
electricity column). These tests use a fixture widened with dummy columns to prove that only the needed columns
are kept, that the cache never holds more than its configured bound, and that the numbers are exactly those of
the previous loader (a copy of it is kept below as the reference).
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader, run
from microgrid.community_load.synthetic._types import BuildingSelection, PerturbedProfile
from microgrid.community_load.synthetic.archetype import MF_BUILDING_TYPES
from microgrid.community_load.synthetic.config import config_from_dict
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_run_facade import build_tiny_config

N_ROWS = 35040
WIDE_EXTRA_COLUMNS = 190


@pytest.fixture(scope="module")
def wide_dataset(tmp_path_factory: pytest.TempPathFactory):
    """The default synthetic dataset with every building file widened to about the width of a real ResStock file."""
    return build_synthetic_dataset(tmp_path_factory.mktemp("wide_data"), extra_columns=WIDE_EXTRA_COLUMNS)


@pytest.fixture(autouse=True)
def _fresh_cache(monkeypatch):
    monkeypatch.delenv("MICROGRID_LOADER_CACHE_MB", raising=False)
    loader.clear_cache()
    yield
    loader.clear_cache()


def _chars(ds) -> pd.DataFrame:
    return pd.read_excel(ds.resstock_chars, sheet_name="building_characteristics")


# --- reference: the loader as it was before L1-3 (whole table, unbounded cache), without the cache ---------------


def _reference_profile(sel: BuildingSelection, data_dirs, cfg, building_type: str) -> PerturbedProfile:
    path = (
        data_dirs[sel.source] / f"upgrade={cfg.data.upgrade}" / f"state={cfg.data.state}" / f"{sel.bldg_id}-0.parquet"
    )
    df = pd.read_parquet(path)
    elec_col = loader.RESSTOCK_KWH_COL if sel.source == "resstock" else loader.COMSTOCK_KWH_COL
    if building_type in MF_BUILDING_TYPES and sel.unit_multiplier > 1.0:
        df = df.copy()
        df[elec_col] = df[elec_col] * sel.unit_multiplier
    d2 = df.copy()
    d2.index = pd.to_datetime(d2["timestamp"])
    hourly = d2.resample("h")[elec_col].sum()
    annual = float(hourly.sum())
    quarter = pd.Series(df[elec_col].to_numpy(dtype="float64"), index=pd.to_datetime(df["timestamp"]), name=elec_col)
    return PerturbedProfile(sel.bldg_id, sel.category, sel.source, hourly, annual, annual, {}, quarter)


def _selections(ds) -> list[tuple[BuildingSelection, str]]:
    chars = _chars(ds)
    out: list[tuple[BuildingSelection, str]] = []
    for _, r in chars[chars["bldg_id"].isin(ds.resstock_ids)].iterrows():
        units = r["in.geometry_building_number_units_mf"]
        mult = 1.0 if pd.isna(units) else float(units)
        btype = str(r["in.geometry_building_type_height"])
        out.append((BuildingSelection(int(r["bldg_id"]), "c", "resstock", mult), btype))
        out.append((BuildingSelection(int(r["bldg_id"]), "c", "resstock", 1.0), btype))
    for bid in ds.comstock_ids:
        out.append((BuildingSelection(bid, "o", "comstock", 1.0), ""))
    return out


def test_profiles_are_exactly_the_previous_loaders(wide_dataset):
    """Same values, dtypes, index (names and frequency included) as the old whole-table loader, every building."""
    cfg = config_from_dict(build_tiny_config(wide_dataset))
    sels = _selections(wide_dataset)
    assert any(s.unit_multiplier > 1.0 for s, _ in sels), "a multifamily-scaled building must be exercised"
    for sel, btype in sels:
        new = loader.load_and_scale_profile(sel, wide_dataset.data_dirs, cfg, building_type=btype)
        ref = _reference_profile(sel, wide_dataset.data_dirs, cfg, btype)
        pd.testing.assert_series_equal(new.hourly_kwh, ref.hourly_kwh, check_exact=True, check_freq=True)
        assert new.kwh_15min is not None and ref.kwh_15min is not None
        pd.testing.assert_series_equal(new.kwh_15min, ref.kwh_15min, check_exact=True, check_freq=True)
        assert new.hourly_kwh.index.name == ref.hourly_kwh.index.name
        assert new.kwh_15min.index.name == ref.kwh_15min.index.name
        assert new.original_annual_kwh == ref.original_annual_kwh
        assert new.perturbed_annual_kwh == ref.perturbed_annual_kwh


def test_dataframe_helpers_match_the_previous_ones_and_do_not_touch_their_input(wide_dataset):
    bid = wide_dataset.resstock_ids[0]
    df = loader.load_building_profile(bid, "resstock", wide_dataset.data_dirs, "0", "DC")
    before = df.copy(deep=True)
    col = loader.RESSTOCK_KWH_COL
    btype = next(iter(MF_BUILDING_TYPES))

    scaled = loader.apply_mf_unit_multiplier(df, 7.0, btype, col)
    ref_scaled = df.copy()
    ref_scaled[col] = ref_scaled[col] * 7.0
    pd.testing.assert_frame_equal(scaled, ref_scaled, check_exact=True)
    assert loader.apply_mf_unit_multiplier(df, 7.0, "Single-Family Detached", col) is df
    assert loader.apply_mf_unit_multiplier(df, 1.0, btype, col) is df

    ref = df.copy()
    ref.index = pd.to_datetime(ref["timestamp"])
    pd.testing.assert_series_equal(
        loader.resample_to_hourly(scaled, col),
        ref.assign(**{col: ref[col] * 7.0}).resample("h")[col].sum(),
        check_exact=True,
    )
    pd.testing.assert_frame_equal(df, before)  # neither helper changed its input


def test_only_the_needed_columns_are_cached(wide_dataset):
    cfg = config_from_dict(build_tiny_config(wide_dataset))
    sel = BuildingSelection(wide_dataset.resstock_ids[0], "c", "resstock", 1.0)
    loader.load_and_scale_profile(sel, wide_dataset.data_dirs, cfg)
    stats = loader.cache_stats()
    assert stats.entries == 1
    # time stamp (8 bytes) + float32 total (4 bytes) per row; the wide table would be about 50 times larger
    assert stats.bytes == N_ROWS * (8 + 4)


def test_caller_mutation_does_not_corrupt_the_next_read(wide_dataset):
    cfg = config_from_dict(build_tiny_config(wide_dataset))
    bid = wide_dataset.resstock_ids[0]
    sel = BuildingSelection(bid, "c", "resstock", 1.0)
    first = loader.load_and_scale_profile(sel, wide_dataset.data_dirs, cfg)
    want_h = first.hourly_kwh.copy()
    assert first.kwh_15min is not None
    want_q = first.kwh_15min.copy()

    # every way a caller could reach the loaded data: the returned series (pandas and raw numpy) and the table
    first.hourly_kwh.iloc[:] = -1.0
    first.kwh_15min.iloc[:] = -1.0
    raw = loader.load_building_profile(bid, "resstock", wide_dataset.data_dirs, "0", "DC")
    raw[loader.RESSTOCK_KWH_COL] = 0.0
    raw["timestamp"] = raw["timestamp"] + pd.Timedelta(days=1)

    again = loader.load_and_scale_profile(sel, wide_dataset.data_dirs, cfg)
    pd.testing.assert_series_equal(again.hourly_kwh, want_h, check_exact=True)
    pd.testing.assert_series_equal(again.kwh_15min, want_q, check_exact=True)
    pd.testing.assert_frame_equal(
        loader.load_building_profile(bid, "resstock", wide_dataset.data_dirs, "0", "DC"),
        pd.read_parquet(wide_dataset.data_dirs["resstock"] / "upgrade=0" / "state=DC" / f"{bid}-0.parquet"),
    )


def test_cached_arrays_are_read_only(wide_dataset):
    entry = loader._load_needed_columns(
        str(
            wide_dataset.data_dirs["resstock"] / "upgrade=0" / "state=DC" / f"{wide_dataset.resstock_ids[0]}-0.parquet"
        ),
        loader.RESSTOCK_KWH_COL,
    )
    assert not entry.values.flags.writeable
    with pytest.raises(ValueError):
        entry.values[0] = 1.0
    assert not entry.stamps.flags.writeable
    with pytest.raises(ValueError):
        entry.stamps[0] = np.datetime64("2000-01-01")
    assert entry.index() is not entry.index()


def test_wide_path_returns_every_column_and_is_not_cached(wide_dataset):
    bid = wide_dataset.resstock_ids[0]
    df = loader.load_building_profile(bid, "resstock", wide_dataset.data_dirs, "0", "DC")
    assert df.shape == (N_ROWS, 2 + 5 + WIDE_EXTRA_COLUMNS)  # time, total, five end uses
    assert loader.cache_stats().entries == 0
    narrow = loader.load_building_profile(
        bid, "resstock", wide_dataset.data_dirs, "0", "DC", columns=["timestamp", loader.RESSTOCK_KWH_COL]
    )
    assert list(narrow.columns) == ["timestamp", loader.RESSTOCK_KWH_COL]


def test_a_missing_total_column_fails_loudly_naming_it(tmp_path):
    ds = build_synthetic_dataset(tmp_path / "d", resstock_by_height={"Single-Family Detached": 1}, comstock_by_type={})
    path = ds.data_dirs["resstock"] / "upgrade=0" / "state=DC" / f"{ds.resstock_ids[0]}-0.parquet"
    pd.read_parquet(path).drop(columns=[loader.RESSTOCK_KWH_COL]).to_parquet(path, index=False)
    cfg = config_from_dict(build_tiny_config(ds))
    with pytest.raises(KeyError, match=r"out\.electricity\.total\.energy_consumption\.\.kwh"):
        loader.load_and_scale_profile(BuildingSelection(ds.resstock_ids[0], "c", "resstock", 1.0), ds.data_dirs, cfg)


# --- the bound -----------------------------------------------------------------------------------------------


def test_default_bound():
    assert loader.cache_max_bytes() == loader.DEFAULT_CACHE_MB * 2**20
    assert loader.cache_stats().max_bytes == loader.DEFAULT_CACHE_MB * 2**20


@pytest.mark.parametrize("value", ["", " ", "abc", "-1", "1.5", "1e3", "nan", "inf", "0x10"])
def test_a_bad_bound_fails_loudly(monkeypatch, value):
    monkeypatch.setenv(loader.CACHE_ENV, value)
    with pytest.raises(ValueError, match=loader.CACHE_ENV):
        loader.cache_max_bytes()


def test_zero_disables_the_cache(monkeypatch, wide_dataset):
    monkeypatch.setenv(loader.CACHE_ENV, "0")
    cfg = config_from_dict(build_tiny_config(wide_dataset))
    sel = BuildingSelection(wide_dataset.resstock_ids[0], "c", "resstock", 1.0)
    a = loader.load_and_scale_profile(sel, wide_dataset.data_dirs, cfg)
    b = loader.load_and_scale_profile(sel, wide_dataset.data_dirs, cfg)
    pd.testing.assert_series_equal(a.hourly_kwh, b.hourly_kwh, check_exact=True)
    assert loader.cache_stats().entries == 0 and loader.cache_stats().bytes == 0


def _doc(cfg: dict) -> str:
    return json.dumps(run.run_scenario(cfg).to_dict(), sort_keys=True, default=str)


def test_retained_cache_respects_the_bound_on_a_wide_run(monkeypatch, wide_dataset):
    """A whole run on wide files: retained cache stays within the bound, and a tiny bound (constant eviction)
    gives byte-identical results to the default bound."""
    raw = build_tiny_config(wide_dataset)
    raw["ensemble"] = {"mode": "fixed", "max_runs": 8}
    with_default = _doc(raw)
    stats = loader.cache_stats()
    assert 0 < stats.entries <= len(wide_dataset.resstock_ids)
    assert stats.bytes <= stats.max_bytes
    assert stats.bytes == stats.entries * N_ROWS * (8 + 4)  # two columns per building, never the wide table

    loader.clear_cache()
    monkeypatch.setenv(loader.CACHE_ENV, "1")  # 1 MiB: room for two buildings only
    with_tiny = _doc(raw)
    stats = loader.cache_stats()
    assert stats.max_bytes == 2**20
    assert stats.bytes <= 2**20
    assert stats.entries <= 2
    assert stats.evictions > 0, "the tiny bound must actually force evictions"
    assert with_tiny == with_default


def test_cache_key_includes_the_file(wide_dataset):
    cfg = config_from_dict(build_tiny_config(wide_dataset))
    for bid in wide_dataset.resstock_ids[:3]:
        loader.load_and_scale_profile(BuildingSelection(bid, "c", "resstock", 1.0), wide_dataset.data_dirs, cfg)
    assert loader.cache_stats().entries == 3


def test_fixture_widening_does_not_change_load_values(synthetic_dataset, wide_dataset):
    """The widened fixture is the default fixture plus dummy columns (same seed, same values)."""
    for src, ids in (("resstock", synthetic_dataset.resstock_ids), ("comstock", synthetic_dataset.comstock_ids)):
        for bid in ids:
            rel = Path("upgrade=0") / "state=DC" / f"{bid}-0.parquet"
            a = pd.read_parquet(synthetic_dataset.data_dirs[src] / rel)
            b = pd.read_parquet(wide_dataset.data_dirs[src] / rel)
            pd.testing.assert_frame_equal(b[a.columns], a)


# --- fix pass: no shared index objects, cache-0 edge, start-up check, narrow temperature reads -------------------


def test_returned_series_share_no_index_or_memory_with_the_cache(wide_dataset):
    cfg = config_from_dict(build_tiny_config(wide_dataset))
    bid = wide_dataset.resstock_ids[0]
    path = str(wide_dataset.data_dirs["resstock"] / "upgrade=0" / "state=DC" / f"{bid}-0.parquet")
    p = loader.load_and_scale_profile(BuildingSelection(bid, "c", "resstock", 1.0), wide_dataset.data_dirs, cfg)
    entry = loader._load_needed_columns(path, loader.RESSTOCK_KWH_COL)
    assert p.kwh_15min is not None
    for s in (p.hourly_kwh, p.kwh_15min):
        assert not np.shares_memory(np.asarray(s.index), entry.stamps)
        assert not np.shares_memory(s.to_numpy(), entry.values)
    assert p.hourly_kwh.index.name == "timestamp" and p.kwh_15min.index.name == "timestamp"


def test_zero_bound_keeps_nothing_not_even_an_empty_file(monkeypatch, tmp_path):
    # An empty FILE is now refused by the per-file stamp rule (D1), so the zero-byte entry is supplied directly.
    path = tmp_path / "empty.parquet"
    empty = np.array([], dtype="datetime64[ns]")
    monkeypatch.setattr(
        loader, "_read_needed", lambda p, c: loader._Needed(empty, None, "timestamp", np.array([], "float32"), 0)
    )
    monkeypatch.setenv(loader.CACHE_ENV, "0")
    entry = loader._load_needed_columns(str(path), loader.RESSTOCK_KWH_COL)
    assert entry.nbytes == 0
    stats = loader.cache_stats()
    assert stats.entries == 0 and stats.bytes == 0


def test_check_cache_setting_for_start_up(monkeypatch):
    assert loader.check_cache_setting() == loader.DEFAULT_CACHE_MB * 2**20
    monkeypatch.setenv(loader.CACHE_ENV, "64")
    assert loader.check_cache_setting() == 64 * 2**20
    monkeypatch.setenv(loader.CACHE_ENV, "lots")
    with pytest.raises(ValueError, match=loader.CACHE_ENV):
        loader.check_cache_setting()


TEMP_COL = "out.outdoor_air_temperature_c"


@pytest.fixture(scope="module")
def wide_temp_dataset(tmp_path_factory: pytest.TempPathFactory):
    return build_synthetic_dataset(
        tmp_path_factory.mktemp("wide_temp"), extra_columns=WIDE_EXTRA_COLUMNS, temperature_column=TEMP_COL
    )


def _temp_cfg(ds, column: str = TEMP_COL) -> dict:
    raw = build_tiny_config(ds)
    raw["data"].update(temperature_source="timeseries_column", temperature_column=column, temperature_units="C")
    return raw


def test_temperature_reads_only_timestamp_and_its_column(monkeypatch, wide_temp_dataset):
    seen: list[object] = []
    real = loader._read_parquet

    def spy(path, columns):
        seen.append(None if columns is None else list(columns))
        return real(path, columns)

    monkeypatch.setattr(loader, "_read_parquet", spy)
    result = run.run_scenario(_temp_cfg(wide_temp_dataset))
    assert result.results is not None
    assert None not in seen, "a wide (all-column) read happened"
    assert ["timestamp", TEMP_COL] in seen


def test_missing_temperature_column_still_lists_temperature_like_columns(wide_temp_dataset):
    with pytest.raises(ValueError, match=r"temperature column 'no such' not found.*out\.outdoor_air_temperature_c"):
        run.run_scenario(_temp_cfg(wide_temp_dataset, "no such"))
