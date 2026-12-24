"""Multifamily buildings built from distinct ResStock dwelling units (multifamily.mode: sampled).

Ported from the methodology-plan branch and adapted to this trunk: full-year files (the loader refuses partial
years), strict raw-config checks, the SeedSequence RNG layers, and the bounded loader cache.
"""

from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import ensemble, loader, outputs, run
from microgrid.community_load.synthetic._types import (
    ArchetypePool,
    BuildingSelection,
    NeighborhoodComposition,
)
from microgrid.community_load.synthetic.composition import sample_buildings
from microgrid.community_load.synthetic.config import (
    CategoryBounds,
    CompositionConfig,
    MultifamilyConfig,
    config_from_dict,
    config_to_dict,
    load_config,
    validate_config,
)
from microgrid.community_load.synthetic.multifamily import check_donor_columns, draw_donors, split_by_unit_mix
from microgrid.community_load.synthetic.rng import derive_run_rng, make_rng_bundle

LOW = "Multi-Family with 5+ Units, 1-3 Stories"
COL = "out.electricity.total.energy_consumption..kwh"
SCENARIOS = Path(__file__).parent.parent / "configs" / "scenarios"


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()
    yield
    loader.clear_cache()


@pytest.fixture
def chars() -> pd.DataFrame:
    """40 low-rise units: ids 1-30 gas / 1970s, 31-38 electric / 1970s, 39 gas / 2010s, 40 mid-rise."""
    rows = []
    for i in range(1, 41):
        rows.append(
            {
                "bldg_id": i,
                "in.geometry_building_type_height": LOW if i < 40 else "Multi-Family with 5+ Units, 4-7 Stories",
                "in.hvac_heating_type_and_fuel": "Electricity ASHP" if 31 <= i <= 38 else "Natural Gas Fuel Furnace",
                "in.vintage": "2010s" if i == 39 else "1970s",
                "in.bedrooms": (i % 3) + 1,
                "in.geometry_building_number_units_mf": 12,
            }
        )
    return pd.DataFrame(rows)


def _mf(**kw) -> MultifamilyConfig:
    return MultifamilyConfig(mode="sampled", min_pool=5, **kw)


# -- unit mix ---------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("n", [1, 7, 12, 50, 326])
def test_unit_mix_split_sums_exactly(n):
    groups = split_by_unit_mix(n, {1: 0.2, 2: 0.5, 3: 0.3})
    assert sum(c for _, c in groups) == n


def test_unit_mix_split_known_answer():
    # 10 x (0.25, 0.5, 0.25) = 2.5, 5, 2.5 -> floors 2, 5, 2; one left over goes to the first largest remainder.
    assert split_by_unit_mix(10, {1: 0.25, 2: 0.5, 3: 0.25}) == [(1, 3), (2, 5), (3, 2)]


def test_empty_unit_mix_is_one_unstratified_group():
    assert split_by_unit_mix(9, {}) == [(None, 9)]


# -- donor draws ------------------------------------------------------------------------------------------------


def test_donors_are_distinct_and_share_building_wide_traits(chars):
    anchor = 5  # gas, 1970s, low-rise
    d = draw_donors(anchor, 12, list(chars.bldg_id), chars, _mf(), np.random.default_rng(0))
    assert len(d.donor_ids) == 12 and len(set(d.donor_ids)) == 12
    got = chars.set_index("bldg_id").loc[list(d.donor_ids)]
    assert (got["in.hvac_heating_type_and_fuel"] == "Natural Gas Fuel Furnace").all()
    assert (got["in.vintage"] == "1970s").all()
    assert (got["in.geometry_building_type_height"] == LOW).all()
    assert d.match_level == 0


def test_donor_draws_are_reproducible_and_seed_dependent(chars):
    ids = list(chars.bldg_id)
    a = draw_donors(5, 12, ids, chars, _mf(), np.random.default_rng(1)).donor_ids
    b = draw_donors(5, 12, ids, chars, _mf(), np.random.default_rng(1)).donor_ids
    c = draw_donors(5, 12, ids, chars, _mf(), np.random.default_rng(2)).donor_ids
    assert a == b and a != c


def test_donors_come_only_from_the_category_pool(chars):
    pool = list(range(1, 21))
    d = draw_donors(5, 12, pool, chars, _mf(), np.random.default_rng(0))
    assert set(d.donor_ids) <= set(pool)


def test_pool_smaller_than_building_draws_with_replacement(chars):
    d = draw_donors(32, 20, list(chars.bldg_id), chars, _mf(), np.random.default_rng(0))
    assert len(d.donor_ids) == 20  # only 8 electric units match
    assert len(set(d.donor_ids)) < 20


def test_thin_pool_relaxes_match_and_reports_level(chars):
    # Anchor 39 is the only 2010s gas unit; min_pool=5 forces dropping vintage first.
    d = draw_donors(39, 6, list(chars.bldg_id), chars, _mf(), np.random.default_rng(0))
    assert d.match_level == 1
    got = chars.set_index("bldg_id").loc[list(d.donor_ids)]
    assert (got["in.hvac_heating_type_and_fuel"] == "Natural Gas Fuel Furnace").all()


def test_unit_mix_controls_bedroom_counts(chars):
    mf = _mf(unit_mix={1: 0.25, 2: 0.5, 3: 0.25})
    d = draw_donors(5, 12, list(chars.bldg_id), chars, mf, np.random.default_rng(0))
    beds = chars.set_index("bldg_id").loc[list(d.donor_ids), "in.bedrooms"].value_counts().to_dict()
    assert beds == {1: 3, 2: 6, 3: 3}


def test_bedroom_group_with_no_candidates_falls_back_and_says_so(chars):
    mf = _mf(unit_mix={1: 0.5, 4: 0.5})  # nobody has 4 bedrooms
    d = draw_donors(5, 10, list(chars.bldg_id), chars, mf, np.random.default_rng(0))
    assert len(d.donor_ids) == 10
    assert d.match_level == len(mf.match_on) + 1  # bedrooms ignored (fix pass: own level)


def test_unknown_anchor_is_an_error(chars):
    with pytest.raises(ValueError, match="not found"):
        draw_donors(999, 3, list(chars.bldg_id), chars, _mf(), np.random.default_rng(0))


def test_missing_match_column_fails_loudly(chars):
    with pytest.raises(ValueError, match=r"in\.hvac_heating_type_and_fuel"):
        draw_donors(
            5,
            3,
            list(chars.bldg_id),
            chars.drop(columns="in.hvac_heating_type_and_fuel"),
            _mf(),
            np.random.default_rng(0),
        )


def test_unit_mix_without_bedrooms_column_fails_loudly(chars):
    mf = _mf(unit_mix={1: 0.5, 2: 0.5})
    with pytest.raises(ValueError, match=r"in\.bedrooms"):
        check_donor_columns(chars.drop(columns="in.bedrooms"), mf)


def test_missing_anchor_value_matches_only_missing_values(chars):
    """Changed from the source branch, which dropped the column silently when the anchor's value was missing."""
    chars = chars.copy()
    chars["in.vintage"] = chars["in.vintage"].astype(object)
    chars.loc[chars.bldg_id.isin([1, 2, 3, 4, 5, 6]), "in.vintage"] = np.nan
    d = draw_donors(5, 4, list(chars.bldg_id), chars, _mf(), np.random.default_rng(0))
    assert set(d.donor_ids) <= {1, 2, 3, 4, 5, 6}
    assert d.match_level == 0


# -- RNG isolation ----------------------------------------------------------------------------------------------


def test_donor_stream_is_independent_of_other_streams():
    a, b = make_rng_bundle(1, 2, 3), make_rng_bundle(1, 2, 3)
    b.donor.random(1000)  # consume donor stream only
    assert a.composition.random() == b.composition.random()
    assert a.archetype.random() == b.archetype.random()
    assert a.perturbation.random() == b.perturbation.random()


def test_each_run_gets_its_own_reproducible_donor_stream():
    r0 = derive_run_rng(make_rng_bundle(1, 2, 3), 0).donor.random()
    r1 = derive_run_rng(make_rng_bundle(1, 2, 3), 1).donor.random()
    assert r0 != r1
    assert r0 == derive_run_rng(make_rng_bundle(1, 2, 3), 0).donor.random()


def test_donor_stream_differs_from_the_archetype_stream_of_the_same_seed():
    b = derive_run_rng(make_rng_bundle(1, 2, 3), 0)
    c = derive_run_rng(make_rng_bundle(1, 2, 3), 0)
    assert b.donor.random() != c.archetype.random()


# -- config -----------------------------------------------------------------------------------------------------


def test_default_mode_is_copy(minimal_cfg):
    assert minimal_cfg.multifamily.mode == "copy"
    assert config_from_dict({}).multifamily == MultifamilyConfig()


def test_multifamily_section_parses_short_column_names(tmp_path):
    f = tmp_path / "c.yaml"
    f.write_text(
        "multifamily:\n  mode: sampled\n  min_pool: 10\n"
        "  match_on: [geometry_building_type_height, vintage]\n"
        "  unit_mix: {1: 0.4, 2: 0.6}\n"
    )
    mf = load_config(f).multifamily
    assert mf.mode == "sampled" and mf.min_pool == 10
    assert mf.match_on == ["in.geometry_building_type_height", "in.vintage"]
    assert mf.unit_mix == {1: 0.4, 2: 0.6}


@pytest.mark.parametrize(
    "bad,msg",
    [
        (dict(mode="both"), "mode"),
        (dict(match_on=[]), "match_on"),
        (dict(min_pool=0), "min_pool"),
        (dict(unit_mix={1: 0.5, 2: 0.4}), "sum"),
        (dict(unit_mix={1: 1.2, 2: -0.2}), "positive"),
    ],
)
def test_multifamily_config_validation(minimal_cfg, bad, msg):
    minimal_cfg.multifamily = MultifamilyConfig(**bad)
    with pytest.raises(ValueError, match=msg):
        validate_config(minimal_cfg)


@pytest.mark.parametrize(
    "section,msg",
    [
        ({"mode": "both"}, "multifamily.mode: must be one of copy, sampled"),
        ({"mode": "sampled", "min_pol": 3}, r"multifamily.min_pol: unknown key \(did you mean `min_pool`\?\)"),
        ({"mode": "copy", "min_pool": 3}, "multifamily.min_pool: only used by mode 'sampled'"),
        ({"unit_mix": {1: 1.0}}, "multifamily.unit_mix: only used by mode 'sampled'"),
        ({"mode": "sampled", "min_pool": True}, "multifamily.min_pool: expected a whole number"),
        ({"mode": "sampled", "min_pool": 2.5}, "multifamily.min_pool: expected a whole number"),
        ({"mode": "sampled", "match_on": "vintage"}, "multifamily.match_on: expected a non-empty list"),
        ({"mode": "sampled", "match_on": ["vintage", "in.vintage"]}, "lists a column twice"),
        ({"mode": "sampled", "unit_mix": {"x": 1.0}}, "bedroom count 'x' is not a whole number"),
        ({"mode": "sampled", "unit_mix": {1: "half", 2: 0.5}}, "fraction must be a finite number"),
        ({"mode": "sampled", "unit_mix": {}}, "multifamily.unit_mix: expected a mapping"),
        ("sampled", "multifamily: expected a mapping"),
    ],
)
def test_multifamily_raw_section_is_strict(section, msg):
    with pytest.raises(ValueError, match=msg):
        config_from_dict({"multifamily": section})


def test_sampled_config_round_trips_through_the_snapshot_and_json():
    cfg = config_from_dict({"multifamily": {"mode": "sampled", "min_pool": 4, "unit_mix": {1: 0.5, 2: 0.5}}})
    snap = config_to_dict(cfg)
    assert snap["multifamily"]["mode"] == "sampled"
    assert config_from_dict(snap) == cfg
    assert config_from_dict(json.loads(json.dumps(snap))) == cfg  # JSON turns the bedroom keys into text


def test_copy_mode_snapshot_has_no_multifamily_section():
    """Copy-mode snapshots stay exactly as before this option existed."""
    assert "multifamily" not in config_to_dict(config_from_dict({}))
    assert "multifamily" not in config_to_dict(config_from_dict({"multifamily": {"mode": "copy"}}))


# -- sampler integration ----------------------------------------------------------------------------------------


def _pool(chars):
    return ArchetypePool(
        residential={"mf_small": list(range(1, 40))},
        commercial={},
        resstock_chars=chars,
        comstock_chars=pd.DataFrame(),
    )


def _comp(cfg, n):
    cfg.composition = CompositionConfig(total_buildings=n, categories={"mf_small": CategoryBounds(source="resstock")})
    return NeighborhoodComposition({"mf_small": n}, {"mf_small": 1.0})


def test_copy_mode_leaves_selections_untouched(minimal_cfg, chars):
    sels = sample_buildings(
        _comp(minimal_cfg, 3), _pool(chars), minimal_cfg, np.random.default_rng(0), resstock_chars=chars
    )
    assert all(s.donor_ids == () and s.unit_multiplier == 12 for s in sels)


def test_sampled_mode_attaches_one_donor_per_unit(minimal_cfg, chars):
    minimal_cfg.multifamily = _mf()
    sels = sample_buildings(
        _comp(minimal_cfg, 3),
        _pool(chars),
        minimal_cfg,
        np.random.default_rng(0),
        resstock_chars=chars,
        donor_rng=np.random.default_rng(9),
    )
    assert all(len(s.donor_ids) == 12 for s in sels)


def test_sampled_mode_does_not_change_which_buildings_are_drawn(minimal_cfg, chars):
    pool, comp = _pool(chars), _comp(minimal_cfg, 4)
    copy = sample_buildings(comp, pool, minimal_cfg, np.random.default_rng(0), resstock_chars=chars)
    minimal_cfg.multifamily = _mf()
    samp = sample_buildings(
        comp, pool, minimal_cfg, np.random.default_rng(0), resstock_chars=chars, donor_rng=np.random.default_rng(9)
    )
    assert [s.bldg_id for s in copy] == [s.bldg_id for s in samp]


def test_sampled_mode_without_donor_stream_is_an_error(minimal_cfg, chars):
    minimal_cfg.multifamily = _mf()
    with pytest.raises(ValueError, match="donor_rng"):
        sample_buildings(
            _comp(minimal_cfg, 1), _pool(chars), minimal_cfg, np.random.default_rng(0), resstock_chars=chars
        )


def test_sampled_mode_refuses_a_fractional_unit_count(minimal_cfg, chars):
    chars = chars.copy()
    chars["in.geometry_building_number_units_mf"] = 12.5
    minimal_cfg.multifamily = _mf()
    with pytest.raises(ValueError, match="12.5"):
        sample_buildings(
            _comp(minimal_cfg, 1),
            _pool(chars),
            minimal_cfg,
            np.random.default_rng(0),
            resstock_chars=chars,
            donor_rng=np.random.default_rng(0),
        )


# -- loader + end to end (real parquet files, one full year) ----------------------------------------------------


def _year_stamps(end_stamped: bool = False) -> pd.DatetimeIndex:
    start = pd.date_range("2018-01-01 00:00", "2019-01-01 00:00", freq="15min", inclusive="left")
    return start + pd.Timedelta(minutes=15) if end_stamped else start


def _write_units(base: Path, ids, end_stamped: bool = False) -> None:
    """Unit i spikes in hour (i % 24) every day, so units never coincide; same energy for every unit."""
    base.mkdir(parents=True, exist_ok=True)
    start = _year_stamps(False)
    stamps = _year_stamps(end_stamped)
    for i in ids:
        kwh = np.full(len(start), 0.25)
        kwh[start.hour == i % 24] = 2.0
        pd.DataFrame({"timestamp": stamps, COL: kwh}).to_parquet(base / f"{i}-0.parquet")


@pytest.fixture(scope="module")
def data_dir(tmp_path_factory):
    root = tmp_path_factory.mktemp("mf_units")
    _write_units(root / "upgrade=0" / "state=DC", range(1, 41))
    return {"resstock": root}


@pytest.fixture(scope="module")
def end_stamped_dir(tmp_path_factory):
    root = tmp_path_factory.mktemp("mf_units_end")
    _write_units(root / "upgrade=0" / "state=DC", range(1, 41), end_stamped=True)
    return {"resstock": root}


def test_sampled_profile_is_the_sum_of_its_donors(minimal_cfg, data_dir):
    sel = BuildingSelection(5, "mf_small", "resstock", 3.0, donor_ids=(1, 2, 3))
    got = loader.load_and_scale_profile(sel, data_dir, minimal_cfg, building_type=LOW)
    parts = [
        loader.load_and_scale_profile(
            BuildingSelection(i, "mf_small", "resstock", 1.0), data_dir, minimal_cfg, building_type=LOW
        )
        for i in (1, 2, 3)
    ]
    pd.testing.assert_series_equal(got.hourly_kwh, sum(p.hourly_kwh for p in parts), check_names=False)
    pd.testing.assert_series_equal(got.kwh_15min, sum(p.kwh_15min for p in parts), check_names=False)
    assert got.hourly_kwh.sum() == pytest.approx(got.kwh_15min.sum(), rel=1e-12)


def test_a_donor_repeated_counts_twice(minimal_cfg, data_dir):
    one = loader.load_and_scale_profile(BuildingSelection(1, "c", "resstock", 1.0), data_dir, minimal_cfg)
    two = loader.load_and_scale_profile(
        BuildingSelection(1, "c", "resstock", 2.0, donor_ids=(1, 1)), data_dir, minimal_cfg, building_type=LOW
    )
    np.testing.assert_allclose(two.hourly_kwh.to_numpy(), 2 * one.hourly_kwh.to_numpy())


def test_donor_profiles_go_through_the_bounded_cache(minimal_cfg, data_dir):
    sel = BuildingSelection(5, "mf_small", "resstock", 3.0, donor_ids=(1, 2, 3))
    loader.load_and_scale_profile(sel, data_dir, minimal_cfg, building_type=LOW)
    loader.load_and_scale_profile(sel, data_dir, minimal_cfg, building_type=LOW)
    stats = loader.cache_stats()
    assert (stats.entries, stats.misses, stats.hits) == (3, 3, 3)


def test_donor_sum_does_not_change_the_cached_arrays(minimal_cfg, data_dir):
    sel = BuildingSelection(5, "mf_small", "resstock", 2.0, donor_ids=(1, 2))
    a = loader.load_and_scale_profile(sel, data_dir, minimal_cfg, building_type=LOW)
    a.hourly_kwh.iloc[:] = -1.0
    a.kwh_15min.iloc[:] = -1.0
    b = loader.load_and_scale_profile(sel, data_dir, minimal_cfg, building_type=LOW)
    assert (b.hourly_kwh > 0).all() and (b.kwh_15min > 0).all()
    assert a.hourly_kwh.index is not b.hourly_kwh.index


def test_donors_on_different_time_axes_are_refused(minimal_cfg, data_dir, tmp_path):
    other = tmp_path / "upgrade=0" / "state=DC"
    other.mkdir(parents=True)
    stamps = pd.date_range("2019-01-01", "2020-01-01", freq="15min", inclusive="left")
    for i in (1, 2):
        src = data_dir["resstock"] / "upgrade=0" / "state=DC" / f"{i}-0.parquet"
        (other / f"{i}-0.parquet").write_bytes(src.read_bytes())
    pd.DataFrame({"timestamp": stamps, COL: np.full(len(stamps), 0.25)}).to_parquet(other / "3-0.parquet")
    sel = BuildingSelection(5, "mf_small", "resstock", 3.0, donor_ids=(1, 2, 3))
    with pytest.raises(ValueError, match="donor unit 3"):
        loader.load_and_scale_profile(sel, {"resstock": tmp_path}, minimal_cfg, building_type=LOW)


def test_sampled_donors_on_end_stamped_files_pass_the_strict_index_check(minimal_cfg, data_dir, end_stamped_dir):
    sel = BuildingSelection(5, "mf_small", "resstock", 12.0, donor_ids=tuple(range(1, 13)))
    end = loader.load_and_scale_profile(sel, end_stamped_dir, minimal_cfg, building_type=LOW)
    start = loader.load_and_scale_profile(sel, data_dir, minimal_cfg, building_type=LOW)
    assert len(end.hourly_kwh) == 8760 and end.hourly_kwh.index[0] == pd.Timestamp("2018-01-01")
    pd.testing.assert_series_equal(end.hourly_kwh, start.hourly_kwh)
    pd.testing.assert_series_equal(end.kwh_15min, start.kwh_15min)


def test_distinct_units_peak_lower_than_copies_but_use_similar_energy(minimal_cfg, data_dir):
    copy = BuildingSelection(5, "mf_small", "resstock", 12.0)
    samp = BuildingSelection(5, "mf_small", "resstock", 12.0, donor_ids=tuple(range(1, 13)))
    c = loader.load_and_scale_profile(copy, data_dir, minimal_cfg, building_type=LOW).hourly_kwh
    s = loader.load_and_scale_profile(samp, data_dir, minimal_cfg, building_type=LOW).hourly_kwh
    assert c.max() == pytest.approx(12 * 8.0)  # twelve copies of one 8 kWh spike hour
    assert s.max() == pytest.approx(8.0 + 11 * 1.0)  # one unit spikes, eleven are at base load
    assert s.sum() == pytest.approx(c.sum())  # same energy: every unit uses the same kWh


def _run_pair(minimal_cfg, chars, data_dir, n=2):
    pool = _pool(chars)
    minimal_cfg.composition = CompositionConfig(
        total_buildings=n, categories={"mf_small": CategoryBounds(fixed_count=n, source="resstock")}
    )

    def one(mode):
        minimal_cfg.multifamily = MultifamilyConfig(mode=mode, min_pool=5 if mode == "sampled" else 30)
        return ensemble._run_single(0, pool, minimal_cfg, derive_run_rng(make_rng_bundle(1, 2, 3), 0), data_dir)

    return pool, one("copy"), one("sampled")


def test_run_single_sampled_mode_end_to_end(minimal_cfg, chars, data_dir):
    _, copy, samp = _run_pair(minimal_cfg, chars, data_dir)
    assert samp.peak_kw < copy.peak_kw
    assert all(len(s.donor_ids) == 12 for s in samp.selections)
    assert all(s.donor_ids == () for s in copy.selections)
    assert [s.bldg_id for s in copy.selections] == [s.bldg_id for s in samp.selections]
    assert samp.annual_energy_kwh == pytest.approx(copy.annual_energy_kwh)


def test_sampled_run_rebuilds_its_buildings(minimal_cfg, chars, data_dir):
    pool, _, samp = _run_pair(minimal_cfg, chars, data_dir)
    profiles = ensemble.building_profiles(samp, pool, minimal_cfg, data_dir)  # sums checked inside
    assert len(profiles) == 2


def test_selections_csv_records_donors(tmp_path, minimal_cfg, chars, data_dir):
    _, _, r = _run_pair(minimal_cfg, chars, data_dir, n=1)
    outputs.write_run_outputs(r, tmp_path / "Run-1", "ts")
    row = pd.read_csv(tmp_path / "Run-1" / "ts_Run-1_building_selections.csv").iloc[0]
    assert row["n_donor_units"] == 12
    assert len(str(row["donor_ids"]).split(";")) == 12
    assert row["donor_match_level"] == 0


def test_copy_mode_selections_csv_keeps_its_columns(tmp_path, minimal_cfg, chars, data_dir):
    _, copy, _ = _run_pair(minimal_cfg, chars, data_dir, n=1)
    outputs.write_run_outputs(copy, tmp_path / "Run-1", "ts")
    cols = list(pd.read_csv(tmp_path / "Run-1" / "ts_Run-1_building_selections.csv").columns)
    assert cols == ["run", "category", "source", "bldg_id", "unit_count_multiplier"]


def test_sampled_mode_with_missing_match_column_fails_before_any_run(minimal_cfg, chars, data_dir):
    pool = _pool(chars.drop(columns="in.vintage"))
    minimal_cfg.composition = CompositionConfig(
        total_buildings=1, categories={"mf_small": CategoryBounds(fixed_count=1, source="resstock")}
    )
    minimal_cfg.multifamily = _mf()
    with pytest.raises(ValueError, match=r"in\.vintage"):
        ensemble.run_ensemble(pool, minimal_cfg, data_dir, before_run=lambda *a: pytest.fail("ran"))


# -- the results document says which mode ran -------------------------------------------------------------------


def _facade_cfg(ds, mode):
    from tests.test_run_facade import build_tiny_config

    cfg = build_tiny_config(ds)
    cfg["ensemble"] = {"mode": "fixed", "max_runs": 3}
    cfg["multifamily"] = (
        {"mode": mode}
        if mode == "copy"
        else {"mode": "sampled", "min_pool": 1, "match_on": ["geometry_building_type_height"]}
    )
    return cfg


def test_results_document_states_the_multifamily_mode(synthetic_dataset):
    copy = run.run_scenario(_facade_cfg(synthetic_dataset, "copy")).to_dict()
    samp = run.run_scenario(_facade_cfg(synthetic_dataset, "sampled")).to_dict()
    assert copy["results"]["multifamily"]["mode"] == "copy"
    assert samp["results"]["multifamily"]["mode"] == "sampled"
    assert samp["results"]["multifamily"]["n_buildings_with_donors"] > 0
    assert copy["results"]["multifamily"]["n_buildings_with_donors"] == 0
    assert samp["config_snapshot"]["multifamily"]["mode"] == "sampled"
    assert "multifamily" not in copy["config_snapshot"]
    assert "units peak together" in copy["results"]["definitions"]["coincidence_factor_hourly"]
    assert "distinct" in samp["results"]["definitions"]["coincidence_factor_hourly"]
    json.dumps(samp, allow_nan=False)


def test_sampled_runs_are_deterministic_for_fixed_seeds(synthetic_dataset):
    a = run.run_scenario(_facade_cfg(synthetic_dataset, "sampled")).to_dict()
    loader.clear_cache()
    b = run.run_scenario(_facade_cfg(synthetic_dataset, "sampled")).to_dict()
    assert json.dumps(a, sort_keys=True) == json.dumps(b, sort_keys=True)


def test_sampled_snapshot_replays_the_same_run(synthetic_dataset):
    first = run.run_scenario(_facade_cfg(synthetic_dataset, "sampled"))
    again = run.run_scenario(json.loads(json.dumps(first.config_snapshot)))
    assert again.metrics == first.metrics


def test_sampled_mode_conserves_energy_15min_vs_hourly(synthetic_dataset):
    doc = run.run_scenario(_facade_cfg(synthetic_dataset, "sampled")).to_dict()
    assert doc["results"]["energy_check"]["checked"] is True


# -- the shipped scenario files -------------------------------------------------------------------------------


def test_shipped_diverse_overlay_switches_only_the_multifamily_model():
    base = load_config(SCENARIOS / "dc_multifamily_baseline.yaml")
    div = load_config(SCENARIOS / "dc_multifamily_diverse.yaml")
    assert base.multifamily.mode == "copy" and div.multifamily.mode == "sampled"
    assert div.composition == base.composition and div.rng == base.rng
    assert div.archetype_filters == base.archetype_filters and div.data == base.data
    assert sum(div.multifamily.unit_mix.values()) == pytest.approx(1.0)
