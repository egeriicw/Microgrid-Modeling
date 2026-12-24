"""Independent QA of ``multifamily.mode: sampled`` (distinct donor apartments) and its isolation from copy mode."""

from __future__ import annotations

import logging
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import archetype, ensemble, loader, run
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import MultifamilyConfig, config_from_dict
from microgrid.community_load.synthetic.multifamily import draw_donors, split_by_unit_mix
from tests.test_run_facade import build_tiny_config

LOW = "Multi-Family with 5+ Units, 1-3 Stories"
COL = loader.RESSTOCK_KWH_COL


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()
    yield
    loader.clear_cache()


def _mixed(ds, mode: str) -> dict:
    raw = build_tiny_config(ds)
    raw["rng"] = {"composition_seed": 5, "archetype_seed": 6, "perturbation_seed": 7}
    raw["composition"] = {
        "total_buildings": 6,
        "method": "dirichlet",
        "categories": {
            "mf": {"fixed_count": 3, "source": "resstock"},
            "sf": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
            "office": {"min_fraction": 0.0, "max_fraction": 0.5, "source": "comstock"},
        },
    }
    raw["archetype_filters"] = {
        "resstock": {
            "mf": {
                "building_type_heights": ["Multi-Family with 2 - 4 Units", "Multi-Family with 5+ Units, 4-7 Stories"]
            },
            "sf": {"building_type_heights": ["Single-Family Detached"]},
        },
        "comstock": {"office": {"building_types": ["SmallOffice", "MediumOffice", "PrimarySchool"]}},
    }
    raw["perturbation"] = {"enabled": True, "max_temporal_shift_hours": 2}
    raw["ensemble"] = {"mode": "fixed", "max_runs": 4}
    if mode == "sampled":
        raw["multifamily"] = {"mode": "sampled", "min_pool": 1, "match_on": ["geometry_building_type_height"]}
    return raw


@pytest.fixture(scope="module")
def pair(synthetic_dataset):
    out = {}
    for mode in ("copy", "sampled"):
        loader.clear_cache()
        cfg = config_from_dict(_mixed(synthetic_dataset, mode))
        bg = Path(cfg.data.background_dir)
        pool = archetype.build_archetype_pool(bg / cfg.data.resstock_chars_file, bg / cfg.data.comstock_chars_file, cfg)
        out[mode] = (cfg, pool, run.run_scenario(cfg, pool=pool))
    return out


def test_switching_mode_changes_no_stream_but_the_donors(pair):
    (_, _, c), (_, _, s) = pair["copy"], pair["sampled"]
    assert len(c.ensemble.runs) == len(s.ensemble.runs) > 0
    for rc, rs in zip(c.ensemble.runs, s.ensemble.runs, strict=True):
        assert rc.composition.counts == rs.composition.counts
        key = [(x.bldg_id, x.category, x.source, x.unit_multiplier) for x in rc.selections]
        assert key == [(x.bldg_id, x.category, x.source, x.unit_multiplier) for x in rs.selections]
        assert rc.perturbation_logs == rs.perturbation_logs  # same shifts drawn for the same buildings
    assert any(x.donor_ids for r in s.ensemble.runs for x in r.selections)


def test_single_family_and_commercial_buildings_are_untouched_by_sampled_mode(pair, synthetic_dataset):
    (cc, pc, c), (cs, ps, s) = pair["copy"], pair["sampled"]
    dirs = synthetic_dataset.data_dirs
    n_checked = 0
    for rc, rs in zip(c.ensemble.runs, s.ensemble.runs, strict=True):
        bc = ensemble.building_profiles(rc, pc, cc, dirs)
        bs = ensemble.building_profiles(rs, ps, cs, dirs)
        for sel, a, b in zip(rs.selections, bc, bs, strict=True):
            if sel.donor_ids:
                continue
            n_checked += 1
            pd.testing.assert_series_equal(a.hourly_kwh, b.hourly_kwh)
            pd.testing.assert_series_equal(a.kwh_15min, b.kwh_15min)
        np.testing.assert_array_equal(rc.commercial_profile.to_numpy(), rs.commercial_profile.to_numpy())
    assert n_checked > 0


def test_a_sampled_building_carries_exactly_the_energy_of_its_donor_files(pair, synthetic_dataset):
    cfg, pool, s = pair["sampled"]
    root = synthetic_dataset.resstock_dir / "upgrade=0" / "state=DC"
    for r in s.ensemble.runs:
        for sel, prof in zip(
            r.selections, ensemble.building_profiles(r, pool, cfg, synthetic_dataset.data_dirs), strict=True
        ):
            if not sel.donor_ids:
                continue
            assert len(sel.donor_ids) == int(sel.unit_multiplier)
            want = sum(
                float(pd.read_parquet(root / f"{d}-0.parquet", columns=[COL])[COL].astype("float64").sum())
                for d in sel.donor_ids
            )
            assert float(prof.hourly_kwh.sum()) == pytest.approx(want, rel=1e-9)  # shifts move energy, never change it


def test_results_document_and_selections_say_which_mode_ran(pair):
    dc = pair["copy"][2].to_dict()["results"]["multifamily"]
    ds = pair["sampled"][2].to_dict()["results"]["multifamily"]
    assert dc == {"mode": "copy", "n_buildings_with_donors": 0, "max_donor_match_level": None}
    assert ds["mode"] == "sampled" and ds["n_buildings_with_donors"] > 0 and ds["max_donor_match_level"] == 0


# --- donor drawing, by hand ---------------------------------------------------------------------------------------


def _chars(n: int = 30, beds=lambda i: 1) -> pd.DataFrame:
    return pd.DataFrame(
        {
            "bldg_id": list(range(1, n + 1)),
            "in.geometry_building_type_height": [LOW] * n,
            "in.hvac_heating_type_and_fuel": ["Gas" if i <= 20 else "Elec" for i in range(1, n + 1)],
            "in.vintage": ["1970s" if i <= 5 else "1990s" for i in range(1, n + 1)],
            "in.bedrooms": [beds(i) for i in range(1, n + 1)],
        }
    )


def test_relaxation_drops_the_last_column_first(tmp_path):
    chars = _chars()
    cfg = MultifamilyConfig(mode="sampled", min_pool=10)
    # anchor 1: Gas + 1970s matches ids 1-5 (5 < 10) -> drop vintage: Gas matches ids 1-20 (20 >= 10) -> level 1
    d = draw_donors(1, 8, list(range(1, 31)), chars, cfg, np.random.default_rng(0))
    assert d.match_level == 1
    assert set(d.donor_ids) <= set(range(1, 21)) and len(set(d.donor_ids)) == 8
    # min_pool 25: Gas (20) is too few as well -> height only (30) -> level 2
    d = draw_donors(
        1, 8, list(range(1, 31)), chars, MultifamilyConfig(mode="sampled", min_pool=25), np.random.default_rng(0)
    )
    assert d.match_level == 2


@pytest.mark.parametrize(
    "n,mix,expected",
    [
        (7, {1: 0.3, 2: 0.5, 3: 0.2}, [(1, 2), (2, 4), (3, 1)]),  # 2.1, 3.5, 1.4 -> 2,3,1 + the .5 remainder
        (10, {1: 0.25, 2: 0.5, 3: 0.25}, [(1, 3), (2, 5), (3, 2)]),  # tie of .5/.5 -> the smaller bedroom key
        (1, {1: 0.5, 2: 0.5}, [(1, 1)]),
        (3, {1: 1 / 3, 2: 1 / 3, 3: 1 / 3}, [(1, 1), (2, 1), (3, 1)]),
        (5, {2: 0.5, 1: 0.5}, [(1, 3), (2, 2)]),  # keys sorted, so the order in the YAML does not matter
        (326, {1: 0.3, 2: 0.5, 3: 0.2}, [(1, 98), (2, 163), (3, 65)]),  # 97.8, 163, 65.2 -> 97+1, 163, 65
    ],
)
def test_unit_mix_largest_remainder_by_hand(n, mix, expected):
    assert split_by_unit_mix(n, mix) == expected


def test_donors_are_distinct_whenever_the_pool_is_large_enough_even_with_a_bedroom_fallback():
    """DEFECT (expected to fail until fixed). docs/multifamily-unit-model.md: "Draws are without replacement unless
    the pool is smaller than N". With a ``unit_mix`` group that has no candidates (here 3 bedrooms), that group falls
    back to ignoring bedrooms and draws again from units the other group may already have taken, so a building of
    10 units from a pool of 30 gets the same apartment twice (115 of 200 seeds in QA's probe)."""
    chars = _chars(beds=lambda i: 1 if i <= 20 else 2)
    cfg = MultifamilyConfig(mode="sampled", min_pool=1, unit_mix={1: 0.5, 3: 0.5})
    dup_seeds = [
        seed
        for seed in range(50)
        if len(set(d := draw_donors(1, 10, list(range(1, 31)), chars, cfg, np.random.default_rng(seed)).donor_ids))
        < len(d)
    ]
    assert dup_seeds == []


def test_a_pool_of_one_unit_gives_the_copy_mode_numbers(tmp_path, minimal_cfg):
    stamps = pd.date_range("2018-01-01 00:15", "2019-01-01", freq="15min")
    d = tmp_path / "upgrade=0" / "state=DC"
    d.mkdir(parents=True)
    v = (np.arange(len(stamps)) % 17 / 7).astype("float32")
    pd.DataFrame({"timestamp": stamps, COL: v}).to_parquet(d / "7-0.parquet", index=False)
    sel_s = BuildingSelection(7, "x", "resstock", 5.0, donor_ids=(7,) * 5)
    sel_c = BuildingSelection(7, "x", "resstock", 5.0)
    a = loader.load_and_scale_profile(sel_s, {"resstock": tmp_path}, minimal_cfg, building_type=LOW)
    b = loader.load_and_scale_profile(sel_c, {"resstock": tmp_path}, minimal_cfg, building_type=LOW)
    np.testing.assert_allclose(a.hourly_kwh.to_numpy(), b.hourly_kwh.to_numpy(), rtol=1e-6)
    np.testing.assert_allclose(a.kwh_15min.to_numpy(), b.kwh_15min.to_numpy(), rtol=1e-6)
    pool1 = draw_donors(
        7,
        5,
        [7],
        _chars(1).assign(bldg_id=[7]),
        MultifamilyConfig(mode="sampled", min_pool=1),
        np.random.default_rng(3),
    )
    assert pool1.donor_ids == (7,) * 5  # with replacement, the only unit five times


# --- unit counts ---------------------------------------------------------------------------------------------------


def _sample(minimal_cfg, units, mode="sampled"):
    from microgrid.community_load.synthetic._types import ArchetypePool, NeighborhoodComposition
    from microgrid.community_load.synthetic.composition import sample_buildings
    from microgrid.community_load.synthetic.config import CategoryBounds, CompositionConfig

    chars = _chars().assign(**{"in.geometry_building_number_units_mf": units})
    minimal_cfg.composition = CompositionConfig(total_buildings=2, categories={"m": CategoryBounds(source="resstock")})
    if mode == "sampled":
        minimal_cfg.multifamily = MultifamilyConfig(mode="sampled", min_pool=1)
    pool = ArchetypePool(
        residential={"m": list(range(1, 31))}, commercial={}, resstock_chars=chars, comstock_chars=pd.DataFrame()
    )
    return sample_buildings(
        NeighborhoodComposition({"m": 2}, {"m": 1.0}), pool, minimal_cfg, np.random.default_rng(0),
        resstock_chars=chars, donor_rng=np.random.default_rng(1),
    )  # fmt: skip


def test_unit_count_one_gets_no_donors(minimal_cfg):
    assert all(s.donor_ids == () and s.unit_multiplier == 1.0 for s in _sample(minimal_cfg, 1.0))


def test_missing_unit_count_is_one_unit_and_warns(minimal_cfg, caplog):
    from microgrid.community_load.synthetic import composition

    composition._warn_missing_units.cache_clear()
    with caplog.at_level(logging.WARNING):
        sels = _sample(minimal_cfg, np.nan)
    assert all(s.donor_ids == () and s.unit_multiplier == 1.0 for s in sels)
    assert "no in.geometry_building_number_units_mf" in caplog.text


def test_fractional_unit_count_is_kept_in_copy_mode_and_refused_in_sampled_mode(minimal_cfg):
    assert all(s.unit_multiplier == 2.5 and s.donor_ids == () for s in _sample(minimal_cfg, 2.5, mode="copy"))
    with pytest.raises(ValueError, match="2.5"):
        _sample(minimal_cfg, 2.5)


def test_a_huge_building_draws_its_units_quickly(minimal_cfg):
    big = pd.DataFrame(
        {"bldg_id": range(1, 2001), "in.geometry_building_type_height": LOW, "in.hvac_heating_type_and_fuel": "G",
         "in.vintage": "1970s"}
    )  # fmt: skip
    d = draw_donors(
        1, 500, list(range(1, 2001)), big, MultifamilyConfig(mode="sampled", min_pool=1), np.random.default_rng(0)
    )
    assert len(d.donor_ids) == len(set(d.donor_ids)) == 500
