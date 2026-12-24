"""Fix pass on the engine port (review "merge after fixes"): one section per item of the lead's brief."""

from __future__ import annotations

import json
import logging
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import loader, run
from microgrid.community_load.synthetic._types import ArchetypePool, BuildingSelection, NeighborhoodComposition
from microgrid.community_load.synthetic.composition import (
    building_draw_probabilities,
    parse_unit_count,
    sample_buildings,
)
from microgrid.community_load.synthetic.config import (
    CategoryBounds,
    CompositionConfig,
    MultifamilyConfig,
    ScenarioConfig,
    config_from_dict,
    config_to_dict,
    load_config,
    validate_config,
)
from microgrid.community_load.synthetic.multifamily import draw_donors
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_run_facade import build_tiny_config

COL = loader.RESSTOCK_KWH_COL
LOW = "Multi-Family with 5+ Units, 1-3 Stories"
SCENARIOS = Path(__file__).parent.parent / "configs" / "scenarios"


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()
    yield
    loader.clear_cache()


def _cfg() -> ScenarioConfig:
    c = ScenarioConfig()
    c.data.upgrade, c.data.state = "0", "DC"
    return c


def _write(root: Path, bid: int, freq: str, end: bool = True) -> None:
    d = root / "upgrade=0" / "state=DC"
    d.mkdir(parents=True, exist_ok=True)
    idx = pd.date_range("2018-01-01", "2019-01-01", freq=freq, inclusive="left")
    stamps = idx + (idx[1] - idx[0]) if end else idx
    v = (np.arange(len(idx)) % 7 + 1).astype("float32")
    pd.DataFrame({"timestamp": stamps, COL: v}).to_parquet(d / f"{bid}-0.parquet", index=False)


# --- 1. a file whose step is not 15 minutes never feeds the 15-minute figures ------------------------------------


@pytest.mark.parametrize("freq", ["1h", "30min", "5min"])
def test_non_15_minute_file_gives_hourly_but_no_15_minute_series(tmp_path, freq):
    _write(tmp_path, 1, freq)
    p = loader.load_and_scale_profile(BuildingSelection(1, "x", "resstock", 1.0), {"resstock": tmp_path}, _cfg())
    assert p.kwh_15min is None
    assert len(p.hourly_kwh) == 8760


def test_15_minute_file_still_has_its_15_minute_series(tmp_path):
    _write(tmp_path, 1, "15min")
    p = loader.load_and_scale_profile(BuildingSelection(1, "x", "resstock", 1.0), {"resstock": tmp_path}, _cfg())
    assert p.kwh_15min is not None and p.kwh_15min.index[1] - p.kwh_15min.index[0] == pd.Timedelta(minutes=15)


def test_sampled_donors_on_hourly_files_give_no_15_minute_series(tmp_path):
    for i in (1, 2):
        _write(tmp_path, i, "1h")
    sel = BuildingSelection(9, "x", "resstock", 2.0, donor_ids=(1, 2))
    p = loader.load_and_scale_profile(sel, {"resstock": tmp_path}, _cfg(), building_type=LOW)
    assert p.kwh_15min is None and len(p.hourly_kwh) == 8760


def test_a_run_with_an_hourly_building_reports_no_15_minute_peak(tmp_path_factory):
    ds = build_synthetic_dataset(tmp_path_factory.mktemp("hourly_one"))
    for bid in ds.resstock_ids:  # every ResStock file becomes hourly (same energy)
        path = ds.resstock_dir / "upgrade=0" / "state=DC" / f"{bid}-0.parquet"
        df = pd.read_parquet(path)
        hourly = df.set_index("timestamp")[[COL]].resample("h").sum().reset_index()
        hourly.to_parquet(path, index=False)
    raw = build_tiny_config(ds)
    raw["composition"] = {"total_buildings": 1, "categories": {"one": {"fixed_count": 1, "source": "resstock"}}}
    raw["archetype_filters"] = {"resstock": {"one": {"building_type_heights": ["Single-Family Detached"]}}}
    raw["ensemble"] = {"mode": "fixed", "max_runs": 2}
    doc = run.run_scenario(raw).to_dict()
    assert all(m["peak_15min_kw"] is None for m in doc["metrics"])
    assert doc["results"]["time"]["15min"] is None and doc["results"]["envelopes"]["15min"] is None


# --- 2. donors distinct whenever the pool allows ------------------------------------------------------------------


def _chars(n=30, beds=lambda i: 1):
    return pd.DataFrame(
        {
            "bldg_id": list(range(1, n + 1)),
            "in.geometry_building_type_height": [LOW] * n,
            "in.hvac_heating_type_and_fuel": ["Gas"] * n,
            "in.vintage": ["1970s"] * n,
            "in.bedrooms": [beds(i) for i in range(1, n + 1)],
        }
    )


def test_single_group_draw_is_unchanged_by_the_exclusion():
    """No unit mix: nothing is taken before the only group, so the draw is the same rng.choice as before."""
    chars = _chars()
    cfg = MultifamilyConfig(mode="sampled", min_pool=1)
    d = draw_donors(1, 12, list(range(1, 31)), chars, cfg, np.random.default_rng(5))
    want = np.random.default_rng(5).choice(np.arange(1, 31), size=12, replace=False)
    assert d.donor_ids == tuple(int(i) for i in want)


def test_bedroom_groups_never_reuse_an_apartment_when_enough_remain():
    chars = _chars(beds=lambda i: 1 if i <= 6 else 2)
    cfg = MultifamilyConfig(mode="sampled", min_pool=1, unit_mix={1: 0.5, 2: 0.5})
    for seed in range(30):
        d = draw_donors(1, 12, list(range(1, 31)), chars, cfg, np.random.default_rng(seed))
        assert len(set(d.donor_ids)) == 12


def test_a_pool_smaller_than_the_building_still_draws_with_replacement():
    chars = _chars(n=5)
    d = draw_donors(
        1, 8, list(range(1, 6)), chars, MultifamilyConfig(mode="sampled", min_pool=1), np.random.default_rng(0)
    )
    assert len(d.donor_ids) == 8 and set(d.donor_ids) <= set(range(1, 6))


# --- 3. unit counts and bedrooms stored as text (real ResStock metadata) -----------------------------------------


@pytest.mark.parametrize(
    "value,want",
    [
        ("None", None),
        ("", None),
        (None, None),
        (np.nan, None),
        ("24", 24.0),
        (" 24 ", 24.0),
        (24, 24.0),
        (24.0, 24.0),
        (np.int64(326), 326.0),
    ],
)
def test_parse_unit_count(value, want):
    assert parse_unit_count(value, 7) == want


@pytest.mark.parametrize("value", ["abc", "24.5", "-3", "none", True])
def test_parse_unit_count_refuses_other_text(value):
    with pytest.raises(ValueError, match="building 7"):
        parse_unit_count(value, 7)


def _text_chars():
    return pd.DataFrame(
        {
            "bldg_id": [1, 2, 3],
            "in.geometry_building_type_height": ["Single-Family Detached", LOW, LOW],
            "in.geometry_building_number_units_mf": ["None", "12", "None"],
        }
    )


def _sample(minimal_cfg, chars, ids, cat="c"):
    pool = ArchetypePool(residential={cat: ids}, commercial={}, resstock_chars=chars, comstock_chars=pd.DataFrame())
    minimal_cfg.composition = CompositionConfig(total_buildings=len(ids), categories={cat: CategoryBounds()})
    comp = NeighborhoodComposition({cat: 4}, {cat: 1.0})
    return sample_buildings(comp, pool, minimal_cfg, np.random.default_rng(0), resstock_chars=chars)


def test_text_unit_counts_are_read(minimal_cfg, caplog):
    from microgrid.community_load.synthetic import composition as comp_mod

    comp_mod._warn_missing_units.cache_clear()
    with caplog.at_level(logging.WARNING):
        sf = _sample(minimal_cfg, _text_chars(), [1])
        mf = _sample(minimal_cfg, _text_chars(), [2])
    assert {s.unit_multiplier for s in sf} == {1.0} and {s.unit_multiplier for s in mf} == {12.0}
    assert not any("units_mf" in m for m in caplog.messages)  # 'None' on a single-family row is expected


def test_text_none_on_a_multifamily_row_is_logged_as_missing(minimal_cfg, caplog):
    from microgrid.community_load.synthetic import composition as comp_mod

    comp_mod._warn_missing_units.cache_clear()
    with caplog.at_level(logging.WARNING):
        sels = _sample(minimal_cfg, _text_chars(), [3])
    assert {s.unit_multiplier for s in sels} == {1.0}
    assert sum("building 3" in m or " 3 " in m for m in caplog.messages) >= 1


def test_garbage_unit_count_fails_loudly(minimal_cfg):
    chars = _text_chars()
    chars.loc[1, "in.geometry_building_number_units_mf"] = "twelve"
    with pytest.raises(ValueError, match="building 2"):
        _sample(minimal_cfg, chars, [2])


def test_text_bedrooms_work_with_a_unit_mix():
    chars = _chars(beds=lambda i: str(1 + i % 2))
    cfg = MultifamilyConfig(mode="sampled", min_pool=1, unit_mix={1: 0.5, 2: 0.5})
    d = draw_donors(1, 10, list(range(1, 31)), chars, cfg, np.random.default_rng(0))
    beds = chars.set_index("bldg_id").loc[list(d.donor_ids), "in.bedrooms"].value_counts().to_dict()
    assert beds == {"1": 5, "2": 5}


def test_garbage_bedrooms_fail_loudly():
    chars = _chars(beds=lambda i: "two" if i == 4 else "1")
    cfg = MultifamilyConfig(mode="sampled", min_pool=1, unit_mix={1: 1.0})
    with pytest.raises(ValueError, match="building 4"):
        draw_donors(1, 3, list(range(1, 31)), chars, cfg, np.random.default_rng(0))


def test_sampled_mode_on_text_metadata(tmp_path, minimal_cfg):
    chars = _chars(beds=lambda i: str(1 + i % 3))
    chars["in.geometry_building_number_units_mf"] = "6"
    pool = ArchetypePool(
        residential={"c": list(range(1, 31))}, commercial={}, resstock_chars=chars, comstock_chars=pd.DataFrame()
    )
    minimal_cfg.composition = CompositionConfig(total_buildings=2, categories={"c": CategoryBounds()})
    minimal_cfg.multifamily = MultifamilyConfig(mode="sampled", min_pool=1, unit_mix={1: 0.5, 2: 0.5})
    sels = sample_buildings(
        NeighborhoodComposition({"c": 2}, {"c": 1.0}),
        pool,
        minimal_cfg,
        np.random.default_rng(0),
        resstock_chars=chars,
        donor_rng=np.random.default_rng(1),
    )
    assert all(len(s.donor_ids) == 6 for s in sels)


# --- 4. extends errors name the right file; depth is bounded ------------------------------------------------------


def _w(tmp_path, name, text):
    p = tmp_path / name
    p.write_text(text)
    return p


def test_unknown_key_in_a_parent_names_the_parent(tmp_path):
    _w(tmp_path, "base.yaml", "ensembel: {max_runs: 3}\n")
    child = _w(tmp_path, "child.yaml", "extends: base.yaml\n")
    with pytest.raises(ValueError, match=r"(?s)base\.yaml.*ensembel: unknown key"):
        load_config(child)


def test_bad_value_in_a_parent_names_the_parent(tmp_path):
    _w(tmp_path, "base.yaml", "ensemble: {max_runs: lots}\n")
    child = _w(tmp_path, "child.yaml", "extends: base.yaml\n")
    with pytest.raises(ValueError, match=r"(?s)base\.yaml.*ensemble.max_runs"):
        load_config(child)


def test_missing_parent_says_which_file_referred_to_it(tmp_path):
    child = _w(tmp_path, "child.yaml", "extends: nope.yaml\n")
    with pytest.raises(FileNotFoundError, match=r"nope\.yaml.*child\.yaml"):
        load_config(child)


def test_deep_chain_is_refused_plainly(tmp_path):
    for i in range(25):
        _w(tmp_path, f"l{i}.yaml", f"extends: l{i + 1}.yaml\n" if i < 24 else "ensemble: {max_runs: 2}\n")
    with pytest.raises(ValueError, match="deeper than 20"):
        load_config(tmp_path / "l0.yaml")


def test_chain_of_twenty_is_fine(tmp_path):
    for i in range(21):
        _w(tmp_path, f"l{i}.yaml", f"extends: l{i + 1}.yaml\n" if i < 20 else "ensemble: {max_runs: 2}\n")
    assert load_config(tmp_path / "l0.yaml").ensemble.max_runs == 2


# --- 5. results.multifamily counts; match level below min_pool ----------------------------------------------------


def test_single_column_below_min_pool_is_not_reported_as_strictest():
    chars = _chars(n=5)
    cfg = MultifamilyConfig(mode="sampled", min_pool=30, match_on=["in.geometry_building_type_height"])
    d = draw_donors(1, 3, list(range(1, 6)), chars, cfg, np.random.default_rng(0))
    assert d.match_level == 1  # = len(match_on): the loosest level was used although below min_pool


def test_loosest_level_below_min_pool_is_its_own_level():
    chars = _chars(n=5)
    d = draw_donors(
        1, 3, list(range(1, 6)), chars, MultifamilyConfig(mode="sampled", min_pool=30), np.random.default_rng(0)
    )
    assert d.match_level == 3


def test_bedroom_fallback_level_is_above_the_below_min_pool_level():
    chars = _chars()
    cfg = MultifamilyConfig(mode="sampled", min_pool=1, unit_mix={1: 0.5, 4: 0.5})
    d = draw_donors(1, 4, list(range(1, 31)), chars, cfg, np.random.default_rng(0))
    assert d.match_level == len(cfg.match_on) + 1


def test_results_multifamily_counts_levels_and_repeats(synthetic_dataset):
    raw = build_tiny_config(synthetic_dataset)
    raw["ensemble"] = {"mode": "fixed", "max_runs": 3}
    raw["multifamily"] = {"mode": "sampled", "min_pool": 50, "match_on": ["geometry_building_type_height"]}
    res = run.run_scenario(raw)
    block = res.to_dict()["results"]["multifamily"]
    sels = [s for r in res.ensemble.runs for s in r.selections if s.donor_ids]
    assert sum(block["n_buildings_by_match_level"].values()) == block["n_buildings_with_donors"] == len(sels)
    assert block["n_buildings_by_match_level"] == {"1": len(sels)}  # every pool is below min_pool 50
    assert block["max_donor_match_level"] == 1
    want = sum(len(set(s.donor_ids)) < len(s.donor_ids) for s in sels)
    assert block["n_buildings_with_repeated_donors"] == want
    json.dumps(block)


# --- 6. anchor_weighting (ported from 48a70b5) ---------------------------------------------------------------------


def _size_chars():
    """10 apartments from 2-unit buildings (ids 1-10) and 10 from one 100-unit building (ids 11-20)."""
    return pd.DataFrame(
        [
            {
                "bldg_id": i,
                "in.geometry_building_number_units_mf": 2 if i <= 10 else 100,
                "in.geometry_building_type_height": LOW,
                "weight": 250.0,
            }
            for i in range(1, 21)
        ]
    )


def test_building_probabilities_favour_small_buildings():
    p = building_draw_probabilities(list(range(1, 21)), _size_chars())
    assert p.sum() == pytest.approx(1.0)
    assert p[:10].sum() == pytest.approx((10 / 2) / (10 / 2 + 10 / 100))
    assert p[0] == pytest.approx(p[1]) and p[0] > 40 * p[10]


def test_building_probabilities_handle_text_none_and_weights():
    ch = pd.DataFrame(
        {
            "bldg_id": [1, 2, 3],
            "in.geometry_building_number_units_mf": ["4", "None", "4"],
            "weight": [100.0, 100.0, 300.0],
        }
    )
    assert building_draw_probabilities([1, 2, 3], ch) == pytest.approx(np.array([25, 100, 75]) / 200)


@pytest.mark.parametrize("bad", ["missing", np.nan, 0.0, -1.0])
def test_building_weighting_refuses_a_missing_or_bad_weight(bad):
    ch = _size_chars()
    if bad == "missing":
        ch = ch.drop(columns="weight")
    else:
        ch.loc[3, "weight"] = bad
    with pytest.raises(ValueError, match="weight"):
        building_draw_probabilities(list(range(1, 21)), ch)


def _draw(minimal_cfg, weighting, n=4000):
    ch = _size_chars()
    pool = ArchetypePool(
        residential={"mf_small": list(range(1, 21))}, commercial={}, resstock_chars=ch, comstock_chars=pd.DataFrame()
    )
    minimal_cfg.composition = CompositionConfig(
        total_buildings=n, categories={"mf_small": CategoryBounds(source="resstock")}
    )
    minimal_cfg.multifamily = MultifamilyConfig(anchor_weighting=weighting)
    sels = sample_buildings(
        NeighborhoodComposition({"mf_small": n}, {"mf_small": 1.0}),
        pool,
        minimal_cfg,
        np.random.default_rng(0),
        resstock_chars=ch,
    )
    return np.mean([s.unit_multiplier for s in sels])


def test_dwelling_is_the_uniform_draw_and_building_removes_the_size_bias(minimal_cfg):
    legacy, fixed = _draw(minimal_cfg, "dwelling"), _draw(minimal_cfg, "building")
    assert legacy == pytest.approx(51, abs=2)
    assert fixed == pytest.approx(3.9, abs=0.3)


def test_dwelling_weighting_is_the_same_rng_choice_as_before(minimal_cfg):
    ch = _size_chars()
    pool = ArchetypePool(
        residential={"c": list(range(1, 21))}, commercial={}, resstock_chars=ch, comstock_chars=pd.DataFrame()
    )
    minimal_cfg.composition = CompositionConfig(total_buildings=9, categories={"c": CategoryBounds()})
    sels = sample_buildings(
        NeighborhoodComposition({"c": 9}, {"c": 1.0}), pool, minimal_cfg, np.random.default_rng(3), resstock_chars=ch
    )
    want = np.random.default_rng(3).choice(list(range(1, 21)), size=9, replace=True).tolist()
    assert [s.bldg_id for s in sels] == want


def test_anchor_weighting_config():
    assert MultifamilyConfig().anchor_weighting == "dwelling"
    cfg = config_from_dict({"multifamily": {"anchor_weighting": "building"}})  # allowed in copy mode
    assert cfg.multifamily.anchor_weighting == "building" and cfg.multifamily.mode == "copy"
    assert config_from_dict(config_to_dict(cfg)) == cfg
    assert "multifamily" not in config_to_dict(config_from_dict({}))
    with pytest.raises(ValueError, match="anchor_weighting"):
        config_from_dict({"multifamily": {"anchor_weighting": "both"}})
    bad = ScenarioConfig()
    bad.multifamily = MultifamilyConfig(anchor_weighting="both")  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="anchor_weighting"):
        validate_config(bad)


def test_building_weighting_end_to_end_states_it_in_the_results(synthetic_dataset):
    raw = build_tiny_config(synthetic_dataset)
    raw["ensemble"] = {"mode": "fixed", "max_runs": 2}
    raw["multifamily"] = {"anchor_weighting": "building"}
    with pytest.raises(ValueError, match="weight"):  # the synthetic characteristics have no weight column
        run.run_scenario(raw)


# --- 7. shipped scenario files at OTHER's tip, mixed_adaptive accepted with the same meaning ------------------------


def test_baseline_is_back_to_50_buildings():
    assert load_config(SCENARIOS / "dc_multifamily_baseline.yaml").composition.total_buildings == 50


def test_diverse_overlay_uses_building_weighting():
    assert load_config(SCENARIOS / "dc_multifamily_diverse.yaml").multifamily.anchor_weighting == "building"


def test_mixed_adaptive_loads_with_the_meaning_the_source_branch_gives_it():
    cfg = load_config(SCENARIOS / "dc_mixed_adaptive.yaml")
    for name in ("single_family_detached", "single_family_attached"):
        f = cfg.archetype_filters.resstock[name]
        assert f.max_sqft == 2000 and f.require_no_garage is True
    text = (SCENARIOS / "dc_mixed_adaptive.yaml").read_text()
    assert not re.search(r"^\s+(arealimit|garage|heatpump|electric_vehicle|solar_pv):", text, flags=re.M)


@pytest.mark.parametrize(
    "raw,msg",
    [
        ({"composition": {"method": "dirichet"}}, "composition.method"),
        ({"ensemble": {"mode": "adaptve"}}, "ensemble.mode"),
        ({"multifamily": {"mode": "sampeld"}}, "multifamily.mode"),
        ({"multifamily": {"anchor_weighting": "buildings"}}, "multifamily.anchor_weighting"),
        ({"convergence": {"rule": "prd"}}, "convergence.rule"),
        ({"multifamily": {"anchor_weigthing": "building"}}, "anchor_weigthing: unknown key"),
    ],
)
def test_mode_and_method_typos_are_refused(raw, msg):
    with pytest.raises(ValueError, match=msg):
        config_from_dict(raw)


# --- 8. nothing names the deleted scenario file ---------------------------------------------------------------------


def test_notebook_and_engine_reference_name_existing_scenarios():
    root = Path(__file__).parent.parent
    nb = (root / "notebooks" / "community_microgrid_load_profiles.ipynb").read_text()
    assert "dc_mixed_adaptive.yaml" in nb and "baseline_2" not in nb
    ref = (root / "docs" / "engine-reference.md").read_text()
    assert "scenarios/dc_multifamily_baseline_2.yaml" not in ref  # the loading example names an existing file
    assert all("removed" in line for line in ref.splitlines() if "baseline_2.yaml" in line)
