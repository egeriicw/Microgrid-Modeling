"""Multifamily buildings built from distinct ResStock dwelling units (multifamily.mode: sampled)."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.community_load.synthetic import ensemble, loader, outputs
from microgrid.community_load.synthetic._types import (
    ArchetypePool, BuildingSelection, NeighborhoodComposition,
)
from microgrid.community_load.synthetic.composition import sample_buildings, sample_composition
from microgrid.community_load.synthetic.config import (
    CategoryBounds, CompositionConfig, MultifamilyConfig, load_config, validate_config,
)
from microgrid.community_load.synthetic.multifamily import draw_donors, split_by_unit_mix
from microgrid.community_load.synthetic.rng import derive_run_rng, make_rng_bundle

LOW = "Multi-Family with 5+ Units, 1-3 Stories"
COL = "out.electricity.total.energy_consumption..kwh"


@pytest.fixture
def chars() -> pd.DataFrame:
    """40 low-rise units: ids 1-30 gas / 1970s, 31-38 electric / 1970s, 39 gas / 2010s, 40 mid-rise."""
    rows = []
    for i in range(1, 41):
        rows.append({
            "bldg_id": i,
            "in.geometry_building_type_height": LOW if i < 40 else "Multi-Family with 5+ Units, 4-7 Stories",
            "in.hvac_heating_type_and_fuel": "Electricity ASHP" if 31 <= i <= 38 else "Natural Gas Fuel Furnace",
            "in.vintage": "2010s" if i == 39 else "1970s",
            "in.bedrooms": (i % 3) + 1,
            "in.geometry_building_number_units_mf": 12,
        })
    return pd.DataFrame(rows)


def _mf(**kw) -> MultifamilyConfig:
    return MultifamilyConfig(mode="sampled", min_pool=5, **kw)


# -- unit mix ---------------------------------------------------------------------------

@pytest.mark.parametrize("n", [1, 7, 12, 50, 326])
def test_unit_mix_split_sums_exactly(n):
    groups = split_by_unit_mix(n, {1: 0.2, 2: 0.5, 3: 0.3})
    assert sum(c for _, c in groups) == n


def test_empty_unit_mix_is_one_unstratified_group():
    assert split_by_unit_mix(9, {}) == [(None, 9)]


# -- donor draws ------------------------------------------------------------------------

def test_donors_are_distinct_and_share_building_wide_traits(chars):
    anchor = 5                                     # gas, 1970s, low-rise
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


def test_pool_smaller_than_building_draws_with_replacement(chars):
    d = draw_donors(32, 20, list(chars.bldg_id), chars, _mf(), np.random.default_rng(0))
    assert len(d.donor_ids) == 20                  # only 8 electric units match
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
    mf = _mf(unit_mix={1: 0.5, 4: 0.5})            # nobody has 4 bedrooms
    d = draw_donors(5, 10, list(chars.bldg_id), chars, mf, np.random.default_rng(0))
    assert len(d.donor_ids) == 10
    assert d.match_level == len(mf.match_on)


def test_unknown_anchor_is_an_error(chars):
    with pytest.raises(ValueError, match="not found"):
        draw_donors(999, 3, list(chars.bldg_id), chars, _mf(), np.random.default_rng(0))


# -- RNG isolation ----------------------------------------------------------------------

def test_donor_stream_is_independent_of_other_streams():
    a, b = make_rng_bundle(1, 2, 3), make_rng_bundle(1, 2, 3)
    b.donor.random(1000)                            # consume donor stream only
    assert a.composition.random() == b.composition.random()
    assert a.archetype.random() == b.archetype.random()
    assert a.perturbation.random() == b.perturbation.random()


def test_each_run_gets_its_own_reproducible_donor_stream():
    r0 = derive_run_rng(make_rng_bundle(1, 2, 3), 0).donor.random()
    r1 = derive_run_rng(make_rng_bundle(1, 2, 3), 1).donor.random()
    assert r0 != r1
    assert r0 == derive_run_rng(make_rng_bundle(1, 2, 3), 0).donor.random()


# -- config -----------------------------------------------------------------------------

def test_default_mode_is_copy(minimal_cfg):
    assert minimal_cfg.multifamily.mode == "copy"


def test_multifamily_section_parses_short_column_names(tmp_path):
    f = tmp_path / "c.yaml"
    f.write_text("multifamily:\n  mode: sampled\n  min_pool: 10\n"
                 "  match_on: [geometry_building_type_height, vintage]\n"
                 "  unit_mix: {1: 0.4, 2: 0.6}\n")
    mf = load_config(f).multifamily
    assert mf.mode == "sampled" and mf.min_pool == 10
    assert mf.match_on == ["in.geometry_building_type_height", "in.vintage"]
    assert mf.unit_mix == {1: 0.4, 2: 0.6}


@pytest.mark.parametrize("bad,msg", [
    (dict(mode="both"), "mode"),
    (dict(match_on=[]), "match_on"),
    (dict(min_pool=0), "min_pool"),
    (dict(unit_mix={1: 0.5, 2: 0.4}), "sum"),
    (dict(unit_mix={1: 1.2, 2: -0.2}), "positive"),
])
def test_multifamily_config_validation(minimal_cfg, bad, msg):
    minimal_cfg.multifamily = MultifamilyConfig(**bad)
    with pytest.raises(ValueError, match=msg):
        validate_config(minimal_cfg)


# -- sampler integration ------------------------------------------------------------------

def _pool(chars):
    return ArchetypePool(residential={"mf_small": list(range(1, 40))}, commercial={},
                         resstock_chars=chars, comstock_chars=pd.DataFrame())


def _comp(cfg, n):
    cfg.composition = CompositionConfig(total_buildings=n,
                                        categories={"mf_small": CategoryBounds(source="resstock")})
    return NeighborhoodComposition({"mf_small": n}, {"mf_small": 1.0})


def test_copy_mode_leaves_selections_untouched(minimal_cfg, chars):
    sels = sample_buildings(_comp(minimal_cfg, 3), _pool(chars), minimal_cfg,
                            np.random.default_rng(0), resstock_chars=chars)
    assert all(s.donor_ids == () and s.unit_multiplier == 12 for s in sels)


def test_sampled_mode_attaches_one_donor_per_unit(minimal_cfg, chars):
    minimal_cfg.multifamily = _mf()
    sels = sample_buildings(_comp(minimal_cfg, 3), _pool(chars), minimal_cfg,
                            np.random.default_rng(0), resstock_chars=chars,
                            donor_rng=np.random.default_rng(9))
    assert all(len(s.donor_ids) == 12 for s in sels)


def test_sampled_mode_does_not_change_which_buildings_are_drawn(minimal_cfg, chars):
    pool, comp = _pool(chars), _comp(minimal_cfg, 4)
    copy = sample_buildings(comp, pool, minimal_cfg, np.random.default_rng(0), resstock_chars=chars)
    minimal_cfg.multifamily = _mf()
    samp = sample_buildings(comp, pool, minimal_cfg, np.random.default_rng(0), resstock_chars=chars,
                            donor_rng=np.random.default_rng(9))
    assert [s.bldg_id for s in copy] == [s.bldg_id for s in samp]


def test_sampled_mode_without_donor_stream_is_an_error(minimal_cfg, chars):
    minimal_cfg.multifamily = _mf()
    with pytest.raises(ValueError, match="donor_rng"):
        sample_buildings(_comp(minimal_cfg, 1), _pool(chars), minimal_cfg,
                         np.random.default_rng(0), resstock_chars=chars)


# -- loader + end to end (real parquet files) -----------------------------------------------

@pytest.fixture
def data_dir(tmp_path, chars):
    """One day of 15-min data per unit; unit i spikes in hour (i % 24), so units never coincide."""
    base = tmp_path / "upgrade=0" / "state=DC"
    base.mkdir(parents=True)
    stamps = pd.date_range("2018-01-01 00:15", "2018-01-02 00:00", freq="15min")
    for i in chars.bldg_id:
        kwh = np.full(len(stamps), 0.25)
        spike_hour = i % 24
        kwh[(stamps - pd.Timedelta("15min")).hour == spike_hour] = 2.0
        pd.DataFrame({"timestamp": stamps, COL: kwh}).to_parquet(base / f"{i}-0.parquet")
    return {"resstock": tmp_path}


def test_sampled_profile_is_the_sum_of_its_donors(minimal_cfg, data_dir):
    sel = BuildingSelection(5, "mf_small", "resstock", 3.0, donor_ids=(1, 2, 3))
    got = loader.load_and_scale_profile(sel, data_dir, minimal_cfg, building_type=LOW).hourly_kwh
    parts = [loader.load_and_scale_profile(BuildingSelection(i, "mf_small", "resstock", 1.0),
                                           data_dir, minimal_cfg, building_type=LOW).hourly_kwh
             for i in (1, 2, 3)]
    pd.testing.assert_series_equal(got, sum(parts), check_names=False)


def test_distinct_units_peak_lower_than_copies_but_use_similar_energy(minimal_cfg, chars, data_dir):
    copy = BuildingSelection(5, "mf_small", "resstock", 12.0)
    donors = tuple(range(1, 13))
    samp = BuildingSelection(5, "mf_small", "resstock", 12.0, donor_ids=donors)
    c = loader.load_and_scale_profile(copy, data_dir, minimal_cfg, building_type=LOW).hourly_kwh
    s = loader.load_and_scale_profile(samp, data_dir, minimal_cfg, building_type=LOW).hourly_kwh
    assert s.max() < 0.5 * c.max()                  # copies stack twelve spikes in one hour
    assert s.sum() == pytest.approx(c.sum())        # same energy: each unit uses 0.25*96 + spike


def test_run_single_sampled_mode_end_to_end(minimal_cfg, chars, data_dir):
    pool = _pool(chars)
    minimal_cfg.composition = CompositionConfig(
        total_buildings=2, categories={"mf_small": CategoryBounds(fixed_count=2, source="resstock")})

    def run(mode):
        minimal_cfg.multifamily = MultifamilyConfig(mode=mode, min_pool=5)
        return ensemble._run_single(0, pool, minimal_cfg, make_rng_bundle(1, 2, 3), data_dir)

    copy, samp = run("copy"), run("sampled")
    assert samp.peak_kw < copy.peak_kw
    assert all(len(s.donor_ids) == 12 for s in samp.selections)
    assert all(s.donor_ids == () for s in copy.selections)


def test_selections_csv_records_donors(tmp_path, minimal_cfg, chars, data_dir):
    pool = _pool(chars)
    minimal_cfg.composition = CompositionConfig(
        total_buildings=1, categories={"mf_small": CategoryBounds(fixed_count=1, source="resstock")})
    minimal_cfg.multifamily = MultifamilyConfig(mode="sampled", min_pool=5)
    r = ensemble._run_single(0, pool, minimal_cfg, make_rng_bundle(1, 2, 3), data_dir)
    outputs.write_run_outputs(r, tmp_path / "Run-1", "ts")
    row = pd.read_csv(tmp_path / "Run-1" / "ts_Run-1_building_selections.csv").iloc[0]
    assert row["n_donor_units"] == 12
    assert len(str(row["donor_ids"]).split(";")) == 12


def test_shipped_diverse_overlay_switches_only_the_multifamily_model():
    from pathlib import Path
    root = Path(__file__).parent.parent / "configs/scenarios"
    base, div = load_config(root / "dc_multifamily_baseline.yaml"), load_config(root / "dc_multifamily_diverse.yaml")
    assert base.multifamily.mode == "copy" and div.multifamily.mode == "sampled"
    assert div.composition == base.composition and div.rng == base.rng
    assert sum(div.multifamily.unit_mix.values()) == pytest.approx(1.0)


# -- anchor weighting (size-bias fix) -----------------------------------------------------------------

def _size_chars():
    """10 apartments from 2-unit buildings (ids 1-10) and 10 from one 100-unit building (ids 11-20)."""
    rows = [{"bldg_id": i, "in.geometry_building_number_units_mf": 2 if i <= 10 else 100,
             "in.geometry_building_type_height": LOW, "weight": 250.0} for i in range(1, 21)]
    return pd.DataFrame(rows)


def test_building_probabilities_favour_small_buildings():
    from microgrid.community_load.synthetic.composition import building_draw_probabilities
    ch = _size_chars()
    p = building_draw_probabilities(list(range(1, 21)), ch)
    assert p.sum() == pytest.approx(1.0)
    assert p[:10].sum() == pytest.approx((10 / 2) / (10 / 2 + 10 / 100))      # ~0.98 to the small buildings
    assert p[0] == pytest.approx(p[1]) and p[0] > 40 * p[10]


def test_unit_count_and_weight_column_handling():
    from microgrid.community_load.synthetic.composition import building_draw_probabilities
    ch = pd.DataFrame({"bldg_id": [1, 2, 3], "in.geometry_building_number_units_mf": [4, None, 4],
                       "weight": [100.0, 100.0, 300.0]})
    p = building_draw_probabilities([1, 2, 3], ch)
    assert p == pytest.approx(np.array([25, 100, 75]) / 200)                  # missing units -> 1; weight scales
    assert building_draw_probabilities([1, 2], ch.drop(columns="weight")) == pytest.approx([0.2, 0.8])


def _draw(minimal_cfg, weighting, n=4000):
    ch = _size_chars()
    pool = ArchetypePool(residential={"mf_small": list(range(1, 21))}, commercial={},
                         resstock_chars=ch, comstock_chars=pd.DataFrame())
    minimal_cfg.composition = CompositionConfig(total_buildings=n,
                                                categories={"mf_small": CategoryBounds(source="resstock")})
    minimal_cfg.multifamily = MultifamilyConfig(anchor_weighting=weighting)
    sels = sample_buildings(NeighborhoodComposition({"mf_small": n}, {"mf_small": 1.0}), pool, minimal_cfg,
                            np.random.default_rng(0), resstock_chars=ch)
    return np.mean([s.unit_multiplier for s in sels])


def test_dwelling_weighting_is_the_legacy_uniform_draw_and_building_removes_the_bias(minimal_cfg):
    legacy, fixed = _draw(minimal_cfg, "dwelling"), _draw(minimal_cfg, "building")
    assert legacy == pytest.approx(51, abs=2)          # half the rows are 100-unit: mean (2+100)/2
    assert fixed == pytest.approx(3.9, abs=0.3)        # buildings: 0.98*2 + 0.02*100
    assert fixed < legacy / 10


def test_dwelling_weighting_leaves_the_random_stream_unchanged(minimal_cfg):
    a = _draw(minimal_cfg, "dwelling", n=50)
    b = _draw(minimal_cfg, "dwelling", n=50)
    assert a == b


def test_anchor_weighting_config(tmp_path, minimal_cfg):
    f = tmp_path / "c.yaml"
    f.write_text("multifamily:\n  anchor_weighting: building\n")
    assert load_config(f).multifamily.anchor_weighting == "building"
    assert minimal_cfg.multifamily.anchor_weighting == "dwelling"
    minimal_cfg.multifamily = MultifamilyConfig(anchor_weighting="both")
    with pytest.raises(ValueError, match="anchor_weighting"):
        validate_config(minimal_cfg)
