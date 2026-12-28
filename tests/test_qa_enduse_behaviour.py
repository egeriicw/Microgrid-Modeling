"""Independent QA of the end-use factors: honest counting, commercial files, cache bound, configuration."""

from __future__ import annotations

import copy
from concurrent.futures import ThreadPoolExecutor

import numpy as np
import pandas as pd
import pytest
import yaml

from microgrid.community_load.synthetic import loader, run
from microgrid.community_load.synthetic._types import BuildingSelection
from microgrid.community_load.synthetic.config import DataConfig, ScenarioConfig, load_config
from tests.fixtures.synthetic_data import build_synthetic_dataset
from tests.test_qa_enduse_recompute import FACTORS, mixed_config

SAMPLED = {"mode": "sampled", "match_on": ["geometry_building_type_height"], "min_pool": 1}


@pytest.fixture(autouse=True)
def _fresh_cache():
    loader.clear_cache()


def _counts(result) -> dict:
    """What the block should say, counted from the selections alone (never from the engine's logs)."""
    picks = [s for r in result.ensemble.runs for s in r.selections]
    commercial = sum(s.source == "comstock" for s in picks)
    sampled = sum(bool(s.donor_ids) for s in picks)
    skipped = {"commercial_columns_not_supported": commercial, "sampled_multifamily": sampled}
    return {
        "n_buildings": len(picks),
        "n_buildings_scaled": len(picks) - commercial - sampled,
        "n_buildings_not_scaled": {k: v for k, v in skipped.items() if v},
    }


@pytest.mark.parametrize("offices", [0, 1, 5])
@pytest.mark.parametrize("sampled", [False, True], ids=["copy", "sampled"])
@pytest.mark.parametrize("reject_some", [False, True])
def test_counts_add_up_to_buildings_times_variations(synthetic_dataset, offices, sampled, reject_some):
    raw = mixed_config(synthetic_dataset)
    raw["composition"]["categories"]["office"]["fixed_count"] = offices
    if offices == 0:
        del raw["composition"]["categories"]["office"], raw["archetype_filters"]["comstock"]
    if sampled:
        raw["multifamily"] = copy.deepcopy(SAMPLED)
    peaks = sorted(m["peak_kw"] for m in run.run_scenario(raw).metrics)
    if reject_some:
        raw["feasibility"] = {"hard": {"peak_kw": {"min": (peaks[2] + peaks[3]) / 2}}}
    result = run.run_scenario(raw)
    assert len(result.ensemble.runs) == (3 if reject_some else 6)
    block = result.to_dict()["results"]["end_use_factors"]
    want = _counts(result)
    assert {k: block[k] for k in want} == want
    assert want["n_buildings"] == 8 * len(result.ensemble.runs)
    assert block["n_buildings_scaled"] + sum(block["n_buildings_not_scaled"].values()) == block["n_buildings"]
    for group in block["groups"].values():
        assert group["n_buildings_scaled"] + group["n_buildings_without_columns"] == want["n_buildings_scaled"]


def test_a_commercial_building_is_never_scaled_whatever_its_columns_are_called(tmp_path):
    """The docs, the reason code and the refusal text all say commercial (ComStock) buildings are not scaled. The real
    15-minute ComStock column names are unchecked [verify], so a file whose end uses do end in ``..kwh`` is realistic."""
    ds = build_synthetic_dataset(tmp_path)
    for path in ds.comstock_dir.rglob("*.parquet"):
        df = pd.read_parquet(path)
        ends = {c: f"{c}..kwh" for c in df.columns if c.startswith("out.electricity.") and ".total." not in c}
        df.rename(columns=ends).to_parquet(path, index=False)
    raw = mixed_config(ds)
    on = run.run_scenario(raw)
    off = run.run_scenario({**raw, "perturbation": {**raw["perturbation"], "end_use_factors": {}}})
    for a, b in zip(on.ensemble.runs, off.ensemble.runs, strict=True):
        np.testing.assert_array_equal(a.commercial_profile.to_numpy(), b.commercial_profile.to_numpy())
    block = on.to_dict()["results"]["end_use_factors"]
    assert block["n_buildings_not_scaled"] == {"commercial_columns_not_supported": 6}


def test_factors_differ_between_buildings_and_variations_and_repeat_with_the_seed(synthetic_dataset):
    def drawn(seed):
        raw = mixed_config(synthetic_dataset)
        raw["rng"]["perturbation_seed"] = seed
        logs = [log for r in run.run_scenario(raw).ensemble.runs for log in r.perturbation_logs]
        return [log["end_use_factors"][g] for log in logs if "end_use_factors" in log for g in FACTORS]

    first = drawn(3)
    assert len(first) == 6 * 7 * 3 and len(set(first)) == len(first)
    assert drawn(3) == first and not set(drawn(4)) & set(first)


def test_the_unit_count_of_a_multifamily_home_scales_the_change_once(synthetic_dataset):
    ids = {"resstock": synthetic_dataset.resstock_dir}
    cfg = ScenarioConfig(data=DataConfig(upgrade="0", state="DC"))
    kind = "Multi-Family with 5+ Units, 4-7 Stories"

    def change(units):
        sel = BuildingSelection(
            bldg_id=synthetic_dataset.resstock_ids[0], category="c", source="resstock", unit_multiplier=units
        )
        return loader.load_end_use_change(sel, ids, cfg, {"hvac": 1.5}, building_type=kind).change

    np.testing.assert_allclose(change(12.0).to_numpy(), 12 * change(1.0).to_numpy(), rtol=1e-12)


@pytest.mark.parametrize("limit_mb", ["0", "1", "3"])
def test_cache_limit_holds_in_real_bytes_and_never_changes_a_number(synthetic_dataset, monkeypatch, limit_mb):
    raw = mixed_config(synthetic_dataset)
    want = run.run_scenario(raw).to_dict()
    loader.clear_cache()
    monkeypatch.setenv(loader.CACHE_ENV, limit_mb)
    real, worst = loader._cached, [0]

    def held() -> int:
        n = 0
        for e in list(loader._cache.values()):
            n += sum(a.nbytes for a in e.sums.values()) if hasattr(e, "sums") else e.values.nbytes + e.stamps.nbytes
        return n

    def spy(key, read):
        out = real(key, read)
        worst[0] = max(worst[0], held())
        return out

    monkeypatch.setattr(loader, "_cached", spy)
    assert run.run_scenario(raw).to_dict() == want
    assert worst[0] <= int(limit_mb) * 2**20
    assert (worst[0] > 0) == (limit_mb != "0")


def test_cache_limit_holds_with_several_threads(synthetic_dataset, monkeypatch):
    monkeypatch.setenv(loader.CACHE_ENV, "2")
    raw = mixed_config(synthetic_dataset)
    with ThreadPoolExecutor(4) as pool:
        docs = list(pool.map(lambda _: run.run_scenario(copy.deepcopy(raw)).to_dict(), range(4)))
    assert all(d == docs[0] for d in docs[1:])
    stats = loader.cache_stats()
    assert stats.bytes <= 2 * 2**20 and stats.bytes == sum(e.nbytes for e in loader._cache.values())


def _layered(tmp_path, base: object, top: object):
    comp = {"total_buildings": 1, "categories": {"a": {"fixed_count": 1}}}
    base_doc = {"composition": comp, "perturbation": {"enabled": True, "end_use_factors": base}}
    (tmp_path / "base.yaml").write_text(yaml.safe_dump(base_doc))
    (tmp_path / "top.yaml").write_text(
        yaml.safe_dump({"extends": "base.yaml", "perturbation": {"end_use_factors": top}})
    )
    return load_config(tmp_path / "top.yaml")


def test_an_overlay_replaces_one_groups_sigma_and_keeps_the_others(tmp_path):
    cfg = _layered(tmp_path, {"hvac": {"sigma": 0.1}, "lighting": {"sigma": 0.2}}, {"hvac": {"sigma": 0.3}})
    assert {g: f.sigma for g, f in cfg.perturbation.end_use_factors.items()} == {"hvac": 0.3, "lighting": 0.2}


@pytest.mark.parametrize("bad", [{"hvac": {"sigma": 0}}, {"hvacs": {"sigma": 0.1}}, {"lighting": None}])
def test_a_bad_overlay_is_refused(tmp_path, bad):
    with pytest.raises(ValueError, match="end_use_factors"):
        _layered(tmp_path, {"hvac": {"sigma": 0.1}}, bad)


@pytest.mark.parametrize("top", [{"hvac": None}, None])
def test_a_null_in_an_overlay_removes_what_was_inherited(tmp_path, top):
    """Lead decision after the review: null removes an inherited group (or all of them); it is not an error."""
    cfg = _layered(tmp_path, {"hvac": {"sigma": 0.1}}, top)
    assert not cfg.perturbation.end_use_factors


def test_a_group_written_twice_in_one_file_is_refused(tmp_path):
    path = tmp_path / "twice.yaml"
    path.write_text(
        "composition: {total_buildings: 1, categories: {a: {fixed_count: 1}}}\n"
        "perturbation:\n  enabled: true\n  end_use_factors:\n    hvac: {sigma: 0.1}\n    hvac: {sigma: 0.2}\n"
    )
    with pytest.raises(ValueError, match="hvac"):
        load_config(path)


def test_a_skipped_building_still_uses_up_its_own_draw(synthetic_dataset):
    """Documented: one draw of four per sampled building in selection order, scaled or not. So a home's factor depends
    only on its place in the variation, never on whether the buildings before it were skipped."""
    raw = mixed_config(synthetic_dataset, multifamily=copy.deepcopy(SAMPLED))
    cats = raw["composition"]["categories"]
    raw["composition"]["categories"] = {k: cats[k] for k in ("mf_mid", "sfd", "office")}  # sampled ones first
    after_a_skip = 0
    for r in run.run_scenario(raw).ensemble.runs:
        z = np.random.default_rng(np.random.SeedSequence(3, spawn_key=(4, r.run_index))).standard_normal((8, 4))
        skipped = False
        for i, log in enumerate(r.perturbation_logs):
            if "end_use_factors" not in log:
                skipped |= bool(r.selections[i].donor_ids)
                continue
            assert log["end_use_factors"]["hvac"] == pytest.approx(np.exp(0.4 * z[i, 2]), rel=1e-12)
            after_a_skip += skipped
    assert after_a_skip > 0
