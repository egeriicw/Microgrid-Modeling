"""Tests for config loading and validation."""
from pathlib import Path

import pytest

from microgrid.community_load.synthetic.config import (
    CategoryBounds,
    CompositionConfig,
    ScenarioConfig,
    load_config,
    validate_config,
)


def test_validate_config_passes_with_valid_bounds(minimal_cfg):
    validate_config(minimal_cfg)  # should not raise


def test_validate_config_fails_when_min_sum_exceeds_one(minimal_cfg):
    minimal_cfg.composition.categories = {
        "a": CategoryBounds(min_fraction=0.7, max_fraction=0.8, source="resstock"),
        "b": CategoryBounds(min_fraction=0.7, max_fraction=0.8, source="resstock"),
    }
    with pytest.raises(ValueError, match="Sum of min_fraction"):
        validate_config(minimal_cfg)


def test_validate_config_fails_when_max_sum_below_one(minimal_cfg):
    minimal_cfg.composition.categories = {
        "a": CategoryBounds(min_fraction=0.0, max_fraction=0.3, source="resstock"),
        "b": CategoryBounds(min_fraction=0.0, max_fraction=0.3, source="resstock"),
    }
    with pytest.raises(ValueError, match="Sum of max_fraction"):
        validate_config(minimal_cfg)


def test_fixed_count_categories_excluded_from_fraction_check(minimal_cfg):
    """fixed_count categories should not count toward the simplex bounds check."""
    minimal_cfg.composition.categories = {
        "commercial": CategoryBounds(fixed_count=4, source="comstock"),
        "mf_small": CategoryBounds(min_fraction=0.5, max_fraction=1.0, source="resstock"),
        "mf_mid": CategoryBounds(min_fraction=0.0, max_fraction=0.5, source="resstock"),
    }
    validate_config(minimal_cfg)  # should not raise


def test_load_config_roundtrip(tmp_path):
    """Write a minimal YAML and load it back."""
    yaml_content = """
scenario:
  name: test_scenario
rng:
  composition_seed: 111
  archetype_seed: 222
  perturbation_seed: 333
composition:
  total_buildings: 20
  method: uniform_renorm
  categories:
    mf_small:
      min_fraction: 0.5
      max_fraction: 1.0
      source: resstock
    mf_mid:
      min_fraction: 0.0
      max_fraction: 0.5
      source: resstock
ensemble:
  mode: fixed
  max_runs: 10
"""
    cfg_file = tmp_path / "test.yaml"
    cfg_file.write_text(yaml_content)
    cfg = load_config(cfg_file)
    assert cfg.name == "test_scenario"
    assert cfg.rng.composition_seed == 111
    assert cfg.composition.total_buildings == 20
    assert cfg.composition.method == "uniform_renorm"
    assert cfg.ensemble.max_runs == 10


def test_validate_config_accepts_all_fixed_count_composition():
    """A GIS-derived neighborhood fixes every category; no stochastic bounds apply."""
    from microgrid.community_load.synthetic.config import CategoryBounds, CompositionConfig, ScenarioConfig, validate_config

    cfg = ScenarioConfig(name="gis")
    cfg.composition = CompositionConfig(
        total_buildings=7,
        categories={
            "mf_small": CategoryBounds(fixed_count=5, source="resstock"),
            "commercial_private": CategoryBounds(fixed_count=2, source="comstock"),
        },
    )
    validate_config(cfg)  # must not raise


def _write(tmp_path, name, text):
    p = tmp_path / name
    p.write_text(text)
    return p


def test_extends_merges_mappings_and_replaces_scalars(tmp_path):
    _write(tmp_path, "base.yaml", """
scenario: {name: base}
composition:
  total_buildings: 10
  categories:
    a: {min_fraction: 0.0, max_fraction: 1.0, source: resstock}
ensemble: {mode: fixed, max_runs: 50}
""")
    child = _write(tmp_path, "child.yaml", """
extends: base.yaml
scenario: {name: child}
composition:
  total_buildings: 20
  categories:
    a: {max_fraction: 0.6}
    b: {min_fraction: 0.0, max_fraction: 1.0, source: resstock}
""")
    cfg = load_config(child)
    assert cfg.name == "child"
    assert cfg.composition.total_buildings == 20
    assert cfg.composition.categories["a"].max_fraction == 0.6
    assert cfg.composition.categories["a"].source == "resstock"   # inherited key survives
    assert "b" in cfg.composition.categories
    assert cfg.ensemble.max_runs == 50                             # untouched section inherited


def test_extends_chain_and_later_parent_wins(tmp_path):
    _write(tmp_path, "a.yaml", "ensemble: {max_runs: 1, min_runs: 1}\n")
    _write(tmp_path, "b.yaml", "ensemble: {max_runs: 2}\n")
    top = _write(tmp_path, "top.yaml", "extends: [a.yaml, b.yaml]\nensemble: {min_runs: 3}\n")
    cfg = load_config(top)
    assert (cfg.ensemble.min_runs, cfg.ensemble.max_runs) == (3, 2)


def test_extends_cycle_is_rejected(tmp_path):
    _write(tmp_path, "x.yaml", "extends: y.yaml\n")
    y = _write(tmp_path, "y.yaml", "extends: x.yaml\n")
    with pytest.raises(ValueError, match="Circular"):
        load_config(y)


def test_extends_missing_parent_names_the_file(tmp_path):
    child = _write(tmp_path, "c.yaml", "extends: nope.yaml\n")
    with pytest.raises(FileNotFoundError, match="nope.yaml"):
        load_config(child)


def test_scenario_name_given_as_list_becomes_plain_string(tmp_path):
    cfg = load_config(_write(tmp_path, "n.yaml", "scenario:\n  name:\n    - My Scenario\n"))
    assert cfg.name == "My Scenario"


def test_shipped_overlay_inherits_baseline_and_overrides():
    root = Path(__file__).parent.parent / "configs/scenarios"
    base = load_config(root / "dc_multifamily_baseline.yaml")
    mixed = load_config(root / "dc_mixed_adaptive.yaml")
    assert mixed.rng == base.rng and mixed.data == base.data          # inherited
    assert mixed.ensemble.mode == "adaptive" and base.ensemble.mode == "fixed"
    assert {"single_family_detached", "single_family_attached"} <= set(mixed.composition.categories)
    assert mixed.composition.categories["commercial_private"].fixed_count == 4
