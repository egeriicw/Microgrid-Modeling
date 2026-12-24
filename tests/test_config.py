"""Tests for config loading and validation."""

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
    from microgrid.community_load.synthetic.config import CategoryBounds, validate_config

    cfg = ScenarioConfig(name="gis")
    cfg.composition = CompositionConfig(
        total_buildings=7,
        categories={
            "mf_small": CategoryBounds(fixed_count=5, source="resstock"),
            "commercial_private": CategoryBounds(fixed_count=2, source="comstock"),
        },
    )
    validate_config(cfg)  # must not raise


# --- layered configs (`extends`), ported from the methodology-plan branch and hardened -------------------------


def _write(tmp_path, name, text):
    p = tmp_path / name
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)
    return p


def test_extends_merges_mappings_and_replaces_scalars(tmp_path):
    _write(
        tmp_path,
        "base.yaml",
        """
scenario: {name: base}
composition:
  total_buildings: 10
  categories:
    a: {min_fraction: 0.0, max_fraction: 1.0, source: resstock}
ensemble: {mode: fixed, max_runs: 50}
""",
    )
    child = _write(
        tmp_path,
        "child.yaml",
        """
extends: base.yaml
scenario: {name: child}
composition:
  total_buildings: 20
  categories:
    a: {max_fraction: 0.6}
    b: {min_fraction: 0.0, max_fraction: 1.0, source: resstock}
""",
    )
    cfg = load_config(child)
    assert cfg.name == "child"
    assert cfg.composition.total_buildings == 20
    assert cfg.composition.categories["a"].max_fraction == 0.6
    assert cfg.composition.categories["a"].source == "resstock"  # inherited key survives
    assert "b" in cfg.composition.categories
    assert cfg.ensemble.max_runs == 50  # untouched section inherited


def test_extends_chain_and_later_parent_wins(tmp_path):
    _write(tmp_path, "a.yaml", "ensemble: {max_runs: 1, min_runs: 1}\n")
    _write(tmp_path, "b.yaml", "ensemble: {max_runs: 2}\n")
    top = _write(tmp_path, "top.yaml", "extends: [a.yaml, b.yaml]\nensemble: {min_runs: 3}\n")
    cfg = load_config(top)
    assert (cfg.ensemble.min_runs, cfg.ensemble.max_runs) == (3, 2)


def test_extends_grandparent_chain(tmp_path):
    _write(tmp_path, "g.yaml", "ensemble: {max_runs: 7}\nrng: {composition_seed: 5}\n")
    _write(tmp_path, "p.yaml", "extends: g.yaml\nensemble: {max_runs: 8}\n")
    child = _write(tmp_path, "c.yaml", "extends: p.yaml\n")
    cfg = load_config(child)
    assert cfg.ensemble.max_runs == 8 and cfg.rng.composition_seed == 5


def test_extends_diamond_is_not_a_cycle(tmp_path):
    _write(tmp_path, "root.yaml", "ensemble: {max_runs: 4}\n")
    _write(tmp_path, "l.yaml", "extends: root.yaml\n")
    _write(tmp_path, "r.yaml", "extends: root.yaml\n")
    cfg = load_config(_write(tmp_path, "top.yaml", "extends: [l.yaml, r.yaml]\n"))
    assert cfg.ensemble.max_runs == 4


def test_extends_paths_are_relative_to_the_file_that_names_them(tmp_path):
    _write(tmp_path, "shared/base.yaml", "ensemble: {max_runs: 9}\n")
    _write(tmp_path, "shared/mid.yaml", "extends: base.yaml\n")
    child = _write(tmp_path, "scenarios/c.yaml", "extends: ../shared/mid.yaml\n")
    assert load_config(child).ensemble.max_runs == 9


def test_extends_cycle_is_rejected(tmp_path):
    _write(tmp_path, "x.yaml", "extends: y.yaml\n")
    y = _write(tmp_path, "y.yaml", "extends: x.yaml\n")
    with pytest.raises(ValueError, match="Circular"):
        load_config(y)


def test_extends_self_is_a_cycle(tmp_path):
    me = _write(tmp_path, "me.yaml", "extends: me.yaml\n")
    with pytest.raises(ValueError, match="Circular"):
        load_config(me)


def test_extends_missing_parent_names_the_file(tmp_path):
    child = _write(tmp_path, "c.yaml", "extends: nope.yaml\n")
    with pytest.raises(FileNotFoundError, match="nope.yaml"):
        load_config(child)


@pytest.mark.parametrize("value", ["3", "{a: b.yaml}", "[a.yaml, 3]", "''", "null", "[]"])
def test_extends_must_name_files(tmp_path, value):
    child = _write(tmp_path, "c.yaml", f"extends: {value}\n")
    with pytest.raises(ValueError, match="'extends' must be"):
        load_config(child)


def test_unknown_key_in_a_parent_still_fails_loudly(tmp_path):
    _write(tmp_path, "base.yaml", "ensembel: {max_runs: 3}\n")
    child = _write(tmp_path, "c.yaml", "extends: base.yaml\n")
    with pytest.raises(ValueError, match=r"ensembel: unknown key \(did you mean `ensemble`\?\)"):
        load_config(child)


def test_misspelled_key_in_an_overlay_still_fails_loudly(tmp_path):
    _write(tmp_path, "base.yaml", "ensemble: {max_runs: 3}\n")
    child = _write(tmp_path, "c.yaml", "extends: base.yaml\nensemble: {max_run: 4}\n")
    with pytest.raises(ValueError, match="ensemble.max_run: unknown key"):
        load_config(child)


def test_unsupported_key_inherited_from_a_parent_is_refused(tmp_path):
    _write(
        tmp_path,
        "base.yaml",
        "archetype_filters:\n  resstock:\n    sfd: {building_type_heights: [Single-Family Detached], arealimit: 2000}\n",
    )
    child = _write(tmp_path, "c.yaml", "extends: base.yaml\n")
    with pytest.raises(ValueError, match="arealimit: not supported"):
        load_config(child)


def test_duplicate_key_in_a_parent_is_refused(tmp_path):
    _write(tmp_path, "base.yaml", "ensemble: {max_runs: 3}\nensemble: {max_runs: 4}\n")
    child = _write(tmp_path, "c.yaml", "extends: base.yaml\n")
    with pytest.raises(ValueError, match="duplicate key 'ensemble'"):
        load_config(child)


def test_count_rules_apply_to_the_merged_config(tmp_path):
    _write(
        tmp_path,
        "base.yaml",
        "composition:\n  total_buildings: 10\n  categories:\n    a: {fixed_count: 6, source: resstock}\n"
        "    b: {min_fraction: 0.0, max_fraction: 1.0}\n",
    )
    child = _write(tmp_path, "c.yaml", "extends: base.yaml\ncomposition: {total_buildings: 5}\n")
    with pytest.raises(ValueError, match="add up to 6, more than composition.total_buildings"):
        load_config(child)


def test_check_runnable_applies_to_the_merged_config(tmp_path):
    from microgrid.community_load.synthetic.config import check_runnable

    _write(tmp_path, "base.yaml", "ensemble: {max_runs: 3}\n")
    cfg = load_config(_write(tmp_path, "c.yaml", "extends: base.yaml\n"))
    with pytest.raises(ValueError, match="composition.categories is empty"):
        check_runnable(cfg)


def test_a_parent_that_is_not_a_mapping_is_refused(tmp_path):
    _write(tmp_path, "base.yaml", "- just\n- a list\n")
    child = _write(tmp_path, "c.yaml", "extends: base.yaml\n")
    with pytest.raises(ValueError, match="base.yaml"):
        load_config(child)


def test_extends_is_a_file_feature_not_a_dict_key():
    from microgrid.community_load.synthetic.config import config_from_dict

    with pytest.raises(ValueError, match="extends: unknown key"):
        config_from_dict({"extends": "base.yaml"})


def test_scenario_name_given_as_list_becomes_plain_string(tmp_path):
    cfg = load_config(_write(tmp_path, "n.yaml", "scenario:\n  name:\n    - My Scenario\n"))
    assert cfg.name == "My Scenario"


def test_scenario_description_given_as_list_becomes_plain_string(tmp_path):
    cfg = load_config(_write(tmp_path, "d.yaml", "scenario:\n  description:\n    - first part\n    - second\n"))
    assert cfg.description == "first part second"
