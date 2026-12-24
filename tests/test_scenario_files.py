"""The shipped scenario files (configs/scenarios/, the owner's files) under this trunk's strict loader.

``dc_mixed_adaptive.yaml`` (an overlay on the baseline) was edited, by lead decision under the owner's delegation,
so that it loads: ``arealimit`` became ``max_sqft``, ``garage: false`` became ``require_no_garage: true``, and the
never-applied ``heatpump``, ``electric_vehicle`` and ``solar_pv`` keys were removed.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from microgrid.community_load.synthetic.config import check_runnable, load_config

SCENARIOS = Path(__file__).parent.parent / "configs" / "scenarios"


@pytest.mark.parametrize(
    "name", ["dc_multifamily_baseline.yaml", "dc_multifamily_diverse.yaml", "dc_mixed_adaptive.yaml"]
)
def test_shipped_scenarios_load_and_are_runnable(name):
    check_runnable(load_config(SCENARIOS / name))


def test_baseline_states_copy_mode():
    assert load_config(SCENARIOS / "dc_multifamily_baseline.yaml").multifamily.mode == "copy"


def test_mixed_adaptive_loads_and_inherits_the_baseline():
    """Lead decision (owner's delegation): the file was edited so this loader accepts it with the meaning the
    source branch gives it in code (arealimit -> max_sqft, garage: false -> require_no_garage: true, the three
    adoption keys removed)."""
    base = load_config(SCENARIOS / "dc_multifamily_baseline.yaml")
    mixed = load_config(SCENARIOS / "dc_mixed_adaptive.yaml")
    check_runnable(mixed)
    assert mixed.rng == base.rng and mixed.data == base.data  # inherited
    assert mixed.ensemble.mode == "adaptive" and base.ensemble.mode == "fixed"
    assert (mixed.ensemble.min_runs, mixed.ensemble.max_runs) == (50, 300)
    assert {"single_family_detached", "single_family_attached"} <= set(mixed.composition.categories)
    assert mixed.composition.categories["commercial_private"].fixed_count == 4
    assert mixed.composition.categories["mf_small"].min_fraction == 0.10
    assert mixed.composition.categories["mf_small"].max_fraction == base.composition.categories["mf_small"].max_fraction
    assert mixed.perturbation.enabled is True
    assert mixed.name == "DC Mixed Use, Adaptive"
    for name in ("single_family_detached", "single_family_attached"):
        f = mixed.archetype_filters.resstock[name]
        assert f.max_sqft == 2000 and f.require_no_garage is True


def test_no_shipped_file_names_the_removed_baseline_2():
    for f in SCENARIOS.glob("*.yaml"):
        assert "baseline_2" not in f.read_text(), f
