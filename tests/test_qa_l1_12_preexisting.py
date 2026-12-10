"""QA L1-1/L1-2b review: two claims about PRE-EXISTING behaviour, and the fixed-mode convergence contract end to end.

(a) category order is part of the sampling: a snapshot replayed with its categories in another order gives other
    numbers. Pinned as a characterisation (it passes today); the risk is a storage layer that reorders keys.
(b) ``run_scenario(ScenarioConfig)`` does not re-validate, so the count rule is not enforced on that path.
"""

from __future__ import annotations

import copy

import pytest

from microgrid.community_load.synthetic import run
from microgrid.community_load.synthetic.config import CategoryBounds, config_from_dict
from microgrid.community_load.synthetic.results import SCHEMA_VERSION
from tests.test_run_facade import build_tiny_config


def _peaks(result) -> list[float]:
    return [round(float(m["peak_kw"]), 9) for m in result.metrics]


def test_category_order_changes_the_numbers_characterisation(synthetic_dataset):
    """Same seeds, same categories, reversed key order -> different sampled neighbourhoods. This is why the
    stored snapshot must keep its key order (sa.JSON on PostgreSQL is `json`, which keeps it; JSONB would not)."""
    cfg = build_tiny_config(synthetic_dataset)
    cfg["composition"]["categories"] = {
        "mf_small": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
        "mf_mid": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
    }
    reordered = copy.deepcopy(cfg)
    reordered["composition"]["categories"] = dict(reversed(list(cfg["composition"]["categories"].items())))
    assert _peaks(run.run_scenario(cfg)) != _peaks(run.run_scenario(reordered))


def test_prebuilt_scenarioconfig_with_fixed_counts_over_total_is_refused(synthetic_dataset):
    """Claim (b). A ScenarioConfig built in code skips validate_config; the count rule should still hold.
    Expected to FAIL on the current code (pre-existing; no repository caller uses this path with a bad config)."""
    cfg = config_from_dict(build_tiny_config(synthetic_dataset), source="<qa>")
    cfg.composition.categories = {
        "mf_small": CategoryBounds(fixed_count=6, source="resstock"),
        "mf_mid": CategoryBounds(min_fraction=0.0, max_fraction=1.0, source="resstock"),
    }
    with pytest.raises(ValueError, match="add up to 6"):
        run.run_scenario(cfg)


def test_fixed_run_reports_not_checked_everywhere(synthetic_dataset):
    events = []
    result = run.run_scenario(build_tiny_config(synthetic_dataset), progress=events.append)
    doc = result.to_dict()
    assert result.converged is None and result.ensemble.converged is None
    assert doc["converged"] is None and doc["convergence"]["converged"] is None
    assert doc["schema_version"] == SCHEMA_VERSION == "1.2" and doc["results"]["schema_version"] == "1.2"
    assert all(e.converged is None for e in events)
    assert "converged" not in events[-1].message.lower()


@pytest.mark.parametrize("eps,expected", [(0.5, True), (1e-12, False)], ids=["stops", "runs out"])
def test_adaptive_run_is_still_true_or_false(synthetic_dataset, eps, expected):
    cfg = build_tiny_config(synthetic_dataset)
    cfg["ensemble"] = {"mode": "adaptive", "max_runs": 8, "min_runs": 3, "check_every": 1}
    cfg["convergence"] = {"rule": "legacy_window", "lookback_window": 2, "min_stable_window": 2, "epsilon": eps}
    doc = run.run_scenario(cfg).to_dict()
    assert doc["converged"] is expected and doc["convergence"]["converged"] is expected
