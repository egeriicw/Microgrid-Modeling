"""QA (W1-COMPOSE review): engine count rules for fixed counts vs ``total_buildings`` (FR-ENG-2, FR-ENG-3).

The API's composition path refuses fixed counts above the total and all-fixed counts that do not add up to the
total. Before ENG-COUNTS the engine's own parser accepted both and then sampled a neighbourhood of the wrong size
(fixed counts kept as given, ranged categories set to 0, ``total_buildings`` ignored). The engine now refuses both
with the same rule as the API; the former "evidence" test is turned into a check that the sampler is never reached
with such a configuration.
"""

from __future__ import annotations

from typing import Any

import pytest

from microgrid.community_load.synthetic.config import config_from_dict


def _cfg(total: int, categories: dict[str, dict[str, Any]]) -> dict[str, Any]:
    return {
        "scenario": {"name": "qa"},
        "composition": {"total_buildings": total, "categories": categories},
        "ensemble": {"mode": "fixed", "max_runs": 2},
    }


OVER_TOTAL = {
    "a": {"fixed_count": 6, "source": "resstock"},
    "b": {"min_fraction": 0.0, "max_fraction": 1.0, "source": "resstock"},
}
ALL_FIXED_SHORT = {"a": {"fixed_count": 1, "source": "resstock"}, "b": {"fixed_count": 1, "source": "resstock"}}


@pytest.mark.parametrize("categories", [OVER_TOTAL, ALL_FIXED_SHORT], ids=["fixed above total", "all fixed short"])
def test_engine_no_longer_accepts_a_neighbourhood_of_the_wrong_size(categories):
    """Was evidence of the defect (the parser accepted these and sample_composition returned 6 or 2 buildings for a
    total of 4). Now the configuration never reaches the sampler."""
    with pytest.raises(ValueError, match="total_buildings"):
        config_from_dict(_cfg(4, categories), source="<qa>")


def test_engine_refuses_fixed_counts_above_total():
    with pytest.raises(ValueError, match="total_buildings"):
        config_from_dict(_cfg(4, OVER_TOTAL), source="<qa>")


def test_engine_refuses_all_fixed_counts_not_equal_to_total():
    with pytest.raises(ValueError, match="total_buildings"):
        config_from_dict(_cfg(4, ALL_FIXED_SHORT), source="<qa>")
