"""Statistical review of S1-5: does a range mean what a reader will take it to mean? Synthetic data only."""

from __future__ import annotations

import numpy as np
import pytest

from microgrid.stock.summary import summarize
from tests.stock.helpers import ELEC, figure, stock


def _sample(rng, n, sigma):
    """``n`` independent models of one stock with skewed electricity use. The true mean is 1000 kWh."""
    kwh = 1000 * np.exp(rng.normal(-(sigma**2) / 2, sigma, n))
    return stock({"model_id": [str(i) for i in range(n)], "weight": 1.0, ELEC: kwh})


def test_the_range_of_a_mean_holds_the_truth_about_as_often_as_it_says():
    """Nominal 90%. Moderate skew and 100 models: 88 to 89% is expected of this method; 80 to 96% allows for chance."""
    rng = np.random.default_rng(11)
    held = 0
    for _ in range(200):
        row = figure(summarize(_sample(rng, 100, 0.7), measures=[ELEC], resamples=300), "mean", ELEC)
        held += row["low"] <= 1000 <= row["high"]
    assert 0.80 <= held / 200 <= 0.96


def test_the_range_narrows_with_the_square_root_of_the_number_of_models():
    rng = np.random.default_rng(12)

    def width(n):
        rows = [figure(summarize(_sample(rng, n, 0.7), measures=[ELEC]), "mean", ELEC) for _ in range(8)]
        return np.mean([r["high"] - r["low"] for r in rows])

    assert width(100) / width(400) == pytest.approx(2, rel=0.15)


def test_effective_models_of_a_mean_shows_when_few_models_carry_its_denominator():
    """One model holds half of the building count and almost no electricity. It moves the mean per building by a third
    and more, but the figure is reported as resting on about 100 models, because only the top of the division is
    looked at. In the real tables: DC warehouses, 37 for electricity against 7 for the count they are divided by.
    """
    rows = [{"model_id": str(i), "weight": 1.0, ELEC: 1000.0} for i in range(100)]
    rows.append({"model_id": "heavy", "weight": 100.0, ELEC: 0.01})
    summary = summarize(stock(rows), measures=[ELEC])
    mean, count = figure(summary, "mean", ELEC), figure(summary, "count")
    assert count["effective_models"] == pytest.approx(200**2 / (100**2 + 100))  # about 4
    assert (mean["high"] - mean["low"]) / mean["value"] > 0.5  # the range does show it
    assert mean["effective_models"] < 30
