"""QA (independent): bills checked against a plain-Python calculator written from the stated rules only.

All rates are random or illustrative; none is a real tariff.
"""

from __future__ import annotations

import datetime as dt
from collections import defaultdict

import numpy as np
import pandas as pd
import pytest

from microgrid.economics import Tariff, TouPeriod, compute_bill


def own_bill(stamps, kw, tariff, hours):
    """{(year, month): (energy $, demand $, fixed $)} with stdlib arithmetic; reads only the tariff's fields."""
    energy, peak = defaultdict(float), defaultdict(float)
    for ts, x in zip(stamps, kw, strict=True):
        rate = tariff.energy_rate
        for p in tariff.tou:
            if (
                ts.hour in p.hours
                and (p.months is None or ts.month in p.months)
                and not (p.weekdays_only and dt.date(ts.year, ts.month, ts.day).isoweekday() > 5)
            ):
                rate = p.rate
                break
        key = (ts.year, ts.month)
        sell = rate if tariff.export_rate is None else tariff.export_rate
        energy[key] += x * hours * (rate if x > 0 else sell)
        peak[key] = max(peak[key], x, 0.0)
    return {k: (energy[k], peak[k] * tariff.demand_rate, tariff.fixed_monthly) for k in energy}


def random_tariff(rng):
    tou = []
    for _ in range(rng.integers(0, 4)):
        start, length = int(rng.integers(0, 24)), int(rng.integers(1, 12))  # often wraps midnight
        months = None if rng.random() < 0.5 else tuple(int(m) for m in rng.choice(range(1, 13), 5, replace=False))
        hours = tuple((start + k) % 24 for k in range(length))
        tou.append(TouPeriod(float(rng.uniform(0, 0.5)), hours, months, bool(rng.random() < 0.5)))
    return Tariff(
        float(rng.uniform(0, 0.3)),
        float(rng.choice([0.0, rng.uniform(1, 25)])),
        float(rng.choice([0.0, rng.uniform(1, 90)])),
        None if rng.random() < 0.4 else float(rng.uniform(0, 0.4)),
        tuple(tou),
    )


@pytest.mark.parametrize("seed", range(24))
def test_bill_matches_an_independent_calculator(seed):
    rng = np.random.default_rng(seed)
    step, n_per_day = (("h", 24), ("15min", 96))[seed % 2]
    start = ["2016-01-01", "2018-01-01", "2019-11-17", "2020-02-27"][seed // 2 % 4]
    days = [366, 45, 500, 3][int(rng.integers(0, 4))]
    idx = pd.date_range(start, periods=days * n_per_day, freq=step)
    load = pd.Series(rng.normal(20, 35, len(idx)), index=idx)
    tariff = random_tariff(rng)
    got = compute_bill(load, tariff)
    want = own_bill(idx.to_pydatetime(), load.tolist(), tariff, 24 / n_per_day)
    assert [(p.year, p.month) for p in got.monthly.index] == sorted(want)
    np.testing.assert_allclose(
        got.monthly[["energy", "demand", "fixed"]].to_numpy(), [want[k] for k in sorted(want)], rtol=1e-10, atol=1e-8
    )
    assert got.total == pytest.approx(sum(sum(v) for v in want.values()))


def test_month_with_exports_only_has_no_demand_charge_and_a_negative_energy_line():
    idx = pd.date_range("2018-04-01", periods=720, freq="h")
    b = compute_bill(pd.Series(-3.0, index=idx), Tariff(0.2, demand_rate=10, fixed_monthly=7, export_rate=0.05))
    assert b.demand == 0 and b.energy == pytest.approx(-3 * 720 * 0.05) and b.fixed == 7


def test_single_charge_tariffs():
    idx = pd.date_range("2018-04-01", periods=720 * 4, freq="15min")
    load = pd.Series(2.0, index=idx)
    load.iloc[5] = 9.0
    assert compute_bill(load, Tariff(0.0, demand_rate=4.0)).total == pytest.approx(36.0)
    assert compute_bill(load, Tariff(0.0, fixed_monthly=12.0)).total == 12.0
    assert compute_bill(load, Tariff(0.0)).total == 0.0


def test_dst_shaped_gap_and_repeat_are_refused():
    idx = pd.date_range("2018-03-11", periods=24, freq="h")
    with pytest.raises(ValueError, match="regular"):
        compute_bill(pd.Series(1.0, index=idx.delete(2)), Tariff(0.1))
    with pytest.raises(ValueError, match="increasing"):
        compute_bill(pd.Series(1.0, index=idx.insert(2, idx[1])), Tariff(0.1))


@pytest.mark.parametrize("field, value", [("hours", (16.5,)), ("months", (6.5,))])
def test_tou_window_that_can_never_match_is_refused(field, value):
    """A fractional hour or month passes the range check, matches no stamp, and bills at the base rate silently."""
    kwargs = {"rate": 0.5, "hours": (16,), field: value}
    with pytest.raises((ValueError, TypeError)):
        Tariff(0.1, tou=(TouPeriod(**kwargs),))
