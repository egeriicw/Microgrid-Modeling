"""QA (independent): cash-flow arithmetic by hand, and cases where a wrong number would mislead. Illustrative inputs."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from microgrid.der.base import DERResult
from microgrid.economics import Costs, Finance, Tariff, evaluate_der, irr, npv, payback_years

IDX = pd.date_range("2018-01-01", periods=8760, freq="h")


def flat(kw):
    return pd.Series(float(kw), index=IDX)


def battery(net=0.0):
    return DERResult("b", flat(net), {"kind": "battery", "kw": 2.0, "kwh": 10.0, "perfect_foresight": True})


def test_cash_flow_conventions_by_hand():
    """Capital in year 0; year 1 undegraded and unescalated; year t discounted by (1 + r)^t."""
    ev = evaluate_der(
        flat(10),
        flat(9),
        [battery(-1)],
        Tariff(0.1, fixed_monthly=50),
        Costs(0, 200, 100, om_per_year=76),
        Finance(0.08, 3, tariff_escalation=0.03, om_escalation=0.02, degradation=0.01, upfront_incentive=700),
    )
    want = [-1500.0]
    for k in range(3):
        want.append(876 * (1.03 * 0.99) ** k - 76 * 1.02**k)
    assert list(ev.cash_flows) == pytest.approx(want)
    assert ev.npv == pytest.approx(want[0] + want[1] / 1.08 + want[2] / 1.08**2 + want[3] / 1.08**3)
    assert ev.payback_years == pytest.approx(1 + (1500 - want[1]) / want[2])
    assert any("upper bound" in n for n in ev.notes)


def test_npv_at_zero_and_one_hundred_percent():
    cf = np.array([-10.0, 8.0, 8.0])
    assert npv(0.0, cf) == 6.0
    assert npv(1.0, cf) == -10 + 4 + 2


def test_project_that_never_pays_back_says_so():
    ev = evaluate_der(flat(10), flat(11), [battery(1)], Tariff(0.1), Costs(0, 100), Finance(0.05, 5))
    assert ev.annual_savings_year1 == pytest.approx(-876)
    assert ev.payback_years is None and ev.irr is None and ev.npv < -1000


def test_no_payback_is_claimed_for_a_free_asset_that_only_loses_money():
    """A rebate that covers the whole cost gives year 0 = $0; a yearly loss afterwards must not read '0.0 years'."""
    assert payback_years(np.array([0.0, -100.0, -100.0])) is None


@pytest.mark.parametrize("function", [irr, payback_years])
def test_non_finite_cash_flows_are_refused_not_reported_as_never(function):
    """`None` means 'no such rate' or 'never pays back'; bad input must not produce the same answer (`npv` refuses)."""
    with pytest.raises(ValueError):
        function(np.array([-1.0, np.nan, 3.0]))


def test_savings_without_any_der_results_are_refused():
    """With an empty list the saving is reported at zero capital cost and without the perfect-foresight note."""
    with pytest.raises(ValueError):
        evaluate_der(flat(10), flat(8), [], Tariff(0.1), Costs(1000, 500), Finance(0.05))
