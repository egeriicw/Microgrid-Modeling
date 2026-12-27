"""Independent review of S1-8: what scripts/check_hourly_profiles.py prints. DEFECT tests fail until fixed."""

from __future__ import annotations

import re

import numpy as np
import pandas as pd

import scripts.check_hourly_profiles as script


def test_the_largest_difference_is_the_one_that_is_printed(capsys) -> None:
    """DEFECT: 'at most X off' is the miss of the model nearest its own limit, not the largest miss.

    A very large building may be further off, because its limit is wider. In DC the script prints 1.387 kWh for
    commercial electricity while model 79471 is 2.303 off, and the reference page repeats a too small figure (1.42).
    """
    annual = pd.Series([50_000.0, 11_840_769.0], index=["58588", "79471"])
    verdict = script.Verdict()
    script._against_annual(
        "comstock", "hourly_energy.electricity.total", annual.to_numpy() + np.array([1.387, 2.303]), annual, verdict
    )
    line = capsys.readouterr().out
    assert verdict.ok
    found = re.search(r"at most ([\d.]+) off", line)
    assert found is not None and float(found[1]) == 2.303
