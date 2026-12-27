"""Which hours a year of hourly data has, and on which clock.

What the DC files showed (measured 2026-12-27, docs/reference/hourly-profiles.md):

  * NREL's stamps mark the END of each 15 minutes: 00:15 on 1 January is the first and 00:00 on the next 1 January the
    last. The four steps stamped 00:15 to 01:00 are therefore the hour that begins at 00:00.
  * The clock is Eastern Standard Time all year. It does not jump in March or November. People's habits do follow the
    clocks on the wall, so from March to November they appear one hour earlier on this clock.
"""

from __future__ import annotations

import re

import numpy as np

from microgrid.profiles.errors import ProfileError

TIME_CONVENTION = "hour beginning, Eastern Standard Time (UTC-5) all year, no daylight saving"
# States that lie wholly in the Eastern time zone. For others nobody has checked yet whether NREL's stamps are in
# Eastern or in local time, so they are refused.
EASTERN_STATES = frozenset("CT DC DE GA MA MD ME NC NH NJ NY OH PA RI SC VA VT WV".split())


def weather_year(weather: str) -> int:
    match = re.fullmatch(r"amy(\d{4})", weather)
    if match is None:
        raise ProfileError(f"weather {weather!r} is not one actual year, so its hours have no dates")
    return int(match[1])


def hour_starts(year: int) -> np.ndarray:
    """The start of every hour of the year, on a clock without daylight saving."""
    return np.arange(f"{year}-01-01T00", f"{year + 1}-01-01T00", dtype="datetime64[h]").astype("datetime64[ms]")


def check_state(state: str) -> None:
    if state not in EASTERN_STATES:
        raise ProfileError(
            f"the time zone of NREL's time stamps has not been checked for {state}; known: "
            f"{' '.join(sorted(EASTERN_STATES))}. Check it before adding the state to EASTERN_STATES"
        )
