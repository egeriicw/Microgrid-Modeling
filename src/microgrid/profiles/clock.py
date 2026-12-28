"""Which hours a year of hourly data has, on which clock, and how a file shows that it is on that clock.

NREL's ``AGENT_GUIDE.md`` (in the store, beside the releases) says of all states' files: "15-minute period-ending in
EST". What the files themselves showed (docs/reference/hourly-profiles.md):

  * NREL's stamps mark the END of each 15 minutes: 00:15 on 1 January is the first and 00:00 on the next 1 January the
    last. The four steps stamped 00:15 to 01:00 are therefore the hour that begins at 00:00.
  * The clock is Eastern Standard Time all year. It does not jump in March or November. People's habits do follow the
    clocks on the wall, so from March to November they appear one hour earlier on this clock.
  * A model simulated in another time zone was moved to this clock, so its whole day comes later: an hour for Central.
    The first hours of its 1 January are the last of its 31 December.

A label cannot prove that, so ``minutes_off_est`` reads the clock from the sun: the middle of the daylight in a file is
noon by the sun, and where that falls in Eastern Standard Time follows from the longitude.
"""

from __future__ import annotations

import re
from typing import NamedTuple

import numpy as np

from microgrid.profiles.errors import ProfileError

TIME_CONVENTION = "hour beginning, Eastern Standard Time (UTC-5) all year, no daylight saving"
EST_MERIDIAN = -75.0  # degrees; the sun is highest there at 12:00 EST, averaged over a year
DEGREES_PER_HOUR = 15.0
# A clock that is wrong by a time zone is wrong by an hour or more. The longitude of a commercial model is that of the
# middle of its state, and no county of the 48 states is more than 27.8 minutes from it (El Paso in Texas). So a right
# file is within 30, and one that is an hour off is not.
MAX_MINUTES_OFF = 30.0
# The longitude of a home is that of its own weather station. The 6,006 homes tested so far are at most 0.6 minutes off,
# so this also finds stamps that are one step of 15 minutes off.
MAX_MINUTES_OFF_AT_STATION = 5.0


class State(NamedTuple):
    fips: str
    longitude: float  # about the middle of the state, degrees
    eastern: bool  # whether all of it is on Eastern time


# Without Alaska and Hawaii, which are too wide or too far off to tell a clock from the middle of the state.
STATES = {
    "AL": State("01", -86.8, False),
    "AZ": State("04", -111.7, False),
    "AR": State("05", -92.4, False),
    "CA": State("06", -119.5, False),
    "CO": State("08", -105.5, False),
    "CT": State("09", -72.7, True),
    "DE": State("10", -75.5, True),
    "DC": State("11", -77.0, True),
    "FL": State("12", -82.5, False),
    "GA": State("13", -83.4, True),
    "ID": State("16", -114.6, False),
    "IL": State("17", -89.2, False),
    "IN": State("18", -86.3, False),
    "IA": State("19", -93.5, False),
    "KS": State("20", -98.4, False),
    "KY": State("21", -85.3, False),
    "LA": State("22", -92.0, False),
    "ME": State("23", -69.2, True),
    "MD": State("24", -76.8, True),
    "MA": State("25", -71.8, True),
    "MI": State("26", -84.7, False),
    "MN": State("27", -94.3, False),
    "MS": State("28", -89.7, False),
    "MO": State("29", -92.5, False),
    "MT": State("30", -109.6, False),
    "NE": State("31", -99.8, False),
    "NV": State("32", -116.6, False),
    "NH": State("33", -71.6, True),
    "NJ": State("34", -74.7, True),
    "NM": State("35", -106.1, False),
    "NY": State("36", -75.5, True),
    "NC": State("37", -79.4, True),
    "ND": State("38", -100.5, False),
    "OH": State("39", -82.8, True),
    "OK": State("40", -97.5, False),
    "OR": State("41", -120.6, False),
    "PA": State("42", -77.8, True),
    "RI": State("44", -71.5, True),
    "SC": State("45", -80.9, True),
    "SD": State("46", -100.2, False),
    "TN": State("47", -86.3, False),
    "TX": State("48", -99.3, False),
    "UT": State("49", -111.7, False),
    "VT": State("50", -72.7, True),
    "VA": State("51", -78.8, True),
    "WA": State("53", -120.4, False),
    "WV": State("54", -80.6, True),
    "WI": State("55", -89.8, False),
    "WY": State("56", -107.6, False),
}
# Counties on Central time in the states that are partly on Eastern time: the last three digits of the county code. From
# the county midpoints of the census gazetteer of 2020 on the OpenStreetMap time zone map (package timezonefinder
# 9.2.0), with the hours each zone kept in January 2018. Where a line cuts a county, its midpoint decides.
CENTRAL_COUNTIES = {
    "FL": frozenset("005 013 033 059 063 091 113 131 133".split()),
    "IN": frozenset("051 073 089 091 111 123 127 129 147 149 163 173".split()),
    "KY": frozenset(
        (
            "001 003 007 009 027 031 033 035 039 047 053 055 057 059 061 075 083 085 087 091 099 101 105 107 139 "
            "141 143 145 149 157 169 171 177 183 207 213 219 221 225 227 233"
        ).split()
    ),
    "MI": frozenset("043 053 071 109".split()),
    "TN": frozenset(
        (
            "003 005 007 015 017 021 023 027 031 033 035 037 039 041 043 045 047 049 051 053 055 061 069 071 075 "
            "077 079 081 083 085 087 095 097 099 101 103 109 111 113 115 117 119 125 127 131 133 135 137 141 147 "
            "149 153 157 159 161 165 167 169 175 177 181 183 185 187 189"
        ).split()
    ),
}
_BY_FIPS = {s.fips: code for code, s in STATES.items()}


def state_of_county(gisjoin: str) -> str | None:
    """The two-letter code of the state of a county given as NREL does (``G3900350``), or None if it is not known."""
    match = re.fullmatch(r"G(\d{2})0\d{4}", gisjoin)
    return _BY_FIPS.get(match[1]) if match else None


def simulated_in_eastern_time(gisjoin: str) -> bool | None:
    """Whether a county, given as NREL does, is on Eastern time. None if the county's state is not known."""
    state = state_of_county(gisjoin)
    if state is None:
        return None
    if state in CENTRAL_COUNTIES:
        return gisjoin[4:7] not in CENTRAL_COUNTIES[state]
    return STATES[state].eastern


def weather_year(weather: str) -> int:
    match = re.fullmatch(r"amy(\d{4})", weather)
    if match is None:
        raise ProfileError(f"weather {weather!r} is not one actual year, so its hours have no dates")
    return int(match[1])


def hour_starts(year: int) -> np.ndarray:
    """The start of every hour of the year, on a clock without daylight saving."""
    return np.arange(f"{year}-01-01T00", f"{year + 1}-01-01T00", dtype="datetime64[h]").astype("datetime64[ms]")


def solar_noon(daylight: np.ndarray, steps_per_hour: int) -> float | None:
    """The hour of the day, averaged over the year, at which the middle of the daylight falls on the file's clock.

    ``daylight``: true or false for each step of the year. None if it does not look like daylight: too few days with a
    clear beginning and end, a middle that wanders, or days that are not longer in June than in December (a timer).
    """
    steps = 24 * steps_per_hour
    # Cut the year into days in the dark, not at midnight: on a clock such as UTC the daylight runs past midnight.
    turn = np.exp(2j * np.pi * (np.arange(steps) + 0.5) / steps)
    center = np.angle(turn @ daylight.reshape(-1, steps).mean(axis=0)) / (2 * np.pi) * steps
    first = round(float(center) - steps / 2) % steps
    days = np.roll(daylight, -first).reshape(-1, steps)
    middles, lengths = np.full(len(days), np.nan), np.full(len(days), np.nan)
    for i, day in enumerate(days):
        edges = np.flatnonzero(np.diff(np.concatenate(([0], day.astype(np.int8), [0]))))
        begins, ends = edges[::2], edges[1::2]
        if not len(begins) or len(day) == day.sum():
            continue
        longest = int(np.argmax(ends - begins))
        middles[i] = (begins[longest] + ends[longest]) / 2 * 24 / steps
        lengths[i] = (ends[longest] - begins[longest]) * 24 / steps
    if np.isfinite(middles).sum() < 300:
        return None
    low, high = np.nanpercentile(middles, [25, 75])
    winter, summer = lengths[np.r_[:31, -31:0]], lengths[151:212]
    if high - low > 0.75 or np.isnan(winter).all() or np.isnan(summer).all():
        return None
    if np.nanmean(summer) - np.nanmean(winter) < 2:
        return None
    # Half a step later: whether it is light is decided at the end of each step, not in its middle. Measured on DC's
    # homes, this puts noon within half a minute of where it should be.
    return float((np.nanmean(middles) + (first + 0.5) / steps_per_hour) % 24)


def minutes_off_est(noon: float, longitude: float) -> float:
    """How much later noon by the sun comes in the file than it would in Eastern Standard Time at that longitude."""
    hours = noon - (12 - (longitude - EST_MERIDIAN) / DEGREES_PER_HOUR)
    return ((hours + 12) % 24 - 12) * 60
