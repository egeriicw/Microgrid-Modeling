"""Second review of S1-8's fixes, on made-up files. Tests marked DEFECT in their docstring fail until fixed."""

from __future__ import annotations

import json

import numpy as np
import pytest

from microgrid.profiles import ProfileError, load_profiles, load_weighted_total
from microgrid.profiles.clock import EST_MERIDIAN, MAX_MINUTES_OFF, STATES, minutes_off_est, solar_noon
from microgrid.profiles.reduce import HourlyReducer
from tests.profiles import helpers as h
from tests.profiles.test_store import IDS, TOTAL, root, store  # noqa: F401  (fixtures)

H = "hourly_energy."
# How many minutes the counties farthest from the middle of their state are from it by the sun (census gazetteer of
# 2020, county midpoints): El Paso in Texas, then Montana, Michigan and Oklahoma.
FARTHEST_COUNTY = {"TX": 27.8, "MT": 23.5, "MI": 20.4, "OK": 20.1}


def noon_at(longitude: float) -> float:
    return 12 - (longitude - EST_MERIDIAN) / 15


@pytest.mark.parametrize("state", sorted(FARTHEST_COUNTY))
def test_a_clock_wrong_by_one_hour_is_refused_wherever_in_the_state_the_model_was_simulated(state) -> None:
    """DEFECT for Texas: 27.8 minutes later by the sun and one hour early on the clock is 32.2, less than the 35 allowed.
    A limit of 30 would do for every state. No file stored so far is affected.
    """
    off = FARTHEST_COUNTY[state]
    assert off < MAX_MINUTES_OFF and 60 - off > MAX_MINUTES_OFF


def test_the_noon_of_the_states_is_where_their_longitude_puts_it() -> None:
    assert minutes_off_est(noon_at(STATES["OH"].longitude), STATES["OH"].longitude) == pytest.approx(0)
    assert minutes_off_est(noon_at(-81.7) + 23, -81.7) == pytest.approx(-60)  # over midnight


@pytest.mark.parametrize("steps", [1, -1, 4, -4, 20, -20])
def test_the_clock_read_from_the_sun_moves_with_the_file(steps) -> None:
    light = h.daylight(noon_at(-81.7))
    before, after = solar_noon(light, 4), solar_noon(np.roll(light, steps), 4)
    assert before is not None and after is not None
    assert (after - before) * 60 == pytest.approx(15 * steps, abs=1)


def _reduce(tmp_path, change, limit: float = 1.0):
    df = h.frame("resstock")
    change(df)
    reducer = HourlyReducer("resstock", "2025_release_1", "amy2018", "OH", h.dictionary("resstock"), negative_kwh=limit)
    return reducer(h.write(tmp_path / "7-0.parquet", df), "7")


def _shift(df, use: str, rows: slice, by: float) -> None:
    c = h.column("resstock", "electricity", use)
    values = df[c].to_numpy(np.float64).copy()
    values[rows] += by
    df[c] = values.round(5).astype(np.float32)


def test_a_total_that_lacks_what_was_below_zero_is_still_refused(tmp_path) -> None:
    """The sum is checked against NREL's total before zeros are put in, so a clipped total does not add up."""

    def clipped(df) -> None:
        _shift(df, "refrigerator", slice(40, 44), -0.21)  # below zero, but the total was left as it was

    with pytest.raises(ProfileError, match="do not add up"):
        _reduce(tmp_path, clipped)


def test_net_is_checked_against_the_total_as_published(tmp_path) -> None:
    with pytest.raises(ProfileError, match="net electricity is not the total plus pv"):
        _reduce(tmp_path, lambda df: _shift(df, "net", slice(40, 44), 0.01))


def test_a_refrigerator_like_those_refused_in_cuyahoga_costs_nothing_at_a_limit_of_2_kwh(tmp_path) -> None:
    """1.4 kWh below zero in winter, while other uses run: refused at 1 kWh, stored without any change at 2."""

    def cold(df) -> None:
        now = df[h.column("resstock", "electricity", "refrigerator")].to_numpy(np.float64)[:700]
        for use in ("refrigerator", "total", "net"):
            c = h.column("resstock", "electricity", use)
            values = df[c].to_numpy(np.float64).copy()
            values[:700] -= now + 0.002
            df[c] = values.round(5).astype(np.float32)

    with pytest.raises(ProfileError, match="refrigerator.*700 steps, 1.4000 kWh"):
        _reduce(tmp_path, cold)
    details = json.loads(_reduce(tmp_path, cold, limit=2).schema.metadata[b"details"])
    assert list(details["negative_kwh"].values()) == [pytest.approx(1.4, abs=1e-3)] and details["zeroed_kwh"] == {}


def test_a_weighted_total_is_added_up_in_64_bits(root) -> None:  # noqa: F811
    weights = {"7": 16_777_217.0, "12": 1e-3, "103": 0.0}
    got = load_weighted_total(weights, "comstock", "DC", root, columns=[TOTAL])
    many = load_profiles(list(weights), "comstock", "DC", root, columns=[TOTAL]).values[TOTAL].astype(np.float64)
    np.testing.assert_allclose(got.data[TOTAL], np.array(list(weights.values())) @ many, rtol=1e-14)
    assert (got.models, got.weight) == (3, sum(weights.values()))


def test_a_weighted_total_names_every_model_that_is_missing(root) -> None:  # noqa: F811
    with pytest.raises(ProfileError, match="for model 999, 1000;"):
        load_weighted_total(dict.fromkeys(["7", "999", "1000"], 1.0), "resstock", "DC", root)
    with pytest.raises(ProfileError, match="empty"):
        load_weighted_total({}, "resstock", "DC", root)
    assert len(IDS) == 3
