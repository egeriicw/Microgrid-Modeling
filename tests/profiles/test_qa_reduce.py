"""Independent review of S1-8: the reduction to hours, on made-up files."""

from __future__ import annotations

import numpy as np
import pytest

from microgrid.mapping.shipped import load_shipped_profile, shipped_profiles
from microgrid.profiles import ProfileError
from microgrid.profiles.reduce import HourlyReducer, annual_fields
from tests.profiles import helpers as h

H = "hourly_energy."


def reduced(path, df, product: str = "resstock"):
    units = h.dictionary(product)
    reducer = HourlyReducer(product, h.RELEASE[product], "amy2018", "DC", units)
    return reducer(h.write(path / "7-0.parquet", df), "7").to_pandas(ignore_metadata=True).set_index("hour_beginning")


@pytest.mark.parametrize("product", ["resstock", "comstock"])
@pytest.mark.parametrize(
    ("stamp", "hour"),
    [
        ("2018-01-01T00:15", "2018-01-01T00"),
        ("2018-01-01T01:00", "2018-01-01T00"),
        ("2018-01-01T01:15", "2018-01-01T01"),
        ("2018-03-11T02:15", "2018-03-11T02"),  # the hour that clocks on the wall skip
        ("2018-07-04T00:00", "2018-07-03T23"),  # midnight belongs to the day that ends
        ("2018-11-04T01:30", "2018-11-04T01"),
        ("2019-01-01T00:00", "2018-12-31T23"),
    ],
)
def test_a_pulse_lands_in_the_hour_its_stamp_ends_in(tmp_path, product, stamp, hour) -> None:
    df = h.frame(product)
    use = h.column(product, "electricity", "heating")
    total, net = (h.column(product, "electricity", u) for u in ("total", "net"))
    at = df["timestamp"] == np.datetime64(stamp)
    assert at.sum() == 1
    for c in (use, total, net):
        df.loc[at, c] += np.float32(64)
    out = reduced(tmp_path, df, product)
    biggest = out[H + "electricity.heating"]
    assert biggest.idxmax() == np.datetime64(hour) and (biggest > 32).sum() == 1


@pytest.mark.parametrize("product", ["resstock", "comstock"])
def test_the_source_columns_are_those_of_the_annual_mapping_written_out(product) -> None:
    """Written out by hand from NREL's dictionary, so a change of the mapping profile shows here."""
    fields = annual_fields(product, h.RELEASE[product], "amy2018")

    def uses(concept: str) -> set[str]:
        return {f.split(".")[2] for f in fields[f"annual_energy.{concept}"]}

    res = product == "resstock"
    assert uses("electricity.heating") == ({"heating", "heating_hp_bkup"} if res else {"heating"})
    assert uses("natural_gas.heating") == ({"heating", "heating_hp_bkup"} if res else {"heating"})
    assert uses("electricity.cooling") == {"cooling"}
    for fuel in ("electricity", "natural_gas"):
        assert uses(f"{fuel}.water_heating") == ({"hot_water"} if res else {"water_systems"})
    assert len(shipped_profiles()) >= 2 and all(load_shipped_profile(n) for n in shipped_profiles())


def test_solar_never_reaches_total_or_other_uses(tmp_path) -> None:
    df = h.frame("resstock")
    pv, net, total = (h.column("resstock", "electricity", u) for u in ("pv", "net", "total"))
    before = reduced(tmp_path, df)
    df[pv] = np.float32(-3)
    df[net] = (df[total].astype(float) - 3).astype(np.float32)
    after = reduced(tmp_path, df)
    for use in ("total", "other_uses", "heating", "cooling", "water_heating"):
        np.testing.assert_array_equal(before[f"{H}electricity.{use}"], after[f"{H}electricity.{use}"])
    np.testing.assert_allclose(after[H + "electricity.pv"], -12)
    np.testing.assert_allclose(after[H + "electricity.net"], after[H + "electricity.total"] - 12, atol=1e-4)
    assert (after[H + "electricity.net"] < 0).any()


def test_a_very_large_building_keeps_its_hours_to_a_millionth(tmp_path) -> None:
    df = h.frame("comstock")
    for c in df.columns[2:]:
        df[c] = (df[c].astype(float) * 1500).astype(np.float32)  # hours of thousands of kWh, as DC's largest
    total = h.column("comstock", "electricity", "total")
    out = reduced(tmp_path, df, "comstock")
    exact = df[total].to_numpy(float).reshape(-1, 4).sum(axis=1)
    assert exact.max() > 6000
    np.testing.assert_allclose(out[H + "electricity.total"], exact, rtol=1.2e-7)
    parts = sum(out[f"{H}electricity.{u}"].astype(float) for u in ("heating", "cooling", "water_heating", "other_uses"))
    np.testing.assert_allclose(parts, exact, rtol=3e-7)


@pytest.mark.parametrize("state", ["IL", "KY", "IN", "MI", "TN", "FL", "CO", "ZZ"])
def test_states_not_wholly_on_eastern_time_are_refused(state) -> None:
    with pytest.raises(ProfileError, match="has not been checked"):
        HourlyReducer("comstock", "2025_release_3", "amy2018", state, h.dictionary("comstock"))


def test_a_refrigerator_trace_as_large_as_ohios_does_not_cost_the_home(tmp_path) -> None:
    """DEFECT: homes are refused for a trace that changes nothing that is kept.

    ResStock model 524116 (Cuyahoga County) has 52 steps of refrigerator use below zero, 0.192 kWh in the year. The
    refrigerator is no column of its own here, and the home's total stays above zero in every hour. Two of a sample of
    508 homes of that county are refused so; the county can then never be complete.
    """
    df = h.frame("resstock")
    fridge, total, net, pv = (h.column("resstock", "electricity", u) for u in ("refrigerator", "total", "net", "pv"))
    old = df.loc[1000:1051, fridge].astype(float)
    df.loc[1000:1051, fridge] = np.float32(-0.0037)
    df.loc[1000:1051, total] = (df.loc[1000:1051, total].astype(float) - old - 0.0037).round(5).astype(np.float32)
    df[net] = df[total] + df[pv]
    out = reduced(tmp_path, df)
    np.testing.assert_allclose(
        out[H + "electricity.total"], df[total].to_numpy(float).reshape(-1, 4).sum(axis=1), rtol=1e-6
    )
