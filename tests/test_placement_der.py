"""Placed DER assets: rooftop PV sized from footprints, battery peak shaving, sequential Study."""
from __future__ import annotations

import numpy as np
import pandas as pd
import pvlib
import pytest

from microgrid.core.types import LoadResult
from microgrid.der.battery import Battery
from microgrid.der.placement import Placement
from microgrid.der.rooftop_pv import RooftopPV
from microgrid.der.weather import read_amy_weather
from microgrid.geo.types import Neighborhood, Structure, UseClass
from microgrid.study import Study

IDX = pd.date_range("2018-01-01 00:00", periods=8760, freq="h")


@pytest.fixture(scope="module")
def clear_weather() -> pd.DataFrame:
    loc = pvlib.location.Location(38.9, -77.03, tz="Etc/GMT+5")
    cs = loc.get_clearsky(IDX.tz_localize("Etc/GMT+5") + pd.Timedelta(minutes=30))
    return pd.DataFrame({"temp_air": 15.0, "wind_speed": 2.0, "ghi": cs["ghi"].values,
                         "dni": cs["dni"].values, "dhi": cs["dhi"].values}, index=IDX)


def _hood(*footprints: float) -> Neighborhood:
    s = tuple(Structure(f"S{i}", UseClass.RESIDENTIAL_MF, f, (-77.03 + i * 1e-4, 38.9), stories=3)
              for i, f in enumerate(footprints))
    return Neighborhood("t", ((-77.04, 38.89), (-77.02, 38.89), (-77.02, 38.91)), s)


def _flat(v=100.0) -> LoadResult:
    return LoadResult(pd.Series(v, index=IDX), "flat")


# -- placement ------------------------------------------------------------------------------

def test_placement_validation():
    with pytest.raises(ValueError, match="exactly one"):
        Placement("pv")
    with pytest.raises(ValueError, match="exactly one"):
        Placement("pv", structure_id="A", lonlat=(0, 0))
    with pytest.raises(ValueError, match="explicit kw"):
        Placement("pv", lonlat=(-77, 38.9))
    with pytest.raises(ValueError, match="power"):
        Placement("battery", structure_id="A", kw=10)
    with pytest.raises(ValueError, match="positive"):
        Placement("pv", structure_id="A", kw=-1)


# -- weather ----------------------------------------------------------------------------------

def test_read_amy_weather_shifts_hour_ending_to_start(tmp_path):
    cols = ["date_time", "Dry Bulb Temperature [°C]", "Relative Humidity [%]", "Wind Speed [m/s]",
            "Wind Direction [Deg]", "Global Horizontal Radiation [W/m2]",
            "Direct Normal Radiation [W/m2]", "Diffuse Horizontal Radiation [W/m2]"]
    f = tmp_path / "w.csv"
    f.write_text(",".join(cols) + "\n2018-01-01 01:00:00,-8.9,49,3.6,350,0,0,0\n2018-01-01 02:00:00,-8,50,3.6,335,5,1,4\n")
    w = read_amy_weather(f)
    assert w.index[0] == pd.Timestamp("2018-01-01 00:00") and list(w.columns)[:2] == ["temp_air", "wind_speed"]
    with pytest.raises(ValueError, match="missing columns"):
        f.write_text("date_time,x\n2018-01-01 01:00:00,1\n")
        read_amy_weather(f)


# -- PV ----------------------------------------------------------------------------------------

def test_pv_sized_from_footprint_and_generates_only_in_daylight(clear_weather):
    r = RooftopPV([Placement("pv", structure_id="S0")], clear_weather).simulate(_hood(1000.0), _flat())
    assert r.metadata["installed_kw_dc"] == pytest.approx(1000 * 0.25 * 0.20)
    assert (r.net_kw <= 0).all()
    assert r.net_kw[IDX.hour == 0].eq(0).all()                       # midnight
    assert r.net_kw[(IDX.month == 6) & (IDX.hour == 12)].min() < -0.5 * 50
    assert 1200 < r.metadata["specific_yield_kwh_per_kw"] < 2000     # clear-sky bound, DC latitude


def test_pv_explicit_kw_point_placement_and_aggregation(clear_weather):
    n = _hood(1000.0, 500.0)
    pv = RooftopPV([Placement("pv", structure_id="S0", kw=10), Placement("pv", structure_id="S1"),
                    Placement("pv", lonlat=(-77.03, 38.9), kw=5)], clear_weather)
    r = pv.simulate(n, _flat())
    assert r.metadata["sites"]["S0"]["kw_dc"] == 10 and r.metadata["sites"]["S1"]["kw_dc"] == pytest.approx(25)
    assert r.metadata["installed_kw_dc"] == pytest.approx(40)
    assert r.metadata["annual_kwh"] == pytest.approx(sum(v["annual_kwh"] for v in r.metadata["sites"].values()))


def test_pv_errors(clear_weather):
    with pytest.raises(ValueError, match="unknown structure"):
        RooftopPV([Placement("pv", structure_id="nope")], clear_weather).simulate(_hood(100.0), _flat())
    short = LoadResult(pd.Series(1.0, index=IDX[:100]), "x")
    with pytest.raises(ValueError, match="index"):
        RooftopPV([Placement("pv", structure_id="S0")], clear_weather).simulate(_hood(100.0), short)


def test_pv_tilt_matters_in_winter(clear_weather):
    def winter(tilt):
        r = RooftopPV([Placement("pv", structure_id="S0", kw=10)], clear_weather, tilt_deg=tilt).simulate(_hood(1.0), _flat())
        return -r.net_kw[IDX.month.isin([12, 1, 2])].sum()
    assert winter(50) > winter(0)


# -- battery -----------------------------------------------------------------------------------

def _peaky() -> LoadResult:
    h = IDX.hour.to_numpy()
    return LoadResult(pd.Series(50.0 + np.where((h >= 17) & (h <= 20), 50.0, 0.0), index=IDX), "peaky")


def test_battery_shaves_peak_within_power_and_energy_limits():
    n = _hood(100.0)
    big = Battery([Placement("battery", structure_id="S0", kw=40, kwh=400)]).simulate(n, _peaky())
    assert big.metadata["peak_before_kw"] == 100
    assert big.metadata["peak_after_kw"] == pytest.approx(60, abs=0.5)      # limited by 40 kW power
    tiny = Battery([Placement("battery", structure_id="S0", kw=40, kwh=20)]).simulate(n, _peaky())
    assert tiny.metadata["peak_after_kw"] > 85                              # 20 kWh cannot cover a 4 h, 40 kW event
    assert (big.net_kw.abs() <= 40 + 1e-6).all()


def test_battery_never_creates_energy():
    r = Battery([Placement("battery", structure_id="S0", kw=40, kwh=100)], round_trip_efficiency=0.8).simulate(_hood(1.0), _peaky())
    # Net grid energy of the battery over the year must be >= -initial charge: it cannot give more than it took.
    assert r.net_kw.sum() >= -50.0 - 1e-6


def test_battery_errors():
    with pytest.raises(ValueError, match="unknown structure"):
        Battery([Placement("battery", structure_id="zz", kw=1, kwh=1)]).simulate(_hood(1.0), _peaky())
    with pytest.raises(ValueError, match="no battery"):
        Battery([Placement("pv", structure_id="S0", kw=1)]).simulate(_hood(1.0), _peaky())


# -- Study runs models in sequence ---------------------------------------------------------------------

class _Src:
    def profile(self, neighborhood):
        return _peaky()


def test_study_battery_sees_net_load_after_pv(clear_weather):
    n = _hood(1000.0)
    pv = RooftopPV([Placement("pv", structure_id="S0")], clear_weather)
    bat = Battery([Placement("battery", structure_id="S0", kw=40, kwh=400)])
    res = Study(n, _Src(), [pv, bat]).run()
    pv_net = _peaky().profile_kw + res.der[0].net_kw
    assert res.der[1].metadata["peak_before_kw"] == pytest.approx(pv_net.max())
    assert res.net_load_kw.equals(pv_net + res.der[1].net_kw)
    assert res.net_peak_kw <= pv_net.max() + 1e-9
