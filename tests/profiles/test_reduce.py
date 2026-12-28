"""From one 15-minute file to hourly energy (S1-8)."""

from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest

from microgrid.datasets.oedi import select
from microgrid.profiles import ClockError, ProfileError, hour_starts
from microgrid.profiles.clock import STATES, solar_noon
from microgrid.profiles.places import Place, read_places
from microgrid.profiles.reduce import HourlyReducer, read_units, rounding_allowance
from tests.profiles import helpers as h

H = "hourly_energy."
PRODUCTS = ("resstock", "comstock")


def reducer(product: str, units: dict[str, str] | None = None) -> HourlyReducer:
    units = h.dictionary(product) if units is None else units
    return HourlyReducer(product, h.RELEASE[product], "amy2018", "DC", units)


def run(tmp_path, df: pd.DataFrame, product: str = "resstock", model: str = "7", **kw) -> pd.DataFrame:
    path = h.write(tmp_path / "7-0.parquet", df)
    return reducer(product, **kw)(path, model).to_pandas(ignore_metadata=True)


def by_hour(df: pd.DataFrame, *columns: str) -> np.ndarray:
    return df[list(columns)].to_numpy(float).sum(axis=1).reshape(8760, 4).sum(axis=1)


def test_columns_kept_per_product(tmp_path) -> None:
    electricity = ["total", "heating", "cooling", "water_heating", "other_uses", "net", "pv"]
    gas = ["total", "heating", "water_heating", "other_uses"]
    both = [f"{H}electricity.{u}" for u in electricity] + [f"{H}natural_gas.{u}" for u in gas]
    both += [H + "fuel_oil.total", H + "propane.total"]
    district = [H + "district_heating.total", H + "district_cooling.total"]
    keys = ["model_id", "hour_beginning"]
    assert list(run(tmp_path, h.frame("resstock"))) == keys + both
    assert list(run(tmp_path, h.frame("comstock"), "comstock")) == keys + both + district


def test_hour_0_is_the_four_stamps_from_0015_to_0100(tmp_path) -> None:
    df = h.frame("resstock")
    c = h.column("resstock", "natural_gas", "total")
    uses = [h.column("resstock", "natural_gas", u) for u in h.RES_USES["natural_gas"]]
    df[[c, *uses]] = np.float32(0)
    heating = h.column("resstock", "natural_gas", "heating")
    df.loc[[0, 3], [c, heating]] = np.float32(1)  # stamped 00:15 and 01:00
    df.loc[4, [c, heating]] = np.float32(10)  # stamped 01:15
    df.loc[h.STEPS - 1, [c, heating]] = np.float32(100)  # stamped 00:00 on 1 January 2019
    out = run(tmp_path, df).set_index("hour_beginning")[H + "natural_gas.total"]
    assert out["2018-01-01 00:00"] == 2 and out["2018-01-01 01:00"] == 10 and out["2018-12-31 23:00"] == 100
    assert out.sum() == 112


@pytest.mark.parametrize("product", PRODUCTS)
def test_every_hour_of_the_year_once_and_the_model_id_as_text(tmp_path, product) -> None:
    out = run(tmp_path, h.frame(product), product)
    assert out["hour_beginning"].tolist() == list(pd.date_range("2018-01-01", periods=8760, freq="h"))
    assert set(out["model_id"]) == {"7"}
    assert all(out[c].dtype == np.float32 for c in out.columns[2:])


@pytest.mark.parametrize("product", PRODUCTS)
def test_totals_and_end_uses_are_the_sums_of_the_source(tmp_path, product) -> None:
    df = h.frame(product)
    out = run(tmp_path, df, product)
    for fuel in h.USES[product]:
        np.testing.assert_allclose(out[f"{H}{fuel}.total"], by_hour(df, h.column(product, fuel, "total")), rtol=1e-6)
    water = "hot_water" if product == "resstock" else "water_systems"
    np.testing.assert_allclose(
        out[H + "electricity.water_heating"], by_hour(df, h.column(product, "electricity", water)), rtol=1e-6
    )
    np.testing.assert_allclose(
        out[H + "electricity.cooling"], by_hour(df, h.column(product, "electricity", "cooling")), rtol=1e-6
    )


def test_heating_includes_heat_pump_backup_but_no_fans(tmp_path) -> None:
    df = h.frame("resstock")
    out = run(tmp_path, df)
    for fuel in ("electricity", "natural_gas"):
        parts = [h.column("resstock", fuel, u) for u in ("heating", "heating_hp_bkup")]
        np.testing.assert_allclose(out[f"{H}{fuel}.heating"], by_hour(df, *parts), rtol=1e-6)


@pytest.mark.parametrize("product", PRODUCTS)
def test_the_named_end_uses_and_the_rest_add_up_to_the_total(tmp_path, product) -> None:
    out = run(tmp_path, h.frame(product), product).astype({"model_id": object})
    for fuel, uses in (
        ("electricity", ["heating", "cooling", "water_heating"]),
        ("natural_gas", ["heating", "water_heating"]),
    ):
        parts = out[[f"{H}{fuel}.{u}" for u in [*uses, "other_uses"]]].to_numpy(float).sum(axis=1)
        np.testing.assert_allclose(parts, out[f"{H}{fuel}.total"], atol=2e-4)
        assert (out[f"{H}{fuel}.other_uses"] >= 0).all()


def test_solar_is_kept_apart_from_consumption(tmp_path) -> None:
    out = run(tmp_path, h.frame("resstock"))
    assert (out[H + "electricity.pv"] <= 0).all() and out[H + "electricity.pv"].sum() < 0
    np.testing.assert_allclose(
        out[H + "electricity.net"], out[H + "electricity.total"] + out[H + "electricity.pv"], atol=2e-4
    )


def test_rounding_never_leaves_a_negative_rest(tmp_path) -> None:
    df = h.frame("resstock")
    uses = [h.column("resstock", "natural_gas", u) for u in h.RES_USES["natural_gas"]]
    df[uses] = np.float32(0)
    df[h.column("resstock", "natural_gas", "heating")] = np.float32(0.00002)
    df[h.column("resstock", "natural_gas", "total")] = np.float32(0.00001)  # one rounding step below its only part
    out = run(tmp_path, df)
    assert (out[H + "natural_gas.other_uses"] == 0).all()


def _gas(heating: float, water: float, total: float) -> pd.DataFrame:
    """A commercial building whose gas is nothing but these, in kWh, in each of the four steps of one hour."""
    df = h.frame("comstock")
    use = {u: h.column("comstock", "natural_gas", u) for u in (*h.COM_USES["natural_gas"], "total")}
    df[list(use.values())] = np.float32(0)
    for name, value in (("heating", heating), ("water_systems", water), ("total", total)):
        df.loc[20:23, use[name]] = np.float32(value)
    return df


GAS_COLUMNS = 4  # three end uses and the total
HALF_STEPS = 4 * GAS_COLUMNS * 0.5e-5  # kWh in an hour, for NREL's rounding to 0.00001 kWh


@pytest.mark.parametrize("off", [0.00003, -0.00003])
def test_end_uses_just_over_the_rounding_of_the_source_are_refused(tmp_path, off) -> None:
    """In a building of ordinary size the allowance for 32-bit numbers is next to nothing: 0.00012 kWh is too much where
    NREL's rounding explains 0.00008, although the hour's gas is 4 kWh."""
    assert HALF_STEPS < 4 * abs(off) < 1.6 * HALF_STEPS
    run(tmp_path, _gas(0.75, 0.25, 1.0), "comstock")
    with pytest.raises(ProfileError, match="do not add up"):
        run(tmp_path, _gas(0.75, 0.25, 1.0 + off), "comstock")


def test_a_very_large_building_is_allowed_the_rounding_of_32_bit_numbers_and_no_more(tmp_path) -> None:
    """602 kWh in each step. 32-bit numbers of that size are 0.00006 kWh apart."""
    allowed = HALF_STEPS + GAS_COLUMNS * 2.0**-24 * 4 * 602
    step = float(np.spacing(np.float32(602)))
    inside = int(allowed / 4 / step)
    assert inside >= 1
    run(tmp_path, _gas(594.0, 8.0, 602.0 + inside * step), "comstock")
    with pytest.raises(ProfileError, match="do not add up"):
        run(tmp_path, _gas(594.0, 8.0, 602.0 + (inside + 1) * step), "comstock")


def test_the_allowance_for_rounding_grows_with_size_and_columns() -> None:
    size = np.array([0.0, 1000.0])
    np.testing.assert_allclose(rounding_allowance(4, 3, size), [6e-5, 6e-5 + 3 * 2.0**-24 * 1000], rtol=1e-12)
    assert rounding_allowance(4, 12, np.array([1e4]))[0] < 1e4 * 1e-6  # under a millionth, also with many columns


# --- units ---


@pytest.mark.parametrize(("unit", "factor"), [("kwh", 1.0), ("kWh", 1.0), ("kbtu", 0.2930710702)])
def test_comstock_units_come_from_the_dictionary(tmp_path, unit, factor) -> None:
    df = h.frame("comstock")
    out = run(tmp_path, df, "comstock", units=h.dictionary("comstock", unit))
    expected = by_hour(df, h.column("comstock", "electricity", "total")) * factor
    np.testing.assert_allclose(out[H + "electricity.total"], expected, rtol=1e-6)


def test_resstock_units_come_from_the_column_name(tmp_path) -> None:
    df = h.frame("resstock").rename(columns=lambda c: c.replace("consumption..kwh", "consumption..kbtu"))
    out = run(tmp_path, df, units={})
    expected = df["out.electricity.total.energy_consumption..kbtu"].to_numpy(float).reshape(8760, 4).sum(axis=1)
    np.testing.assert_allclose(out[H + "electricity.total"], expected * 0.2930710702, rtol=1e-6)


def test_the_dictionary_is_read_with_its_very_long_cells(tmp_path) -> None:
    path = tmp_path / "data_dictionary.tsv"
    head = "field_name\tfield_location\tunits\tfield_description\n"
    path.write_text(head + f'a\tx\tkWh\t"open {"y" * 200_000}\nb\tx\tn/a\tz\nc\tx\tkBtu\tz\na\ty\tkwh\tz\n')
    assert read_units(path) == {"a": "kWh", "c": "kBtu"}
    path.write_text(head + "a\tx\tkWh\t\na\ty\tkBtu\t\n")
    with pytest.raises(ProfileError, match="two units"):
        read_units(path)
    path.write_text("name\n1\n")
    with pytest.raises(ProfileError, match="cannot read"):
        read_units(path)


def test_a_column_without_a_stated_unit_is_refused(tmp_path) -> None:
    with pytest.raises(ProfileError, match="unit"):
        run(tmp_path, h.frame("comstock"), "comstock", units={})


def test_an_unknown_unit_is_refused(tmp_path) -> None:
    with pytest.raises(ProfileError, match="furlong"):
        run(tmp_path, h.frame("comstock"), "comstock", units=h.dictionary("comstock", "furlong"))


def test_a_name_and_a_dictionary_that_disagree_are_refused(tmp_path) -> None:
    with pytest.raises(ProfileError, match="kbtu"):
        run(tmp_path, h.frame("resstock"), units=h.dictionary("resstock", "kbtu"))


# --- files that are not what they should be ---


def _set(row: int, use: str, value: float, fuel: str = "electricity"):
    c = h.column("resstock", fuel, use)
    return lambda df: df.assign(**{c: df[c].where(df.index != row, np.float32(value))})


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda df: df.assign(**{"timestamp": h.stamps("2018-01-01T00:00")}), "start"),
        (lambda df: df.assign(**{"timestamp": h.stamps("2017-01-01T00:15")}), "2018"),
        (lambda df: df.drop(index=100), "35,039"),
        (lambda df: df.assign(timestamp=df["timestamp"].where(df.index != 9, df["timestamp"][8])), "time"),
        (lambda df: df.assign(**{"timestamp": df["timestamp"].dt.tz_localize("UTC")}), "time zone"),
        (lambda df: df.assign(**{"bldg_id": np.uint32(8)}), "model"),
        (lambda df: df.drop(columns="timestamp"), "timestamp"),
        (lambda df: df.drop(columns=h.column("resstock", "electricity", "heating_hp_bkup")), "hp_bkup"),
        (lambda df: df.drop(columns=h.column("resstock", "propane", "total")), "propane"),
        (lambda df: df.assign(**{"out.hydrogen.total.energy_consumption..kwh": np.float32(1)}), "hydrogen"),
        (lambda df: df.assign(**{"out.electricity.sauna.energy_consumption..kwh": np.float32(0)}), "sauna"),
        (_set(5, "heating", np.nan), "missing"),
        (_set(5, "total", np.inf), "missing"),
        (_set(5, "cooling", -1.5), "negative"),
        (_set(5, "pv", 1.0), "positive"),
        (_set(5, "net", 9.0), "net"),
        (_set(5, "total", 50.0), "add up"),
        (_set(5, "total", 0.0, "propane"), "add up"),
    ],
)
def test_an_odd_file_is_refused_with_the_reason(tmp_path, change, message) -> None:
    with pytest.raises(ProfileError, match=message):
        run(tmp_path, change(h.frame("resstock")))


def _tiny_negative(use: str, value: float) -> pd.DataFrame:
    """No cooling and no refrigerator all year, but for a hair below zero in the hour that begins at 05:00."""
    df = h.frame("resstock")
    total = h.column("resstock", "electricity", "total")
    for u in ("cooling", "refrigerator"):
        c = h.column("resstock", "electricity", u)
        df[total] = (df[total].astype(float) - df[c]).round(5).astype(np.float32)
        df[c] = np.float32(0)
    c = h.column("resstock", "electricity", use)
    df.loc[20:23, c] = np.float32(value)
    df.loc[20:23, total] = (df.loc[20:23, total].astype(float) + value).round(5).astype(np.float32)
    df[h.column("resstock", "electricity", "net")] = df[total] + df[h.column("resstock", "electricity", "pv")]
    return df


@pytest.mark.parametrize("use", ["cooling", "refrigerator"])
def test_a_trace_of_negative_consumption_becomes_zero_and_is_noted(tmp_path, use) -> None:
    df = _tiny_negative(use, -0.0015)
    table = reducer("resstock")(h.write(tmp_path / "7-0.parquet", df), "7")
    out = table.to_pandas(ignore_metadata=True)
    assert (out[H + "electricity.cooling"] == 0).all() and (out[H + "electricity.other_uses"] >= 0).all()
    np.testing.assert_allclose(
        out[H + "electricity.total"], by_hour(df, h.column("resstock", "electricity", "total")), rtol=1e-6
    )
    note = table.schema.metadata[b"note"].decode()
    assert use in note and "4 steps" in note and "0.006" in note


def test_an_ordinary_file_has_no_note(tmp_path) -> None:
    table = reducer("resstock")(h.write(tmp_path / "7-0.parquet", h.frame("resstock")), "7")
    assert b"note" not in table.schema.metadata


@pytest.mark.parametrize("use", ["cooling", "refrigerator"])
def test_only_more_than_1_kwh_a_year_of_negative_consumption_is_refused(tmp_path, use) -> None:
    run(tmp_path, _tiny_negative(use, -0.249))  # 0.996 kWh in the year
    with pytest.raises(ProfileError, match=rf"{use}.* 1\.0040 kWh in the year"):
        run(tmp_path, _tiny_negative(use, -0.251))


def test_the_limit_for_negative_consumption_can_be_set(tmp_path) -> None:
    path = h.write(tmp_path / "7-0.parquet", _tiny_negative("cooling", -0.03))  # 0.12 kWh in the year
    args = ("resstock", h.RELEASE["resstock"], "amy2018", "DC", h.dictionary("resstock"))
    with pytest.raises(ProfileError, match="0.1 kWh a year"):
        HourlyReducer(*args, negative_kwh=0.1)(path, "7")
    assert HourlyReducer(*args, negative_kwh=0.1).settings == {"negative_kwh_allowed": 0.1}
    assert HourlyReducer(*args).settings == {"negative_kwh_allowed": 1.0}
    for bad in (-1, float("nan"), float("inf")):
        with pytest.raises(ProfileError, match="limit"):
            HourlyReducer(*args, negative_kwh=bad)


def test_what_was_zeroed_is_recorded_in_figures(tmp_path) -> None:
    table = reducer("resstock")(h.write(tmp_path / "7-0.parquet", _tiny_negative("cooling", -0.03)), "7")
    details = json.loads(table.schema.metadata[b"details"])
    column = h.column("resstock", "electricity", "cooling")
    assert details["negative_kwh"] == {column: pytest.approx(0.12, abs=1e-6)}
    assert details["zeroed_kwh"][H + "electricity.cooling"] == pytest.approx(0.12, abs=1e-6)
    assert H + "electricity.total" not in details["zeroed_kwh"]


def test_a_trace_that_takes_the_total_below_zero_is_stored_as_zero_not_refused(tmp_path) -> None:
    df = _tiny_negative("cooling", -0.03)
    electric = [h.column("resstock", "electricity", u) for u in [*h.RES_USES["electricity"], "total", "net", "pv"]]
    df.loc[20:23, electric] = np.float32(0)
    for u in ("cooling", "total", "net"):
        df.loc[20:23, h.column("resstock", "electricity", u)] = np.float32(-0.03)
    table = reducer("resstock")(h.write(tmp_path / "7-0.parquet", df), "7")
    row = table.to_pandas(ignore_metadata=True).iloc[5]
    assert row[H + "electricity.total"] == row[H + "electricity.cooling"] == row[H + "electricity.other_uses"] == 0
    zeroed = json.loads(table.schema.metadata[b"details"])["zeroed_kwh"]
    assert zeroed[H + "electricity.total"] == pytest.approx(0.12, abs=1e-6)


# --- the clock, read from the daylight in the file ---


def _with_daylight(product: str, noon: float) -> pd.DataFrame:
    df, light = h.frame(product), h.daylight(noon)
    if product == "resstock":
        sun = "out.weather.direct_normal_solar_radiation..watt_per_m2"
        return df.assign(**{sun: light.astype(np.float32), sun.replace("direct_normal", "diffuse"): np.float32(0)})
    lights = h.column(product, "electricity", "exterior_lighting")
    change = np.where(light, 0, 0.5).round(5) - df[lights]
    for u in ("exterior_lighting", "total", "net", "purchased"):
        c = h.column(product, "electricity", u)
        df[c] = (df[c].astype(float) + change).round(5).astype(np.float32)
    return df


def _off(tmp_path, product: str, noon: float, longitude: float | None) -> float | None:
    places = {"7": Place({}, longitude)}
    r = HourlyReducer(product, h.RELEASE[product], "amy2018", "IL", h.dictionary(product), places=places)
    metadata = r(h.write(tmp_path / "7-0.parquet", _with_daylight(product, noon)), "7").schema.metadata
    return json.loads(metadata.get(b"details", b"{}")).get("minutes_off_est")


@pytest.mark.parametrize("product", PRODUCTS)
def test_a_central_model_on_eastern_standard_time_is_accepted_and_the_evidence_kept(tmp_path, product) -> None:
    assert _off(tmp_path, product, 12.95, -89.25) == pytest.approx(0, abs=2)


@pytest.mark.parametrize("product", PRODUCTS)
@pytest.mark.parametrize("noon", [11.95, 17.95, 13.95])  # Central, UTC, daylight time
def test_a_file_on_another_clock_is_refused_with_the_evidence(tmp_path, product, noon) -> None:
    with pytest.raises(ClockError, match=r"not in Eastern Standard Time.*daylight falls at \d\d:\d\d.*would be 12:5\d"):
        _off(tmp_path, product, noon, -89.25)


@pytest.mark.parametrize("quarter", [0.25, -0.25])
def test_a_home_a_quarter_of_an_hour_off_is_refused_and_a_commercial_model_cannot_be(tmp_path, quarter) -> None:
    """The longitude of a home is that of its weather station; of a commercial model, the middle of its state."""
    with pytest.raises(ClockError, match="5 minutes are allowed"):
        _off(tmp_path, "resstock", 12.95 + quarter, -89.25)
    assert abs(_off(tmp_path, "comstock", 12.95 + quarter, -89.25) or 0) == pytest.approx(15, abs=2)


@pytest.mark.parametrize("off", [32.2, -32.2])
def test_a_commercial_model_more_than_half_an_hour_off_is_refused(tmp_path, off) -> None:
    with pytest.raises(ClockError, match="30 minutes are allowed"):
        _off(tmp_path, "comstock", 12.95 + off / 60, -89.25)


def test_a_clock_that_the_file_does_not_show_is_not_claimed_to_be_tested(tmp_path) -> None:
    assert _off(tmp_path, "resstock", 12.0, None) is None
    timer = np.tile(np.arange(96) // 4 % 24 >= 7, 365) & np.tile(np.arange(96) // 4 < 17, 365)
    assert solar_noon(timer, 4) is None  # lights on a timer: the same all year
    assert solar_noon(np.ones(h.STEPS, bool), 4) is None
    assert solar_noon(np.random.default_rng(0).random(h.STEPS) < 0.5, 4) is None


def test_a_model_that_the_annual_table_does_not_have_is_refused(tmp_path) -> None:
    r = HourlyReducer("resstock", "2025_release_1", "amy2018", "DC", h.dictionary("resstock"), places={})
    with pytest.raises(ProfileError, match="annual table does not have model 7"):
        r(h.write(tmp_path / "7-0.parquet", h.frame("resstock")), "7")


def test_places_come_from_the_as_simulated_fields_and_must_be_unambiguous(tmp_path) -> None:
    sel = select("comstock", "2025_release_3", "amy2018", "DC")
    h.put_annual(tmp_path, "comstock", "DC", (7, 12))
    places = read_places(sel, tmp_path)
    assert set(places) == {"7", "12"} and places["7"].longitude == STATES["IL"].longitude
    assert places["7"].facts["as_simulated_nhgis_county_gisjoin"] == "G1700310"
    file = next((tmp_path / "oedi").rglob("*G1100030*.parquet"))
    h.write(file, pd.read_parquet(file).assign(**{"in.as_simulated_nhgis_county_gisjoin": "G5100130"}))
    with pytest.raises(ProfileError, match="two places"):
        read_places(sel, tmp_path)


def test_the_file_states_its_units_and_clock(tmp_path) -> None:
    table = reducer("resstock")(h.write(tmp_path / "7-0.parquet", h.frame("resstock")), "7")
    assert table.schema.field(H + "electricity.total").metadata == {b"unit": b"kWh"}
    assert b"Eastern Standard Time" in table.schema.metadata[b"time_convention"]
    assert b"beginning" in table.schema.metadata[b"time_convention"]


def test_leap_years_have_8784_hours() -> None:
    assert len(hour_starts(2018)) == 8760 and len(hour_starts(2012)) == 8784
