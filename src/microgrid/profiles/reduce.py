"""Reduce one of NREL's 15-minute files to hourly energy by fuel and main end use (S1-8).

Columns are named ``hourly_energy.<fuel>.<end_use>`` and mean the same as ``annual_energy.<fuel>.<end_use>``: which
source columns make up each is read from the shipped mapping profile for the annual table, not written down again here.
So heating includes heat pump backup and leaves out fans and pumps, as there. ``other_uses`` is new: the fuel's total
minus the end uses that are kept. The ontology's ``hourly_energy`` family defines every column and gives its unit
(``concepts.py``); a column that is not in it is refused.

A file that is not what it should be raises ProfileError: a time step missing or doubled, an energy column the profile
does not know, a missing value, more than a trace of negative consumption, or end uses that do not add up to the total
within the source's rounding. A file whose daylight shows that it is on another clock raises ClockError.
"""

from __future__ import annotations

import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from types import MappingProxyType
from typing import Any

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from microgrid.mapping import MappingError, MappingProfile
from microgrid.mapping.shipped import load_shipped_profile, shipped_profiles
from microgrid.mapping.units import conversion_factor
from microgrid.profiles.clock import (
    MAX_MINUTES_OFF,
    MAX_MINUTES_OFF_AT_STATION,
    TIME_CONVENTION,
    hour_starts,
    minutes_off_est,
    solar_noon,
    weather_year,
)
from microgrid.profiles.concepts import check_columns, energy_unit
from microgrid.profiles.errors import ClockError, ProfileError
from microgrid.profiles.places import FIELDS, LONGITUDE_FIELD, Place

HOURLY, ANNUAL = "hourly_energy.", "annual_energy."
MODEL, HOUR = "model_id", "hour_beginning"
OTHER_USES = "other_uses"
# Fuel -> what is kept besides the total. Order of the columns in the store.
SPLIT = {"electricity": ("heating", "cooling", "water_heating"), "natural_gas": ("heating", "water_heating")}
SOLAR = {"electricity": ("net", "pv")}
FUELS = ("electricity", "natural_gas", "fuel_oil", "propane", "district_heating", "district_cooling")
# Fuels of the annual tables that the time series do not have. ComStock's "other fuel" is zero in every DC row.
NOT_IN_SERIES = ("other", "all_fuels")
NOT_END_USES = ("total", "net", "pv", "purchased", "generators")

HALF_STEP = 0.5e-5  # NREL rounds every 15-minute value to 0.00001 kWh
# A few files dip below zero where they should show nothing: a refrigerator in a freezing home, a cooling plant that is
# off. An hour of a kept column that comes out below zero is stored as zero, and the manifest records how much that was.
# A model is refused if the dips of any one source column add up to more than this in the year. For comparison: NREL
# rounds its annual figures to 0.29 kWh or more, and an ordinary home uses thousands.
NEGATIVE_KWH = 1.0
# Columns that show when it is light, by product: the sun itself, or outdoor lights that a sensor switches off.
SUNLIGHT = ("out.weather.diffuse_solar_radiation", "out.weather.direct_normal_solar_radiation")
OUTDOOR_LIGHTS = "out.electricity.exterior_lighting.energy_consumption"
# What a file may hold, read from its footer before any row is. NREL's have 35,040 rows and unpack to some 20 MB.
MAX_STEPS_PER_HOUR = 60
MAX_BYTES = 512 << 20
FLOAT32 = 2.0**-24  # largest relative rounding of a 32-bit number
_UNITS = {u.lower(): u for u in ("kWh", "MWh", "kBtu", "MMBtu", "therm")}
_ENERGY = ".energy_consumption"


@dataclass(frozen=True)
class Column:
    """A source column in the file and what to multiply it by to get the unit of the store."""

    name: str
    factor: float


@cache  # reading the profile and the ontology takes most of a second
def annual_fields(product: str, release: str, weather: str) -> Mapping[str, tuple[str, ...]]:
    """Annual energy concept -> the fields of NREL's annual table that make it up, from the shipped mapping profile."""
    wanted = {"product": product, "release": release, "weather": weather}
    found = [p for n in shipped_profiles() if dict((p := load_shipped_profile(n)).source) == wanted]
    if len(found) != 1:
        raise ProfileError(f"{len(found)} shipped mapping profiles are for {wanted}; exactly one is needed")
    profile: MappingProfile = found[0]
    fields: dict[str, tuple[str, ...]] = {
        c: (f,) for p in profile.patterns for f, (c, _, _) in p.targets if c.startswith(ANNUAL)
    }
    fields |= {r.concept: r.inputs for r in profile.rules if r.concept.startswith(ANNUAL) and r.inputs}
    return MappingProxyType(fields)


def kept_columns(product: str, release: str, weather: str) -> tuple[str, ...]:
    """The hourly columns kept for a product, in the order of the store."""
    fuels = _fuels(annual_fields(product, release, weather))
    columns = tuple(c for fuel in fuels for c in _kept(fuel))
    rests = {f"{HOURLY}{f}.{OTHER_USES}": tuple(f"{HOURLY}{f}.{u}" for u in SPLIT[f]) for f in fuels if f in SPLIT}
    check_columns(columns, rests, product)
    return columns


def _fuels(fields: Mapping[str, tuple[str, ...]]) -> list[str]:
    fuels = {c.split(".")[1] for c in fields} - set(NOT_IN_SERIES)
    if fuels - set(FUELS):
        raise ProfileError(f"no hourly columns are defined for {sorted(fuels - set(FUELS))}")
    return [f for f in FUELS if f in fuels]


def _kept(fuel: str) -> list[str]:
    uses = ["total", *SPLIT.get(fuel, ()), *([OTHER_USES] if fuel in SPLIT else []), *SOLAR.get(fuel, ())]
    return [f"{HOURLY}{fuel}.{u}" for u in uses]


def read_units(path: Path) -> dict[str, str]:
    """Field name -> unit from a release's ``data_dictionary.tsv``.

    Split by hand: ResStock's has a cell of 213,000 characters, more than Python's csv module takes.
    """
    units: dict[str, str] = {}
    try:
        head, *rows = [line.split("\t") for line in path.read_text(encoding="utf-8-sig").splitlines()]
        name_at, unit_at = head.index("field_name"), head.index("units")
        for row in rows:
            name, unit = row[name_at], row[unit_at]
            if unit and unit != "n/a" and units.setdefault(name, unit).lower() != unit.lower():
                raise ProfileError(f"{path} gives {name} two units: {units[name]} and {unit}")
    except ProfileError:
        raise
    except (OSError, ValueError, IndexError) as exc:
        raise ProfileError(f"cannot read the column dictionary {path}: {type(exc).__name__} {exc}") from exc
    return units


def _stem(name: str) -> str:
    """A column's name without the unit at its end (``..kwh``). ComStock's time series leave the unit out."""
    return name.partition("..")[0]


class HourlyReducer:
    """Turns the files of one product and state into hourly tables. Can be called from several threads."""

    def __init__(
        self,
        product: str,
        release: str,
        weather: str,
        state: str,
        units: Mapping[str, str],
        *,
        negative_kwh: float = NEGATIVE_KWH,
        places: Mapping[str, Place] | None = None,
    ) -> None:
        """``units`` is the release's dictionary (``read_units``). ``negative_kwh``: the most that negative consumption
        may add up to in a year in one source column. ``places``: where each model was simulated (``read_places``);
        with it every file's clock is read from the daylight in it, without it that is not tested.
        """
        if not math.isfinite(negative_kwh) or negative_kwh < 0:
            raise ProfileError(f"the limit for negative consumption must be zero or more kWh, not {negative_kwh}")
        self._negative_kwh, self._places = float(negative_kwh), places
        self._fields = annual_fields(product, release, weather)
        self._minutes_allowed = MAX_MINUTES_OFF_AT_STATION if LONGITUDE_FIELD in FIELDS[product] else MAX_MINUTES_OFF
        self._fuels = _fuels(self._fields)
        self._known = {_stem(f): c for c, fs in self._fields.items() for f in fs}
        self._units: dict[str, str] = {}
        for name, unit in units.items():
            if name.partition("..")[0].endswith(_ENERGY):
                self._units[_stem(name)] = unit
        self._hours = hour_starts(weather_year(weather))
        self._columns = kept_columns(product, release, weather)
        stored = {c: energy_unit(c, product) for c in self._columns}
        if len(set(stored.values())) != 1:
            raise ProfileError(f"the hourly columns must all have one unit, not {stored}")
        self._unit = next(iter(stored.values()))
        labels = {"product": product, "release": release, "weather": weather, "state": state}
        self._schema = pa.schema(
            [
                pa.field(MODEL, pa.string(), nullable=False),
                pa.field(HOUR, pa.timestamp("ms"), nullable=False),
                *(pa.field(c, pa.float32(), nullable=False, metadata={"unit": self._unit}) for c in self._columns),
            ],
            metadata={**labels, "time_convention": TIME_CONVENTION},
        )

    @property
    def settings(self) -> dict[str, float]:
        """What the manifest should record with the result."""
        return {"negative_kwh_allowed": self._negative_kwh}

    def __call__(self, path: Path, model_id: str) -> pa.Table:
        """One row per hour. The schema metadata may have a ``note`` in words and ``details`` as JSON:

        * ``negative_kwh``: source column -> what its steps below zero add up to in the year
        * ``zeroed_kwh``: column of the store -> how much its year is higher because hours below zero became zero
        * ``minutes_off_est``: how far noon by the sun is from where Eastern Standard Time puts it; absent if the file
          does not show it
        """
        with pq.ParquetFile(path) as file:
            self._check_size(file, path.name)
            names = file.schema_arrow.names
            absent = [n for n in ("bldg_id", "timestamp") if n not in names]
            if absent:
                raise ProfileError(f"{path.name} has no column {absent}")
            columns = self._source_columns(names)
            self._check_types(
                file.schema_arrow, path.name, {"bldg_id", "timestamp", *(c.name for c in columns.values())}
            )
            table = file.read(["bldg_id", "timestamp", *(c.name for c in columns.values())])
        if pc.unique(table["bldg_id"]).to_pylist() != [int(model_id)]:
            raise ProfileError(f"{path.name} holds rows of another model than {model_id}")
        steps = self._steps_per_hour(table["timestamp"], path.name)
        off = self._minutes_off(path, names, steps, model_id)
        traces: list[_Trace] = []
        energy = {stem: _hourly(table[c.name], c, steps, path.name, traces) for stem, c in columns.items()}
        over = [t.text for t in traces if t.kwh > self._negative_kwh]
        if over:
            raise ProfileError(
                f"{path.name}: negative consumption, more than the {self._negative_kwh:g} kWh a year allowed in one "
                f"column: {'; '.join(over)}"
            )
        out: dict[str, np.ndarray] = {}
        zeroed: dict[str, float] = {}
        for fuel in self._fuels:
            fuel_out, fuel_zeroed = self._reduce_fuel(fuel, energy, steps, path.name)
            out |= fuel_out
            if any(self._known[_stem(t.column)].split(".")[1] == fuel for t in traces):  # else it is only rounding
                zeroed |= {c: round(z, 6) for c, z in fuel_zeroed.items() if round(z, 6) > 0}
        ids = pa.array([model_id] * len(self._hours), pa.string())
        arrays = [ids, pa.array(self._hours), *(pa.array(out[c], pa.float32()) for c in self._columns)]
        out_table = pa.Table.from_arrays(arrays, schema=self._schema)
        metadata = dict(self._schema.metadata or {})
        details: dict[str, Any] = {} if off is None else {"minutes_off_est": round(off, 1)}
        if traces:
            words = "; ".join(t.text for t in traces)
            note = f"traces of negative consumption, stored as zero where an hour is negative: {words}"
            metadata[b"note"] = note.encode()
            details |= {"negative_kwh": {t.column: round(t.kwh, 6) for t in traces}, "zeroed_kwh": zeroed}
        if details:
            metadata[b"details"] = json.dumps(details).encode()
        return out_table.replace_schema_metadata(metadata)

    def _check_size(self, file: pq.ParquetFile, name: str) -> None:
        """Refuse a file that would fill the memory. A small file can unpack to any size."""
        about = file.metadata
        rows, most = about.num_rows, len(self._hours) * MAX_STEPS_PER_HOUR
        if rows > most:
            raise ProfileError(f"{name} has {rows:,} rows; more than {most:,} for a year are not read")
        size = sum(about.row_group(i).total_byte_size for i in range(about.num_row_groups))
        if size > MAX_BYTES:
            raise ProfileError(f"{name} unpacks to {size:,} bytes; more than {MAX_BYTES:,} are not read")

    def _check_types(self, schema: pa.Schema, name: str, read: set[str]) -> None:
        """Refuse texts and lists where numbers and times are read: a long one, stored once, can be in every row."""
        for field in schema:
            if field.name in read or _stem(field.name) in (*SUNLIGHT, OUTDOOR_LIGHTS):
                kind = field.type.value_type if pa.types.is_dictionary(field.type) else field.type
                if not (pa.types.is_primitive(kind) or pa.types.is_decimal(kind)):
                    raise ProfileError(f"{name}: {field.name} holds {field.type}, not numbers or times")

    def _minutes_off(self, path: Path, names: list[str], steps: int, model_id: str) -> float | None:
        """How far the file's clock is from Eastern Standard Time by the sun; None if the file does not show it."""
        if self._places is None:
            return None
        place = self._places.get(model_id)
        if place is None:
            raise ProfileError(f"the annual table does not have model {model_id}, so its clock cannot be tested")
        sun = [n for n in names if _stem(n) in SUNLIGHT]
        lights = [n for n in names if _stem(n) == OUTDOOR_LIGHTS]
        if place.longitude is None or not (sun or lights):
            return None
        table = pq.read_table(path, columns=sun or lights)
        level = np.sum([c.to_numpy().astype(np.float64) for c in table.columns], axis=0)
        # Lights that dim at night never go fully dark by day either in some buildings; 1% of the most is off.
        noon = solar_noon(level > 0 if sun else level <= 0.01 * level.max(), steps)
        if noon is None:
            return None
        off = minutes_off_est(noon, place.longitude)
        if abs(off) > self._minutes_allowed:
            expected = noon - off / 60
            raise ClockError(
                f"{path.name} is not in Eastern Standard Time: the middle of its daylight falls at {_clock(noon)} on "
                f"average over the year, and at longitude {place.longitude:.1f}, where it was simulated, that would be "
                f"{_clock(expected)}; {self._minutes_allowed:.0f} minutes are allowed. Nothing of this batch was stored"
            )
        return off

    def _source_columns(self, names: list[str]) -> dict[str, Column]:
        """The file's energy columns by name without unit. All must be known, and all that are kept must be there."""
        found: dict[str, Column] = {}
        for name in names:
            stem = _stem(name)
            if not stem.endswith(_ENERGY):
                continue
            if stem not in self._known:
                raise ProfileError(f"energy column {name!r} is not in the mapping profile")
            if stem in found:
                raise ProfileError(f"columns {found[stem].name!r} and {name!r} are the same but for the unit")
            if self._known[stem].split(".")[1] not in NOT_IN_SERIES:
                found[stem] = Column(name, self._factor(name))
        for column in self._columns:
            if not column.endswith(OTHER_USES):
                missing = [f for f in self._fields[_annual(column)] if _stem(f) not in found]
                if missing:
                    raise ProfileError(f"the file has no column for {missing}, needed for {column}")
        return found

    def _factor(self, name: str) -> float:
        named, listed = name.partition("..")[2], self._units.get(_stem(name), "")
        if named and listed and named.lower() != listed.lower():
            raise ProfileError(f"the unit of {name!r} is {listed!r} in the dictionary")
        unit = named or listed
        if not unit:
            raise ProfileError(f"neither the name of {name!r} nor the dictionary gives its unit")
        try:
            return float(conversion_factor(_UNITS.get(unit.lower(), unit), self._unit))
        except MappingError as exc:
            raise ProfileError(f"{name}: {exc}") from exc

    def _steps_per_hour(self, stamps: pa.ChunkedArray, name: str) -> int:
        """How many rows make one hour. Raises unless every step of the year is there, in order, stamped at its end."""
        if not pa.types.is_timestamp(stamps.type) or stamps.type.tz is not None:
            raise ProfileError(f"{name}: time stamps are {stamps.type}, not plain times without a time zone")
        rows, hours = len(stamps), len(self._hours)
        steps = rows // hours
        if rows != steps * hours or steps < 1 or 3600 % steps:
            raise ProfileError(f"{name} has {rows:,} rows, which is not a whole number for each of {hours:,} hours")
        found = stamps.combine_chunks().cast(pa.timestamp("ms")).to_numpy(zero_copy_only=False)
        step = np.timedelta64(3_600_000 // steps, "ms")
        starts = self._hours[0] + np.arange(rows) * step
        if np.array_equal(found, starts):
            raise ProfileError(f"{name}: stamps mark the start of each step, not the end as in the files checked")
        wrong = np.flatnonzero(found != starts + step)
        if len(wrong):
            i = int(wrong[0])
            raise ProfileError(f"{name}: time stamp {i + 1} is {found[i]}, expected {starts[i] + step}")
        return steps

    def _reduce_fuel(
        self, fuel: str, energy: dict[str, np.ndarray], steps: int, name: str
    ) -> tuple[dict[str, np.ndarray], dict[str, float]]:
        """The fuel's columns, and for each how much was added to its year by storing hours below zero as zero."""
        zeroed: dict[str, float] = {}

        def concept(use: str) -> np.ndarray:
            return np.sum([energy[_stem(f)] for f in self._fields[f"{ANNUAL}{fuel}.{use}"]], axis=0)

        def at_least_zero(use: str, hours: np.ndarray) -> np.ndarray:
            zeroed[f"{HOURLY}{fuel}.{use}"] = float(-np.minimum(hours, 0.0).sum())
            return np.maximum(hours, 0.0)

        uses = {s: e for s, e in energy.items() if self._known[s].split(".")[1] == fuel}
        uses = {s: e for s, e in uses.items() if self._known[s].split(".")[2] not in NOT_END_USES}
        published = concept("total")  # can be a trace below zero, like the end uses it is the sum of
        slack = rounding_allowance(steps, len(uses) + 1, np.abs(published))
        gap = np.abs(np.sum(list(uses.values()), axis=0) - published)
        if (gap > slack).any():
            i = int(np.argmax(gap - slack))
            raise ProfileError(
                f"{name}: the end uses of {fuel} do not add up to the total: {gap[i]:.6f} kWh apart in the hour that "
                f"begins {self._hours[i]}, where rounding explains {slack[i]:.6f}"
            )
        total = at_least_zero("total", published)
        out = {f"{HOURLY}{fuel}.total": total}
        if fuel in SPLIT:
            parts = {use: at_least_zero(use, concept(use)) for use in SPLIT[fuel]}
            # Rounding can leave the rest a hair below zero where nothing else runs.
            rest = at_least_zero(OTHER_USES, total - np.sum(list(parts.values()), axis=0))
            out |= {f"{HOURLY}{fuel}.{u}": e for u, e in parts.items()} | {f"{HOURLY}{fuel}.{OTHER_USES}": rest}
        if fuel in SOLAR:
            net, pv = concept("net"), concept("pv")
            if (np.abs(published + pv - net) > rounding_allowance(steps, 3, np.abs(published) + np.abs(pv))).any():
                raise ProfileError(f"{name}: net electricity is not the total plus pv")
            out |= {f"{HOURLY}{fuel}.net": net, f"{HOURLY}{fuel}.pv": pv}
        return out, zeroed


def _clock(hour: float) -> str:
    minutes = round(hour * 60)
    return f"{minutes // 60:02d}:{minutes % 60:02d}"


def _annual(column: str) -> str:
    return ANNUAL + column.removeprefix(HOURLY)


def rounding_allowance(steps: int, columns: int, size: np.ndarray) -> np.ndarray:
    """How far a published total can be from the sum of its parts in one hour by rounding alone, in kWh.

    ``columns``: how many source columns are compared, the total included. ``size``: the total. Two kinds of rounding:

    * NREL rounds each value to 0.00001 kWh: half a step per column and time step.
    * The values are 32-bit numbers, exact to 1 part in 16.8 million (``FLOAT32``). NREL's total is taken to be a sum of
      n parts made in such numbers: n - 1 additions, each rounded to that precision of at most the total. Storing the
      parts adds one such rounding of their sum, and storing the total one more. Together n + 1, one per column.

    The second kind matters only in very large buildings. One rounding for all the additions together, as was allowed at
    first, refused ComStock model 89792 (4.97 GWh of gas a year) for 0.000005 kWh in one hour of 666 kWh.
    """
    return columns * (steps * HALF_STEP + FLOAT32 * size)


@dataclass(frozen=True)
class _Trace:
    column: str
    kwh: float  # in the year, as a positive number
    text: str


def _hourly(values: pa.ChunkedArray, column: Column, steps: int, name: str, traces: list[_Trace]) -> np.ndarray:
    array = values.combine_chunks().to_numpy(zero_copy_only=False).astype(np.float64)
    if not np.isfinite(array).all():
        raise ProfileError(f"{name}: {column.name} has missing or infinite values")
    use = column.name.split(".")[2]
    if use == "pv" and array.max() > 0:
        raise ProfileError(f"{name}: {column.name} (solar generation) is positive; it should be zero or negative")
    if use not in ("pv", "net") and array.min() < 0:
        below = array[array < 0] * column.factor
        what = f"{column.name}, {len(below)} steps, {-below.sum():.4f} kWh in the year, lowest {below.min():.5f}"
        traces.append(_Trace(column.name, float(-below.sum()), what))
    return array.reshape(-1, steps).sum(axis=1) * column.factor
