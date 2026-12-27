"""Reduce one of NREL's 15-minute files to hourly energy by fuel and main end use (S1-8).

Columns are named ``hourly_energy.<fuel>.<end_use>`` and mean the same as ``annual_energy.<fuel>.<end_use>``: which
source columns make up each is read from the shipped mapping profile for the annual table, not written down again here.
So heating includes heat pump backup and leaves out fans and pumps, as there. ``other_uses`` is new: the fuel's total
minus the end uses that are kept.

A file that is not what it should be raises ProfileError: a time step missing or doubled, an energy column the profile
does not know, a missing value, more than a trace of negative consumption, or end uses that do not add up to the total
within the source's rounding.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from types import MappingProxyType

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from microgrid.mapping import MappingError, MappingProfile
from microgrid.mapping.shipped import load_shipped_profile, shipped_profiles
from microgrid.mapping.units import conversion_factor
from microgrid.profiles.clock import TIME_CONVENTION, check_state, hour_starts, weather_year
from microgrid.profiles.errors import ProfileError

HOURLY, ANNUAL = "hourly_energy.", "annual_energy."
MODEL, HOUR = "model_id", "hour_beginning"
UNIT = "kWh"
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
# off. As long as a column's dips add up to less than this in the year, NREL's own annual figure cannot show them (it
# is rounded to 0.29 kWh or more), so an hour of a kept column that comes out below zero is stored as zero. More than
# this is refused.
NEGATIVE_KWH = 0.1
FLOAT32 = 2.0**-24  # largest relative rounding of a 32-bit number
_UNITS = {u.lower(): u for u in ("kWh", "MWh", "kBtu", "MMBtu", "therm")}
_ENERGY = ".energy_consumption"


@dataclass(frozen=True)
class Column:
    """A source column in the file and what to multiply it by to get kWh."""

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
    return tuple(c for fuel in _fuels(annual_fields(product, release, weather)) for c in _kept(fuel))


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

    def __init__(self, product: str, release: str, weather: str, state: str, units: Mapping[str, str]) -> None:
        """``units`` is the release's dictionary (``read_units``)."""
        check_state(state)
        self._fields = annual_fields(product, release, weather)
        self._fuels = _fuels(self._fields)
        self._known = {_stem(f): c for c, fs in self._fields.items() for f in fs}
        self._units: dict[str, str] = {}
        for name, unit in units.items():
            if name.partition("..")[0].endswith(_ENERGY):
                self._units[_stem(name)] = unit
        self._hours = hour_starts(weather_year(weather))
        self._columns = kept_columns(product, release, weather)
        labels = {"product": product, "release": release, "weather": weather, "state": state}
        self._schema = pa.schema(
            [
                pa.field(MODEL, pa.string(), nullable=False),
                pa.field(HOUR, pa.timestamp("ms"), nullable=False),
                *(pa.field(c, pa.float32(), nullable=False, metadata={"unit": UNIT}) for c in self._columns),
            ],
            metadata={**labels, "time_convention": TIME_CONVENTION},
        )

    def __call__(self, path: Path, model_id: str) -> pa.Table:
        with pq.ParquetFile(path) as file:
            names = file.schema_arrow.names
            absent = [n for n in ("bldg_id", "timestamp") if n not in names]
            if absent:
                raise ProfileError(f"{path.name} has no column {absent}")
            columns = self._source_columns(names)
            table = file.read(["bldg_id", "timestamp", *(c.name for c in columns.values())])
        if pc.unique(table["bldg_id"]).to_pylist() != [int(model_id)]:
            raise ProfileError(f"{path.name} holds rows of another model than {model_id}")
        steps = self._steps_per_hour(table["timestamp"], path.name)
        notes: list[str] = []
        energy = {stem: _hourly(table[c.name], c, steps, path.name, notes) for stem, c in columns.items()}
        out: dict[str, np.ndarray] = {}
        for fuel in self._fuels:
            out |= self._reduce_fuel(fuel, energy, steps, path.name)
        ids = pa.array([model_id] * len(self._hours), pa.string())
        arrays = [ids, pa.array(self._hours), *(pa.array(out[c], pa.float32()) for c in self._columns)]
        out_table = pa.Table.from_arrays(arrays, schema=self._schema)
        if notes:
            note = "traces of negative consumption, stored as zero where an hour is negative: " + "; ".join(notes)
            out_table = out_table.replace_schema_metadata({**(self._schema.metadata or {}), b"note": note.encode()})
        return out_table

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
            return float(conversion_factor(_UNITS.get(unit.lower(), unit), UNIT))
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

    def _reduce_fuel(self, fuel: str, energy: dict[str, np.ndarray], steps: int, name: str) -> dict[str, np.ndarray]:
        def concept(use: str) -> np.ndarray:
            hours = np.sum([energy[_stem(f)] for f in self._fields[f"{ANNUAL}{fuel}.{use}"]], axis=0)
            return hours if use in SOLAR.get(fuel, ()) else np.maximum(hours, 0.0)

        uses = {s: e for s, e in energy.items() if self._known[s].split(".")[1] == fuel}
        uses = {s: e for s, e in uses.items() if self._known[s].split(".")[2] not in NOT_END_USES}
        total = concept("total")
        slack = _rounding(steps, len(uses) + 1, total)
        gap = np.abs(np.sum(list(uses.values()), axis=0) - total)
        if (gap > slack).any():
            i = int(np.argmax(gap - slack))
            raise ProfileError(
                f"{name}: the end uses of {fuel} do not add up to the total: {gap[i]:.6f} kWh apart in the hour that "
                f"begins {self._hours[i]}, where rounding explains {slack[i]:.6f}"
            )
        out = {f"{HOURLY}{fuel}.total": total}
        if fuel in SPLIT:
            parts = {use: concept(use) for use in SPLIT[fuel]}
            # Rounding can leave the rest a hair below zero where nothing else runs.
            rest = np.maximum(total - np.sum(list(parts.values()), axis=0), 0.0)
            out |= {f"{HOURLY}{fuel}.{u}": e for u, e in parts.items()} | {f"{HOURLY}{fuel}.{OTHER_USES}": rest}
        if fuel in SOLAR:
            net, pv = concept("net"), concept("pv")
            if (np.abs(total + pv - net) > _rounding(steps, 3, total + np.abs(pv))).any():
                raise ProfileError(f"{name}: net electricity is not the total plus pv")
            out |= {f"{HOURLY}{fuel}.net": net, f"{HOURLY}{fuel}.pv": pv}
        return out


def _annual(column: str) -> str:
    return ANNUAL + column.removeprefix(HOURLY)


def _rounding(steps: int, columns: int, size: np.ndarray) -> np.ndarray:
    """How far sums over ``columns`` source columns can be apart in one hour by rounding alone."""
    return steps * columns * HALF_STEP + 2 * FLOAT32 * size


def _hourly(values: pa.ChunkedArray, column: Column, steps: int, name: str, notes: list[str]) -> np.ndarray:
    array = values.combine_chunks().to_numpy(zero_copy_only=False).astype(np.float64)
    if not np.isfinite(array).all():
        raise ProfileError(f"{name}: {column.name} has missing or infinite values")
    use = column.name.split(".")[2]
    if use == "pv" and array.max() > 0:
        raise ProfileError(f"{name}: {column.name} (solar generation) is positive; it should be zero or negative")
    if use not in ("pv", "net") and array.min() < 0:
        below = array[array < 0] * column.factor
        what = f"{column.name}, {len(below)} steps, {-below.sum():.4f} kWh in the year, lowest {below.min():.5f}"
        if -below.sum() > NEGATIVE_KWH:
            raise ProfileError(f"{name}: negative consumption in {what}")
        notes.append(what)
    return array.reshape(-1, steps).sum(axis=1) * column.factor
