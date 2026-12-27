"""What utilities sold in a state in a year, from the US Energy Information Administration (EIA).

This module gives the outside figures only. Setting a model's totals beside them is left to the caller.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path

from microgrid.datasets.manifest import sha256_file
from microgrid.reference.errors import MissingFileError, ReferenceDataError
from microgrid.reference.files import read_eia_sales, read_seds
from microgrid.reference.housing import SourceFile
from microgrid.reference.states import STATE_FIPS

ELECTRICITY_FILE = "outside/eia/sales_annual_a.xlsx"
ELECTRICITY_URL = "https://www.eia.gov/electricity/data/state/sales_annual_a.xlsx"
GAS_FILE = "outside/eia/Complete_SEDS.csv"
GAS_URL = "https://www.eia.gov/state/seds/"
BTU_PER_KWH = 3412.14
SECTORS = ("residential", "commercial")
FUELS = ("electricity", "natural_gas")
_COLUMN = {"residential": "res_mwh", "commercial": "com_mwh"}
_SERIES = {"residential": "NGRC", "commercial": "NGCC"}  # EIA's code; P after it is volume, B is billion Btu
_HEAT = "NGTXK"  # thousand Btu in a cubic foot, for the state and year
_TOLERANCE = 0.005  # between our conversion of gas and EIA's own


@dataclass(frozen=True)
class Sale:
    """One year's sales to one sector. ``published`` is EIA's own figure, before conversion to kWh."""

    sector: str
    fuel: str
    kwh: float
    published: float
    published_unit: str
    thousand_btu_per_cubic_foot: float | None  # for gas, what the conversion used
    source: SourceFile


@dataclass(frozen=True)
class UtilitySales:
    state: str
    year: int
    sales: tuple[Sale, ...]  # every sector with every fuel

    def kwh(self, sector: str, fuel: str) -> float:
        for sale in self.sales:
            if (sale.sector, sale.fuel) == (sector, fuel):
                return sale.kwh
        raise ReferenceDataError(f"no sales of {fuel!r} to {sector!r}; there are {FUELS} to {SECTORS}")


def utility_sales(state: str, year: int, data_root: Path | str) -> UtilitySales:
    """Electricity sold and natural gas delivered to homes and to commercial customers of a state, in kWh.

    Raises MissingFileError, naming the file, if a file is not on disk or does not hold that state and year.
    """
    if state not in STATE_FIPS:
        raise ReferenceDataError(f"utility_sales: state must be a two-letter abbreviation, got {state!r}")
    root = Path(data_root)
    absent = [f"{file} (from {url})" for file, url in _FILES if not (root / file).is_file()]
    if absent:
        raise MissingFileError(f"utility sales need {' and '.join(absent)} under the data root")
    power = read_eia_sales(root / ELECTRICITY_FILE, year).get(state)
    if power is None:
        raise MissingFileError(f"{ELECTRICITY_FILE} has no sales for {state} in {year}; it needs an edition that does")
    gas = _gas(root, state, year)
    book = sha256_file(root / ELECTRICITY_FILE)
    seds = sha256_file(root / GAS_FILE)
    out = []
    for sector in SECTORS:
        mwh = _positive(power[_COLUMN[sector]], f"{ELECTRICITY_FILE}: {sector} sales in {state}, {year}")
        table = f"sheet Total Electric Industry, {sector} sales"
        out.append(Sale(sector, "electricity", mwh * 1000, mwh, "MWh", None, SourceFile(table, ELECTRICITY_FILE, book)))
        series = f"{_SERIES[sector]}P"
        volume, heat = gas[series], gas[_HEAT]
        kwh = volume * 1e6 * heat * 1000 / BTU_PER_KWH
        source = SourceFile(f"series {series}, with {_HEAT} for the heat content", GAS_FILE, seds)
        out.append(Sale(sector, "natural_gas", kwh, volume, "million cubic feet", heat, source))
    return UtilitySales(state, year, tuple(out))


_FILES = ((ELECTRICITY_FILE, ELECTRICITY_URL), (GAS_FILE, GAS_URL))


def _gas(root: Path, state: str, year: int) -> dict[str, float]:
    """The state's gas series for the year, with volumes checked against EIA's own figures in Btu."""
    wanted = [_HEAT, *(f"{code}{kind}" for code in _SERIES.values() for kind in "PB")]
    found = read_seds(root / GAS_FILE, wanted, year)
    absent = [series for series in wanted if (series, state) not in found]
    if absent:
        raise MissingFileError(
            f"{GAS_FILE} has no {', '.join(absent)} for {state} in {year}; it needs an edition that does"
        )
    gas = {s: _positive(found[s, state], f"{GAS_FILE}: {s} for {state}, {year}") for s in wanted}
    for code in _SERIES.values():
        ours, theirs = gas[f"{code}P"] * gas[_HEAT], gas[f"{code}B"]
        if abs(ours / theirs - 1) > _TOLERANCE:
            raise ReferenceDataError(
                f"{GAS_FILE}: for {state} in {year}, {code}P times {_HEAT} is {ours:,.0f} billion Btu, but {code}B "
                f"says {theirs:,.0f}"
            )
    return gas


def _positive(value: float, where: str) -> float:
    if not (value > 0 and math.isfinite(value)):
        raise ReferenceDataError(f"{where}: {value} is not an amount sold")
    return value
