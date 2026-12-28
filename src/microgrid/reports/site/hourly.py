"""The hourly electricity of a place, for the charts of the hourly tab.

This is the only part of the site that calculates. It multiplies each model's hours by the model's weight in the place
(``load_weighted_total``), adds homes and commercial buildings, and then only picks, adds, averages or sorts hours: the
highest hour, the day it falls on, average days, months, and the hours in order of load. Before that it compares the
year's total with the annual table's for the same models, and refuses to go on if the two differ.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from microgrid.datasets.oedi import select
from microgrid.datasets.timeseries import recorded_parts
from microgrid.profiles import HourlyTotal, load_weighted_total
from microgrid.reference import state_name
from microgrid.reports.errors import ReportError
from microgrid.reports.stock_report import RELEASES, WEATHER
from microgrid.stock import StockTable

ELECTRICITY, ANNUAL = "hourly_energy.electricity.total", "annual_energy.electricity.total"
PARTS = ("homes", "commercial")
KWH_PER_MWH = 1e3  # kWh used in one hour, divided by this, is the average load of that hour in MW
KWH_PER_GWH = 1e6
# The hours add up to the annual tables to about one part in ten million (docs/reference/hourly-profiles.md).
MAX_DIFFERENCE = 1e-4
# The rows picked here and those of the report are the same if their annual electricity is. This is only rounding.
MAX_ROUNDING = 1e-9
# The download refuses a few models whose files have faults. A place is shown without them, and the page says how much
# is left out, up to this share of the part's electricity. Beyond it nothing is shown.
MAX_LEFT_OUT = 0.01
MONTHS = (1, 7)  # of the average days: the middle of winter and of summer


@dataclass(frozen=True)
class LeftOut:
    """The models of a part that have no hourly data."""

    models: int
    of: int  # all the part's models in the place
    share: float  # of the part's electricity in the report


@dataclass(frozen=True)
class HourlyLoad:
    """``load`` has a row per hour, indexed by its start, and the columns homes, commercial and together, in MW."""

    load: pd.DataFrame
    models: dict[str, int]
    weight: dict[str, float]  # homes, or buildings, that the models stand for
    cautions: dict[str, tuple[str, ...]]
    clock: str
    files: int
    left_out: dict[str, LeftOut]  # only the parts that lack models

    def peak(self, column: str) -> tuple[pd.Timestamp, float]:
        hours = self.load[column]
        return self._index()[int(hours.to_numpy().argmax())], float(hours.max())

    def peak_day(self) -> pd.DataFrame:
        """The 24 hours of the day with the highest hour of homes and commercial buildings together."""
        day = self.peak("together")[0].normalize()
        return self.load[self._index().normalize() == day]

    def average_day(self, month: int, weekend: bool) -> pd.DataFrame:
        """The mean of each hour of the day over the month's Mondays to Fridays, or its Saturdays and Sundays."""
        index = self._index()
        chosen = self.load[(index.month == month) & ((index.day_of_week >= 5) == weekend)]
        return chosen.groupby(pd.DatetimeIndex(chosen.index).hour).mean()

    def months(self) -> pd.DataFrame:
        """GWh in each month."""
        return self.load.groupby(self._index().month).sum() * KWH_PER_MWH / KWH_PER_GWH

    def duration(self) -> pd.DataFrame:
        """Each column in order of load, the highest first, whatever the hour. Row 1 is the highest."""
        ordered = {c: self.load[c].sort_values(ascending=False).to_numpy() for c in self.load}
        return pd.DataFrame(ordered, index=range(1, len(self.load) + 1))

    def _index(self) -> pd.DatetimeIndex:
        return pd.DatetimeIndex(self.load.index)


@dataclass(frozen=True)
class NoHourly:
    """Why there is nothing to show. ``counties``: those that a city is part of, which may have a page of their own."""

    reason: str
    counties: tuple[str, ...] = ()


def hourly_load(
    data: dict[str, Any], root: Path, stock_table: Callable[[str, str], StockTable]
) -> HourlyLoad | NoHourly:
    """The hourly electricity of the place that a stock report's ``data`` is about. ``stock_table`` gives the table of
    a part ("homes" or "commercial") of a state."""
    place = data["place"]
    if place["census_place"]:
        counties = tuple(place["counties"])
        return NoHourly(
            f"Hourly data is stored for whole counties. {place['name']} is a city, so it has hourly data only as part "
            f"of its county (census county {', '.join(counties)}), and no hourly chart of its own is shown here.",
            counties,
        )
    state = place["state"]
    stored = {part: _stored(part, state, root) for part in PARTS}
    if not all(stored.values()):
        return NoHourly(f"No hourly data has been downloaded for {state_name(state)}, so there is no chart to show.")
    totals: dict[str, HourlyTotal] = {}
    left_out: dict[str, LeftOut] = {}
    for part in PARTS:
        whole = stock_table(part, state)
        table = (whole.in_counties(place["counties"]) if place["counties"] else whole).table
        energy = table["weight"].astype(float) * table[ANNUAL].astype(float)
        reported = _reported(part, data)
        if abs(float(energy.sum()) - reported) > MAX_ROUNDING * abs(reported):
            raise ReportError(f"the rows of {part} in {place['name']} are not the rows of the report")
        by_model = table["weight"].astype(float).groupby(table["model_id"].astype(str)).sum()
        here = by_model.index.isin(list(stored[part]))
        kept = float(energy[table["model_id"].astype(str).isin(list(stored[part]))].sum())
        if not here.all():
            share = 1 - kept / reported
            left_out[part] = LeftOut(int((~here).sum()), len(by_model), share)
            if not here.any() or share > MAX_LEFT_OUT:
                kind = "home" if part == "homes" else "commercial"
                return NoHourly(
                    f"Hourly data has been downloaded for only part of {place['name']}: {int(here.sum()):,} of the "
                    f"{len(by_model):,} {kind} models. A chart of a part would mislead, so none is shown."
                )
        weights = {str(model): float(weight) for model, weight in by_model[here].items()}
        product, release = RELEASES[part]
        total = load_weighted_total(
            weights, product, state, root, columns=[ELECTRICITY], release=release, weather=WEATHER
        )
        hours = float(total.data[ELECTRICITY].sum())
        if abs(hours - kept) > MAX_DIFFERENCE * abs(kept):
            raise ReportError(
                f"the hourly electricity of {part} in {place['name']} adds up to {hours:,.0f} kWh, but the annual "
                f"table has {kept:,.0f} for the same models; the two do not belong together"
            )
        totals[part] = total
    load = pd.DataFrame({part: total.data[ELECTRICITY] / KWH_PER_MWH for part, total in totals.items()})
    return HourlyLoad(
        load.assign(together=load["homes"] + load["commercial"]),
        {part: t.models for part, t in totals.items()},
        {part: t.weight for part, t in totals.items()},
        {part: t.provenance.cautions for part, t in totals.items()},
        totals["homes"].provenance.time_convention,
        sum(len(t.provenance.files) for t in totals.values()),
        left_out,
    )


def _stored(part: str, state: str, root: Path) -> set[str]:
    product, release = RELEASES[part]
    parts = recorded_parts(select(product, release, WEATHER, state), root)
    return {source.model_id for p in parts for source in p.sources}


def _reported(part: str, data: dict[str, Any]) -> float:
    """The part's electricity in the report, kWh."""
    figures = data["summaries"][part]["all"]["figures"]
    (value,) = [f["value"] for f in figures if (f["figure"], f["measure"]) == ("total", ANNUAL)]
    return float(value)
