"""NREL's totals for a state beside what utilities sold there: the table in section 2 of the stock report."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from microgrid.ontology import Ontology
from microgrid.reference import (
    CoverageBenchmark,
    MissingFileError,
    UtilitySales,
    commercial_coverage,
    state_name,
    utility_sales,
)
from microgrid.reports import wording
from microgrid.reports.document import Block, table, text
from microgrid.reports.figures import figure_cell, mark_warnings, round_together
from microgrid.stock import StockTable, summarize
from microgrid.stock.summary import MIN_RESAMPLES

YEAR = 2018  # of the weather in NREL's tables, and of the benchmark
PARTS = {"residential": "homes", "commercial": "commercial"}
SHOWN = {"residential": "Homes", "commercial": "Commercial buildings", "electricity": "Electricity"} | {
    "natural_gas": "Gas"
}


@dataclass(frozen=True)
class SalesComparison:
    """``sales`` is None when EIA's files do not have the state; ``unavailable`` then says which file is needed."""

    state: str
    sales: UtilitySales | None
    unavailable: str | None
    rows: tuple[dict[str, Any], ...] = ()
    benchmarks: tuple[CoverageBenchmark, ...] = ()

    def data(self) -> dict[str, Any]:
        """For the JSON file, at full precision."""
        out: dict[str, Any] = {"state": self.state, "state_name": state_name(self.state), "year": YEAR}
        out |= {"unavailable": self.unavailable, "rows": list(self.rows), "sources": self.files()}
        out["benchmarks"] = [asdict(b) | {"added": b.added.isoformat()} for b in self.benchmarks]
        return out

    def files(self) -> list[dict[str, str]]:
        return [asdict(s.source) for s in self.sales.sales] if self.sales else []


def compare_with_sales(root: Path, state: str, tables: dict[str, StockTable], ontology: Ontology) -> SalesComparison:
    """``tables`` are the state's whole tables, whatever place the report is on: there are no sales for a place."""
    try:
        sales = utility_sales(state, YEAR, root)
    except MissingFileError as error:
        return SalesComparison(state, None, str(error))
    benchmarks = commercial_coverage()
    if any(b.year != YEAR for b in benchmarks.values()):
        raise AssertionError(f"the coverage benchmark is not for {YEAR}")
    measures = {fuel: f"annual_energy.{fuel}.total" for fuel in ("electricity", "natural_gas")}
    # Only the totals are used, and they do not depend on the resamples, so the fewest allowed will do.
    whole = {
        sector: summarize(tables[part], measures=list(measures.values()), ontology=ontology, resamples=MIN_RESAMPLES)
        for sector, part in PARTS.items()
    }
    rows = []
    for sale in sales.sales:
        model = figure_cell(whole[sale.sector], PARTS[sale.sector], "total", measures[sale.fuel])["value"]
        expected = benchmarks.get(sale.fuel) if sale.sector == "commercial" else None
        rows.append(
            {"sector": sale.sector, "fuel": sale.fuel, "model_kwh": model, "sales_kwh": sale.kwh}
            | {"model_over_sales": model / sale.kwh}
            | {"expected_model_over_sales": expected.expected_share if expected else None}
        )
    return SalesComparison(state, sales, None, tuple(rows), tuple(benchmarks.values()))


def sales_blocks(
    found: SalesComparison,
    name: str,
    *,
    place: bool,
    whole: bool,
    scaled: bool,
    warned: Callable[[str, str], Sequence[int]] = lambda part, measure: (),
) -> list[Block]:
    """What section 2 says about the gap. ``place``: not a state report. ``whole``: the place is all of the state.
    ``warned``: the numbers of the report's data warnings about the total of a measure."""
    state = state_name(found.state)
    checked = found.state in wording.CHECKED_STATES
    if found.sales is None:
        gap = wording.GAP_CHECKED if checked else wording.GAP_NOT_CHECKED
        return [
            text(gap.format(state=state)),
            text(f"The sales figures are unavailable for this report: {found.unavailable}."),
        ]
    blocks = [text((wording.GAP_TABLE if checked else wording.GAP_TABLE_NOT_CHECKED).format(state=state))]
    if place and not whole:
        blocks.append(text(wording.NO_PLACE_SALES.format(place=name, state=state)))
    elif place and name != state:
        blocks.append(text(f"{name} covers all of {state}, so the table is about the same buildings as this report."))
    columns = ["Sector", "Fuel", "NREL's total, GWh", f"Utility sales {YEAR}, GWh"]
    columns += ["NREL's total as a share of sales", "Share expected of ComStock"]
    noise = " or ".join(dict.fromkeys(f"{100 * b.noise:.0f}%" for b in found.benchmarks))
    evidence = " and ".join(
        dict.fromkeys(f"{e.document}, section {e.section}" for e in (b.evidence for b in found.benchmarks))
    )
    notes = [wording.SALES_DIVISION, wording.SALES_EXPECTED.format(noise=noise, evidence=evidence)]
    if scaled:
        notes.append(wording.SALES_NOT_SCALED)
    rows = [
        _row(i, r, warned(PARTS[r["sector"]], f"annual_energy.{r['fuel']}.total")) for i, r in enumerate(found.rows)
    ]
    title = f"{state} (whole state): NREL's totals and what utilities sold, {YEAR}"
    return [*blocks, table(title, columns, rows, notes)]


def _row(number: int, row: dict[str, Any], warnings: Sequence[int]) -> list[Any]:
    def cell(figure: str, shown: str, unit: str) -> dict[str, Any]:
        source = {"part": "utility_sales", "row": number, "figure": figure}
        unit_of_value = "kWh" if unit == "GWh" else "kWh modelled per kWh sold"
        made = {"text": shown, "value": row[figure], "low": None, "high": None, "unit_of_value": unit_of_value}
        nrels = figure in ("model_kwh", "model_over_sales")
        return mark_warnings(made | {"unit": unit, "source": source}, warnings if nrels else ())

    out: list[Any] = [SHOWN[row["sector"]], SHOWN[row["fuel"]]]
    out += [cell(f, round_together(row[f] / 1e6)[0], "GWh") for f in ("model_kwh", "sales_kwh")]
    out.append(cell("model_over_sales", f"{100 * row['model_over_sales']:,.0f}%", "%"))
    expected = row["expected_model_over_sales"]
    shown = "none" if expected is None else cell("expected_model_over_sales", f"about {100 * expected:.0f}%", "%")
    return [*out, shown]
