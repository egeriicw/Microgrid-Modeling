"""The building stock report of one place: what ``stock`` and ``reference`` say about it, joined and put into words."""

from __future__ import annotations

import datetime
import subprocess
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from microgrid.ontology import Ontology, load_ontology
from microgrid.reference import (
    HousingUnits,
    Place,
    housing_units,
    load_places,
    match_tracts,
    state_name,
    tracts_for,
    warnings_for,
)
from microgrid.reference.states import STATE_FIPS, state_of
from microgrid.reports import wording
from microgrid.reports.document import Block, bullets, render, table, text
from microgrid.reports.errors import ReportError
from microgrid.reports.figures import ROUNDING_RULE, figure_cell, models_in, round_together
from microgrid.reports.sales import YEAR as SALES_YEAR
from microgrid.reports.sales import SalesComparison, compare_with_sales, sales_blocks
from microgrid.stock import (
    DEFAULT_MIN_MODELS,
    DEFAULT_RESAMPLES,
    DEFAULT_SEED,
    MISSING,
    TOTAL,
    StockTable,
    Summary,
    build_stock_table,
    summarize,
)
from microgrid.stock.design import SAMPLE_DESIGNS
from microgrid.stock.summary import SHARES

TITLE = "Building stock report"
FORMAT = 2  # of the data; raise it when a key changes its meaning (2: single_model_share counts groups of 2 and 3)
RELEASES = {"homes": ("resstock", "2025_release_1"), "commercial": ("comstock", "2025_release_3")}
WEATHER = "amy2018"
NAMES = {"homes": "Homes", "commercial": "Commercial buildings"}
_AREA, _ELEC, _GAS = "floor_area", "annual_energy.electricity.total", "annual_energy.natural_gas.total"
MEASURES = {"homes": (_ELEC, _GAS), "commercial": (_AREA, _ELEC, _GAS)}
GROUPINGS = {
    "homes": ("building_use", "vintage", "heating_fuel", "heating_system", "tenure"),
    "commercial": ("building_use", "vintage", "heating_fuel", "heating_system"),
}
# (column heading, figure, measure), in the order shown
COLUMNS: dict[str, tuple[tuple[str, str, str | None], ...]] = {
    "homes": (
        ("Share of homes", "share_of_count", None),
        ("Electricity, GWh", "total", _ELEC),
        ("Gas, GWh", "total", _GAS),
        ("Electricity per home, kWh", "mean", _ELEC),
        ("Gas per home, kWh", "mean", _GAS),
    ),
    "commercial": (
        ("Floor area, million ft2", "total", _AREA),
        ("Share of floor area", "share_of_total", _AREA),
        ("Buildings", "count", None),
        ("Electricity, GWh", "total", _ELEC),
        ("Gas, GWh", "total", _GAS),
        ("Electricity per ft2, kWh", "per_floor_area", _ELEC),
        ("Gas per ft2, kWh", "per_floor_area", _GAS),
    ),
}


@dataclass(frozen=True)
class StockReport:
    """``data`` is ready for JSON: the sections as shown, and behind them every summary and count at full precision."""

    data: dict[str, Any]
    markdown: str


@dataclass(frozen=True)
class _Selected:
    """The rows of one table that belong to the place, how they were found, and what a reader must beware of."""

    stock: StockTable
    whole_rows: int
    how: str
    cautions: tuple[str, ...] = ()
    tracts: dict[str, Any] | None = None  # how many rows match the place's tract lists, and the lists' lengths


@dataclass(frozen=True)
class _Census:
    units: HousingUnits
    area: str  # what the count covers
    nrel_count: float
    ratio: float  # census over NREL
    place_total: int | None = None  # the place's own count, where ``units`` covers its county instead


def build_stock_report(
    data_root: Path | str,
    *,
    place: str | None = None,
    state: str | None = None,
    census_vintage: int,
    seed: int = DEFAULT_SEED,
    resamples: int = DEFAULT_RESAMPLES,
    min_models: int = DEFAULT_MIN_MODELS,
    scale_homes_to_census: bool = False,
    date: datetime.date | None = None,
) -> StockReport:
    """The report on ``place``, a key of ``outside/places.yaml``, or on a whole ``state``.

    ``census_vintage`` is the last year of the five-year survey that homes are counted by. ``scale_homes_to_census``
    multiplies the energy totals of homes by the census count over NREL's. ``date`` is the date printed (default today).
    """
    root = Path(data_root)
    ontology = load_ontology()
    where, state = _where(root, place, state)
    tables = {part: build_stock_table(*RELEASES[part], WEATHER, state, root) for part in RELEASES}
    selected, counties, counted = _select(where, tables, root)
    options: dict[str, Any] = {"seed": seed, "resamples": resamples, "min_models": min_models}
    summaries = {
        part: {
            by: summarize(chosen.stock, by=[by] if by else [], measures=MEASURES[part], ontology=ontology, **options)
            for by in (None, *GROUPINGS[part])
        }
        for part, chosen in selected.items()
    }
    census = _census(root, state, where, counted, census_vintage, summaries["homes"][None])
    warnings = {
        w.id: w
        for product, _ in RELEASES.values()
        for county in counties or (None,)
        for w in warnings_for(product, state, county=county)
    }
    name = where.name if where else _whole(state)
    sales = compare_with_sales(root, state, tables, ontology)
    whole = all(len(s.stock.table) == s.whole_rows for s in selected.values())
    maker = _Maker(ontology, summaries, census, scale_homes_to_census)
    homes, commercial = maker.part("homes"), maker.part("commercial")
    withheld = maker.withheld()
    cautions = list(dict.fromkeys(c for s in selected.values() for c in s.cautions))
    home_cautions = [text(c) for c in selected["homes"].cautions]
    printed = (date or datetime.date.today()).isoformat()
    code = code_version()
    files = _census_files(census.units)
    sections = [
        {
            "title": "1. Summary",
            "blocks": [
                text(
                    f"This report describes the buildings of {name} and the energy they use in a year: its homes, and "
                    "the kinds of commercial building that NREL models. The energy figures come from computer models "
                    "of buildings, not from meters. Read section 2 before using any of them."
                ),
                *home_cautions,
                maker.headline(),
            ],
        },
        {
            "title": "2. Read this first",
            "blocks": [
                text(wording.WHAT_THE_NUMBERS_ARE),
                text(wording.WHAT_A_RANGE_MEANS),
                text("Marks used in the tables:"),
                bullets(wording.MARKS),
                *sales_blocks(sales, name, place=where is not None, whole=whole, scaled=scale_homes_to_census),
                *_warnings_blocks(list(warnings.values()), name),
                *[text(c) for c in cautions],
                *[text(f"{NAMES[p]}: {note}") for p, s in selected.items() for note in s.stock.provenance.notes()],
                text(ROUNDING_RULE),
                text("Words used in this report:"),
                bullets([*wording.WORDS, *_definitions(ontology, "heating_system")]),
            ],
        },
        {"title": "3. Homes", "blocks": [*home_cautions, *homes]},
        {
            "title": "4. Commercial buildings",
            "blocks": [text(wording.COMSTOCK_COVERAGE), text(wording.FLOOR_AREA_LEADS), *commercial],
        },
        {"title": "5. How the place was selected", "blocks": _selection_blocks(selected, summaries, cautions)},
        {"title": "6. Figures without a range, and marked figures", "blocks": _withheld_blocks(withheld, maker)},
        {
            "title": "7. Where the figures come from",
            "blocks": _provenance_blocks(selected, summaries, census, files, sales, code, printed),
        },
    ]
    title = f"{TITLE}: {name}"
    data = {
        "format": FORMAT,
        "title": title,
        "date": printed,
        "code_version": code,
        "place": {"key": place, "name": name, "state": state, "counties": list(counties)}
        | {"census_place": where.census_place if where else None},
        "options": {"census_vintage": census_vintage, "scale_homes_to_census": scale_homes_to_census, **options},
        "sections": sections,
        "warnings": [asdict(w) | {"added": w.added.isoformat()} for w in warnings.values()],
        "census": asdict(census.units)
        | {"period": census.units.period, "area": census.area, "place_total": census.place_total}
        | {"nrel_count": census.nrel_count, "ratio": census.ratio},
        "utility_sales": sales.data(),
        "selection": {
            part: {"how": s.how, "cautions": list(s.cautions), "rows_of_state": s.whole_rows}
            | {k: summaries[part][None].method[k] for k in ("rows", "models")}
            | (s.tracts or {})
            for part, s in selected.items()
        },
        "withheld": withheld,
        "summaries": {p: {by or "all": _summary_data(s) for by, s in every.items()} for p, every in summaries.items()},
        "provenance": {part: s.stock.provenance.to_dict() for part, s in selected.items()}
        | {"census": {"period": census.units.period, "files": files}, "utility_sales": {"files": sales.files()}},
    }
    return StockReport(data, render(title, sections))


# --- the place ---------------------------------------------------------------------------------------------------


def _whole(state: str) -> str:
    return f"{state_name(state)} (whole state)"


def _where(root: Path, place: str | None, state: str | None) -> tuple[Place | None, str]:
    """The place, or None for a whole state, and the state it is in."""
    if (place is None) == (state is None):
        raise ReportError("give a place or a state, one of the two")
    if state is not None:
        if state not in STATE_FIPS:
            raise ReportError(f"a state is given by its two-letter abbreviation, not {state!r}")
        return None, state
    places = load_places(root)
    if place not in places:
        raise ReportError(f"no place {place!r} in outside/places.yaml; it has {sorted(places)}")
    found = places[place]
    states = sorted({state_of(code) for code in (found.counties or [str(found.census_place)])})
    if len(states) > 1:
        raise ReportError(f"{found.name} is in more than one state ({', '.join(states)}); a report covers one")
    return found, states[0]


def _select(
    where: Place | None, tables: dict[str, StockTable], root: Path
) -> tuple[dict[str, _Selected], tuple[str, ...], Place | None]:
    """The rows of each table, the counties the place is in, and the area whose homes the census must count."""
    rows = {part: len(stock.table) for part, stock in tables.items()}
    if where is None:
        how = "every row of the state's table"
        return {part: _Selected(stock, rows[part], how) for part, stock in tables.items()}, (), None
    if where.counties:
        how = f"by county: census county {', '.join(where.counties)}"
        chosen = {part: _Selected(s.in_counties(where.counties), rows[part], how) for part, s in tables.items()}
        return chosen, where.counties, where
    tracts = tracts_for(where, root)
    counties = tuple(sorted({code[:5] for code in tracts.either}))
    homes, counted = _homes_of_city(where, counties, tables["homes"])
    column = tables["commercial"].table["location_tract"]
    commercial = _Selected(
        tables["commercial"].subset(
            column.isin(tracts.either),
            f"only census tracts of {where.name}, as drawn in the 2010 or the 2020 census",
            kind="place",
        ),
        rows["commercial"],
        f"by census tract: the tracts listed for {where.name}. The list has the codes of both censuses, 2010 and 2020, "
        "because ComStock uses both",
        tracts={
            "tract_match": asdict(match_tracts(column, tracts)),
            "tracts_listed": {
                "in_2010": len(tracts.in_2010),
                "in_2020": len(tracts.in_2020),
                "either": len(tracts.either),
            },
        },
    )
    return {"homes": homes, "commercial": commercial}, counties, counted


def _homes_of_city(where: Place, counties: tuple[str, ...], stock: StockTable) -> tuple[_Selected, Place]:
    """The homes ResStock puts in the city, or in its counties if it does not name the city."""
    rows, listed = len(stock.table), ", ".join(counties)
    named = stock.table["location_place"].isin([where.name])
    if not named.any():
        caution = (
            f"CAUTION: ResStock does not name {where.name}, so every figure on homes is for all of census county "
            f"{listed}, not for the city alone. Commercial figures are for the city."
        )
        how = f"by county: census county {listed}, because ResStock has no homes under the name {where.name}"
        area = Place(where.key, f"census county {listed}", counties=counties)
        return _Selected(stock.in_counties(counties), rows, how, (caution,)), area
    chosen = stock.subset(named, f"only homes in the city or town {where.name}", kind="place")
    elsewhere = sorted(set(chosen.table["location_county"].astype(object)) - set(counties))
    cautions: tuple[str, ...] = ()
    if elsewhere:
        cautions = (
            f"CAUTION: ResStock has homes under the name {where.name} in census county {', '.join(elsewhere)}, where "
            "the city's tract list has no tract. Two places in a state can share a name. These homes are included.",
        )
    return _Selected(chosen, rows, f"by city name: the homes ResStock places in {where.name}", cautions), where


def _census(
    root: Path, state: str, where: Place | None, counted: Place | None, vintage: int, homes: Summary
) -> _Census:
    units = housing_units(counted or state, root, vintage=vintage)
    own = None
    if where is not None and counted != where:
        own = housing_units(where, root, vintage=vintage).total
    count = figure_cell(homes, "homes", "count", None)["value"]
    return _Census(units, counted.name if counted else _whole(state), count, units.total / count, own)


# --- tables ------------------------------------------------------------------------------------------------------


class _Maker:
    """Makes the tables, and keeps the figures shown so that those without a range can be listed."""

    def __init__(
        self, ontology: Ontology, summaries: dict[str, dict[str | None, Summary]], census: _Census, scaled: bool
    ) -> None:
        self.ontology, self.summaries, self.census = ontology, summaries, census
        self.factor = census.ratio if scaled else None
        self.shown: list[dict[str, Any]] = []

    def headline(self) -> Block:
        rows: list[list[Any]] = [
            [f"Homes, by the census, {self.census.units.period}", self._census_cell("total")],
            ["Home electricity, GWh a year", self._cell("homes", None, "total", _ELEC, None)],
            ["Commercial floor area, million ft2", self._cell("commercial", None, "total", _AREA, None)],
            ["Commercial electricity, GWh a year", self._cell("commercial", None, "total", _ELEC, None)],
        ]
        return table("Headline figures", ["", "Figure (range)"], rows, self._scale_note())

    def part(self, part: str) -> list[Block]:
        blocks = self._homes_first() if part == "homes" else []
        columns = COLUMNS[part]
        rows = [
            [heading, self._cell(part, None, figure, measure, None)]
            for heading, figure, measure in columns
            if figure not in SHARES  # of all together it is always 100%
        ]
        notes = self._scale_note() if part == "homes" else []
        too_wide = SAMPLE_DESIGNS[RELEASES[part][0]].too_wide_note
        blocks.append(table(f"{NAMES[part]}, all together", ["", "Figure (range)"], rows, notes))
        for by in GROUPINGS[part]:
            summary = self.summaries[part][by]
            groups = list(dict.fromkeys(map(str, summary.table[by])))
            blocks.append(
                table(
                    f"{NAMES[part]} by {self._label(by)}",
                    [self._label(by).capitalize(), *(heading for heading, _, _ in columns), "Models"],
                    [
                        [
                            _words(group, NAMES[part]),
                            *(self._cell(part, by, figure, measure, group) for _, figure, measure in columns),
                            f"{models_in(summary, group):,}",
                        ]
                        for group in groups
                    ],
                    [*notes, *([too_wide] if too_wide in summary.notes else [])],
                )
            )
        blocks.append(text("Notes from the calculation:"))
        every = [note for s in self.summaries[part].values() for note in s.notes]
        blocks.append(bullets(list(dict.fromkeys(every))))
        return blocks

    def _homes_first(self) -> list[Block]:
        c = self.census
        rows = [
            [f"Homes in {c.area}, by the census, {c.units.period}", self._census_cell("total")],
            [f"Homes in {c.area}, by NREL's weights", self._census_cell("nrel_count")],
            ["Census count divided by NREL's count", self._census_cell("ratio")],
        ]
        if c.place_total is not None:
            rows.append([f"For comparison, homes in the city alone, by the census, {c.units.period}"])
            rows[-1].append(self._census_cell("place_total"))
        blocks = [
            text(wording.CENSUS_COUNT.format(period=c.units.period)),
            table("How many homes", ["", "Figure"], rows),
        ]
        if self.factor is None:
            blocks.append(text(wording.NOT_SCALED))
        return [*blocks, text(wording.PER_HOME)]

    def _census_cell(self, figure: str) -> dict[str, Any]:
        c = self.census
        value = {
            "total": c.units.total,
            "place_total": c.place_total,
            "nrel_count": c.nrel_count,
            "ratio": c.ratio,
        }[figure]
        assert value is not None
        shown = round_together(value)[0] if figure == "ratio" else f"{value:,.0f}"
        unit = "census homes per NREL home" if figure == "ratio" else "homes"
        return {"text": shown, "value": value, "low": None, "high": None, "unit": unit} | {
            "source": {"part": "census", "figure": figure}
        }

    def _scale_note(self) -> list[str]:
        if self.factor is None:
            return []
        return [wording.SCALED.format(factor=round_together(self.factor)[0])]

    def _cell(self, part: str, by: str | None, figure: str, measure: str | None, group: str | None) -> dict[str, Any]:
        factor = self.factor if part == "homes" and figure == "total" else None
        cell = figure_cell(self.summaries[part][by], part, figure, measure, group, factor)
        self.shown.append(cell)
        return cell

    def _label(self, by: str) -> str:
        return self.ontology.concept(by).label.lower()

    def withheld(self) -> list[dict[str, Any]]:
        """Every group with a figure in the report whose range is withheld or marked, by reason."""
        found: dict[tuple[Any, ...], dict[str, Any]] = {}
        for cell in self.shown:
            s = cell["source"]
            for mark in cell["marks"]:
                key = (s["part"], s["by"], s["group"], mark["kind"], mark["reason"])
                entry = found.setdefault(
                    key,
                    {"part": s["part"], "by": s["by"], "group": s["group"], **mark, "figures": []}
                    | {"models": models_in(self.summaries[s["part"]][s["by"]], s["group"])},
                )
                figure = {"figure": s["figure"], "measure": s["measure"]}
                if figure not in entry["figures"]:  # the headline shows some figures a second time
                    entry["figures"].append(figure)
        order = {part: i for i, part in enumerate(NAMES)}
        return sorted(found.values(), key=lambda e: (order[e["part"]], e["by"] is not None))

    def withheld_row(self, entry: dict[str, Any]) -> list[str]:
        headings = {(figure, measure): heading for heading, figure, measure in COLUMNS[entry["part"]]}
        figures = [headings[f["figure"], f["measure"]] for f in entry["figures"]]
        where = NAMES[entry["part"]] + (f" by {self._label(entry['by'])}" if entry["by"] else "")
        group = _words(entry["group"] or TOTAL, NAMES[entry["part"]])
        return [where, group, f"{entry['models']:,}", entry["reason"], "; ".join(figures)]


def _words(group: str, name: str) -> str:
    """A category value as words: ``multifamily_5_plus`` becomes "multifamily 5 plus"."""
    special = {TOTAL: f"All {name.lower()}", MISSING: "no value given"}
    return special.get(group, group.replace("_", " "))


def _definitions(ontology: Ontology, key: str) -> list[str]:
    concept = ontology.concept(key)
    return [f"{concept.label}, {value.replace('_', ' ')}: {meaning}" for value, meaning in concept.definitions]


# --- the other sections ------------------------------------------------------------------------------------------


def _warnings_blocks(warnings: Sequence[Any], name: str) -> list[Block]:
    if not warnings:
        return [
            text(f"No warning is on file for the data of {name}. That does not mean that the data has no problems.")
        ]
    return [
        text("Warnings about the data in this report:"),
        bullets([f"WARNING: {w.text} (Evidence: {w.evidence.document}, {w.evidence.section})" for w in warnings]),
    ]


def _selection_blocks(
    selected: dict[str, _Selected], summaries: dict[str, dict[str | None, Summary]], cautions: list[str]
) -> list[Block]:
    methods = {part: summaries[part][None].method for part in selected}
    rows = [
        [NAMES[part], s.how, f"{methods[part]['rows']:,} of {s.whole_rows:,}", f"{methods[part]['models']:,}"]
        for part, s in selected.items()
    ]
    columns = ["Table", "How rows were chosen", "Rows used, of the state's", "Distinct models"]
    blocks = [table("Rows used", columns, rows), *[text(c) for c in cautions]]
    tracts = selected["commercial"].tracts
    if tracts:
        match, listed = tracts["tract_match"], tracts["tracts_listed"]
        lines = [
            ["Used: tract listed in both censuses", match["both"]],
            ["Used: tract listed in the 2010 census only", match["only_2010"]],
            ["Used: tract listed in the 2020 census only", match["only_2020"]],
            ["Not used: tract not in the list", match["neither"]],
            ["Not used: no tract code", match["missing"]],
        ]
        note = (
            f"The list has {listed['in_2010']:,} tracts of the 2010 census and {listed['in_2020']:,} of the 2020 "
            f"census, {listed['either']:,} different codes in all."
        )
        shown = [[what, f"{n:,}"] for what, n in lines]
        blocks.append(table("Commercial rows of the state against the tract list", ["", "Rows"], shown, [note]))
    return [*blocks, text(f"Commercial buildings: {SAMPLE_DESIGNS[RELEASES['commercial'][0]].regional_note}")]


def _withheld_blocks(withheld: list[dict[str, Any]], maker: _Maker) -> list[Block]:
    if not withheld:
        return [text("Every figure in this report has a range or is fixed, and none is marked.")]
    return [
        text(
            "Every group in this report with a figure that has no range or carries a mark. A figure without a range "
            "can still be read, but there are too few models to say how far it could move."
        ),
        table(
            "Figures without a range, and marked figures",
            ["Table", "Group", "Models", "Reason", "Figures"],
            [maker.withheld_row(entry) for entry in withheld],
        ),
    ]


def _census_files(units: HousingUnits) -> list[dict[str, str]]:
    return [{"table": s.table, "path": s.path, "sha256": s.sha256} for s in units.sources]


def _provenance_blocks(
    selected: dict[str, _Selected],
    summaries: dict[str, dict[str | None, Summary]],
    census: _Census,
    files: list[dict[str, str]],
    sales: SalesComparison,
    code: str,
    printed: str,
) -> list[Block]:
    rows = []
    for part, s in selected.items():
        p, m = s.stock.provenance, summaries[part][None].method
        rows.append(
            [NAMES[part], f"{p.product} {p.release}", p.weather, f"{p.profile}, version {p.profile_version}"]
            + [str(p.ontology_version), f"{len(p.files):,}", m["name"]]
        )
    method = summaries["homes"][None].method
    low, high = method["percentiles"]
    paths = list(dict.fromkeys(f["path"] for f in files))
    sold = []
    if sales.sales:
        read = dict.fromkeys(f["path"] for f in sales.files())
        sold = [f"Utility sales: US Energy Information Administration, {SALES_YEAR}. Files read: {', '.join(read)}."]
    columns = [
        "Table",
        "Release",
        "Weather year",
        "Mapping profile",
        "Ontology version",
        "Files",
        "Resampled for ranges",
    ]
    return [
        table("NREL's data", columns, rows),
        bullets(
            [
                f"Ranges: {method['resamples']:,} repeats, percentiles {low} and {high}, seed "
                f" {method['seed']}. The same seed and data give the same report. How ranges are made: "
                "docs/reference/stock-ranges.md.",
                f"Census: American Community Survey {census.units.period}, table B25001 for the number of homes. Files "
                f"read: {', '.join(paths)}.",
                *sold,
                "Checksums, which identify each data file exactly, are in the JSON file beside this report (the same "
                "name ending in .json), with every figure at full precision.",
                f"Code version: {code}.",
                f"Report date: {printed}.",
            ]
        ),
    ]


def _summary_data(summary: Summary) -> dict[str, Any]:
    rows = summary.table.astype(object)
    return {
        "by": list(summary.by),
        "measures": list(summary.measures),
        "basis": summary.basis,
        "filters": None if summary.filters is None else list(summary.filters),
        "method": summary.method,
        "notes": list(summary.notes),
        "figures": rows.where(rows.notna(), None).to_dict(orient="records"),
    }


def code_version() -> str:
    """The git commit of this code and whether files have changed since, or that it is not known."""
    here = Path(__file__).resolve()

    def git(*command: str) -> str:
        done = subprocess.run(["git", "-C", str(here.parent), *command], capture_output=True, text=True, check=True)
        return done.stdout.strip()

    try:
        if Path(git("rev-parse", "--show-toplevel")).resolve() != here.parents[3]:
            return "not known (the code is not in its own git repository)"
        changed = git("status", "--porcelain", "--", str(here.parents[1]))
        return f"git commit {git('rev-parse', 'HEAD')}" + (", with changes not committed" if changed else "")
    except (OSError, subprocess.CalledProcessError):
        return "not known (git gives no answer)"
