"""The building stock report of one place: what ``stock`` and ``reference`` say about it, joined and put into words."""

from __future__ import annotations

import datetime
import subprocess
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from microgrid.datasets.outputs import run_git
from microgrid.ontology import Ontology, load_ontology
from microgrid.reference import (
    DataWarning,
    HousingUnits,
    Place,
    ReferenceDataError,
    city_in_name,
    close_place_names,
    find_place_name,
    housing_units,
    load_places,
    match_tracts,
    says_county,
    state_in_name,
    state_name,
    tracts_for,
    warnings_for,
)
from microgrid.reference.states import STATE_FIPS, state_of
from microgrid.reports import wording
from microgrid.reports.document import Block, bullets, render, table, text
from microgrid.reports.errors import ReportError
from microgrid.reports.figures import (
    ROUNDING_RULE,
    figure_cell,
    mark_warnings,
    models_in,
    round_together,
)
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
from microgrid.stock.marks import warning_line, warning_words, warnings_on
from microgrid.stock.summary import SHARES

TITLE = "Building stock report"
MOSTLY = 0.99  # of the homes in a city's counties; below it a report on the counties is not one on the city
FORMAT = 2  # of the data; raise it when a key changes its meaning (2: single_model_share counts groups of 2 and 3)
RELEASES = {"homes": ("resstock", "2025_release_1"), "commercial": ("comstock", "2025_release_3")}
WEATHER = "amy2018"
NAMES = {"homes": "Homes", "commercial": "Commercial buildings"}
_AREA, _ELEC, _GAS = "floor_area", "annual_energy.electricity.total", "annual_energy.natural_gas.total"
MEASURES = {"homes": (_ELEC, _GAS), "commercial": (_AREA, _ELEC, _GAS)}
# Every fuel that NREL gives a total for, and its own total of them. Shown once per part, for all buildings together.
FUELS = {
    "homes": ("electricity", "natural_gas", "fuel_oil", "propane", "all_fuels"),
    "commercial": ("electricity", "natural_gas", "fuel_oil", "propane", "district_heating", "district_cooling")
    + ("other", "all_fuels"),
}
BY_FUEL = "fuels"  # the key of that summary, beside None and the groupings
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
        | {BY_FUEL: summarize(chosen.stock, measures=_fuel_totals(part), ontology=ontology, **options)}
        for part, chosen in selected.items()
    }
    census = _census(root, state, where, counted, census_vintage, summaries["homes"][None])
    found = {
        w.id: w
        for product, _ in RELEASES.values()
        for county in counties or (None,)
        for w in warnings_for(product, state, county=county)
    }
    warnings = tuple(found.values())
    name = where.name if where else _whole(state)
    # On parts of the state that the place is not in. They touch only the state's totals beside the utility sales.
    of_state = [] if where is None else [w for product, _ in RELEASES.values() for w in warnings_for(product, state)]
    beyond = [w for w in of_state if w.id not in found]
    sales = compare_with_sales(root, state, tables, ontology, beyond)
    whole = all(len(s.stock.table) == s.whole_rows for s in selected.values())
    maker = _Maker(ontology, summaries, census, scale_homes_to_census, warnings)
    homes, commercial = maker.part("homes"), maker.part("commercial")
    withheld = maker.withheld()
    cautions = list(dict.fromkeys(c for s in selected.values() for c in s.cautions))
    home_cautions = [text(c) for c in selected["homes"].cautions]
    marked_beyond = any(sales.touched_beyond(i) for i in range(len(sales.rows)))
    printed = (date or datetime.date.today()).isoformat()
    code = code_version()
    files = _census_files(census.units)
    sections = [
        {
            "title": "1. Summary",
            "blocks": [
                text(wording.SUMMARY.format(name=name)),
                *home_cautions,
                maker.headline(),
            ],
        },
        {
            "title": "2. Read this first",
            "blocks": [
                text(wording.WHAT_THE_NUMBERS_ARE),
                text(wording.OTHER_FUELS),
                text(wording.WHAT_A_RANGE_MEANS),
                text("Marks used in the tables:"),
                bullets(
                    [
                        *wording.MARKS,
                        *([wording.WARNED] if warnings else []),
                        *([wording.STATE_WARNED] if marked_beyond else []),
                    ]
                ),
                *sales_blocks(
                    sales,
                    name,
                    place=where is not None,
                    whole=whole,
                    scaled=scale_homes_to_census,
                    warned=lambda part, measure: maker.warned(part, None, "total", measure, None),
                    warnings=warnings,
                    county_name=lambda code: _county_name(code, tables["homes"]),
                ),
                *_warnings_blocks(warnings, name),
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
            "blocks": [*[text(c) for c in selected["commercial"].cautions], *commercial],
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
        "warnings": [asdict(w) | {"added": w.added.isoformat()} for w in warnings],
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
    named = state_in_name(found.name)
    if named is not None and named != states[0]:
        area = f"counties {', '.join(found.counties)} are" if found.counties else f"code {found.census_place} is"
        raise ReportError(
            f"{found.name}: the name and the area do not belong together. The name is of a place in {named}, and the "
            f"{area} in {states[0]}. Correct one of them in outside/places.yaml"
        )
    return found, states[0]


def _county_name(code: str, homes: StockTable) -> str:
    """The name of the city that a county consists of, where it is one, and the code."""
    names = homes.table["location_place"][homes.table["location_county"] == code]
    distinct = names.dropna().unique()
    one = len(distinct) == 1 and names.notna().all()
    return f"{distinct[0]} (census county {code})" if one else f"census county {code}"


def _select(
    where: Place | None, tables: dict[str, StockTable], root: Path
) -> tuple[dict[str, _Selected], tuple[str, ...], Place | None]:
    """The rows of each table, the counties the place is in, and the area whose homes the census must count."""
    rows = {part: len(stock.table) for part, stock in tables.items()}
    if where is None:
        how = "every row of the state's table"
        return {part: _Selected(stock, rows[part], how) for part, stock in tables.items()}, (), None
    if where.counties:
        cautions = _check_name_is_in(where, tables["homes"])
        how = f"by county: census county {', '.join(where.counties)}"
        chosen = {
            part: _Selected(s.in_counties(where.counties), rows[part], how, cautions) for part, s in tables.items()
        }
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


def _check_name_is_in(where: Place, stock: StockTable) -> tuple[str, ...]:
    """A place of counties is found by its codes; its name is a label. But a label that is a city's must fit them: it is
    refused if most of the city's homes are elsewhere, or if NREL does not know the city, unless ``whole_counties``
    states what is meant. Returns what a reader must know where the label could still mislead."""
    state = stock.provenance.state
    city = city_in_name(where.name, state)
    placed = stock.table[["location_place", "location_county"]].astype(object)
    known = placed["location_place"].dropna().unique()
    try:
        name = find_place_name(city or where.name, state, known)
    except ReferenceDataError:  # it fits two cities, so nothing follows from it
        return ()
    listed = ", ".join(where.counties)
    all_of_it = f"every figure is for all of census county {listed}"
    if name is None:
        if where.whole_counties:
            return (f"CAUTION: {where.name} is defined as the whole of its counties, so {all_of_it}.",)
        if city is None:  # a county by its name, the state, or a label that cannot be a city's
            whole_state = set(placed["location_county"].dropna()) <= set(where.counties)
            return () if says_county(where.name) or whole_state else (_unknown_label(where, all_of_it),)
        if len(where.counties) > 1:
            return (_unknown_label(where, all_of_it),)
        raise ReportError(
            f"{where.name}: ResStock has no homes under this name, so it cannot be checked that it belongs to census "
            f"county {listed}. A report would have the figures of the whole county under the name of a city. If you "
            f"mean the county, write its name with the word County in outside/places.yaml, such as {city} County, "
            f"{state}, or add whole_counties: true to state that the place is all of the county. If you mean the city, "
            "give census_place and tract_file"
        )
    homes = placed["location_county"][placed["location_place"] == name]
    inside = int(homes.isin(where.counties).sum())
    if inside * 2 < len(homes):
        raise ReportError(
            f"{where.name}: the name and the counties do not belong together. ResStock's homes under {name} are "
            f"{'mostly ' if inside else ''}in census county {', '.join(sorted(set(homes)))}, and the counties given "
            f"are {listed}. Correct one of them in outside/places.yaml. If you mean a county of that name, write it as "
            f"{name.partition(',')[0]} County, {state}"
        )
    everything = int(placed["location_county"].isin(where.counties).sum())
    if inside < MOSTLY * everything:
        return (
            f"CAUTION: {where.name} is given here by its counties, so {all_of_it}, not for the city alone. "
            f"{inside / everything:.0%} of the homes NREL has there are in {name}.",
        )
    return ()


def _unknown_label(where: Place, all_of_it: str) -> str:
    return (
        f"CAUTION: {where.name} is not the name of a city or town in ResStock, so it cannot be checked that the name "
        f"fits the area. In this report {all_of_it}."
    )


def _homes_of_city(where: Place, counties: tuple[str, ...], stock: StockTable) -> tuple[_Selected, Place]:
    """The homes ResStock puts in the city, or in its counties if it does not name the city."""
    rows, listed = len(stock.table), ", ".join(counties)
    state, known = stock.provenance.state, stock.table["location_place"].dropna().astype(str).unique()
    name = find_place_name(where.name, state, known)
    if name is None:
        close = close_place_names(where.name, state, known)
        caution = (
            f"CAUTION: ResStock has no homes under the name {where.name}. Either NREL does not name this city, or the "
            "name in outside/places.yaml is not written as NREL writes it (such as Cleveland, OH). So every figure on "
            f"homes is for all of census county {listed}, not for the city alone. Commercial figures are for the city. "
        ) + (
            f"The closest names NREL has in {state_name(state)}: {'; '.join(close)}."
            if close
            else f"No name that NREL has in {state_name(state)} is close to it."
        )
        how = f"by county: census county {listed}, because ResStock has no homes under the name {where.name}"
        area = Place(where.key, f"census county {listed}", counties=counties)
        return _Selected(stock.in_counties(counties), rows, how, (caution,)), area
    named = stock.table["location_place"].isin([name])
    chosen = stock.subset(named, f"only homes in the city or town {name}", kind="place")
    homes_in = set(chosen.table["location_county"].astype(object))
    if not homes_in & set(counties):
        raise ReportError(
            f"{where.name}: the name and the tract list do not belong together. ResStock's homes under {name} are in "
            f"census county {', '.join(sorted(homes_in))}, and the tract list {where.tract_file} is of census county "
            f"{listed}. Correct the name, or census_place and tract_file, in outside/places.yaml"
        )
    elsewhere = sorted(homes_in - set(counties))
    cautions: tuple[str, ...] = ()
    if name != where.name:
        cautions = (
            f"CAUTION: NREL does not write this city's name as {where.name}. The homes are those it has under {name}, "
            "a name that differs only in form. If that is another city, correct the name in outside/places.yaml.",
        )
    if elsewhere:
        cautions += (
            f"CAUTION: ResStock has homes under the name {name} in census county {', '.join(elsewhere)}, where "
            "the city's tract list has no tract. The city may lie in both, and the list may leave that part out; or "
            "two places in the state share the name. These homes are included.",
        )
    return _Selected(chosen, rows, f"by city name: the homes ResStock places in {name}", cautions), where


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
        self,
        ontology: Ontology,
        summaries: dict[str, dict[str | None, Summary]],
        census: _Census,
        scaled: bool,
        warnings: Sequence[DataWarning] = (),
    ) -> None:
        self.warnings = warnings
        self.ontology, self.summaries, self.census = ontology, summaries, census
        self.factor = census.ratio if scaled else None
        self.shown: list[dict[str, Any]] = []

    def headline(self) -> Block:
        nrel_count = self._census_cell("nrel_count", " homes")
        per_home = self._cell("homes", None, "mean", _ELEC, None, " kWh per home")
        rows: list[list[Any]] = [
            [f"Homes, by the census, {self.census.units.period}", self._census_cell("total"), nrel_count],
            ["Home electricity, GWh a year", self._cell("homes", None, "total", _ELEC, None), per_home],
            ["Commercial floor area, million ft2", self._cell("commercial", None, "total", _AREA, None), ""],
            ["Commercial electricity, GWh a year", self._cell("commercial", None, "total", _ELEC, None), ""],
        ]
        notes = [wording.WARNED_HEADLINE] if self.warnings else []
        notes.append(wording.ONE_FUEL)
        if self.factor is None:
            notes.append(wording.HOMES_BEHIND_ENERGY.format(n=f"{self.census.nrel_count:,.0f}"))
        columns = ["", "Figure (range)", "NREL's own count of homes, and electricity per home (range)"]
        return table("Headline figures", columns, rows, [*notes, *self._scale_note()])

    def _numbered(self, part: str) -> list[tuple[int, DataWarning]]:
        """The warnings on the part's data, with their numbers in section 2."""
        return [(n, w) for n, w in enumerate(self.warnings, 1) if w.product == RELEASES[part][0]]

    def warned(self, part: str, by: str | None, figure: str, measure: str | None, group: str | None) -> list[int]:
        """The numbers of the warnings about a figure (``microgrid.stock.marks``)."""
        groups = {by: group} if by is not None and group is not None else {}
        return warnings_on(self._numbered(part), groups, figure, measure)

    def _commercial_first(self) -> list[Block]:
        area = self.warned("commercial", None, "total", _AREA, None)
        leads = wording.WARNED_AREA_LEADS.format(which=warning_words(area)) if area else wording.AREA_LEADS
        return [text(wording.COMSTOCK_COVERAGE), text(leads + wording.HOW_AREA_WAS_SET)]

    def _count_note(self) -> str:
        area = self.warned("commercial", None, "total", _AREA, None)
        compare = wording.COMPARE_BY_WARNED_AREA.format(which=warning_words(area)) if area else wording.COMPARE_BY_AREA
        return wording.COUNTS_TOO_NARROW + compare

    def _by_fuel(self, part: str) -> Block:
        rows = [
            [label, self._cell(part, BY_FUEL, "total", measure, None)]
            for measure, label in zip(_fuel_totals(part), self._fuel_labels(part), strict=True)
        ]
        notes = [wording.ALL_FUELS, *([wording.FUELS_HOMES, *self._scale_note()] if part == "homes" else [])]
        return table(f"{NAMES[part]}: energy by fuel", ["Fuel", "GWh a year (range)"], rows, notes)

    def _fuel_labels(self, part: str) -> list[str]:
        labels = dict(self.ontology.families[0].fuels) | {"natural_gas": "Gas"}
        return [labels[fuel] for fuel in FUELS[part]]

    def part(self, part: str) -> list[Block]:
        blocks = _warning_list(self._numbered(part))
        blocks += self._homes_first() if part == "homes" else self._commercial_first()
        columns = COLUMNS[part]
        rows = [
            [heading, self._cell(part, None, figure, measure, None)]
            for heading, figure, measure in columns
            if figure not in SHARES  # of all together it is always 100%
        ]
        notes = self._scale_note() if part == "homes" else []
        too_wide = SAMPLE_DESIGNS[RELEASES[part][0]].too_wide_note
        blocks.append(table(f"{NAMES[part]}, all together", ["", "Figure (range)"], rows, [wording.TWO_FUELS, *notes]))
        blocks.append(self._by_fuel(part))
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
                    [
                        *([self._count_note()] if (part, by) == ("commercial", "building_use") else []),
                        wording.TWO_FUELS,
                        *notes,
                        *([too_wide] if too_wide in summary.notes else []),
                    ],
                )
            )
        blocks.append(text("Notes from the calculation:"))
        every = [
            note
            for by, s in self.summaries[part].items()
            for note in s.notes
            if by != BY_FUEL and not note.startswith(wording.NOT_ABOUT_THE_REPORT[part])
        ]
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

    def _census_cell(self, figure: str, words: str = "") -> dict[str, Any]:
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
        cell = {"text": shown + words, "value": value, "low": None, "high": None, "unit": unit} | {
            "source": {"part": "census", "figure": figure}
        }
        nrels = figure in ("nrel_count", "ratio")
        return mark_warnings(cell, self.warned("homes", None, "count", None, None) if nrels else ())

    def _scale_note(self) -> list[str]:
        if self.factor is None:
            return []
        return [wording.SCALED.format(factor=round_together(self.factor)[0])]

    def _cell(
        self, part: str, by: str | None, figure: str, measure: str | None, group: str | None, words: str = ""
    ) -> dict[str, Any]:
        factor = self.factor if part == "homes" and figure == "total" else None
        cell = figure_cell(self.summaries[part][by], part, figure, measure, group, factor, words)
        if by == BY_FUEL:
            cell["source"]["by"] = by
        if cell["text"] != "100%":  # true by definition
            cell = mark_warnings(cell, self.warned(part, by, figure, measure, group))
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
        if entry["by"] == BY_FUEL:
            labels = self._fuel_labels(entry["part"])
            headings = {("total", m): label for m, label in zip(_fuel_totals(entry["part"]), labels, strict=True)}
        figures = [headings[f["figure"], f["measure"]] for f in entry["figures"]]
        by = "fuel" if entry["by"] == BY_FUEL else entry["by"] and self._label(entry["by"])
        where = NAMES[entry["part"]] + (f" by {by}" if by else "")
        group = _words(entry["group"] or TOTAL, NAMES[entry["part"]])
        return [where, group, f"{entry['models']:,}", entry["reason"], "; ".join(figures)]


def _fuel_totals(part: str) -> list[str]:
    return [f"annual_energy.{fuel}.total" for fuel in FUELS[part]]


def _words(group: str, name: str) -> str:
    """A category value as words: ``multifamily_5_plus`` becomes "multifamily 5 plus"."""
    special = {TOTAL: f"All {name.lower()}", MISSING: "no value given"}
    return special.get(group, group.replace("_", " "))


def _definitions(ontology: Ontology, key: str) -> list[str]:
    concept = ontology.concept(key)
    meanings = {value: meaning.replace(wording.NOT_FOR_READERS, "") for value, meaning in concept.definitions}
    return [f"{concept.label}, {value.replace('_', ' ')}: {meaning}" for value, meaning in meanings.items()]


# --- the other sections ------------------------------------------------------------------------------------------


def _warnings_blocks(warnings: Sequence[DataWarning], name: str) -> list[Block]:
    if not warnings:
        return [
            text(f"No warning is on file for the data of {name}. That does not mean that the data has no problems.")
        ]
    return _warning_list(list(enumerate(warnings, 1)))


def _warning_list(numbered: Sequence[tuple[int, DataWarning]]) -> list[Block]:
    if not numbered:
        return []
    return [text("Warnings about the data in this report:"), bullets([warning_line(n, w) for n, w in numbered])]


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
            "can still be read, but it is not known how far it could move; the reason is in the table."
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
        table("NREL's data", columns, rows, [wording.STRATA]),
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
        done = run_git(here.parent, *command)
        done.check_returncode()
        return done.stdout.decode().strip()

    try:
        if Path(git("rev-parse", "--show-toplevel")).resolve() != here.parents[3]:
            return "not known (the code is not in its own git repository)"
        changed = git("status", "--porcelain", "--", str(here.parents[1]))
        return f"git commit {git('rev-parse', 'HEAD')}" + (", with changes not committed" if changed else "")
    except (OSError, subprocess.CalledProcessError):
        return "not known (git gives no answer)"
