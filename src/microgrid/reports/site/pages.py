"""The pages: each takes the data of stock reports, and the hourly load of a place, and returns HTML.

The words of the report are shown as they are. The texts written here are about the site itself and the hourly charts.
"""

from __future__ import annotations

import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from html import escape
from typing import Any

import pandas as pd

from microgrid.reports import wording
from microgrid.reports.figures import round_together
from microgrid.reports.site import charts, html
from microgrid.reports.site.charts import Line
from microgrid.reports.site.hourly import MONTHS, HourlyLoad, NoHourly
from microgrid.stock import TOTAL
from microgrid.stock.marks import warning_words

SITE = "Community Energy Profiler"
ELECTRICITY, GAS = "annual_energy.electricity.total", "annual_energy.natural_gas.total"
SHOWN = {"homes": "Homes", "commercial": "Commercial buildings", "together": "Together"}
MARKS, WORDS = "Marks used in the tables:", "Words used in this report:"  # what stands before these lists in section 2
WARNINGS, NO_WARNING = "Warnings about the data in this report:", "No warning is on file"
MONTH_NAMES = (
    "January February March April May June July August September October November December".split()
)  # not from the locale
DAY_NAMES = "Monday Tuesday Wednesday Thursday Friday Saturday Sunday".split()
STANDARD, WALL = "Etc/GMT+5", "America/New_York"  # the clock of the hourly data, and the one people live by
REVIEW = "docs/validation/s1-10-viewer-review.md"
HOURS_SHOWN = (1, 10, 50, 100, 250, 500, 1000, 2000, 3000, 4000, 5000, 6000, 7000, 8000, 8760)
# How the report says that NREL's totals differ from utility sales, without its last sentence, which is about one state.
GAP, _, _LAST = wording.GAP_CHECKED.partition(" The ratios for {state}")
if not _LAST:
    raise AssertionError("the report's words on utility sales are not as this site expects them")

SITE_WORDS = (
    "Range: how far a figure could move if NREL had simulated other buildings. It is not the accuracy of the figure.",
    "MW: megawatt, a rate of using electricity. One MW for one hour is a thousand kWh.",
    "Peak: the hour with the highest load.",
    "Load-duration curve: the hours of the year put in order, the highest load first. It shows for how many hours the "
    "load is above a given level.",
)
HOURLY_ARITHMETIC = (
    "These hourly figures are not in the report. They are NREL's hourly electricity of each model times the model's "
    "weight, added up. The charts only pick the highest hours, add up months, take averages of days, and put the "
    "hours in order. The hours of the year add up to the electricity in the annual table for the same models; that is "
    "checked each time these pages are made. No range has been worked out for the hourly figures, so it is not known "
    "how far they could move. They are shown with three digits, as the table of utility sales is."
)
HOURLY_CLOCK = (
    "The clock is Eastern Standard Time all year. From 11 March to 4 November 2018 the clocks on the wall are an hour "
    "later: 17:00 in July on these charts is 6 p.m."
)
HOURLY_WEEK = "Weekdays are Monday to Friday, public holidays included. Weekend days are Saturday and Sunday."
HOURLY_SOLAR = "The figures are all the electricity used, before anything that solar panels supply."
HOURLY_MODELS = (
    "In this place, {homes:,} home models stand for {homes_weight:,.0f} homes{homes_mark}, and {commercial:,} "
    "commercial models for about {commercial_weight} buildings{commercial_mark}."
)
HOURLY_SAME_HOURS = (
    "All the homes that one model stands for are taken to use electricity in the same hours. Real homes do not. That "
    "tends to make the peak of homes here too high, probably not by much: in a rough check, halving the number of "
    f"models raised that peak by only 0.1% to 1.1% ({REVIEW}). This is a statement of this site, not of NREL."
)
# The three cautions that change how the highest hour is read. The same in every place.
HOURLY_EARLY = (
    "Commercial load peaks too early in the day here: by about 2.5 hours on the hottest days, against meters in NREL's "
    "2022 comparison with Pepco in DC (from an earlier release; not confirmed for this one). So a highest hour "
    "on a summer day may really come later."
)
HOURLY_NOT_ALL = f"This is not all the electricity of the place. {wording.COMSTOCK_COVERAGE} {GAP}"
HOURLY_NO_RANGE = (
    "No range has been worked out for the hourly figures. The hour and the size of a peak can move if NREL had "
    "simulated other buildings. In a rough check, which drew each place's models again many times, the commercial "
    "peaks of DC and Philadelphia moved by about 11%, and the peak of homes in Cuyahoga County kept its hour in "
    f"only 48% of the draws ({REVIEW})."
)
NOT_THE_SUM = (
    "Together is not the sum of the two rows above it, because homes and commercial buildings have their highest hours "
    "at different times."
)
HOURLY_LEFT_OUT = (
    "{models:,} of the {of:,} {kind} models have no hourly data, so they are left out. They have {share}% of the "
    "electricity of {what} in the report{mark}. The charts are too low by about that much."
)


@dataclass(frozen=True)
class Page:
    """A place on the site. ``stem`` is the name of its files without ending."""

    stem: str
    data: dict[str, Any]
    hourly: HourlyLoad | NoHourly

    @property
    def name(self) -> str:
        return str(self.data["place"]["name"])

    @property
    def file(self) -> str:
        return f"{self.stem}.html"


# --- the home page ------------------------------------------------------------------------------------------------


def home(pages: Sequence[Page]) -> str:
    cards = "".join(_card(p) for p in pages)
    marks = _section_two(pages[0].data).marks
    first = [wording.WHAT_THE_NUMBERS_ARE, wording.WHAT_A_RANGE_MEANS, GAP]
    main = (
        "<h1>Stage 1 results: homes and commercial buildings, and the energy they use</h1>"
        '<section class="box read" aria-labelledby="read"><h2 id="read">Read this first</h2>'
        + "".join(f"<p>{escape(t)}</p>" for t in first)
        + '</section><section aria-labelledby="places"><h2 id="places">Places</h2>'
        f'<div class="cards">{cards}</div><p class="note">The energy on these cards is electricity only. '
        "The pages of the places have gas and other fuels too.</p></section>" + _key(marks, _words_used(pages[0].data))
    )
    return _document("Stage 1 results", main, "index.html")


def _card(page: Page) -> str:
    table = next(b for b in page.data["sections"][0]["blocks"] if b["type"] == "table")
    entries = ""
    for name, value, beside in table["rows"]:
        second = ""
        if beside:
            before = "NREL's own count: " if beside["source"]["figure"] == "nrel_count" else ""
            second = f'<dd class="beside">{before}{html.figure(beside, page.file)}</dd>'
        entries += f"<dt>{escape(name)}</dt><dd>{html.figure(value, page.file)}</dd>{second}"
    n = len(page.data["warnings"])
    if n:
        flag = (
            f'<a class="flag" href="{page.file}#warnings">{n} data warning{"s" if n > 1 else ""}: read before use</a>'
        )
    else:
        flag = '<span class="flag none">0 data warnings on file</span>'
    hourly = "Hourly electricity: yes" if isinstance(page.hourly, HourlyLoad) else "Hourly electricity: not available"
    return (
        f'<article class="card"><h3><a href="{page.file}">{escape(page.name)}</a></h3><p>{flag}</p>'
        f'<dl>{entries}</dl><p class="note">{hourly}</p></article>'
    )


# --- the page of a place ------------------------------------------------------------------------------------------


@dataclass(frozen=True)
class _SectionTwo:
    """Section 2 of a report, with the lists taken out that the page shows elsewhere."""

    blocks: list[dict[str, Any]]
    marks: list[str]
    words: list[str]
    warnings: list[str]
    no_warning: str


def _section_two(data: dict[str, Any]) -> _SectionTwo:
    lists: dict[str, list[str]] = {MARKS: [], WORDS: [], WARNINGS: []}
    left, no_warning, waiting = [], "", None
    for b in data["sections"][1]["blocks"]:
        if waiting is not None:
            lists[waiting], waiting = b["items"], None
        elif b["type"] == "text" and b["text"] in lists:
            waiting = b["text"]
        elif b["type"] == "text" and b["text"].startswith(NO_WARNING):
            no_warning = b["text"]
        else:
            left.append(b)
    if len(lists[WARNINGS]) != len(data["warnings"]) or not lists[MARKS] or not lists[WORDS]:
        raise AssertionError("section 2 of the report is not as this site expects it")
    return _SectionTwo(left, lists[MARKS], lists[WORDS], lists[WARNINGS], no_warning)


def _words_used(data: dict[str, Any]) -> list[str]:
    return [*SITE_WORDS, *_section_two(data).words]


def place(page: Page, others: Sequence[Page]) -> str:
    data, two = page.data, _section_two(page.data)
    one, _, homes, commercial, *rest = data["sections"]
    if two.warnings:
        # Item 1 is WARNING 1, and so on (reports/stock_report.py).
        items = "".join(f'<li id="warning-{i}">{escape(w)}</li>' for i, w in enumerate(two.warnings, 1))
        count = len(two.warnings)
        title = f"{count} warning{'s' if count > 1 else ''} about the data of this place"
        warnings = f'<section class="box warnings" id="warnings" aria-label="{title}"><h2>{title}</h2><ul>{items}</ul>'
    else:
        warnings = '<section class="box" id="warnings" aria-label="Data warnings"><h2>0 data warnings on file</h2>'
        warnings += html.paragraph(two.no_warning)
    panels = [
        (
            "overview",
            "Overview",
            "sections 1 and 2",
            _section(1, one) + _section(2, {**data["sections"][1], "blocks": two.blocks}),
        ),
        ("homes", "Homes", "section 3", _part(3, homes, "homes")),
        ("commercial", "Commercial", "section 4", _part(4, commercial, "commercial")),
        ("hourly", "Hourly", "electricity", _hourly(page, others)),
        ("method", "Method and sources", "sections 5 to 7", _sources(page, rest)),
    ]
    tabs = "".join(
        f'<a href="#panel-{key}" id="tab-{key}">{name}<small>{small}</small></a>' for key, name, small, _ in panels
    )
    body = "".join(f'<section class="panel" id="panel-{key}">{inside}</section>' for key, _, _, inside in panels)
    main = (
        f'<h1>{escape(page.name)}</h1><p class="note">Building stock report of {escape(data["date"])}. Homes are '
        f"counted by the census of {escape(data['census']['period'])}.</p>{warnings}</section>"
        f'{_key(two.marks, _words_used(data))}<nav class="tabs" aria-label="Parts of this page">{tabs}</nav>{body}'
    )
    return _document(page.name, main, page.file)


def _section(number: int, section: dict[str, Any]) -> str:
    return f'<h2 id="section-{number}">{escape(section["title"])}</h2>' + "".join(map(html.block, section["blocks"]))


def _part(number: int, section: dict[str, Any], part: str) -> str:
    """Homes or commercial buildings: what comes before the first table, the charts, then the tables."""
    blocks = list(section["blocks"])
    numbered = ""
    for i, b in enumerate(blocks):
        if b["type"] == "text" and b["text"] == WARNINGS:  # in full at the top of the page
            numbers = [item.split(":")[0].split()[1] for item in blocks[i + 1]["items"]]
            links = ", ".join(f'<a href="#warning-{n}">warning {n}</a>' for n in numbers)
            numbered = f'<p class="caution">There is a warning about figures in this section: see {links} above.</p>'
            del blocks[i : i + 2]
            break
    first = next(i for i, b in enumerate(blocks) if b["type"] == "table")
    before, after = "".join(map(html.block, blocks[:first])), "".join(map(html.block, blocks[first:]))
    drawn = _homes_charts(section) if part == "homes" else _commercial_charts(section)
    return (
        f'<h2 id="section-{number}">{escape(section["title"])}</h2>{numbered}{before}'
        f'<div class="charts">{"".join(drawn)}</div>{after}'
    )


def _homes_charts(section: dict[str, Any]) -> Iterator[str]:
    yield _bars(section, "homes", "building_use", "share_of_count", None, "Homes by building type", "% of homes")
    yield _bars(section, "homes", "heating_fuel", "share_of_count", None, "Homes by main heating fuel", "% of homes")
    for name, measure in (("Electricity", ELECTRICITY), ("Gas", GAS)):
        title = f"{name} used by homes, by building type"
        yield _bars(section, "homes", "building_use", "total", measure, title, "GWh a year")
    yield _fuel_bars(section, "homes", "Energy used by homes, by fuel")


def _commercial_charts(section: dict[str, Any]) -> Iterator[str]:
    title = "Floor area by building use"
    share = "share_of_total"
    yield _bars(section, "commercial", "building_use", share, "floor_area", title, "% of commercial floor area")
    for name, measure in (("Electricity", ELECTRICITY), ("Gas", GAS)):
        title = f"{name} used by commercial buildings, by building use"
        yield _bars(section, "commercial", "building_use", "total", measure, title, "GWh a year")
    yield _fuel_bars(section, "commercial", "Energy used by commercial buildings, by fuel")


def _figures(section: dict[str, Any], by: str) -> Iterator[tuple[str, dict[str, Any]]]:
    """The figures of the table grouped ``by`` something, each with the name of its row, without the last row (all)."""
    for b in section["blocks"]:
        for row in b.get("rows", ()):
            for cell in row[1:]:
                if isinstance(cell, dict) and cell["source"].get("by") == by and cell["source"]["group"] != TOTAL:
                    yield row[0], cell


def _bars(section: dict[str, Any], kind: str, by: str, figure: str, measure: str | None, title: str, axis: str) -> str:
    wanted = (figure, measure)
    rows = [(n, c) for n, c in _figures(section, by) if (c["source"]["figure"], c["source"]["measure"]) == wanted]
    if not rows:
        raise AssertionError(f"the report has no {figure} of {measure} by {by}")
    return charts.bars(title, axis, kind, rows)


def _fuel_bars(section: dict[str, Any], kind: str, title: str) -> str:
    """All fuels together is not drawn: it is in the table, and would make the bars of the fuels short."""
    rows = [(n, c) for n, c in _figures(section, "fuels") if ".all_fuels." not in c["source"]["measure"]]
    return charts.bars(title, "GWh a year", kind, rows)


# --- the hourly tab -----------------------------------------------------------------------------------------------


def _mw(value: float) -> str:
    return round_together(value)[0]


def _hour(hour: int) -> str:
    return f"{hour:02d}:00"


def _day(when: pd.Timestamp) -> str:
    return f"{DAY_NAMES[when.day_of_week]} {when.day} {MONTH_NAMES[when.month - 1]} {when.year}"


def on_the_wall(when: pd.Timestamp) -> str:
    """The time on the clocks of the eastern United States, where daylight saving moves them."""
    wall = when.tz_localize(STANDARD).tz_convert(WALL)
    if wall.hour == when.hour:
        return ""
    return f" ({_hour(wall.hour)} on the wall{'' if wall.day == when.day else ' the next day'}, daylight time)"


def for_readers(said: str) -> str:
    """A caution of the data without the project's notes to itself, such as [verify for this one]."""
    said = re.sub(
        r"(, )?made with an earlier release \[verify[^\]]*\]",
        r"\1from an earlier release; not confirmed for this one",
        said,
    )
    return re.sub(r"\[verify[^\]]*\]", "(not confirmed)", said)


def _warnings_on(data: dict[str, Any], part: str, figure: str, measure: str | None = None) -> list[int]:
    """The numbers of the data warnings on a figure of the whole place, as the report marks it."""
    wanted = (part, None, None, figure, measure)
    for section in data["sections"]:
        for b in section["blocks"]:
            for cell in (c for row in b.get("rows", ()) for c in row if isinstance(c, dict)):
                if tuple(cell["source"].get(k) for k in ("part", "by", "group", "figure", "measure")) == wanted:
                    return list(cell.get("data_warnings", ()))
    raise AssertionError(f"the report has no {figure} of {measure} for {part}")


def warned_hours(data: dict[str, Any]) -> dict[str, list[int]]:
    """The warnings on the annual electricity that the hours of each column add up to."""
    found = {part: _warnings_on(data, part, "total", ELECTRICITY) for part in ("homes", "commercial")}
    return found | {"together": sorted({*found["homes"], *found["commercial"]})}


def _mark(numbers: Sequence[int]) -> str:
    return f" [{warning_words(numbers)}]" if numbers else ""


def _load_lines(table: pd.DataFrame, marks: Mapping[str, str]) -> list[Line]:
    return [Line(SHOWN[c], c, list(map(float, table[c])), [_mw(v) for v in table[c]], marks[c]) for c in SHOWN]


def why_not_the_sum(load: HourlyLoad) -> str:
    return NOT_THE_SUM if load.peak("homes")[0] != load.peak("commercial")[0] else ""


def first_cautions() -> str:
    """Those that change how the highest hour is read, to stand right under it."""
    items = "".join(f"<li>{escape(x)}</li>" for x in (HOURLY_EARLY, HOURLY_NOT_ALL, HOURLY_NO_RANGE))
    return f'<div class="box warnings first"><h3>Before you use this figure</h3><ul>{items}</ul></div>'


def _hourly(page: Page, others: Sequence[Page]) -> str:
    title = '<h2 id="hourly">Hourly electricity</h2>'
    load = page.hourly
    if isinstance(load, NoHourly):
        links = [
            f'<a href="{p.file}#hourly">{escape(p.name)}</a>'
            for p in others
            if load.counties
            and isinstance(p.hourly, HourlyLoad)
            and set(load.counties) <= set(p.data["place"]["counties"])
        ]
        see = f" The page of {' and '.join(links)} has the hourly charts of the whole county." if links else ""
        return f'{title}<p class="box">{escape(load.reason)}{see}</p>'
    warned = warned_hours(page.data)
    marks = {c: _mark(numbers) for c, numbers in warned.items()}
    peaks = []
    for c, name in SHOWN.items():
        when, value = load.peak(c)
        peaks.append([name, _mw(value) + marks[c], _day(when), _hour(when.hour) + on_the_wall(when)])
    when, value = load.peak("together")
    said = (
        '<p class="lead">In NREL\'s models, homes and commercial buildings together use the most electricity on '
        f"<strong>{_day(when)}</strong>, in the hour that begins at <strong>{_hour(when.hour)}</strong> Eastern "
        f"Standard Time{on_the_wall(when)}: <strong>{html.figure(f'{_mw(value)} MW{marks["together"]}')}</strong>.</p>"
    )
    table = html.table(
        "The highest hour of the year",
        ["", "Load, MW", "Day", "Hour that begins at, Eastern Standard Time"],
        peaks,
    )
    notes = "".join(f'<p class="note">{escape(t)}</p>' for t in (why_not_the_sum(load), HOURLY_ARITHMETIC) if t)
    counted = {
        "homes": _warnings_on(page.data, "census", "nrel_count"),
        "commercial": _warnings_on(page.data, "commercial", "count"),
    }
    cautions = hourly_cautions(load, warned, counted, _section_two(page.data).warnings)
    first = f'<div class="headline">{said}{first_cautions()}</div>'
    then = f'<div class="charts">{"".join(_hourly_charts(load, marks))}</div>'
    # The order for a phone and a screen reader: the headline, the cautions on it, all other cautions, the figures.
    rest = f'<div class="beside-grid"><div>{table}{notes}</div>{then}</div>'
    return f'{title}<div class="hourly-grid">{first}{cautions}{rest}</div>'


def hourly_cautions(
    load: HourlyLoad, warned: Mapping[str, list[int]], counted: Mapping[str, list[int]], warnings: Sequence[str]
) -> str:
    """The box beside the charts. ``warned``: the numbers of the data warnings on each column of the load, ``counted``:
    those on the number of homes and of buildings, ``warnings``: the texts of all, the first being number 1."""
    values: dict[str, Any] = dict(load.models) | {f"{part}_weight": w for part, w in load.weight.items()}
    values["commercial_weight"] = round_together(load.weight["commercial"], digits=2)[0]  # it has a wide range
    values |= {f"{part}_mark": _mark(numbers) for part, numbers in counted.items()}
    gaps = [
        HOURLY_LEFT_OUT.format(
            models=gap.models,
            of=gap.of,
            kind="home" if part == "homes" else "commercial",
            what=SHOWN[part].lower(),
            share=round_together(100 * gap.share, digits=2)[0],
            mark=_mark(warned[part]),
        )
        for part, gap in load.left_out.items()
    ]
    numbers = sorted({n for some in (*warned.values(), *counted.values()) for n in some})
    groups = [("Warnings about the data under these figures", [warnings[n - 1] for n in numbers])] if numbers else []
    all_of_it = [*gaps, HOURLY_CLOCK, HOURLY_MODELS.format(**values), HOURLY_SAME_HOURS, HOURLY_SOLAR, HOURLY_WEEK]
    groups.append(("About these charts", all_of_it))
    groups += [
        (f"{SHOWN[part]}: cautions that come with the data", [for_readers(x) for x in said])
        for part, said in load.cautions.items()
    ]
    inside = "".join(
        f"<h4>{escape(name)}</h4><ul>{''.join(f'<li>{html.figure(x)}</li>' for x in items)}</ul>"
        for name, items in groups
    )
    label = 'aria-label="Be careful with the hourly figures"'
    return f'<aside class="box warnings" {label}><h3>Be careful with these</h3>{inside}</aside>'


def _hourly_charts(load: HourlyLoad, warned: Mapping[str, str]) -> Iterator[str]:
    hours, marks = [_hour(h) for h in range(24)], (0, 6, 12, 18, 23)
    axis, clock = "MW", "Hour that begins at, Eastern Standard Time"
    day = load.peak_day()
    title = f"The day with the highest hour: {_day(load.peak('together')[0])}"
    yield charts.lines(title, axis, clock, _load_lines(day, warned), hours, marks, row_names="Hour begins", wide=True)
    days = [(month, weekend, load.average_day(month, weekend)) for month in MONTHS for weekend in (False, True)]
    top = max(float(table["together"].max()) for _, _, table in days)
    for month, weekend, table in days:
        title = f"Average {'weekend day' if weekend else 'weekday'} in {MONTH_NAMES[month - 1]}"
        lines = _load_lines(table, warned)
        yield charts.lines(title, axis, clock, lines, hours, marks, top=top, row_names="Hour begins")
    months = load.months()
    each = {
        c: Line(SHOWN[c], c, list(map(float, months[c])), [round_together(v)[0] for v in months[c]], warned[c])
        for c in SHOWN
    }
    names = [MONTH_NAMES[int(m) - 1] for m in months.index]
    stack = [each["homes"], each["commercial"]]
    yield charts.columns("Electricity in each month", "GWh", stack, names, each["together"])
    yield _duration(load, warned)


def _duration(load: HourlyLoad, warned: Mapping[str, str]) -> str:
    ordered = load.duration()
    n = len(ordered)
    drawn = ordered.loc[sorted({*range(1, n + 1, 20), n})]
    at = [(int(rank) - 1) / (n - 1) for rank in drawn.index]
    labels = [f"{int(rank) - 1:,}" for rank in drawn.index]
    ranks = [h for h in HOURS_SHOWN if h <= n]
    lines = _load_lines(drawn, warned)
    names = ["Hours with at least this load", *SHOWN.values()]
    data = html.table(
        "Load-duration curve, MW",
        names,
        [[f"{h:,}", *(_mw(float(ordered.loc[h, c])) for c in SHOWN)] for h in ranks],  # type: ignore[arg-type]
        caption=False,
        warned=charts.warned(lines),
    )
    marks = [i for i, rank in enumerate(drawn.index) if (int(rank) - 1) % 2000 == 0]
    note = (
        "Each line is put in order on its own, so one point on the axis is not the same hour for all three, and homes "
        "and commercial buildings do not add up to the line of both together."
    )
    title = "Load-duration curve: the hours of the year, highest load first"
    return charts.lines(title, "MW", "Hours of the year", lines, labels, marks, places=at, data=data, note=note)


# --- method and sources -------------------------------------------------------------------------------------------


def _checksums(data: dict[str, Any]) -> int:
    """How many data files are identified by a checksum in the report's data."""
    found = {f["path"] for part in data["provenance"].values() for f in part["files"]}
    return len(found)


def _downloads(page: Page) -> str:
    return (
        f'<a href="data/{page.stem}.md">the report as text (Markdown)</a> and '
        f'<a href="data/{page.stem}.json">the same with every figure unrounded (JSON)</a>'
    )


def _sources(page: Page, sections: Sequence[dict[str, Any]]) -> str:
    body = "".join(_section(n, s) for n, s in enumerate(sections, 5))
    extra = [
        f"<li>Written beside these pages: {_downloads(page)}.</li>",
        f"<li>{_checksums(page.data):,} data files are identified by a checksum in the JSON file.</li>",
    ]
    if isinstance(page.hourly, HourlyLoad):
        extra.append(
            f"<li>Hourly charts: {page.hourly.files:,} files of NREL's hourly profiles, each compared with its "
            f"recorded checksum when read. Clock: {escape(page.hourly.clock)}.</li>"
        )
    return f"{body}<h3>Files of this report</h3><ul>{''.join(extra)}</ul>"


def method(pages: Sequence[Page]) -> str:
    columns = ["Place", "Homes", "Commercial buildings", "Census", "Seed of the ranges", "Files with a checksum"]
    columns += ["Hourly electricity"]
    head = "".join(f'<th scope="col">{c}</th>' for c in columns)
    rows = ""
    for p in pages:
        made = p.data["provenance"]
        cells = [f"{made[part]['product']} {made[part]['release']}" for part in ("homes", "commercial")]
        cells += [p.data["census"]["period"], str(p.data["options"]["seed"]), f"{_checksums(p.data):,}"]
        cells.append("yes" if isinstance(p.hourly, HourlyLoad) else "no")
        rows += f'<tr><th scope="row"><a href="{p.file}#section-7">{escape(p.name)}</a></th>'
        rows += "".join(f"<td>{escape(c)}</td>" for c in cells) + "</tr>"
    files = "".join(f"<li>{escape(p.name)}: {_downloads(p)}.</li>" for p in pages)
    hourly = (HOURLY_ARITHMETIC, HOURLY_NO_RANGE, HOURLY_CLOCK, HOURLY_WEEK, HOURLY_SOLAR)
    said = "".join(f"<p>{escape(t)}</p>" for t in hourly)
    first = pages[0].data
    main = (
        "<h1>Method and sources</h1><h2>The annual figures</h2>"
        "<p>Every annual figure on this site is a figure of a stock report, rounded as the report rounds it. This site "
        "works out none of its own. The charts draw the figures of the tables.</p>"
        f"<p>{escape(wording.WHAT_THE_NUMBERS_ARE)}</p><p>{escape(wording.WHAT_A_RANGE_MEANS)}</p>"
        '<div class="scroll" role="region" tabindex="0" aria-label="Sources by place"><table>'
        f"<caption>Sources by place</caption><thead><tr>{head}</tr></thead><tbody>{rows}</tbody></table></div>"
        f"<h2>The hourly figures</h2>{said}<h2>The reports</h2><ul>{files}</ul>"
        f"<p>Date: {escape(first['date'])}. Code version: {escape(first['code_version'])}.</p>"
        + _key(_section_two(first).marks, _words_used(first))
    )
    return _document("Method and sources", main, "method.html")


# --- every page ---------------------------------------------------------------------------------------------------


def _key(marks: Sequence[str], words: Sequence[str]) -> str:
    """What the marks and the words mean. The marks in the tables point to these entries."""
    ids = {**html.MARK_IDS, "[warning 1]": "mark-warning"}
    items = ""
    for mark in marks:
        found = next((i for sign, i in ids.items() if mark.startswith(sign)), None)
        if found is None:
            raise AssertionError(f"the report has a mark that this site does not know: {mark}")
        items += f'<li id="{found}">{html.prose(mark) if found != "mark-no-range" else escape(mark)}</li>'
    terms = ""
    for word in words:
        term, _, meaning = word.partition(": ")
        terms += f"<dt>{escape(term)}</dt><dd>{escape(meaning)}</dd>"
    return (
        f'<details class="box key-box" open><summary>What the marks in the tables mean</summary>'
        f"<ul>{items}</ul></details>"
        f'<details class="box key-box"><summary>Words used</summary><dl>{terms}</dl></details>'
    )


def _document(title: str, main: str, file: str) -> str:
    links = [("index.html", "All places"), ("method.html", "Method and sources")]
    nav = "".join(
        f'<a href="{to}"{" aria-current=" + chr(34) + "page" + chr(34) if to == file else ""}>{name}</a>'
        for to, name in links
    )
    return (
        '<!DOCTYPE html>\n<html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f'<title>{escape(title)} - {SITE}</title><link rel="icon" href="data:,">'
        '<link rel="stylesheet" href="style.css"><script src="site.js" defer></script></head><body>'
        f'<a class="skip" href="#main">Skip to the content</a><header><strong>{SITE}</strong>'
        f'<nav aria-label="Site">{nav}</nav></header><main id="main">{main}</main><footer>'
        "<p>Modelled, not metered. This site only shows results; it changes nothing and sends nothing anywhere.</p>"
        "</footer></body></html>\n"
    )
