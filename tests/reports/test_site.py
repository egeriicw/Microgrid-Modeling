"""The website of stage 1 results: every figure is the report's, or is worked out from the hours as stated (S1-10)."""

from __future__ import annotations

import datetime
import json
import re
import shutil

import numpy as np
import pytest

from microgrid.reports import ReportError, build_stock_report
from microgrid.reports.figures import round_together
from microgrid.reports.site import build_site
from microgrid.reports.site import charts as charts_module
from microgrid.reports.site.html import figure
from microgrid.reports.site.pages import for_readers
from tests.reports.helpers import write_data
from tests.reports.site_helpers import ANNUAL, HOURS, read_page, rows, shape, write_hourly

DAY = datetime.date(2026, 12, 24)
FAST = {"census_vintage": 2019, "resamples": 200, "date": DAY}
STEMS = {"place-montgomery": {"place": "montgomery"}, "place-bethesda": {"place": "bethesda"}}
STEMS |= {"place-nowhere": {"place": "nowhere"}, "state-md": {"state": "MD"}}


@pytest.fixture(scope="module")
def bare(tmp_path_factory):
    folder = tmp_path_factory.mktemp("bare") / "data"
    write_data(folder)
    return folder


@pytest.fixture(scope="module")
def root(bare, tmp_path_factory):
    folder = tmp_path_factory.mktemp("site") / "data"
    shutil.copytree(bare, folder)
    write_hourly(folder)
    return folder


def build(root, out, places=("montgomery",), states=(), **more):
    return build_site(root, out, places=places, states=states, **(FAST | more))


@pytest.fixture(scope="module")
def site(root, tmp_path_factory):
    out = tmp_path_factory.mktemp("out") / "site"
    build(root, out, ("montgomery", "bethesda", "nowhere"), ("MD",))
    return out


@pytest.fixture(scope="module")
def reports(root):
    return {stem: build_stock_report(root, **where, **FAST).data for stem, where in STEMS.items()}


@pytest.fixture(scope="module")
def pages(site):
    return {p.stem: read_page(p) for p in site.glob("*.html")}  # which refuses HTML that is not well-formed


def blocks(data, kind):
    return [b for s in data["sections"] for b in s["blocks"] if b["type"] == kind]


def shown(cell):
    return cell["text"] if isinstance(cell, dict) else str(cell)


def squeeze(text):
    return " ".join(text.split())


# --- the figures of the report --------------------------------------------------------------------------------------


@pytest.mark.parametrize("stem", STEMS)
def test_every_table_of_the_report_is_shown_cell_by_cell(reports, pages, stem):
    named = {t.one("caption").text: rows(t) for t in pages[stem].all("table") if t.all("caption")}
    tables = blocks(reports[stem], "table")
    assert len(tables) > 15
    for t in tables:
        assert named[t["title"]] == [t["columns"], *([shown(c) for c in row] for row in t["rows"])], t["title"]


@pytest.mark.parametrize("stem", STEMS)
def test_every_text_note_and_list_item_of_the_report_is_shown(reports, pages, stem):
    text = squeeze(pages[stem].text)
    # Said by a heading of the page, or by a link to the warnings, in place of the report's own line.
    replaced = {"Marks used in the tables:", "Words used in this report:", "Warnings about the data in this report:"}
    said = [b["text"] for b in blocks(reports[stem], "text")]
    said += [n for t in blocks(reports[stem], "table") for n in t["notes"]]
    for s in set(said) - replaced:
        assert squeeze(s) in text, s
    words = reports[stem]["sections"][1]["blocks"][-1]["items"]
    for item in (i for b in blocks(reports[stem], "list") for i in b["items"]):
        parts = item.split(": ", 1) if item in words else [item]  # the glossary has a term and its meaning
        assert all(squeeze(p) in text for p in parts), item


@pytest.mark.parametrize("stem", STEMS)
def test_every_warning_is_in_full_at_the_top_and_every_mark_of_it_leads_there(reports, pages, stem):
    page, warnings = pages[stem], reports[stem]["warnings"]
    assert warnings
    box = page.one("section", id="warnings")
    for n, w in enumerate(warnings, 1):
        assert w["text"] in box.one("li", id=f"warning-{n}").text
    before_tabs = page.one("main").children
    assert before_tabs.index(box) < before_tabs.index(page.one("nav", cls="tabs"))
    ids = {n.attrs["id"] for n in page.all() if "id" in n.attrs}
    marks = page.all("a", cls="warn")
    assert marks and all(m.attrs["href"].removeprefix("#") in ids for m in marks)


@pytest.mark.parametrize("stem", STEMS)
def test_every_mark_is_explained(reports, pages, stem):
    page = pages[stem]
    every = [c for t in blocks(reports[stem], "table") for row in t["rows"] for c in row if isinstance(c, dict)]
    text = " ".join(c["text"] for c in every)
    for mark, name in {"(no range)": "no-range", "(fixed)": "fixed", "[too narrow]": "too-narrow"}.items():
        captioned = [t for t in page.all("table") if t.all("caption")]
        found = [m for t in captioned for m in t.all("button", cls="mark") if m.text == mark]
        assert len(found) == text.count(mark) > 0, mark
        assert {m.attrs["data-tip"] for m in found} == {f"mark-{name}"}
        assert page.one("li", id=f"mark-{name}").text.startswith(mark)
    for m in page.all(cls="mark"):
        assert all(page.all("li", id=i) for i in m.attrs["data-tip"].split())


def test_a_figure_keeps_its_text_and_is_escaped():
    cell = {"text": "5 (4 to <b>) [few models] [too narrow] [warnings 1, 2]", "marks": []}
    out = figure(cell)
    assert "&lt;b&gt;" in out and 'data-tip="warning-1 warning-2"' in out and 'data-tip="mark-too-narrow"' in out
    assert re.sub("<[^>]+>", "", out).replace("&lt;", "<").replace("&gt;", ">") == cell["text"]


# --- the charts of the report ---------------------------------------------------------------------------------------


def chart(page, title):
    (found,) = [f for f in page.all("figure") if f.one("figcaption").text == title]
    return found


def column(data, section, by, figure_name, measure):
    out = []
    for b in data["sections"][section]["blocks"]:
        for row in b.get("rows", []):
            for c in row[1:]:
                s = c["source"] if isinstance(c, dict) else {}
                if (s.get("by"), s.get("figure"), s.get("measure")) == (by, figure_name, measure):
                    out.append((row[0], c))
    return out[:-1]  # the last row is all of them


E, G = "annual_energy.electricity.total", "annual_energy.natural_gas.total"
BAR_CHARTS = [
    ("Homes by building type", 2, "building_use", "share_of_count", None),
    ("Homes by main heating fuel", 2, "heating_fuel", "share_of_count", None),
    ("Electricity used by homes, by building type", 2, "building_use", "total", E),
    ("Gas used by homes, by building type", 2, "building_use", "total", G),
    ("Floor area by building use", 3, "building_use", "share_of_total", "floor_area"),
    ("Electricity used by commercial buildings, by building use", 3, "building_use", "total", E),
    ("Gas used by commercial buildings, by building use", 3, "building_use", "total", G),
]


@pytest.mark.parametrize("title, section, by, name, measure", BAR_CHARTS)
@pytest.mark.parametrize("stem", ["place-montgomery", "state-md"])
def test_bars_are_the_figures_of_the_table_sorted_with_their_ranges(
    reports, pages, stem, title, section, by, name, measure
):
    expected = sorted(column(reports[stem], section, by, name, measure), key=lambda x: -x[1]["value"])
    found = chart(pages[stem], title)
    assert [r for r in rows(found.one("table"))][1:] == [[n, c["text"]] for n, c in expected]
    assert [t.text for t in found.all("text", cls="value")] == [c["text"] for _, c in expected]
    assert [t.text for t in found.all("text", cls="name")] == [n for n, _ in expected]
    widths = [float(b.attrs["width"].rstrip("%")) for b in found.all("rect", cls="bar")]
    values = [c["value"] for _, c in expected]
    np.testing.assert_allclose(np.array(widths) * values[0], np.array(values) * widths[0], atol=0.02 * values[0])
    ranged = [c for _, c in expected if c["low"] is not None and c["high"] > c["low"]]
    whiskers = [w for w in found.all("line", cls="whisker") if w.attrs["y1"] == w.attrs["y2"]]
    assert len(whiskers) == len(ranged)
    for w, c in zip(whiskers, ranged, strict=True):
        ends = [float(w.attrs[x].rstrip("%")) for x in ("x1", "x2")]
        np.testing.assert_allclose(ends, [c[k] / values[0] * widths[0] for k in ("low", "high")], atol=0.02)
    assert ("sampling only" in found.text) == bool(ranged)


def test_the_fuel_chart_leaves_out_the_total_of_all_fuels(reports, pages):
    found = chart(pages["place-montgomery"], "Energy used by homes, by fuel")
    names = [t.text for t in found.all("text", cls="name")]
    assert "Electricity" in names and "All fuels" not in names


@pytest.mark.parametrize("top, expected", [(0, [0, 1]), (1, [0, 0.25, 0.5, 0.75, 1]), (2151, [0, 1000, 2000, 3000])])
def test_the_marks_of_an_axis_are_round_and_reach_the_top(top, expected):
    assert charts_module.ticks(top) == expected


def test_every_chart_has_a_name_an_axis_title_and_a_table(pages):
    seen = 0
    for page in pages.values():
        for f in page.all("figure"):
            seen += 1
            assert f.one("svg", role="img").attrs["aria-label"] and f.all("text", cls="axis") and f.one("table")
        for t in page.all("table"):
            assert all(h.attrs.get("scope") in ("col", "row") for h in t.all("th"))
        ids = [n.attrs["id"] for n in page.all() if "id" in n.attrs]
        assert len(ids) == len(set(ids))
        assert len(page.all("h1")) == 1
    assert seen > 30


# --- the hourly tab -------------------------------------------------------------------------------------------------


@pytest.fixture(scope="module")
def load():
    """MW in each hour, worked out here without the code under test. Weights as in helpers.py: a home model stands for
    the weight of the synthetic file, a shop for 1 + i % 4."""
    from microgrid.stock import build_stock_table  # only for the weight of a home

    def of(root):
        table = build_stock_table("resstock", "2025_release_1", "amy2018", "MD", root).table
        per_home = float(table["weight"].iloc[0])
        homes = sum(per_home * kwh * shape("resstock", m) for m, kwh in ANNUAL["resstock"].items())
        weight = {m: 1.0 + (m - 100) % 4 for m in ANNUAL["comstock"]}
        shops = sum(weight[m] * kwh * shape("comstock", m) for m, kwh in ANNUAL["comstock"].items())
        return {"homes": homes / 1000, "commercial": shops / 1000, "together": (homes + shops) / 1000}

    return of


def three(value):
    return round_together(value)[0]


def test_the_peak_is_named_with_its_load_day_and_hour(pages, root, load):
    panel = pages["place-montgomery"].one("section", id="panel-hourly")
    table = next(t for t in panel.all("table") if t.all("caption"))
    marks = ("", " [warning 1]", " [warning 1]")  # as the report marks the annual electricity
    for row, series, mark in zip(rows(table)[1:], load(root).values(), marks, strict=True):
        i = int(np.argmax(series))
        assert (
            row[1] == three(series[i]) + mark and str(HOURS[i].day) in row[2] and row[3].startswith(f"{HOURS[i]:%H}:00")
        )
        assert HOURS[i].strftime("%A") in row[2] and HOURS[i].strftime("%B") in row[2]
        summer = 4 <= HOURS[i].month <= 10  # for the days of the change see test_site_fixes.py
        assert (f"{HOURS[i].hour + 1:02d}:00 on the wall" in row[3]) == summer
    assert f"{three(load(root)['together'].max())} MW" in panel.one("p", cls="lead").text


def test_the_hourly_charts_are_the_hours_picked_averaged_added_and_sorted(pages, root, load):
    panel, mw = pages["place-montgomery"].one("section", id="panel-hourly"), load(root)
    found = {f.one("figcaption").text: rows(f.one("table"))[1:] for f in panel.all("figure")}
    assert len(found) == 7
    peak = HOURS[int(np.argmax(mw["together"]))]
    day = np.asarray(HOURS.day_of_year == peak.day_of_year)
    (title,) = [t for t in found if t.startswith("The day with the highest hour")]
    assert found[title] == [[f"{h:02d}:00", *(three(s[day][h]) for s in mw.values())] for h in range(24)]
    for month, name in ((1, "January"), (7, "July")):
        for weekend, words in ((False, "weekday"), (True, "weekend day")):
            chosen = (HOURS.month == month) & ((HOURS.day_of_week >= 5) == weekend)
            means = [[three(s[chosen & (HOURS.hour == h)].mean()) for s in mw.values()] for h in range(24)]
            assert [r[1:] for r in found[f"Average {words} in {name}"]] == means
    months = [[three(s[HOURS.month == m].sum() / 1000) for s in mw.values()] for m in range(1, 13)]
    assert [r[1:] for r in found["Electricity in each month"]] == months
    curve = found["Load-duration curve: the hours of the year, highest load first"]
    ordered = {k: np.sort(s)[::-1] for k, s in mw.items()}
    assert curve[0][0] == "1" and curve[-1][0] == "8,760"
    for row in curve:
        assert row[1:] == [three(s[int(row[0].replace(",", "")) - 1]) for s in ordered.values()]


def test_every_caution_of_the_profiles_is_beside_the_charts(pages, root):
    from microgrid.profiles import load_profiles

    aside = pages["place-montgomery"].one("section", id="panel-hourly").one("aside").text
    for product, annual in ANNUAL.items():
        p = load_profiles(list(map(str, annual)), product, "MD", root, columns=["hourly_energy.electricity.total"])
        assert p.provenance.cautions and all(for_readers(c) in aside for c in p.provenance.cautions)
    assert "60 home models" in aside and "an hour later" in aside
    assert "left out" not in aside


def test_a_city_says_that_it_has_only_its_countys_hours_and_leads_there(pages):
    panel = pages["place-bethesda"].one("section", id="panel-hourly")
    assert not panel.all("svg") and "is a city" in panel.text and "24031" in panel.text
    assert panel.one("a").attrs["href"] == "place-montgomery.html#hourly"


def test_a_state_with_only_some_models_shows_no_chart(pages):
    panel = pages["state-md"].one("section", id="panel-hourly")
    assert not panel.all("svg") and "60 of the 80 home models" in panel.text


def test_a_place_without_any_hourly_data_says_so(bare, tmp_path):
    build(bare, tmp_path / "s")
    panel = read_page(tmp_path / "s/place-montgomery.html").one("section", id="panel-hourly")
    assert not panel.all("svg") and "No hourly data has been downloaded for Maryland" in panel.text
    assert "Hourly electricity: not available" in read_page(tmp_path / "s/index.html").text


def test_a_few_models_without_hours_are_left_out_and_the_page_says_how_much(bare, tmp_path):
    root = tmp_path / "data"
    shutil.copytree(bare, root)
    write_hourly(root, without=(100,))
    build(root, tmp_path / "s")
    aside = read_page(tmp_path / "s/place-montgomery.html").one("aside").text
    total = sum((1.0 + (m - 100) % 4) * kwh for m, kwh in ANNUAL["comstock"].items())
    share = round_together(100 * 200000 / total, digits=2)[0]
    assert "1 of the 161 commercial models have no hourly data" in aside and f"{share}% of the electricity" in aside


def test_hours_that_do_not_add_up_to_the_annual_table_are_refused(bare, tmp_path):
    root = tmp_path / "data"
    shutil.copytree(bare, root)
    write_hourly(root, factor=1.001)
    with pytest.raises(ReportError, match="do not belong together"):
        build(root, tmp_path / "s")
    assert not (tmp_path / "s").exists()


# --- the home and method pages ----------------------------------------------------------------------------------------


def test_the_home_page_has_a_card_per_place_with_the_headline_figures(reports, pages):
    cards = pages["index"].all("article", cls="card")
    assert len(cards) == len(STEMS)
    for card, stem in zip(cards, STEMS, strict=True):
        data = reports[stem]
        assert card.one("h3").text == data["place"]["name"]
        assert card.one("h3").one("a").attrs["href"] == f"{stem}.html"
        headline = data["sections"][0]["blocks"]
        table = next(b for b in headline if b["type"] == "table")
        for name, value, beside in table["rows"]:
            assert name in card.text and shown(value) in card.text and shown(beside) in card.text
        n = len(data["warnings"])
        assert f"{n} data warning" in card.one(cls="flag").text
    for words in (
        "modelled, not metered",
        "It does not say how accurate the figure is",
        "more electricity in the model",
    ):
        assert words in pages["index"].one("section", cls="read").text


def test_method_and_sources_name_releases_seed_files_and_reports(reports, pages, site):
    table = rows(pages["method"].one("table"))
    assert [r[0] for r in table[1:]] == [d["place"]["name"] for d in reports.values()]
    data = reports["place-montgomery"]
    files = {f["path"] for part in data["provenance"].values() for f in part["files"]}
    assert table[1][1:6] == ["resstock 2025_release_1", "comstock 2025_release_3", "2015-2019"] + [
        str(data["options"]["seed"]),
        str(len(files)),
    ]
    for stem, d in reports.items():
        assert json.loads((site / f"data/{stem}.json").read_text())["sections"] == d["sections"]
        assert (site / f"data/{stem}.md").read_text().startswith("# Building stock report: ")


def test_every_link_leads_to_something(pages, site):
    for stem, page in pages.items():
        for a in page.all("a"):
            file, _, part = a.attrs["href"].partition("#")
            assert not file or (site / file).is_file()
            if part:
                target = pages[file.removesuffix(".html")] if file else page
                assert target.all(id=part), (stem, a.attrs["href"])


# --- nothing from outside, the same every time ---------------------------------------------------------------------------


def test_nothing_is_loaded_from_elsewhere(site, pages):
    for path in (p for p in site.iterdir() if p.is_file()):
        text = path.read_text()
        assert not re.search(r"url\(|@import|fetch\(|XMLHttp|=\"//", text), path.name
        # An address may be named in the words of a warning, as its source, and nowhere else.
        words = pages[path.stem].text if path.suffix == ".html" else ""
        assert len(re.findall("https?:", text)) == len(re.findall("https?:", words)), path.name
    for page in pages.values():
        for n in page.all():
            for name in ("src", "href"):
                assert not re.match(r"[a-z]+:|//", n.attrs.get(name) or "") or n.attrs[name] == "data:,"
            assert not any(name.startswith("on") or name == "style" for name in n.attrs)


def test_the_same_input_gives_the_same_files(root, site, tmp_path):
    build(root, tmp_path / "s", ("montgomery", "bethesda", "nowhere"), ("MD",))
    names = sorted(p.relative_to(site).as_posix() for p in site.rglob("*") if p.is_file())
    assert names == sorted(p.relative_to(tmp_path / "s").as_posix() for p in (tmp_path / "s").rglob("*") if p.is_file())
    assert all((site / n).read_bytes() == (tmp_path / "s" / n).read_bytes() for n in names)


def test_text_has_enough_contrast():
    from importlib.resources import files

    css = (files("microgrid.reports.site") / "assets/style.css").read_text()
    colour = dict(re.findall(r"--([a-z-]+): (#[0-9a-f]{6});", css))

    def light(name):
        parts = [int(colour[name][i : i + 2], 16) / 255 for i in (1, 3, 5)]
        linear = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in parts]
        return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]

    def contrast(a, b):
        low, high = sorted((light(a), light(b)))
        return (high + 0.05) / (low + 0.05)

    for ink in ("ink", "muted", "link", "warn-ink"):
        assert all(contrast(ink, back) >= 4.5 for back in ("page", "surface", "warn-surface")), ink
    assert all(contrast(mark, "surface") >= 3 for mark in ("homes", "commercial", "together"))


# --- where it is written ------------------------------------------------------------------------------------------------


def test_a_site_is_replaced_only_when_asked_and_only_its_own_files(bare, tmp_path):
    out = tmp_path / "s"
    build(bare, out, ("montgomery", "bethesda"))
    (out / "mine.txt").write_text("mine")
    with pytest.raises(ReportError, match="--force"):
        build(bare, out)
    build(bare, out, overwrite=True)
    assert (out / "mine.txt").read_text() == "mine"
    assert not (out / "place-bethesda.html").exists() and not (out / "data/place-bethesda.json").exists()


def test_a_folder_with_other_files_or_in_the_data_is_refused(bare, tmp_path):
    (tmp_path / "s").mkdir()
    (tmp_path / "s/site.json").write_text('{"made_by": "python -m microgrid.reports site", "files": ["../x"]}')
    with pytest.raises(ReportError, match="not a site"):
        build(bare, tmp_path / "s", overwrite=True)
    with pytest.raises(ReportError, match="data root"):
        build(bare, bare / "site")
    with pytest.raises(ReportError, match="at least one"):
        build(bare, tmp_path / "t", ())


def test_all_places(bare, tmp_path):
    root = tmp_path / "data"
    shutil.copytree(bare, root)
    places = root / "outside/places.yaml"
    places.write_text("\n".join(x for x in places.read_text().splitlines() if "across" not in x) + "\n")
    out = tmp_path / "s"
    build(root, out, (), all_places=True)
    assert {p.stem for p in out.glob("place-*.html")} == {s for s in STEMS if s.startswith("place")}
