"""What the charts of the results viewer draw, against the tables below them (S1-10 review). Faults planted in the
drawing code were not noticed by test_site.py. All of these pass today."""

from __future__ import annotations

import datetime
import re

import pytest

from microgrid.reports.site import build_site
from tests.reports.helpers import write_data
from tests.reports.site_helpers import Node, read_page, rows, write_hourly

HEIGHT, KINDS = 220, {"homes": "Homes", "commercial": "Commercial buildings", "together": "Together"}


@pytest.fixture(scope="module")
def page(tmp_path_factory):
    folder = tmp_path_factory.mktemp("qa-charts")
    write_data(folder / "data")
    write_hourly(folder / "data")
    date = datetime.date(2026, 12, 24)
    build_site(folder / "data", folder / "s", places=["montgomery"], census_vintage=2019, resamples=200, date=date)
    return read_page(folder / "s/place-montgomery.html")


def number(text: str) -> float:
    return float(text.replace(",", ""))


def hourly(page: Node, start: str) -> list[Node]:
    figures = page.one("section", id="panel-hourly").all("figure")
    return [f for f in figures if f.one("figcaption").text.startswith(start)]


def per_unit(figure: Node) -> float:
    """Height of one unit on the y axis, from the axis's own labels and lines, which must start at zero."""
    labels = [number(t.text) for t in figure.all("text", cls="tick") if t.attrs["x"] == "-8"]
    heights = [float(g.attrs["y1"]) for g in figure.all("line", cls="grid")]
    assert labels[0] == 0 and heights[0] - heights[-1] == pytest.approx(HEIGHT)
    for label, height in zip(labels, heights, strict=True):
        assert (heights[0] - height) / HEIGHT == pytest.approx(label / labels[-1], abs=1e-3)
    return HEIGHT / labels[-1]


@pytest.mark.parametrize("start", ["The day with", "Average "])
def test_lines_are_drawn_at_the_height_of_their_figures_and_stay_inside(page, start):
    for figure in hourly(page, start):
        unit, table = per_unit(figure), rows(figure.one("table"))
        for line in figure.all("polyline"):
            column = table[0].index(KINDS[line.attrs["class"].split()[1]])
            points = [tuple(map(float, p.split(","))) for p in line.attrs["points"].split()]
            assert [x for x, _ in points] == pytest.approx([1000 * (h + 0.5) / 24 for h in range(24)], abs=0.01)
            assert all(0 <= y <= HEIGHT for _, y in points)
            shown = [number(r[column]) * unit for r in table[1:]]
            assert [HEIGHT - y for _, y in points] == pytest.approx(shown, abs=1.2)


def test_the_load_duration_curve_is_drawn_at_its_hours(page):
    (figure,) = hourly(page, "Load-duration")
    unit, table = per_unit(figure), rows(figure.one("table"))
    for line in figure.all("polyline"):
        column = table[0].index(KINDS[line.attrs["class"].split()[1]])
        points = [tuple(map(float, p.split(","))) for p in line.attrs["points"].split()]
        for row in table[1:]:
            rank = number(row[0])
            x, y = min(points, key=lambda p: abs(p[0] / 1000 * 8759 + 1 - rank))
            assert abs(x / 1000 * 8759 + 1 - rank) <= 11
            if rank == 1 or rank > 200:  # between, the curve is too steep for the points drawn
                assert HEIGHT - y == pytest.approx(number(row[column]) * unit, abs=1.5)


def test_month_columns_have_the_height_of_their_figures(page):
    (figure,) = hourly(page, "Electricity in each month")
    unit, table = per_unit(figure), rows(figure.one("table"))
    assert [t.text for t in figure.all("text", cls="axis")] == ["GWh"]
    for kind in ("homes", "commercial"):
        column = table[0].index(KINDS[kind])
        tall = [float(b.attrs["height"]) + (2 if kind == "commercial" else 0) for b in figure.all("rect", cls=kind)]
        assert tall == pytest.approx([number(r[column]) * unit for r in table[1:]], abs=1.2)


def test_the_legend_has_the_colour_of_its_line(page):
    for figure in hourly(page, ""):
        keys = figure.one("p", cls="legend").all("span")
        assert keys
        for key in keys:
            (sign,) = key.all("i")
            assert KINDS[sign.attrs["class"].split()[-1]] == key.text


def test_bars_have_the_length_that_the_axis_says(page):
    for panel in ("panel-homes", "panel-commercial"):
        for figure in page.one("section", id=panel).all("figure"):
            labels = [t for t in figure.all("text", cls="tick")]
            assert number(labels[0].text) == 0 and labels[-1].attrs["x"] == "100%"
            top = number(labels[-1].text)
            values = [t.text for t in figure.all("text", cls="value")]
            for bar, text in zip(figure.all("rect", cls="bar"), values, strict=True):
                value = number(re.match(r"[0-9.,]+", text)[0])  # type: ignore[index]
                assert float(bar.attrs["width"].rstrip("%")) / 100 * top == pytest.approx(value, rel=0.06, abs=1e-3)


def test_the_clock_is_explained_the_right_way_round(page):
    aside = page.one("section", id="panel-hourly").one("aside").text
    assert "the clocks on the wall are an hour later: 17:00 in July on these charts is 6 p.m." in aside
