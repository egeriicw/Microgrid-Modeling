"""Independent review of the results viewer (S1-10): docs/validation/s1-10-viewer-review.md. Synthetic data only."""

from __future__ import annotations

import datetime
import json
import re
import subprocess

import pytest

from microgrid.reports import ReportError
from microgrid.reports.site import build_site
from tests.reports.helpers import write_data
from tests.reports.site_helpers import read_page, rows, write_hourly

FAST = {"census_vintage": 2019, "resamples": 200, "date": datetime.date(2026, 12, 24)}
EVIL = """Evil <script>alert(1)</script> "quoted" 'single' & Co"""


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    folder = tmp_path_factory.mktemp("qa") / "data"
    write_data(folder)
    write_hourly(folder)
    places = folder / "outside/places.yaml"
    places.write_text(places.read_text() + f"  - {{key: evil, name: {json.dumps(EVIL)}, counties: ['24031']}}\n")
    return folder


@pytest.fixture(scope="module")
def site(root, tmp_path_factory):
    out = tmp_path_factory.mktemp("qa-out") / "site"
    build_site(root, out, places=["montgomery", "evil"], **FAST)
    return out


@pytest.fixture(scope="module")
def panel(site):
    return read_page(site / "place-montgomery.html").one("section", id="panel-hourly")


# --- defects: these fail until the viewer is changed ----------------------------------------------------------------


def test_hourly_figures_carry_the_warning_that_the_same_electricity_has_in_the_report(site, panel):
    """The report marks commercial electricity [warning 1]. The hourly tab shows the same electricity by the hour."""
    data = json.loads((site / "data/place-montgomery.json").read_text())
    headline = next(b for b in data["sections"][0]["blocks"] if b["type"] == "table")
    (cell,) = [row[1] for row in headline["rows"] if row[0].startswith("Commercial electricity")]
    assert cell["data_warnings"] == [1]
    table = next(t for t in panel.all("table") if t.all("caption"))
    commercial, together = rows(table)[2:4]
    assert "[warning 1]" in " ".join(commercial) and "[warning 1]" in " ".join(together)


def test_hourly_cautions_come_before_the_hourly_figures(panel):
    """On a phone, and for a screen reader, the order of the file is the order of the page."""
    nodes = [id(n) for n in panel.all()]
    assert nodes.index(id(panel.one("div", cls="first"))) < nodes.index(id(panel.all("table")[0]))


def test_the_headline_of_the_hourly_tab_says_that_it_is_modelled(panel):
    assert re.search(r"model", panel.one("p", cls="lead").text)


def test_the_hourly_tab_says_that_some_kinds_of_building_are_missing(panel):
    """ComStock has no churches, theatres and so on (section 4 of the report), so this is not the load of the place."""
    assert re.search(r"does not (have|cover)|leaves? out|covers only|not all the electricity", panel.text)


def test_an_editors_note_is_not_shown_to_the_reader(panel):
    """ "[verify for this one]" is a note of the project to itself, and looks like a mark that the key explains."""
    assert "[verify" not in panel.text


def test_the_peak_table_says_why_together_is_not_the_sum(panel):
    before_charts = panel.one("div", cls="beside-grid").children[0]
    assert re.search(r"not (the sum|add up)|different (hours|times)", before_charts.text)


def test_a_site_that_git_tracks_is_refused_before_anything_is_replaced(root, tmp_path):
    out = tmp_path / "repo/site"
    build_site(root, out, places=["montgomery"], **FAST)
    for command in (["init", "-q"], ["add", "-A"]):
        subprocess.run(["git", "-C", str(tmp_path / "repo"), *command], check=True)
    before = {p: p.read_bytes() for p in out.rglob("*") if p.is_file()}
    with pytest.raises(Exception, match="git"):
        build_site(root, out, places=["montgomery"], overwrite=True, **(FAST | {"date": datetime.date(2026, 12, 25)}))
    assert {p: p.read_bytes() for p in out.rglob("*") if p.is_file()} == before


def test_the_data_file_names_no_folder_of_this_computer(site, root):
    """The JSON names the full path of a census file that is missing; with the user's name in it, on a real computer."""
    for path in site.glob("data/*"):
        assert str(root) not in path.read_text(), path.name


# --- checks that pass -----------------------------------------------------------------------------------------------


def test_a_hostile_place_name_is_only_text(site):
    for name in ("place-evil.html", "index.html", "method.html"):
        text = (site / name).read_text()
        assert "<script>alert" not in text and "alert(1)" in text
        page = read_page(site / name)
        assert len(page.all("script")) == 1 and EVIL in page.text


def test_pages_name_no_folder_of_this_computer(site, root):
    for path in site.glob("*.html"):
        assert str(root) not in path.read_text() and str(site) not in path.read_text()


def test_charts_state_the_unit_of_their_axis(panel, site):
    page = read_page(site / "place-montgomery.html")
    hourly = {f.one("figcaption").text for f in panel.all("figure")}
    for figure in page.all("figure"):
        title, axis = figure.one("figcaption").text, [t.text for t in figure.all("text", cls="axis")]
        if title in hourly:
            assert ("GWh" if "month" in title else "MW") in axis, title
        else:
            share = title.startswith(("Homes by", "Floor area"))
            assert len(axis) == 1 and axis[0].startswith("%" if share else "GWh a year"), title


def test_a_section_with_warned_figures_leads_to_the_warning_before_its_charts(site):
    panel = read_page(site / "place-montgomery.html").one("section", id="panel-commercial")
    nodes = [id(n) for n in panel.all()]
    pointer = panel.all("p", cls="caution")[0]
    assert "warning 1" in pointer.text and nodes.index(id(pointer)) < nodes.index(id(panel.all("figure")[0]))


def test_a_card_without_a_warning_does_not_say_that_the_data_is_good(root, tmp_path, monkeypatch):
    monkeypatch.setattr("microgrid.reports.stock_report.warnings_for", lambda *args, **more: ())
    build_site(root, tmp_path / "s", places=["montgomery"], **FAST)
    assert read_page(tmp_path / "s/index.html").one(cls="flag").text == "0 data warnings on file"


def test_nothing_is_written_inside_the_data_folder(root):
    before = sorted(p.relative_to(root) for p in root.rglob("*"))
    with pytest.raises(ReportError, match="data root"):
        build_site(root, root / "site", places=["montgomery"], **FAST)
    assert sorted(p.relative_to(root) for p in root.rglob("*")) == before
