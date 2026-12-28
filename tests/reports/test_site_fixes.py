"""The mended findings of the review of the results viewer (S1-14): docs/validation/s1-10-viewer-review.md."""

from __future__ import annotations

import datetime
import json
import re
import shutil
import socket
import struct
import subprocess
import threading
import time

import numpy as np
import pandas as pd
import pytest

from microgrid.reports import ReportError, wording
from microgrid.reports.__main__ import main
from microgrid.reports.site import build as build_module
from microgrid.reports.site import build_site, charts, hourly, make_server, pages
from microgrid.reports.site.hourly import HourlyLoad
from tests.reports.helpers import write_data
from tests.reports.site_helpers import ANNUAL, HOURS, read_page, rows, write_hourly

FAST = {"census_vintage": 2019, "resamples": 200, "date": datetime.date(2026, 12, 24)}


def build(root, out, places=("montgomery",), **more):
    return build_site(root, out, places=places, **(FAST | more))


@pytest.fixture(scope="module")
def bare(tmp_path_factory):
    folder = tmp_path_factory.mktemp("fix-bare") / "data"
    write_data(folder)
    return folder


@pytest.fixture(scope="module")
def root(bare, tmp_path_factory):
    folder = tmp_path_factory.mktemp("fix") / "data"
    shutil.copytree(bare, folder)
    write_hourly(folder)
    return folder


@pytest.fixture(scope="module")
def site(root, tmp_path_factory):
    out = tmp_path_factory.mktemp("fix-out") / "site"
    build(root, out, ("montgomery", "bethesda"))
    return out


@pytest.fixture(scope="module")
def page(site):
    return read_page(site / "place-montgomery.html")


@pytest.fixture(scope="module")
def panel(page):
    return page.one("section", id="panel-hourly")


@pytest.fixture
def small(bare, tmp_path):
    """A site without hourly data, which is quick to make."""
    out = tmp_path / "place/site"
    build(bare, out)
    return out


def contents(folder):
    return {p.relative_to(folder).as_posix(): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


# --- H1: the marks of the annual figures on the hourly ones ----------------------------------------------------------


def test_the_headline_and_every_hourly_chart_and_its_table_carry_the_mark(page, panel):
    assert re.search(r"MW \[warning 1\]", panel.one("p", cls="lead").text)
    for figure in panel.all("figure"):
        for words in (figure.one("p", cls="warned").text, figure.one("table").one("caption").text):
            assert words == "Commercial buildings and Together: [warning 1]"
        assert "Commercial buildings and Together: [warning 1]" in figure.one("svg", role="img").attrs["aria-label"]
        for title in figure.all("title"):
            said = title.text.split(": ", 1)[1]
            for part in said.split("; "):
                assert ("[warning 1]" in part) == (not part.startswith("Homes")), part
    assert all(a.attrs["href"] == "#warning-1" for a in panel.all("a", cls="warn"))


def test_the_warning_is_restated_in_full_in_the_hourly_tab(page, panel):
    full = page.one("li", id="warning-1").text
    assert full.startswith("WARNING 1: ") and full in panel.one("aside").text


def test_the_number_of_commercial_buildings_carries_the_mark_of_the_count(panel):
    assert re.search(r"161 commercial models for about [0-9,]+ buildings \[warning 1\]", panel.one("aside").text)
    assert re.search(r"60 home models stand for [0-9,]+ homes, ", panel.one("aside").text)


def test_the_marks_follow_the_report_and_not_the_place(site):
    """The same page, made from a report without warnings, and from one that warns of homes."""
    data = json.loads((site / "data/place-montgomery.json").read_text())
    assert pages.warned_hours(data) == {"homes": [], "commercial": [1], "together": [1]}
    for b in (b for s in data["sections"] for b in s["blocks"]):
        for cell in (c for row in b.get("rows", ()) for c in row if isinstance(c, dict)):
            source = cell["source"]
            cell.pop("data_warnings", None)
            if (source["part"], source.get("by"), source["figure"], source.get("measure")) == (
                "homes",
                None,
                "total",
                "annual_energy.electricity.total",
            ):
                cell["data_warnings"] = [2]
    assert pages.warned_hours(data) == {"homes": [2], "commercial": [], "together": [2]}


def test_together_has_the_warnings_of_both_parts_once():
    lines = [charts.Line("Homes", "homes", [1], ["1"], " [warnings 1, 2]"), charts.Line("Shops", "commercial", [1], [])]
    assert charts.warned(lines) == "Homes: [warnings 1, 2]"


# --- M1, M2: the cautions --------------------------------------------------------------------------------------------


def test_the_three_cautions_stand_between_the_headline_and_the_figures(panel):
    first = panel.one("div", cls="beside-grid").children[0]
    lead, box = first.children[:2]
    assert lead.attrs["class"] == "lead" and lead.text.startswith("In NREL's models, ")
    clock, missing, peak = [li.text for li in box.all("li")]
    assert "about 2.5 hours" in clock and "Pepco" in clock and "not confirmed for this one" in clock
    assert wording.COMSTOCK_COVERAGE in missing and "more electricity in the model than utilities sold" in missing
    assert "No range has been worked out" in peak
    nodes = [id(n) for n in panel.all()]
    after = [panel.all("table")[0], panel.all("figure")[0]]
    assert all(nodes.index(id(box)) < nodes.index(id(n)) for n in after)


@pytest.mark.parametrize("homes", [60, 499, 501, 2754])
def test_every_place_gets_the_same_caution_on_its_peak_hour(homes):
    """There was a rule that warned only below 500 home models."""
    load = made_up_load(homes=homes)
    data = {"homes": [], "commercial": [], "together": []}
    said = pages.first_cautions()
    assert "11%" in said and "48%" in said and "rough check" in said and "s1-10-viewer-review.md" in said
    box = pages.hourly_cautions(load, data, {"homes": [], "commercial": []}, [])
    assert f"{homes:,} home models" in box and "SMALL NUMBER" not in box and "Do not rely" not in box


def test_what_is_said_of_the_real_peak_of_homes_is_no_more_than_the_check_found(panel):
    text = panel.one("aside").text
    assert "0.1% to 1.1%" in text and "This is a statement of this site, not of NREL" in text
    assert "probably lower" not in text


# --- L1, L2, L4, L7 --------------------------------------------------------------------------------------------------


def test_a_note_to_the_editor_is_put_in_words():
    said = pages.for_readers("in DC, made with an earlier release [verify for this one]. Late")
    assert said == "in DC, from an earlier release; not confirmed for this one. Late"
    assert pages.for_readers("Early [verify]. So") == "Early (not confirmed). So"


def test_no_page_shows_a_note_to_the_editor(site):
    assert not [p.name for p in site.glob("*.html") if "[verify" in p.read_text()]


def test_the_reason_why_together_is_not_the_sum_is_given_only_where_it_is_so():
    assert "different times" in pages.why_not_the_sum(made_up_load())
    same = pd.DataFrame({"homes": [1.0, 2.0], "commercial": [1.0, 3.0]}, index=HOURS[:2])
    assert pages.why_not_the_sum(made_up_load(same)) == ""


def test_the_key_to_the_marks_is_open(site):
    for path in site.glob("*.html"):
        key, words = read_page(path).all("details", cls="key-box")
        assert "marks" in key.one("summary").text and "open" in key.attrs and "open" not in words.attrs


@pytest.mark.parametrize(
    "hour, said",
    [
        ("2018-03-10T12", ""),
        ("2018-03-11T01", ""),
        ("2018-03-11T02", " (03:00 on the wall, daylight time)"),
        ("2018-03-31T12", " (13:00 on the wall, daylight time)"),
        ("2018-07-03T23", " (00:00 on the wall the next day, daylight time)"),
        ("2018-11-03T12", " (13:00 on the wall, daylight time)"),
        ("2018-11-04T00", " (01:00 on the wall, daylight time)"),
        ("2018-11-04T01", ""),
        ("2018-11-30T12", ""),
        ("2018-01-05T19", ""),
    ],
)
def test_the_time_on_the_wall_follows_the_actual_change_of_the_clocks(hour, said):
    assert pages.on_the_wall(pd.Timestamp(hour)) == said


def test_every_hour_of_2018_has_the_right_time_on_the_wall():
    changed = [h for h in HOURS if pages.on_the_wall(h)]
    assert (changed[0], changed[-1]) == (pd.Timestamp("2018-03-11T02"), pd.Timestamp("2018-11-04T00"))
    assert len(changed) == (changed[-1] - changed[0]) / pd.Timedelta(hours=1) + 1
    assert "From 11 March to 4 November 2018" in pages.HOURLY_CLOCK


# --- L3: nothing of this computer in the data files ---------------------------------------------------------------------


def test_the_folder_of_the_data_is_taken_out_of_texts_at_any_depth(tmp_path):
    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real)
    raw = {"a": [f"needs {real}/outside/x.dat, or {link}/y.dat", 3, None], "b": {"c": f"under {link}; run"}}
    assert build_module.without_folder(raw, link) == {
        "a": ["needs outside/x.dat, or y.dat", 3, None],
        "b": {"c": "under the data folder; run"},
    }


# --- L5: one damaged store ------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("fault", ["changed", "missing", "manifest"])
def test_a_damaged_hourly_store_withholds_only_the_hourly_tab(root, tmp_path, fault):
    data = tmp_path / "data"
    shutil.copytree(root, data)
    part = sorted((data / "hourly").rglob("*.parquet"))[0]
    if fault == "changed":
        part.write_bytes(part.read_bytes() + b"x")
    elif fault == "missing":
        part.unlink()
    else:
        manifest = json.loads((data / "manifest.json").read_text())
        manifest["oedi_hourly"] = "nonsense"
        (data / "manifest.json").write_text(json.dumps(manifest))
    heard = []
    build(data, tmp_path / "s", ("montgomery", "bethesda"), say=heard.append)
    found = read_page(tmp_path / "s/place-montgomery.html")
    hours = found.one("section", id="panel-hourly")
    assert not hours.all("svg") and "damaged or unfinished" in hours.text and str(tmp_path) not in hours.text
    assert found.one("section", id="panel-homes").all("svg")
    assert "Hourly electricity: not available" in read_page(tmp_path / "s/index.html").text
    assert any("Montgomery" in h and "no hourly" in h for h in heard)


# --- M3: where a site may be written, and that it is replaced whole --------------------------------------------------------


def repository(folder, *track):
    folder.mkdir(parents=True, exist_ok=True)
    subprocess.run(["git", "-C", str(folder), "init", "-q"], check=True)
    for name in track:
        subprocess.run(["git", "-C", str(folder), "add", "-f", name], check=True)


def test_a_folder_in_a_repository_is_refused_unless_allowed(bare, tmp_path):
    repository(tmp_path / "repo")
    out = tmp_path / "repo/new/site"
    with pytest.raises(ReportError, match="--allow-in-repository"):
        build(bare, out)
    assert not (tmp_path / "repo/new").exists()
    build(bare, out, allow_in_repository=True)
    assert (out / "index.html").is_file()


def test_what_git_tracks_is_refused_even_if_allowed(bare, small):
    repository(small.parent, "site/index.html")
    before = contents(small)
    with pytest.raises(ReportError, match="git tracks"):
        build(bare, small, overwrite=True, allow_in_repository=True)
    shutil.rmtree(small)  # git still tracks it
    with pytest.raises(ReportError, match="git tracks"):
        build(bare, small, allow_in_repository=True)
    assert before and not small.exists()


def test_a_repository_that_git_cannot_read_is_refused(bare, tmp_path):
    (tmp_path / "repo/.git").mkdir(parents=True)
    with pytest.raises(ReportError, match="git"):
        build(bare, tmp_path / "repo/site", allow_in_repository=True)


def test_a_folder_that_holds_the_data_is_refused(bare, small):
    shutil.copytree(bare, small / "mine")
    with pytest.raises(ReportError, match="data root"):
        build(small / "mine", small, overwrite=True)


def test_a_run_that_fails_while_writing_leaves_the_old_site_whole(bare, small, monkeypatch):
    before, real, calls = contents(small.parent), build_module.write_report, []

    def fail(*args, **more):
        calls.append(args)
        if len(calls) == 2:
            raise OSError("no space left")
        return real(*args, **more)

    monkeypatch.setattr(build_module, "write_report", fail)
    with pytest.raises(OSError, match="no space"):
        build(bare, small, ("montgomery", "bethesda"), overwrite=True)
    assert contents(small.parent) == before and [p.name for p in small.parent.iterdir()] == ["site"]


def test_a_swap_that_fails_brings_the_old_site_back(bare, small, monkeypatch):
    before, real, calls = contents(small.parent), build_module.os.rename, []

    def fail(a, b):
        calls.append(a)
        if len(calls) == 2:
            raise OSError("not now")
        real(a, b)

    monkeypatch.setattr(build_module.os, "rename", fail)
    with pytest.raises(OSError, match="not now"):
        build(bare, small, ("bethesda",), overwrite=True)
    assert contents(small.parent) == before


def test_other_files_stay_where_they_are_when_a_site_is_replaced(bare, small):
    (small / "data/mine.txt").write_text("a")
    (small / "notes/deep").mkdir(parents=True)
    (small / "notes/deep/b.txt").write_text("b")
    (small / "link").symlink_to("notes")
    build(bare, small, ("bethesda",), overwrite=True)
    assert (small / "data/mine.txt").read_text() == "a" and (small / "link/deep/b.txt").read_text() == "b"
    assert (small / "link").is_symlink() and not (small / "place-montgomery.html").exists()
    assert (small / "place-bethesda.html").is_file() and [p.name for p in small.parent.iterdir()] == ["site"]


def test_a_file_that_is_not_the_sites_own_is_never_replaced(bare, small):
    (small / "place-bethesda.html").write_text("mine")
    before = contents(small)
    with pytest.raises(ReportError, match="place-bethesda.html"):
        build(bare, small, ("bethesda",), overwrite=True)
    assert contents(small) == before


def test_a_link_to_the_folder_stays_a_link(bare, small):
    link = small.parent.parent / "link"
    link.symlink_to(small)
    build(bare, link, ("bethesda",), overwrite=True)
    assert link.is_symlink() and (small / "place-bethesda.html").is_file()


def test_the_site_command_knows_the_flag(bare, tmp_path, capsys):
    repository(tmp_path / "repo")
    base = ["site", "--census-vintage", "2015-2019", "--data-root", str(bare), "--place", "montgomery"]
    base += ["--out", str(tmp_path / "repo/site")]
    assert main(base) == 2 and "--allow-in-repository" in capsys.readouterr().err
    assert main([*base, "--allow-in-repository"]) == 0


# --- L8, and the style ------------------------------------------------------------------------------------------------------


def test_a_browser_that_breaks_off_leaves_no_traceback(tmp_path, capfd):
    (tmp_path / "big.html").write_bytes(b"x" * 30_000_000)
    marker = {"made_by": "python -m microgrid.reports site", "files": ["big.html"]}
    (tmp_path / "site.json").write_text(json.dumps(marker))
    server = make_server(tmp_path, 0)
    ended = threading.Event()
    shut, close = server.shutdown_request, threading.Thread(target=server.serve_forever, daemon=True)

    def note(request):
        shut(request)
        ended.set()

    server.shutdown_request = note
    close.start()
    with socket.create_connection(("127.0.0.1", server.server_port)) as s:
        s.sendall(b"GET /big.html HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
        assert s.recv(10)
        time.sleep(0.2)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))  # break off, do not say goodbye
    assert ended.wait(10)
    server.shutdown()
    server.server_close()
    assert capfd.readouterr().err == ""


def test_other_faults_of_the_server_are_still_shown(small, capfd):
    with make_server(small, 0) as server:
        try:
            raise ValueError("a real fault")
        except ValueError:
            server.handle_error(None, ("127.0.0.1", 1))
    assert "a real fault" in capfd.readouterr().err


def test_range_lines_can_be_told_from_the_bars():
    from importlib.resources import files

    css = (files("microgrid.reports.site") / "assets/style.css").read_text()
    colour = dict(re.findall(r"--([a-z-]+): (#[0-9a-f]{6});", css))

    def light(name):
        parts = [int(colour[name][i : i + 2], 16) / 255 for i in (1, 3, 5)]
        linear = [c / 12.92 if c <= 0.04045 else ((c + 0.055) / 1.055) ** 2.4 for c in parts]
        return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]

    assert ".whisker { stroke: var(--whisker);" in css
    for bar in ("homes", "commercial"):
        assert (light(bar) + 0.05) / (light("whisker") + 0.05) >= 3
    named = re.findall(r"tests/[a-z_/]+\.py", css)
    from pathlib import Path

    assert named and all((Path(__file__).parents[2] / n).is_file() for n in named)


# --- planted faults that no test noticed -------------------------------------------------------------------------------------


def made_up_load(table=None, homes=60):
    if table is None:
        mw = np.zeros((2, 72))
        mw[0, 10], mw[1, 40], mw[0, 60], mw[1, 60] = 9, 8, 7, 7.5  # homes on day 1, shops on day 2, both on day 3
        table = pd.DataFrame({"homes": mw[0], "commercial": mw[1]}, index=HOURS[:72])
    table = table.assign(together=table["homes"] + table["commercial"])
    counts, weights = {"homes": homes, "commercial": 161}, {"homes": 13000.0, "commercial": 400.0}
    return HourlyLoad(table, counts, weights, {"homes": (), "commercial": ()}, "clock", 2, {})


def test_the_day_shown_is_the_one_on_which_both_together_are_highest():
    load = made_up_load()
    assert [load.peak(c)[0].day for c in ("homes", "commercial", "together")] == [1, 2, 3]
    assert set(load.peak_day().index.day) == {3}


def test_more_than_one_percent_of_the_electricity_missing_withholds_the_charts(bare, tmp_path):
    out = tuple(range(200, 210))
    total = sum((1.0 + (m - 100) % 4) * kwh for m, kwh in ANNUAL["comstock"].items())
    share = sum((1.0 + (m - 100) % 4) * ANNUAL["comstock"][m] for m in out) / total
    assert 0.01 < share < 0.1
    root = tmp_path / "data"
    shutil.copytree(bare, root)
    write_hourly(root, without=out)
    build(root, tmp_path / "s")
    found = read_page(tmp_path / "s/place-montgomery.html").one("section", id="panel-hourly")
    assert not found.all("svg") and "151 of the 161 commercial models" in found.text


def test_hours_that_are_off_by_half_a_thousandth_are_refused(bare, tmp_path):
    root = tmp_path / "data"
    shutil.copytree(bare, root)
    write_hourly(root, factor=1.0005)
    with pytest.raises(ReportError, match="do not belong together"):
        build(root, tmp_path / "s")


def test_rows_other_than_the_reports_are_refused(root, site):
    """The site picks a place's rows itself, so it compares their electricity with the report's."""
    from microgrid.stock import build_stock_table

    data = json.loads((site / "data/place-montgomery.json").read_text())
    data["place"]["counties"] = []  # as if it were the whole state
    with pytest.raises(ReportError, match="not the rows of the report"):
        hourly.hourly_load(
            data, root, lambda part, state: build_stock_table(*build_module.RELEASES[part], "amy2018", state, root)
        )


def test_a_mark_is_explained_with_its_reason(site, page):
    data = json.loads((site / "data/place-montgomery.json").read_text())
    tables = {b["title"]: b for s in data["sections"] for b in s["blocks"] if b["type"] == "table"}
    seen = set()
    for table in (t for t in page.all("table") if t.all("caption") and t.one("caption").text in tables):
        for row, given in zip(table.all("tr")[1:], tables[table.one("caption").text]["rows"], strict=True):
            for td, cell in zip([c for c in row.children if not isinstance(c, str)], given, strict=True):
                for mark in cell.get("marks", ()) if isinstance(cell, dict) else ():
                    if mark["kind"] in ("no range", "too narrow"):
                        (button,) = [b for b in td.all("button") if b.text.strip("()[]") == mark["kind"]]
                        assert mark["reason"] == f"{mark['kind']}: {button.attrs['data-why']}"
                        seen.add(mark["kind"])
    assert seen == {"no range", "too narrow"}


def test_the_script_for_the_browser_is_named_in_the_runbook():
    from pathlib import Path

    top = Path(__file__).parents[2]
    assert (top / "scripts/check_site_in_browser.js").is_file()
    assert "scripts/check_site_in_browser.js" in (top / "docs/runbooks/view-stage-1-results.md").read_text()


def test_peak_rows_keep_day_and_hour_apart_from_the_mark(panel):
    table = next(t for t in panel.all("table") if t.all("caption"))
    marked = [bool(re.fullmatch(r"[0-9.,]+ \[warning 1\]", r[1])) for r in rows(table)[1:]]
    assert marked == [False, True, True]
