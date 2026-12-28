"""A download that is killed (S1-12, finding F3): the next run clears up after it at once, and never after a live one."""

from __future__ import annotations

import fcntl
import io
import json
import signal
import subprocess
import sys
import threading
from pathlib import Path

import pytest

from microgrid.datasets import oedi
from microgrid.stock.table import build_stock_table
from tests.stock.helpers import write_shops
from tests.test_datasets_oedi import BASE, COM, COUNTIES, FakeStore, com_key, fetch, part_name
from tests.test_datasets_oedi import store as store  # the fixture

SELECTION = ("comstock", "2025_release_3", "amy2018", "MD")
SLOW = "MD_G2400030_upgrade0.parquet"  # the second of two counties

# Downloads from a folder that stands in for the store, and hangs in the middle of one file.
CHILD = """
import io, json, sys, time
from pathlib import Path
from microgrid.datasets import oedi
from tests.test_datasets_oedi import FakeStore

seed, root, slow, selection = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], json.loads(sys.argv[4])
base = "nrel-pds-building-stock/end-use-load-profiles-for-us-building-stock/"
store = FakeStore({base + p.relative_to(seed / "oedi").as_posix(): p.read_bytes()
                   for p in (seed / "oedi").rglob("*") if p.is_file()})

class Hanging(io.BytesIO):
    def read(self, *a):
        if self.tell():
            print("half", flush=True)
            time.sleep(600)
        return super().read(10)

def opener(url):
    answer = store(url)
    return Hanging(answer.read()) if url.endswith(slow) else answer

oedi.download(oedi.select(*selection), root, opener=opener, log=lambda _: None)
"""


@pytest.fixture
def seed(tmp_path: Path) -> Path:
    folder = tmp_path / "seed"
    folder.mkdir()
    write_shops(folder)
    return folder


def store_of(seed: Path) -> FakeStore:
    prefix = BASE.removesuffix("2025/")
    files = (p for p in (seed / "oedi").rglob("*") if p.is_file())
    return FakeStore({prefix + p.relative_to(seed / "oedi").as_posix(): p.read_bytes() for p in files})


@pytest.fixture
def hanging(seed: Path, tmp_path: Path):
    """A real process in the middle of downloading the second county, and its data root."""
    root = tmp_path / "root"
    root.mkdir()
    command = [sys.executable, "-c", CHILD, str(seed), str(root), SLOW, json.dumps(SELECTION)]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True, cwd=Path(__file__).parents[1]) as child:
        try:
            assert child.stdout is not None and child.stdout.readline() == "half\n"
            yield child, root
        finally:
            child.kill()


@pytest.mark.parametrize("how", [signal.SIGKILL, signal.SIGTERM])
def test_a_killed_download_that_is_run_again_can_be_used_at_once(hanging, seed: Path, how: signal.Signals) -> None:
    child, root = hanging
    sel = oedi.select(*SELECTION)
    child.send_signal(how)
    assert child.wait(30) == -how
    assert len(oedi.partial_files(sel, root)) == 1  # it had no chance to tidy up
    result = oedi.download(sel, root, opener=store_of(seed), log=lambda _: None)
    assert (result.downloaded, result.skipped) == (4, 1)
    assert oedi.partial_files(sel, root) == []
    assert oedi.verify(sel, root).ok
    assert len(build_stock_table(*SELECTION, root).table) == 3


def test_the_temporary_file_of_a_running_download_is_left_alone(hanging, seed: Path) -> None:
    child, root = hanging
    sel = oedi.select(*SELECTION)
    before = oedi.partial_files(sel, root)
    assert len(before) == 1
    oedi.download(sel, root, opener=store_of(seed), log=lambda _: None)
    assert oedi.partial_files(sel, root) == before and child.poll() is None


def test_a_run_that_is_overtaken_by_another_still_finishes(tmp_path: Path, store: FakeStore) -> None:
    half, go_on = threading.Event(), threading.Event()

    class Slow(io.BytesIO):
        def read(self, *a: object) -> bytes:
            if self.tell():
                half.set()
                assert go_on.wait(30)
            return super().read(3)

    def slow(url: str) -> io.BytesIO:
        answer = store(url)
        return Slow(answer.read()) if url.endswith(f"{COUNTIES[0]}_upgrade0.parquet") else answer

    results: list[oedi.DownloadResult] = []
    first = threading.Thread(target=lambda: results.append(fetch(tmp_path, slow)))  # type: ignore[arg-type]
    first.start()
    try:
        assert half.wait(30)
        fetch(tmp_path, store)
    finally:
        go_on.set()
        first.join(30)
    assert len(results) == 1 and results[0].downloaded == 6
    assert list(tmp_path.rglob("*.part")) == []


def test_what_a_run_leaves_that_is_killed_while_another_finishes_is_cleared(tmp_path: Path, store: FakeStore) -> None:
    dest = oedi.local_path(tmp_path, oedi.RemoteObject(com_key(COUNTIES[0]), 1, ""))

    def opener(url: str) -> io.BytesIO:
        if url.endswith("upgrades_lookup.json"):  # the last file
            part_name(dest).write_bytes(b"half")
        return store(url)

    fetch(tmp_path, opener)  # type: ignore[arg-type]
    assert list(tmp_path.rglob("*.part")) == []


def test_a_temporary_file_cleared_before_it_could_be_locked_is_made_again(tmp_path: Path, monkeypatch) -> None:
    lock, made = fcntl.flock, []

    def flock(file, how: int) -> None:
        if not made:
            made.extend(tmp_path.glob(".*.part"))
            made[0].unlink()  # another run was here in between
        lock(file, how)

    monkeypatch.setattr(fcntl, "flock", flock)
    obj = oedi.RemoteObject(COM + "x", 3, "")
    oedi._download_one(obj, tmp_path / "x", lambda url: io.BytesIO(b"abc"))
    assert len(made) == 1 and (tmp_path / "x").read_bytes() == b"abc"
