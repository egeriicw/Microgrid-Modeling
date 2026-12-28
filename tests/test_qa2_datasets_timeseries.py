"""Second review of S1-8's fixes: whole batches that fail, and a connection that goes away, on a fake store."""

from __future__ import annotations

import http.client
import io
import urllib.error
import urllib.parse

import pytest

from microgrid.datasets import oedi
from tests.test_datasets_oedi import FakeStore
from tests.test_datasets_timeseries import IDS, fetch, key, rows


@pytest.fixture
def sel() -> oedi.Selection:
    return oedi.select("resstock", "2025_release_1", "amy2018", "ZZ")


class Dropping(FakeStore):
    """Lists its files, but after ``good`` answers every GET ends in ``fault``, raised on opening or on reading."""

    def __init__(self, fault: Exception, good: int = 0, while_reading: bool = False) -> None:
        super().__init__({key(m): f"raw-{m}".encode() * 10 for m in IDS})
        self.fault, self.good, self.while_reading, self.down = fault, good, while_reading, True

    def __call__(self, url: str):
        if "?" in url or not self.down or len(self.gets) < self.good:
            return super().__call__(url)
        self.gets.append(urllib.parse.unquote(url.removeprefix(oedi.STORE_URL)))
        if not self.while_reading:
            raise self.fault
        fault = self.fault

        class Body(io.BytesIO):
            def read(self, *_):
                raise fault

        return Body()


FAULTS = [
    urllib.error.URLError("no route"),
    ConnectionResetError("reset"),
    TimeoutError("timed out"),
    http.client.RemoteDisconnected("gone"),
    http.client.IncompleteRead(b"raw"),
]


@pytest.mark.parametrize("while_reading", [False, True])
@pytest.mark.parametrize("fault", FAULTS, ids=lambda f: type(f).__name__)
def test_every_kind_of_lost_connection_is_retried_then_ends_the_run_early(sel, tmp_path, fault, while_reading) -> None:
    store = Dropping(fault, while_reading=while_reading)
    result = fetch(sel, tmp_path, store, batch=2, workers=1)
    assert (sorted(result.failed), result.not_tried, result.complete) == (["2", "7"], 3, False)
    assert store.gets.count(key("2")) == 5 and key("10") not in store.gets


def test_what_arrived_before_the_connection_went_is_kept_and_the_next_run_does_the_rest(sel, tmp_path) -> None:
    store = Dropping(ConnectionResetError("reset"), good=2)
    first = fetch(sel, tmp_path, store, batch=2, workers=1)
    assert (first.downloaded, sorted(first.failed), first.not_tried) == (2, ["10", "31"], 1)
    assert rows(tmp_path) == ["2"] * 3 + ["7"] * 3
    store.down = False
    second = fetch(sel, tmp_path, store, batch=2)
    assert (second.downloaded, second.skipped, second.failed, second.complete) == (3, 2, {}, True)
    assert sorted(set(rows(tmp_path)), key=int) == list(IDS)


def test_a_batch_with_one_refusal_among_lost_connections_does_not_end_the_run(sel, tmp_path) -> None:
    store = FakeStore({key(m): f"raw-{m}".encode() * 10 for m in IDS})
    store.fail |= {key("2"): 503, key("7"): 404}
    result = fetch(sel, tmp_path, store, batch=2)
    assert sorted(result.failed) == ["2", "7"] and (result.downloaded, result.not_tried) == (3, 0)
