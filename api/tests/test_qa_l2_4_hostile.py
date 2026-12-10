"""Independent QA for L2-4 (placeholder secrets, per-caller run limits, runs-list neighbourhood, /meta).

Hostile inputs, boundary cases and simultaneous requests the builder's own tests do not cover. Postgres cases run
only when MICROGRID_TEST_DATABASE_URL points at a throwaway database.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from microgrid.community_load.registry import default_registry
from pydantic import ValidationError
from sqlalchemy import func, select

from microgrid_api.config import Settings
from microgrid_api.db.models import Run, RunStatus
from microgrid_api.main import create_app
from microgrid_api.services import quotas
from microgrid_api.services.neighbourhood import MAX_NAME, MAX_SUMMARY, describe

from .http_support import bearer, client_config, make_settings

SECRET = "QAsecretValue-0123456789-zz"
PG = os.environ.get("MICROGRID_TEST_DATABASE_URL")

# --- H1: secrets never echoed -------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "keys",
    [
        '[{"subject":"ab","role":"admin","key":"QAshortSecret"}]',  # too short: the classic echo
        f'[{{"subject":"ab","role":"admin","key":["{SECRET}"]}}]',  # wrong type
        f'[{{"subject":"ab","role":"admin","key":{{"v":"{SECRET}"}}}}]',
    ],
)
def test_qa_validation_errors_never_echo_an_api_key(monkeypatch, keys):
    monkeypatch.setenv("MICROGRID_API_KEYS", keys)
    with pytest.raises(ValidationError) as info:
        Settings(_env_file=None)
    text = str(info.value) + repr(info.value) + str(info.value.errors())
    assert "QAshortSecret" not in text and SECRET not in text, "a startup error prints the key"


@pytest.mark.parametrize(
    "jwt", ["DEV-ONLY", "xxdev-onlyxx", " dev-only ", "Dev-Only-jwt-secret-change-me", "\tdEv-OnLy\n"]
)
def test_qa_placeholder_jwt_in_any_case_or_padding_is_refused(monkeypatch, jwt):
    monkeypatch.setenv("MICROGRID_JWT_SECRET", jwt)
    with pytest.raises(Exception) as info:
        Settings(_env_file=None)
    assert "MICROGRID_JWT_SECRET" in str(info.value) and jwt.strip() not in str(info.value).replace("dev-only", "")


def test_qa_one_placeholder_among_real_keys_names_only_that_subject(monkeypatch):
    monkeypatch.setenv(
        "MICROGRID_API_KEYS",
        f'[{{"subject":"real","role":"admin","key":"{SECRET}"}},'
        '{"subject":"fake","role":"demo","key":"pre-DEV-ONLY-demo-key-xx"}]',
    )
    with pytest.raises(Exception) as info:
        Settings(_env_file=None)
    msg = str(info.value)
    assert "subject 'fake'" in msg and "real" not in msg.split("Anyone")[0].replace("fake", "")
    assert SECRET not in msg and "pre-DEV-ONLY" not in msg


@pytest.mark.parametrize("value", ["1", "0", "yes", "on", "", "  ", "truee"])
def test_qa_switch_is_strict(monkeypatch, value):
    monkeypatch.setenv("MICROGRID_ALLOW_PLACEHOLDER_SECRETS", value)
    with pytest.raises(Exception, match="MICROGRID_ALLOW_PLACEHOLDER_SECRETS"):
        Settings(_env_file=None)


def test_qa_migrate_refuses_placeholders_without_printing_them(monkeypatch, capsys, tmp_path):
    from microgrid_api.db import migrate

    monkeypatch.setenv("MICROGRID_DATABASE_URL", f"sqlite:///{tmp_path / 'm.db'}")
    monkeypatch.setenv("MICROGRID_JWT_SECRET", "dev-only-jwt-secret-change-me")
    assert migrate.main() == 2
    err = capsys.readouterr().err
    assert "MICROGRID_JWT_SECRET" in err and "change-me" not in err
    assert not (tmp_path / "m.db").exists(), "migrate touched the database before refusing"


# --- H2: limits ---------------------------------------------------------------------------------------------------


@pytest.fixture
def make_api(tmp_path, synthetic_dataset, tiny_config):
    clients: list[TestClient] = []
    queued: list[uuid.UUID] = []

    def build(**over):
        s = make_settings(tmp_path, synthetic_dataset, tiny_config, **over)
        app = create_app(s)
        app.state.enqueue = queued.append
        c = TestClient(app)
        c.__enter__()
        c.queued = queued  # type: ignore[attr-defined]
        clients.append(c)
        return c

    yield build
    for c in clients:
        c.__exit__(None, None, None)


def _post(api, tiny_config, who):
    if who == "demo":
        return api.post("/api/v1/runs", headers=bearer(who), json={"composition_id": "small-mixed"})
    return api.post("/api/v1/runs", headers=bearer(who), json={"config": client_config(tiny_config)})


def _insert(factory, owner, created_at, status=RunStatus.succeeded.value, snapshot=None):
    with factory() as s:
        run = Run(
            composition_snapshot=snapshot if snapshot is not None else {},
            seeds={},
            engine_version="x",
            status=status,
            progress={},
            owner=owner,
            created_at=created_at,
        )
        s.add(run)
        s.commit()
        return run.id


def test_qa_a_refused_request_stores_nothing_and_queues_nothing(make_api, tiny_config):
    api = make_api()
    assert [_post(api, tiny_config, "demo").status_code for _ in range(4)] == [202, 202, 429, 429]
    assert len(api.queued) == 2
    with api.app.state.session_factory() as s:
        assert s.scalar(select(func.count()).select_from(Run)) == 2


def test_qa_a_running_run_with_cancel_requested_still_holds_its_slot(make_api, tiny_config):
    """Documents current behaviour: cancelling a RUNNING run frees the slot only when the worker records it."""
    api = make_api()
    ids = [_post(api, tiny_config, "demo").json()["id"] for _ in range(2)]
    from sqlalchemy import update

    with api.app.state.session_factory() as s:
        s.execute(update(Run).where(Run.id == uuid.UUID(ids[0])).values(status=RunStatus.running.value))
        s.commit()
    assert api.post(f"/api/v1/runs/{ids[0]}/cancel", headers=bearer("demo")).status_code == 200
    assert _post(api, tiny_config, "demo").status_code == 429


@pytest.mark.parametrize("status", ["succeeded", "failed", "cancelled"])
def test_qa_terminal_runs_never_count_as_active(make_api, tiny_config, status):
    api = make_api(max_runs_per_subject_per_day={"demo": None})
    for _ in range(5):
        _insert(api.app.state.session_factory, "demo", datetime.now(UTC), status=status)
    assert _post(api, tiny_config, "demo").status_code == 202


def test_qa_retrying_exactly_at_retry_after_succeeds(tmp_path):
    """Retry-After must be honest: a caller that waits exactly that long must get in."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker

    from microgrid_api.db.migrate import upgrade_to_head

    url = f"sqlite:///{tmp_path / 'b.db'}"
    upgrade_to_head(url)
    factory = sessionmaker(create_engine(url), expire_on_commit=False)
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    _insert(factory, "alice", now - timedelta(hours=1))
    limits = quotas.RunLimits(role="client", max_active=None, max_per_day=1)
    with factory() as s, pytest.raises(quotas.QuotaExceeded) as info:
        quotas.check(s, "alice", limits, now=now)
    wait = info.value.retry_after_s
    assert wait == 23 * 3600
    with factory() as s:
        quotas.check(s, "alice", limits, now=now + timedelta(seconds=wait))  # must not raise


def _fire(n, target):
    barrier = threading.Barrier(n)
    out: list[int] = []
    lock = threading.Lock()

    def go():
        barrier.wait()
        code = target()
        with lock:
            out.append(code)

    ts = [threading.Thread(target=go) for _ in range(n)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(120)
    return sorted(out)


def test_qa_eight_simultaneous_demo_creates_on_sqlite_exactly_two_succeed(make_api, tiny_config):
    api = make_api()
    codes = _fire(8, lambda: _post(api, tiny_config, "demo").status_code)
    assert codes == [202] * 2 + [429] * 6, codes
    assert len(api.queued) == 2


def test_qa_mixed_subjects_simultaneously_each_get_their_own_cap(make_api, tiny_config):
    api = make_api(max_active_runs_per_subject={"client": 2})
    who = ["alice", "bob"] * 4
    idx = iter(range(8))
    lock = threading.Lock()

    def one():
        with lock:
            w = who[next(idx)]
        return _post(api, tiny_config, w).status_code

    assert _fire(8, one) == [202] * 4 + [429] * 4


def test_qa_sqlite_write_lock_held_elsewhere_is_not_a_500(make_api, tiny_config, tmp_path):
    """Another writer holds SQLite's lock longer than the busy timeout: the caller must get a clear 503, not 500."""
    api = make_api()
    holder = sqlite3.connect(tmp_path / "http.db", isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")
    try:
        r = _post(api, tiny_config, "alice")
    finally:
        holder.execute("ROLLBACK")
        holder.close()
    assert r.status_code in (503, 429), (r.status_code, r.text[:200])


@pytest.mark.skipif(not PG, reason="set MICROGRID_TEST_DATABASE_URL to run Postgres tests")
def test_qa_eight_simultaneous_demo_creates_on_postgres_exactly_two_succeed(tmp_path, synthetic_dataset, tiny_config):
    from microgrid_api.db.migrate import upgrade_to_head

    assert PG
    upgrade_to_head(PG)
    s = make_settings(tmp_path, synthetic_dataset, tiny_config, database_url=PG)
    app = create_app(s)
    queued: list[uuid.UUID] = []
    app.state.enqueue = queued.append
    with app.state.session_factory() as sess:  # clean slate for this subject
        sess.query(Run).filter(Run.owner == "demo").delete()
        sess.commit()
    with TestClient(app) as api:
        codes = _fire(8, lambda: _post(api, tiny_config, "demo").status_code)
    assert codes == [202] * 2 + [429] * 6, codes
    assert len(queued) == 2


# --- S2: hostile snapshots on the list ----------------------------------------------------------------------------

REG = default_registry()
HOSTILE_NAMES = [
    "<script>alert(1)</script>",
    "a\x00b\x1bc\x7fd\x85e",
    "left‮right⁦x⁩",
    "alm؜mark",  # Arabic letter mark: a bidi control
    "zw​⁠­j",  # zero-width space, word joiner, soft hyphen
    "x" * 10_000,
    "﻿",
]


@pytest.mark.parametrize("name", HOSTILE_NAMES)
def test_qa_describe_cleans_hostile_names(name):
    snap = {
        "scenario": {"name": name},
        "composition": {"total_buildings": 3, "categories": {"mf_small": {"fixed_count": 3, "source": "resstock"}}},
    }
    n = describe(snap, REG)
    assert n is not None
    for text in (n.name or "", n.summary):
        assert not any(ord(c) < 0x20 or 0x7F <= ord(c) <= 0x9F for c in text)
        assert not any(c in text for c in "‪‫‬‭‮⁦⁧⁨⁩‎‏؜")
    assert n.name is None or len(n.name) <= MAX_NAME
    assert len(n.summary) <= MAX_SUMMARY + 20


@pytest.mark.parametrize(
    "snap",
    [
        {"composition": {"categories": {"<b>x</b>‮": {"fixed_count": 1, "source": "resstock"}}}},
        {"composition": {"categories": {"mf_small": {"min_fraction": "0.1", "source": "resstock"}}}},
        {
            "composition": {
                "categories": {"mf_small": {"min_fraction": 1e308, "max_fraction": 1e308, "source": "resstock"}}
            }
        },
        {"composition": {"categories": {f"k{i}": {"fixed_count": 1, "source": "comstock"} for i in range(3000)}}},
        {"composition": {"total_buildings": True, "categories": []}},
        {"config": {"anything": 1}},
        {"scenario": "not a dict", "composition": {"categories": {}}},
        {},
    ],
)
def test_qa_list_survives_odd_stored_snapshots(make_api, snap):
    api = make_api()
    _insert(api.app.state.session_factory, "alice", datetime.now(UTC), snapshot=snap)
    r = api.get("/api/v1/runs", headers=bearer("alice"))
    assert r.status_code == 200
    text = r.text
    assert "<b>x</b>" not in text and "\\u202e" not in text.lower()


def test_qa_list_payload_is_bounded_at_the_creation_cap(make_api):
    """Creation caps categories at 50 (MAX_CATEGORIES); a full page of such runs must stay a reasonable size."""
    api = make_api()
    snap = {"composition": {"categories": {f"k{i}": {"fixed_count": 1, "source": "comstock"} for i in range(50)}}}
    for _ in range(200):
        _insert(api.app.state.session_factory, "alice", datetime.now(UTC), snapshot=snap)
    r = api.get("/api/v1/runs", headers=bearer("alice"), params={"limit": 200})
    assert r.status_code == 200
    assert len(r.content) < 5_000_000, len(r.content)


# --- S3 -----------------------------------------------------------------------------------------------------------


def test_qa_meta_refuses_a_bad_key_and_sets_no_store(make_api):
    api = make_api()
    assert api.get("/api/v1/meta", headers={"Authorization": "Bearer not-a-real-key-000000"}).status_code == 401
    r = api.get("/api/v1/meta", headers=bearer("demo"))
    assert r.status_code == 200 and "no-store" in r.headers.get("cache-control", "")
