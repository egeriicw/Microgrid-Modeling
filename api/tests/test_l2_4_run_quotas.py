"""L2-4 H2: per-caller run limits. A subject may have only so many runs queued or running at once, and may create
only so many runs in a rolling 24 hours. Both are checked inside the transaction that inserts the run, under a
per-subject lock, so simultaneous requests cannot both pass. Refusal is 429 with a plain message."""

from __future__ import annotations

import os
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select, update
from sqlalchemy.orm import sessionmaker

from microgrid_api.config import ConfigurationError, Settings
from microgrid_api.db.migrate import upgrade_to_head
from microgrid_api.db.models import Run, RunStatus
from microgrid_api.main import create_app
from microgrid_api.services import quotas
from microgrid_api.services import runs as svc

from .http_support import bearer, client_config, make_settings

# --- settings ----------------------------------------------------------------------------------------------------


def test_defaults_per_role():
    s = Settings(environment="test")
    assert s.max_active_runs_per_subject == {"admin": None, "client": 4, "demo": 2}
    assert s.max_runs_per_subject_per_day == {"admin": None, "client": 200, "demo": 50}


def test_a_partial_map_overrides_only_the_roles_it_names(monkeypatch):
    monkeypatch.setenv("MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT", '{"client": 10, "admin": 6}')
    monkeypatch.setenv("MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY", '{"client": null}')
    s = Settings(environment="test")
    assert s.max_active_runs_per_subject == {"admin": 6, "client": 10, "demo": 2}
    assert s.max_runs_per_subject_per_day == {"admin": None, "client": None, "demo": 50}


@pytest.mark.parametrize("var", ["MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT", "MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY"])
@pytest.mark.parametrize(
    "value",
    ['{"clients": 3}', '{"Demo": 3}', '{"guest": 1}'],
)
def test_an_unknown_role_stops_the_app(monkeypatch, var, value):
    monkeypatch.setenv(var, value)
    with pytest.raises(ConfigurationError) as exc:
        Settings(environment="test")
    assert var in str(exc.value) and "admin, client, demo" in str(exc.value)


@pytest.mark.parametrize("var", ["MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT", "MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY"])
@pytest.mark.parametrize("value", ['{"demo": 0}', '{"demo": -1}', '{"demo": true}', '{"demo": 2.5}', '{"demo": "2"}'])
def test_a_limit_must_be_a_whole_number_of_one_or_more_or_null(monkeypatch, var, value):
    monkeypatch.setenv(var, value)
    with pytest.raises((ConfigurationError, ValueError)) as exc:
        Settings(environment="test")
    assert var.removeprefix("MICROGRID_").lower() in str(exc.value).lower()


def test_not_a_json_map_stops_the_app(monkeypatch):
    monkeypatch.setenv("MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT", "4")
    with pytest.raises(Exception, match="(?i)max_active_runs_per_subject"):
        Settings(environment="test")


# --- HTTP --------------------------------------------------------------------------------------------------------


@pytest.fixture
def make_api(tmp_path, synthetic_dataset, tiny_config):
    clients: list[TestClient] = []

    def build(**over):
        s = make_settings(tmp_path, synthetic_dataset, tiny_config, **over)
        app = create_app(s)
        app.state.enqueue = lambda run_id: None  # runs stay queued: they count as active
        c = TestClient(app)
        c.__enter__()
        clients.append(c)
        return c

    yield build
    for c in clients:
        c.__exit__(None, None, None)


def _post(api, tiny_config, who):
    if who == "demo":
        return api.post("/api/v1/runs", headers=bearer(who), json={"composition_id": "small-mixed"})
    return api.post("/api/v1/runs", headers=bearer(who), json={"config": client_config(tiny_config)})


def _count(api, owner):
    with api.app.state.session_factory() as s:
        return s.scalar(select(func.count()).select_from(Run).where(Run.owner == owner))


def test_demo_default_active_cap_is_two_and_the_refusal_is_plain(make_api, tiny_config):
    api = make_api()
    assert [_post(api, tiny_config, "demo").status_code for _ in range(2)] == [202, 202]
    r = _post(api, tiny_config, "demo")
    assert r.status_code == 429
    body = r.json()
    assert body["limit"] == "active_runs" and body["current"] == 2 and body["maximum"] == 2
    assert "2 runs queued or running" in body["detail"] and "limit" in body["detail"]
    assert "finish" in body["detail"] and "cancel" in body["detail"]
    assert "retry-after" not in {k.lower() for k in r.headers}
    assert _count(api, "demo") == 2, "nothing stored for the refused request"


def test_client_default_active_cap_is_four_and_admin_is_unlimited(make_api, tiny_config):
    api = make_api()
    assert [_post(api, tiny_config, "alice").status_code for _ in range(5)] == [202] * 4 + [429]
    assert _post(api, tiny_config, "bob").status_code == 202, "the cap is per subject"
    assert all(_post(api, tiny_config, "admin").status_code == 202 for _ in range(6))


def test_a_finished_or_cancelled_run_frees_a_slot(make_api, tiny_config):
    api = make_api()
    ids = [_post(api, tiny_config, "demo").json()["id"] for _ in range(2)]
    assert _post(api, tiny_config, "demo").status_code == 429
    assert api.post(f"/api/v1/runs/{ids[0]}/cancel", headers=bearer("demo")).status_code == 200
    assert _post(api, tiny_config, "demo").status_code == 202
    with api.app.state.session_factory() as s:  # a running run still counts; a succeeded one does not
        s.execute(update(Run).where(Run.id == uuid.UUID(ids[1])).values(status=RunStatus.running.value))
        s.commit()
    assert _post(api, tiny_config, "demo").status_code == 429
    with api.app.state.session_factory() as s:
        s.execute(update(Run).where(Run.id == uuid.UUID(ids[1])).values(status=RunStatus.succeeded.value))
        s.commit()
    assert _post(api, tiny_config, "demo").status_code == 202


def _insert_old_runs(api, owner, ages_h, status=RunStatus.succeeded.value):
    with api.app.state.session_factory() as s:
        now = datetime.now(UTC)
        for age in ages_h:
            s.add(
                Run(
                    composition_snapshot={},
                    seeds={},
                    engine_version="x",
                    status=status,
                    progress={},
                    owner=owner,
                    created_at=now - timedelta(hours=age),
                )
            )
        s.commit()


def test_daily_cap_counts_a_rolling_24_hours_and_says_when_to_retry(make_api, tiny_config):
    api = make_api(max_runs_per_subject_per_day={"client": 3})
    _insert_old_runs(api, "alice", [30, 25])  # outside the window: not counted
    _insert_old_runs(api, "alice", [20, 2])  # inside
    assert _post(api, tiny_config, "alice").status_code == 202  # 3rd in the window
    r = _post(api, tiny_config, "alice")
    assert r.status_code == 429
    body = r.json()
    assert body["limit"] == "runs_per_day" and body["current"] == 3 and body["maximum"] == 3
    retry = int(r.headers["Retry-After"])
    # the oldest run in the window (20 h old) leaves it in about 4 h
    assert 4 * 3600 - 120 <= retry <= 4 * 3600 + 5
    assert body["retry_after_s"] == retry
    assert "24 hours" in body["detail"] and "3 runs" in body["detail"] and "4 h" in body["detail"]
    assert _post(api, tiny_config, "bob").status_code == 202


def test_daily_cap_counts_failed_and_cancelled_runs_too(make_api, tiny_config):
    api = make_api(max_runs_per_subject_per_day={"client": 2})
    _insert_old_runs(api, "alice", [1], status=RunStatus.failed.value)
    _insert_old_runs(api, "alice", [1], status=RunStatus.cancelled.value)
    assert _post(api, tiny_config, "alice").status_code == 429


def test_retry_after_when_the_limit_was_lowered_below_the_current_count(make_api, tiny_config):
    api = make_api(max_runs_per_subject_per_day={"client": 2})
    _insert_old_runs(api, "alice", [23, 10, 5, 1])  # 4 in the window, limit 2: wait until 3 have aged out (5 h old)
    r = _post(api, tiny_config, "alice")
    assert r.status_code == 429 and r.json()["current"] == 4
    assert 19 * 3600 - 120 <= int(r.headers["Retry-After"]) <= 19 * 3600 + 5


def test_admin_can_be_limited_when_set(make_api, tiny_config):
    api = make_api(max_active_runs_per_subject={"admin": 1})
    assert [_post(api, tiny_config, "admin").status_code for _ in range(2)] == [202, 429]


def test_over_quota_is_refused_before_the_expensive_checks(make_api, tiny_config, monkeypatch):
    api = make_api(max_active_runs_per_subject={"client": 1})
    assert _post(api, tiny_config, "alice").status_code == 202
    from microgrid_api.routers import runs as runs_router

    def boom(*a, **k):
        raise AssertionError("pool check ran for an over-quota caller")

    monkeypatch.setattr(runs_router, "check_pools", boom)
    assert _post(api, tiny_config, "alice").status_code == 429


def test_the_429_is_documented_in_openapi(make_api):
    api = make_api()
    spec = api.get("/api/v1/openapi.json").json()
    assert "429" in spec["paths"]["/api/v1/runs"]["post"]["responses"]


# --- the race ----------------------------------------------------------------------------------------------------


def _slow_counts(monkeypatch, delay=0.3):
    """Widen the window between counting and inserting, so an unlocked check would let every request through."""
    real = quotas.count_runs

    def slow(*a, **k):
        out = real(*a, **k)
        time.sleep(delay)
        return out

    monkeypatch.setattr(quotas, "count_runs", slow)


def _fire(n, target):
    barrier = threading.Barrier(n)
    results: list[int] = []
    lock = threading.Lock()

    def worker():
        barrier.wait()
        code = target()
        with lock:
            results.append(code)

    threads = [threading.Thread(target=worker) for _ in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    return sorted(results)


def test_simultaneous_http_requests_cannot_exceed_the_active_cap(make_api, tiny_config, monkeypatch):
    api = make_api()
    _slow_counts(monkeypatch)
    codes = _fire(5, lambda: _post(api, tiny_config, "demo").status_code)
    assert codes == [202, 202, 429, 429, 429]
    assert _count(api, "demo") == 2


def test_simultaneous_http_requests_cannot_exceed_the_daily_cap(make_api, tiny_config, monkeypatch):
    api = make_api(max_runs_per_subject_per_day={"client": 2}, max_active_runs_per_subject={"client": None})
    _slow_counts(monkeypatch)
    codes = _fire(4, lambda: _post(api, tiny_config, "alice").status_code)
    assert codes == [202, 202, 429, 429]
    assert _count(api, "alice") == 2


ACTIVE_ONLY = quotas.RunLimits(role="client", max_active=2, max_per_day=None)
DAILY_ONLY = quotas.RunLimits(role="client", max_active=None, max_per_day=2)


def _service_race(url, tiny_config, monkeypatch, limits, n=4):
    """The same race at the service level on any database: separate connections, one per thread."""
    upgrade_to_head(url)
    engine = create_engine(url)
    factory = sessionmaker(engine, expire_on_commit=False)
    owner = f"race-{uuid.uuid4().hex[:8]}"
    snapshot = client_config(tiny_config)
    _slow_counts(monkeypatch)

    def one() -> int:
        with factory() as s:
            try:
                svc.create_run(s, snapshot, owner=owner, quota=lambda sess: quotas.enforce(sess, owner, limits))
            except quotas.QuotaExceeded:
                s.rollback()
                return 429
            return 202

    try:
        codes = _fire(n, one)
        with factory() as s:
            stored = s.scalar(select(func.count()).select_from(Run).where(Run.owner == owner))
    finally:
        engine.dispose()
    return codes, stored


@pytest.mark.parametrize("limits", [ACTIVE_ONLY, DAILY_ONLY])
def test_service_level_race_on_sqlite(tmp_path, tiny_config, monkeypatch, limits):
    codes, stored = _service_race(f"sqlite:///{tmp_path / 'race.db'}", tiny_config, monkeypatch, limits)
    assert codes == [202, 202, 429, 429] and stored == 2


PG = os.environ.get("MICROGRID_TEST_DATABASE_URL")


@pytest.mark.integration
@pytest.mark.skipif(not PG, reason="set MICROGRID_TEST_DATABASE_URL to run Postgres tests")
@pytest.mark.parametrize("limits", [ACTIVE_ONLY, DAILY_ONLY])
def test_service_level_race_on_postgres(tiny_config, monkeypatch, limits):
    assert PG
    codes, stored = _service_race(PG, tiny_config, monkeypatch, limits)
    assert codes == [202, 202, 429, 429] and stored == 2


def test_unknown_database_dialect_fails_loudly():
    class FakeDialect:
        name = "mysql"

    with pytest.raises(RuntimeError, match="PostgreSQL or SQLite"):
        quotas.lock_subject_for_dialect(FakeDialect.name, None, "x")  # type: ignore[arg-type]
