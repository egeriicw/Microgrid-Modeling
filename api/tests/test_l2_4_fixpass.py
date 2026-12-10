"""L2-4 fix pass: settings errors never show secret values (every entry point), the daily window boundary, a busy
SQLite lock is a 503, Unicode format characters in names, the run-count indexes, and the active-cap wording."""

from __future__ import annotations

import logging
import os
import sqlite3
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from alembic import command
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import create_engine, inspect, text

from microgrid_api.config import ConfigurationError, Settings, load_settings
from microgrid_api.db.migrate import alembic_config
from microgrid_api.main import create_app
from microgrid_api.services import quotas
from microgrid_api.services.neighbourhood import clean_name

from .http_support import bearer, client_config, make_settings

SECRET = "ZZtopSecretValue-987654321-QQ"
SHORT = "ZZshortQQ"

# Each secret-bearing setting made invalid in several ways; every one embeds a recognisable secret.
BAD_ENV = [
    ("MICROGRID_API_KEYS", f'[{{"subject":"a","role":"admin","key":"{SHORT}"}}]', SHORT),
    ("MICROGRID_API_KEYS", f'[{{"subject":"a","role":"admin","key":["{SECRET}"]}}]', SECRET),
    ("MICROGRID_API_KEYS", f'[{{"subject":"a","role":"admin","key":{{"k":"{SECRET}"}}}}]', SECRET),
    ("MICROGRID_API_KEYS", f'[{{"subject":"a","role":"boss","key":"{SECRET}"}}]', SECRET),
    ("MICROGRID_API_KEYS", f'[{{"subject":"bad subject!","role":"admin","key":"{SECRET}"}}]', SECRET),
    ("MICROGRID_API_KEYS", f'[{{"role":"admin","key":"{SECRET}"}}]', SECRET),
    ("MICROGRID_API_KEYS", f'[{{"subject":"a","role":"admin","key":"{SECRET}","extra":"{SECRET}"}}]', SECRET),
    ("MICROGRID_API_KEYS", f'{{"subject":"a","key":"{SECRET}"}}', SECRET),
    ("MICROGRID_API_KEYS", f'[{{"subject":"a","role":"admin","key":"{SECRET}"', SECRET),  # broken JSON
    ("MICROGRID_API_KEYS", f"{SECRET}", SECRET),  # not JSON at all
    (
        "MICROGRID_API_KEYS",
        f'[{{"subject":"a","role":"admin","key":"{SECRET}"}},{{"subject":"b","role":"admin","key":"{SECRET}"}}]',
        SECRET,
    ),  # duplicate key
]
BAD_KWARGS = [
    ({"jwt_secret": [SECRET]}, SECRET),
    ({"jwt_secret": {"v": SECRET}}, SECRET),
    ({"database_url": [f"postgresql://u:{SECRET}@h/db"]}, SECRET),
    ({"redis_url": {"u": f"redis://:{SECRET}@r"}}, SECRET),
    ({"api_keys": [{"subject": "a", "role": "admin", "key": SHORT}]}, SHORT),
    ({"api_keys": [{"subject": "a", "role": "admin", "key": 12345678901234567890}]}, "12345678901234567890"),
]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    for key in list(os.environ):
        if key.startswith("MICROGRID_") or key == "DATABASE_URL":
            monkeypatch.delenv(key)
    monkeypatch.setenv("MICROGRID_ENVIRONMENT", "test")


def _chain(exc: BaseException | None) -> list[BaseException]:
    seen: list[BaseException] = []
    while exc is not None and exc not in seen:
        seen.append(exc)
        exc = exc.__cause__ or exc.__context__
    return seen


def _assert_clean(exc: BaseException, secret: str, caplog) -> None:
    for e in _chain(exc):
        assert secret not in str(e) and secret not in repr(e), type(e).__name__
        if isinstance(e, ValidationError):
            assert secret not in str(e.errors())
    assert secret not in caplog.text


@pytest.mark.parametrize(("var", "value", "secret"), BAD_ENV)
def test_load_settings_turns_every_bad_secret_env_into_a_clean_configuration_error(monkeypatch, caplog, var, value,
                                                                                   secret):  # fmt: skip
    monkeypatch.setenv(var, value)
    with caplog.at_level(logging.DEBUG), pytest.raises(ConfigurationError) as info:
        load_settings()
    assert var in str(info.value) or var.removeprefix("MICROGRID_").lower() in str(info.value)
    _assert_clean(info.value, secret, caplog)


@pytest.mark.parametrize(("var", "value", "secret"), BAD_ENV)
def test_settings_itself_never_shows_the_value_either(monkeypatch, caplog, var, value, secret):
    monkeypatch.setenv(var, value)
    with caplog.at_level(logging.DEBUG), pytest.raises(Exception) as info:
        Settings()
    _assert_clean(info.value, secret, caplog)


@pytest.mark.parametrize(("kwargs", "secret"), BAD_KWARGS)
def test_bad_secret_kwargs_never_show_the_value(caplog, kwargs, secret):
    with caplog.at_level(logging.DEBUG), pytest.raises(Exception) as info:
        Settings(**kwargs)
    _assert_clean(info.value, secret, caplog)
    with pytest.raises(ConfigurationError) as clean:
        load_settings(**kwargs)
    _assert_clean(clean.value, secret, caplog)


def test_the_clean_error_has_no_chain(monkeypatch):
    monkeypatch.setenv("MICROGRID_API_KEYS", BAD_ENV[0][1])
    with pytest.raises(ConfigurationError) as info:
        load_settings()
    assert info.value.__cause__ is None and info.value.__context__ is None
    assert "MICROGRID_API_KEYS" in str(info.value) and "at least 16" in str(info.value)


def test_api_app_factory_and_module_app_refuse_cleanly(monkeypatch, capsys):
    monkeypatch.setenv("MICROGRID_API_KEYS", BAD_ENV[1][1])
    with pytest.raises(ConfigurationError) as info:
        create_app()
    assert SECRET not in str(info.value)
    import microgrid_api.main as main

    with pytest.raises(SystemExit) as exit_info:
        main.__getattr__("app")
    assert exit_info.value.code == 2
    err = capsys.readouterr().err
    assert "MICROGRID_API_KEYS" in err and SECRET not in err


def test_migrate_refuses_cleanly_with_exit_2(monkeypatch, capsys):
    from microgrid_api.db import migrate

    monkeypatch.setenv("MICROGRID_API_KEYS", BAD_ENV[0][1])
    assert migrate.main() == 2
    err = capsys.readouterr().err
    assert "MICROGRID_API_KEYS" in err and SHORT not in err


def test_worker_settings_refuse_cleanly(monkeypatch):
    from microgrid_api import worker

    monkeypatch.setattr(worker, "_settings_override", None)
    monkeypatch.setenv("MICROGRID_API_KEYS", BAD_ENV[2][1])
    with pytest.raises(ConfigurationError) as info:
        worker.current_settings()
    assert SECRET not in str(info.value) and not _chain(info.value)[1:]


def test_openapi_export_refuses_cleanly_with_exit_2(monkeypatch, capsys):
    from microgrid_api import openapi_export

    monkeypatch.setenv("MICROGRID_TEMPERATURE_UNITS", "K")  # any settings failure
    assert openapi_export.main(["--check"]) == 2
    assert "MICROGRID_TEMPERATURE_UNITS" in capsys.readouterr().err


# --- daily window boundary ------------------------------------------------------------------------------------------


def test_a_run_exactly_24_hours_old_has_left_the_window(tmp_path):
    from sqlalchemy.orm import sessionmaker

    from microgrid_api.db.migrate import upgrade_to_head
    from microgrid_api.db.models import Run

    url = f"sqlite:///{tmp_path / 'w.db'}"
    upgrade_to_head(url)
    factory = sessionmaker(create_engine(url), expire_on_commit=False)
    now = datetime(2026, 12, 10, 12, 0, 0, tzinfo=UTC)
    with factory() as s:
        s.add(Run(composition_snapshot={}, seeds={}, engine_version="x", status="succeeded", progress={},
                  owner="o", created_at=now - timedelta(hours=24)))  # fmt: skip
        s.commit()
    limits = quotas.RunLimits(role="client", max_active=None, max_per_day=1)
    with factory() as s:
        quotas.check(s, "o", limits, now=now)
        with pytest.raises(quotas.QuotaExceeded):
            quotas.check(s, "o", limits, now=now - timedelta(seconds=1))


# --- busy SQLite ----------------------------------------------------------------------------------------------------


@pytest.fixture
def api(tmp_path, synthetic_dataset, tiny_config):
    app = create_app(make_settings(tmp_path, synthetic_dataset, tiny_config))
    app.state.enqueue = lambda run_id: None
    with TestClient(app) as c:
        yield c


def test_a_busy_database_is_a_plain_503_with_retry_after(api, tiny_config, tmp_path, monkeypatch):
    monkeypatch.setattr(quotas, "SQLITE_BUSY_TIMEOUT_S", 0.2)
    holder = sqlite3.connect(tmp_path / "http.db", isolation_level=None)
    holder.execute("BEGIN IMMEDIATE")
    try:
        r = api.post("/api/v1/runs", headers=bearer("alice"), json={"config": client_config(tiny_config)})
    finally:
        holder.execute("ROLLBACK")
        holder.close()
    assert r.status_code == 503, r.text
    assert "busy" in r.json()["detail"] and "try again in a moment" in r.json()["detail"]
    assert 1 <= int(r.headers["Retry-After"]) <= 10
    # and the next request goes through
    assert api.post("/api/v1/runs", headers=bearer("alice"), json={"config": client_config(tiny_config)}).status_code \
        == 202  # fmt: skip


# --- names ----------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("ch", ["؜", "‎", "‏", "⁦", "­", "⁠", "﻿", "\U000e0001",
                                "᠎", "⁪"])  # fmt: skip
def test_every_format_character_is_stripped(ch):
    assert clean_name(f"a{ch}b") in ("a b", "ab")


# --- active-cap wording ---------------------------------------------------------------------------------------------


def test_active_cap_message_points_to_my_runs():
    msg = quotas.QuotaExceeded("active_runs", "demo", 2, 2).detail
    assert "cancel one from My runs" in msg


# --- indexes for the two count queries ------------------------------------------------------------------------------

INDEXES = {"ix_runs_owner_status": ["owner", "status"], "ix_runs_owner_created_at": ["owner", "created_at"]}


def _indexes(url):
    return {i["name"]: i["column_names"] for i in inspect(create_engine(url)).get_indexes("runs")}


def test_0005_adds_and_removes_the_count_indexes_on_a_populated_database(tmp_path):
    url = f"sqlite:///{tmp_path / 'idx.db'}"
    cfg = alembic_config(url)
    command.upgrade(cfg, "0004")
    engine = create_engine(url)
    with engine.begin() as conn:
        for i in range(50):
            conn.execute(
                text(
                    "INSERT INTO runs (id, composition_snapshot, seeds, engine_version, status, progress, owner, "
                    "cancel_requested, created_at) VALUES (:id, '{}', '{}', 'x', :st, '{}', :o, 0, CURRENT_TIMESTAMP)"
                ),
                {"id": uuid.uuid4().hex, "st": "queued" if i % 2 else "succeeded", "o": f"s{i % 3}"},
            )
    command.upgrade(cfg, "0005")
    assert INDEXES.items() <= _indexes(url).items()
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM runs")).scalar() == 50
    command.downgrade(cfg, "0004")
    assert not set(INDEXES) & set(_indexes(url))
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM runs")).scalar() == 50
    command.upgrade(cfg, "head")
    engine.dispose()


def test_the_count_queries_use_the_indexes(tmp_path):
    from sqlalchemy.orm import Session

    from microgrid_api.db.migrate import upgrade_to_head

    url = f"sqlite:///{tmp_path / 'plan.db'}"
    upgrade_to_head(url)
    engine = create_engine(url)
    with Session(engine) as s:
        captured: list[str] = []

        def plan(conn, cursor, statement, params, context, executemany):
            if statement.lstrip().upper().startswith("SELECT COUNT"):
                captured.append(statement)

        from sqlalchemy import event

        event.listen(engine, "before_cursor_execute", plan)
        quotas.count_runs(s, "alice", datetime.now(UTC) - timedelta(hours=24))
        event.remove(engine, "before_cursor_execute", plan)
    assert len(captured) == 2
    with engine.connect() as conn:
        active, recent = captured
        p1 = " ".join(str(r) for r in conn.exec_driver_sql(f"EXPLAIN QUERY PLAN {active}", ("alice", "queued",
                                                                                            "running")))  # fmt: skip
        p2 = " ".join(str(r) for r in conn.exec_driver_sql(f"EXPLAIN QUERY PLAN {recent}", ("alice", "2026-01-01")))
    assert "ix_runs_owner_status" in p1, p1
    assert "ix_runs_owner_created_at" in p2, p2
    engine.dispose()
