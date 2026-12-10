"""L2-4 S1 (+ H1 warning): the worker checks MICROGRID_LOADER_CACHE_MB when it starts, so a bad value stops it with
the engine's own message instead of failing the first run as "data could not be read"."""

from __future__ import annotations

import logging

import pytest
from celery import signals

from microgrid_api import worker
from microgrid_api.config import ApiKey, Settings


@pytest.mark.parametrize("value", ["lots", "-1", "1.5", "512MB"])
def test_a_bad_cache_setting_stops_the_worker_with_the_real_message(monkeypatch, value):
    monkeypatch.setenv("MICROGRID_LOADER_CACHE_MB", value)
    with pytest.raises(SystemExit) as exc:
        worker.worker_startup_checks(Settings(environment="test"))
    msg = str(exc.value.code)
    assert "MICROGRID_LOADER_CACHE_MB" in msg
    assert "could not be read" not in msg


def test_the_signal_really_stops_the_worker(monkeypatch):
    """Celery logs and swallows ordinary exceptions raised by signal handlers; SystemExit is not swallowed."""
    monkeypatch.setenv("MICROGRID_LOADER_CACHE_MB", "lots")
    with pytest.raises(SystemExit):
        signals.celeryd_init.send(sender="celery@test", instance=None, conf=None, options={})


@pytest.mark.parametrize("value", [None, "0", "512"])
def test_a_good_cache_setting_starts(monkeypatch, value):
    if value is None:
        monkeypatch.delenv("MICROGRID_LOADER_CACHE_MB", raising=False)
    else:
        monkeypatch.setenv("MICROGRID_LOADER_CACHE_MB", value)
    worker.worker_startup_checks(Settings(environment="test"))


def test_the_worker_logs_the_placeholder_warning_once_per_start(monkeypatch, caplog):
    monkeypatch.delenv("MICROGRID_LOADER_CACHE_MB", raising=False)
    s = Settings(
        environment="test",
        api_keys=[ApiKey(subject="dev-demo", role="demo", key="dev-only-demo-key-change-me")],
        allow_placeholder_secrets=True,
    )
    with caplog.at_level(logging.WARNING):
        worker.worker_startup_checks(s)
    hits = [r for r in caplog.records if "PLACEHOLDER" in r.getMessage()]
    assert len(hits) == 1 and "dev-demo" in hits[0].getMessage()
    assert "dev-only-demo-key-change-me" not in caplog.text
