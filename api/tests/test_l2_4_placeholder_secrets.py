"""L2-4 H1: the placeholder secrets from deploy/.env.example are refused unless the owner says, on purpose, that this is a
laptop nobody else can reach (MICROGRID_ALLOW_PLACEHOLDER_SECRETS=true). Messages and logs name the setting (and the
key's subject), never the value."""

from __future__ import annotations

import logging

import pytest

from microgrid_api.config import ApiKey, ConfigurationError, Settings, placeholder_secret_settings
from microgrid_api.main import create_app

REAL_JWT = "a-real-random-jwt-secret-Zq81"
REAL_KEY = "real-random-key-0123456789abcdef"
PLACEHOLDER_KEY = "dev-only-admin-key-change-me"
PLACEHOLDER_JWT = "dev-only-jwt-secret-change-me"


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)  # no stray .env
    import os

    for key in list(os.environ):
        if key.startswith("MICROGRID_") or key == "DATABASE_URL":
            monkeypatch.delenv(key)


def _settings(**over):
    kwargs = {
        "environment": "production",
        "database_url": "sqlite://",
        "jwt_secret": REAL_JWT,
        "api_keys": [ApiKey(subject="owner", role="admin", key=REAL_KEY)],
    }
    kwargs.update(over)
    return Settings(**kwargs)


def test_real_secrets_start_and_the_flag_defaults_to_false():
    s = _settings()
    assert s.allow_placeholder_secrets is False
    assert placeholder_secret_settings(s) == []


@pytest.mark.parametrize("environment", ["production", "development", "test"])
def test_a_placeholder_api_key_is_refused_naming_the_setting_and_subject_never_the_value(environment):
    keys = [
        ApiKey(subject="owner", role="admin", key=REAL_KEY),
        ApiKey(subject="dev-client", role="client", key="DEV-ONLY-client-key-change-me"),  # case-insensitive
    ]
    with pytest.raises(ConfigurationError) as exc:
        _settings(environment=environment, api_keys=keys)
    msg = str(exc.value)
    assert "MICROGRID_API_KEYS" in msg and "dev-client" in msg and "'owner'" not in msg
    assert "DEV-ONLY-client-key-change-me" not in msg and REAL_KEY not in msg
    assert "secrets.token_urlsafe" in msg, "says how to make a real one"
    assert "MICROGRID_ALLOW_PLACEHOLDER_SECRETS" in msg


def test_a_placeholder_jwt_secret_is_refused():
    with pytest.raises(ConfigurationError) as exc:
        _settings(jwt_secret=PLACEHOLDER_JWT)
    msg = str(exc.value)
    assert "MICROGRID_JWT_SECRET" in msg and PLACEHOLDER_JWT not in msg
    assert "MICROGRID_API_KEYS" not in msg


def test_every_placeholder_is_named_in_one_message():
    keys = [ApiKey(subject="dev-admin", role="admin", key=PLACEHOLDER_KEY)]
    with pytest.raises(ConfigurationError) as exc:
        _settings(jwt_secret=PLACEHOLDER_JWT, api_keys=keys)
    assert "MICROGRID_JWT_SECRET" in str(exc.value) and "dev-admin" in str(exc.value)


def test_the_env_variable_turns_the_refusal_into_a_start(monkeypatch):
    monkeypatch.setenv("MICROGRID_ENVIRONMENT", "production")
    monkeypatch.setenv("MICROGRID_DATABASE_URL", "sqlite://")
    monkeypatch.setenv("MICROGRID_JWT_SECRET", PLACEHOLDER_JWT)
    monkeypatch.setenv("MICROGRID_API_KEYS", f'[{{"subject":"dev-admin","role":"admin","key":"{PLACEHOLDER_KEY}"}}]')
    with pytest.raises(ConfigurationError):
        Settings()
    monkeypatch.setenv("MICROGRID_ALLOW_PLACEHOLDER_SECRETS", "true")
    s = Settings()
    assert s.allow_placeholder_secrets is True
    assert placeholder_secret_settings(s) == ["MICROGRID_JWT_SECRET", "MICROGRID_API_KEYS (subject 'dev-admin')"]


@pytest.mark.parametrize("value", ["TRUE", "True", "false", "False"])
def test_the_flag_accepts_true_and_false_in_any_case(monkeypatch, value):
    monkeypatch.setenv("MICROGRID_ALLOW_PLACEHOLDER_SECRETS", value)
    assert Settings(environment="test").allow_placeholder_secrets is (value.lower() == "true")


@pytest.mark.parametrize("value", ["1", "yes", "on", "", "ture", "0", "no"])
def test_the_flag_is_a_strict_boolean(monkeypatch, value):
    monkeypatch.setenv("MICROGRID_ALLOW_PLACEHOLDER_SECRETS", value)
    with pytest.raises(ConfigurationError) as exc:
        Settings(environment="test")
    assert "MICROGRID_ALLOW_PLACEHOLDER_SECRETS" in str(exc.value) and "true or false" in str(exc.value)


def test_the_api_logs_one_warning_per_start_when_placeholders_are_allowed(caplog):
    s = _settings(
        jwt_secret=PLACEHOLDER_JWT,
        api_keys=[ApiKey(subject="dev-admin", role="admin", key=PLACEHOLDER_KEY)],
        allow_placeholder_secrets=True,
    )
    with caplog.at_level(logging.WARNING, logger="microgrid_api"):
        app = create_app(s)
    app.state.engine.dispose()
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING and "PLACEHOLDER" in r.getMessage()]
    assert len(warnings) == 1
    text = warnings[0].getMessage()
    assert "MICROGRID_JWT_SECRET" in text and "dev-admin" in text
    assert PLACEHOLDER_JWT not in caplog.text and PLACEHOLDER_KEY not in caplog.text


def test_no_warning_without_the_flag(caplog):
    with caplog.at_level(logging.WARNING, logger="microgrid_api"):
        app = create_app(_settings())
    app.state.engine.dispose()
    assert not [r for r in caplog.records if "PLACEHOLDER" in r.getMessage()]


def test_settings_repr_never_shows_secrets_with_the_flag_on():
    s = _settings(
        jwt_secret=PLACEHOLDER_JWT,
        api_keys=[ApiKey(subject="dev-admin", role="admin", key=PLACEHOLDER_KEY)],
        allow_placeholder_secrets=True,
    )
    for shown in (repr(s), str(s)):
        assert PLACEHOLDER_JWT not in shown and PLACEHOLDER_KEY not in shown and "dev-only" not in shown
