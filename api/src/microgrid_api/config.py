"""Settings from environment variables (prefix MICROGRID_). No secrets live in the repo.

Misconfiguration fails loudly: outside development/test the database URL and JWT secret are required, and an
unprefixed ``DATABASE_URL`` without ``MICROGRID_DATABASE_URL`` is an error, not silently ignored. Error messages name
variables only; they never include values.
"""

from __future__ import annotations

import logging
import os
import re
from pathlib import Path
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    StrictBool,
    StrictInt,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_core import PydanticCustomError
from pydantic_settings import BaseSettings, SettingsConfigDict, SettingsError

# Only these environments may fall back to a local SQLite file and run without a JWT secret.
LOCAL_ENVIRONMENTS = frozenset({"development", "test"})
DEV_SQLITE_URL = "sqlite:///./microgrid_dev.db"


class ConfigurationError(RuntimeError):
    """Raised for missing or contradictory configuration. Messages never contain secret values."""


_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f]")
# Temperature source -> the MICROGRID_TEMPERATURE_* fields it needs; every other one must stay unset. Mirrors the
# engine's own rule (synthetic.config), which validates the built snapshot again at run creation.
TEMPERATURE_FIELDS: dict[str, tuple[str, ...]] = {
    "none": (),
    "timeseries_column": ("temperature_column", "temperature_units"),
    "weather_file": ("temperature_weather_file", "temperature_time_column", "temperature_column", "temperature_units"),
}
TEMPERATURE_OPTIONAL_FIELDS = (
    "temperature_column",
    "temperature_units",
    "temperature_weather_file",
    "temperature_time_column",
)


ROLE_NAMES = ("admin", "client", "demo")
# Run limits per role (L2-4): None = no limit. An owner's JSON map overrides only the roles it names.
DEFAULT_MAX_ACTIVE_RUNS: dict[str, int | None] = {"admin": None, "client": 4, "demo": 2}
DEFAULT_MAX_RUNS_PER_DAY: dict[str, int | None] = {"admin": None, "client": 200, "demo": 50}
# Text that marks the example secrets in deploy/.env.example (compared case-insensitively).
PLACEHOLDER_MARKER = "dev-only"
MAKE_A_SECRET = 'python3 -c "import secrets; print(secrets.token_urlsafe(32))"'


def is_plain_file_name(value: str) -> bool:
    """One path component: no separators, no '.'/'..', no control characters, not empty."""
    return (
        bool(value)
        and len(value) <= 255
        and value not in (".", "..")
        and "/" not in value
        and "\\" not in value
        and not _CONTROL_CHARS.search(value)
    )


def is_relative_data_path(value: str) -> bool:
    """A forward-slash path relative to the data root whose every part is a plain file name."""
    return bool(value) and len(value) <= 1024 and all(is_plain_file_name(part) for part in value.split("/"))


HIDDEN_INPUT = "<value not shown>"


def scrubbed_validation_error(exc: ValidationError) -> ValidationError:
    """The same errors (type, location, message) with every ``input`` replaced, so neither ``str()`` nor
    ``.errors()`` of the result can carry a secret. Settings and ApiKey raise this instead of pydantic's own."""
    details: list[Any] = []
    for err in exc.errors(include_url=False):
        detail: dict[str, Any] = {"type": err["type"], "loc": err["loc"], "input": HIDDEN_INPUT}
        if "ctx" in err:
            detail["ctx"] = err["ctx"]
        try:
            ValidationError.from_exception_data(exc.title, [detail])  # type: ignore[list-item]  # known core type?
        except Exception:
            msg = str(err.get("msg", "invalid value")).replace("{", "(").replace("}", ")")
            detail = {"type": PydanticCustomError(str(err["type"]), msg), "loc": err["loc"], "input": HIDDEN_INPUT}
        details.append(detail)
    return ValidationError.from_exception_data(exc.title, details, hide_input=True)


class ApiKey(BaseModel):
    """One configured bearer credential: who (``subject``, stored as the run owner), what (``role``), and the secret.
    The key is a SecretStr (never shown by repr or logs)."""

    # hide_input_in_errors: a validation error (key too short, wrong type, ...) must never print the key itself.
    model_config = ConfigDict(frozen=True, hide_input_in_errors=True, extra="forbid")

    def __init__(self, **data: Any) -> None:
        try:
            super().__init__(**data)
            return
        except ValidationError as exc:
            clean = scrubbed_validation_error(exc)
        raise clean

    subject: str = Field(pattern=r"^[A-Za-z0-9_.@-]{1,64}$")
    role: Literal["admin", "client", "demo"]
    key: SecretStr

    @field_validator("key")
    @classmethod
    def _long_enough(cls, v: SecretStr) -> SecretStr:
        if len(v.get_secret_value()) < 16:
            raise ValueError("key must be at least 16 characters")
        return v


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MICROGRID_", env_file=".env", extra="ignore", hide_input_in_errors=True
    )

    def __init__(self, **values: Any) -> None:
        try:
            super().__init__(**values)
            return
        except ValidationError as exc:
            clean = scrubbed_validation_error(exc)
        raise clean  # outside the except block: no chain back to the error that held the inputs

    environment: str = "development"
    api_prefix: str = "/api/v1"
    cors_origins: list[str] = []

    # MICROGRID_DATABASE_URL (postgresql+psycopg://...). SQLite default only in development/test.
    # repr=False: connection URLs can embed passwords and must never show up when settings are printed or logged.
    database_url: str | None = Field(default=None, repr=False)
    # MICROGRID_REDIS_URL: Celery broker and the /ready Redis check. May embed a password: repr=False, never logged.
    redis_url: str | None = Field(default=None, repr=False)
    # Hard / soft per-run limits for the worker (seconds). The soft limit fires first so the run is marked failed.
    task_time_limit_s: int = Field(default=3600, gt=60)  # MICROGRID_TASK_TIME_LIMIT_S
    task_soft_time_limit_s: int = Field(default=3300, gt=0)  # MICROGRID_TASK_SOFT_TIME_LIMIT_S
    jwt_secret: SecretStr | None = None  # MICROGRID_JWT_SECRET; no default, required outside development
    # MICROGRID_API_KEYS: JSON list of {"subject","role","key"}. Required outside development/test; in development
    # with none configured every protected endpoint answers 401 (there is no built-in default credential).
    api_keys: list[ApiKey] = Field(default_factory=list, repr=False)
    # Demo role: YAML file {"compositions": {name: scenario-without-data}}; capped size; fixed stored seed.
    demo_compositions_file: Path | None = None  # MICROGRID_DEMO_COMPOSITIONS_FILE
    # Server-side size caps for EVERY role (MICROGRID_MAX_ENSEMBLE_RUNS / MICROGRID_MAX_TOTAL_BUILDINGS); the demo caps
    # below are stricter. Over-cap requests are rejected with 422 before anything is stored.
    max_ensemble_runs: int = Field(default=1000, gt=0)
    max_total_buildings: int = Field(default=5000, gt=0)
    demo_max_buildings: int = Field(default=50, gt=0)
    demo_max_runs: int = Field(default=20, gt=0)
    demo_seed: int = Field(default=20260101, ge=0)
    sse_poll_interval_s: float = Field(default=1.0, gt=0)
    # Stuck-run reaper: runs older than task_time_limit_s + reaper_margin_s are marked failed every reaper_interval_s.
    reaper_margin_s: int = Field(default=300, gt=0)
    reaper_interval_s: int = Field(default=300, gt=0)
    data_dir: Path | None = None  # MICROGRID_DATA_DIR, read-only data root
    output_dir: Path | None = None  # MICROGRID_OUTPUT_DIR, writable outputs
    # MICROGRID_PERMISSION_OVERRIDES: JSON {role: {flag: bool}} passed to microgrid.community_load.permissions.can.
    # Turning filters on for clients is {"client": {"filters.use": true}}. Unknown roles/flags, non-boolean values and
    # flags a role can never have (demo + filters.use) fail at startup.
    permission_overrides: dict[str, dict[str, StrictBool]] = Field(default_factory=dict)
    # MICROGRID_MAX_REQUEST_BYTES: request bodies larger than this are refused with 413 before they are parsed.
    max_request_bytes: int = Field(default=1_048_576, gt=0)
    # Data files the server names in every run's `data` section (FR-ENG-10, FR-DATA-8, FR-ENG-3). Always written
    # into the snapshot, so a stored run says which files it read and the engine's own defaults are never relied on.
    # MICROGRID_RESSTOCK_CHARS_FILE / MICROGRID_COMSTOCK_CHARS_FILE: plain file NAMES inside <data dir>/background/.
    # The defaults are the names the owner's local copy is believed to use [verify]; checked to exist at run creation.
    resstock_chars_file: str = "DC_upgrade0.xlsx"
    comstock_chars_file: str = "DC_upgrade0_agg.xlsx"
    # Outdoor temperature source (FR-ENG-10), declared, never guessed. Where real NREL data keeps temperature is not
    # confirmed [verify]; the default "none" makes every result say explicitly that no temperature is available.
    # MICROGRID_TEMPERATURE_SOURCE: none | timeseries_column | weather_file
    # timeseries_column needs MICROGRID_TEMPERATURE_COLUMN and MICROGRID_TEMPERATURE_UNITS (C or F);
    # weather_file needs MICROGRID_TEMPERATURE_WEATHER_FILE (a path RELATIVE to the data dir), _TIME_COLUMN, _COLUMN
    # and _UNITS. A variable the chosen source does not use is an error (it would be silently ignored).
    temperature_source: str = "none"
    temperature_column: str | None = None
    temperature_units: str | None = None
    temperature_weather_file: str | None = None
    temperature_time_column: str | None = None
    # MICROGRID_ALLOW_PLACEHOLDER_SECRETS (true/false, default false). False: the app (API, worker, migrate) refuses
    # to start while the JWT secret or any API key still holds a placeholder from deploy/.env.example (it contains
    # "dev-only"). True: it starts and logs one WARNING per start. A laptop-only escape hatch.
    allow_placeholder_secrets: bool = False
    # MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT: JSON {role: limit or null}, at most this many runs queued or running per
    # API-key subject. MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY: runs created per subject in a rolling 24 hours. A map
    # overrides only the roles it names (defaults: DEFAULT_MAX_ACTIVE_RUNS / DEFAULT_MAX_RUNS_PER_DAY); null = no
    # limit. Unknown roles and limits below 1 stop the app. After validation each map holds every role.
    max_active_runs_per_subject: dict[str, StrictInt | None] = Field(
        default_factory=lambda: dict(DEFAULT_MAX_ACTIVE_RUNS)
    )
    max_runs_per_subject_per_day: dict[str, StrictInt | None] = Field(
        default_factory=lambda: dict(DEFAULT_MAX_RUNS_PER_DAY)
    )

    @field_validator("allow_placeholder_secrets", mode="before")
    @classmethod
    def _strict_bool(cls, value: Any) -> bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, str) and value.strip().lower() in ("true", "false"):
            return value.strip().lower() == "true"
        raise ConfigurationError(
            "MICROGRID_ALLOW_PLACEHOLDER_SECRETS must be true or false (value not shown); remove the line to use false."
        )

    @model_validator(mode="after")
    def _check(self) -> Settings:
        local = self.environment in LOCAL_ENVIRONMENTS
        if not self.database_url:
            if os.environ.get("DATABASE_URL"):
                raise ConfigurationError(
                    "DATABASE_URL is set but MICROGRID_DATABASE_URL is not; this service only reads "
                    "MICROGRID_DATABASE_URL. Rename the variable (value not shown)."
                )
            if not local:
                raise ConfigurationError(
                    f"MICROGRID_DATABASE_URL is required when MICROGRID_ENVIRONMENT is '{self.environment}'."
                )
            self.database_url = DEV_SQLITE_URL
        if not local and self.jwt_secret is None:
            raise ConfigurationError(
                f"MICROGRID_JWT_SECRET is required when MICROGRID_ENVIRONMENT is '{self.environment}'."
            )
        if not local and not self.api_keys:
            raise ConfigurationError(
                f"MICROGRID_API_KEYS is required when MICROGRID_ENVIRONMENT is '{self.environment}'."
            )
        subjects = [k.subject for k in self.api_keys]
        secrets = [k.key.get_secret_value() for k in self.api_keys]
        if len(set(subjects)) != len(subjects) or len(set(secrets)) != len(secrets):
            raise ConfigurationError("MICROGRID_API_KEYS has a duplicate subject or key (values not shown).")
        if self.task_soft_time_limit_s >= self.task_time_limit_s:
            raise ConfigurationError(
                "MICROGRID_TASK_SOFT_TIME_LIMIT_S must be smaller than MICROGRID_TASK_TIME_LIMIT_S."
            )
        self._check_placeholder_secrets()
        self._check_run_limits()
        self._check_permission_overrides()
        self._check_data_files()
        if "*" in self.cors_origins:
            raise ConfigurationError("cors_origins (MICROGRID_CORS_ORIGINS) must not contain '*'; list origins.")
        return self

    def _check_placeholder_secrets(self) -> None:
        found = placeholder_secret_settings(self)
        if found and not self.allow_placeholder_secrets:
            raise ConfigurationError(
                "Refusing to start: these settings still hold a placeholder secret from deploy/.env.example (it "
                f"contains '{PLACEHOLDER_MARKER}'): {'; '.join(found)}. Anyone who has read the template could use "
                "it. Replace each with a long random value (in deploy/.env: JWT_SECRET and the keys in API_KEYS), for "
                f"example the output of: {MAKE_A_SECRET} . Only on a laptop that nobody else can reach may you set "
                "MICROGRID_ALLOW_PLACEHOLDER_SECRETS=true instead. (Values not shown.)"
            )

    def _check_run_limits(self) -> None:
        for field, var, defaults in (
            ("max_active_runs_per_subject", "MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT", DEFAULT_MAX_ACTIVE_RUNS),
            ("max_runs_per_subject_per_day", "MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY", DEFAULT_MAX_RUNS_PER_DAY),
        ):
            given: dict[str, int | None] = getattr(self, field)
            unknown = sorted(r for r in given if r not in ROLE_NAMES)
            if unknown:
                shown = ", ".join(repr(r[:32]) for r in unknown[:5])
                raise ConfigurationError(
                    f"{var} ({field}) names unknown role(s) {shown}; the roles are {', '.join(ROLE_NAMES)}."
                )
            for role, limit in given.items():
                if limit is not None and limit < 1:
                    raise ConfigurationError(
                        f"{var} ({field}): the limit for role '{role}' must be a whole number of 1 or more, or null "
                        "for no limit."
                    )
            setattr(self, field, {**defaults, **given})

    def run_limits(self, role: str) -> tuple[int | None, int | None]:
        """(max queued-or-running runs, max runs created per rolling 24 hours) for ``role``; None = no limit."""
        return self.max_active_runs_per_subject.get(role), self.max_runs_per_subject_per_day.get(role)

    def _check_permission_overrides(self) -> None:
        from microgrid.community_load.permissions import FLAGS, ROLES, can

        try:
            for role in ROLES:
                for flag in FLAGS:
                    can(role, flag, self.permission_overrides)
        except ValueError as exc:
            raise ConfigurationError(f"MICROGRID_PERMISSION_OVERRIDES is invalid: {exc}") from None

    def _check_data_files(self) -> None:
        """File names and the temperature declaration. Messages name the variable, never its value."""
        for field, var in (
            ("resstock_chars_file", "MICROGRID_RESSTOCK_CHARS_FILE"),
            ("comstock_chars_file", "MICROGRID_COMSTOCK_CHARS_FILE"),
        ):
            if not is_plain_file_name(getattr(self, field)):
                raise ConfigurationError(
                    f"{var} must be a plain file name inside the data directory's background folder (no folders, "
                    "'..', backslashes or control characters; value not shown)."
                )
        known = {f"MICROGRID_{name.upper()}" for name in type(self).model_fields}
        data_vars = ", ".join(f"MICROGRID_{f.upper()}" for f in ("temperature_source", *TEMPERATURE_OPTIONAL_FIELDS))
        for env_name in sorted(os.environ):
            upper = env_name.upper()
            if upper in known or not upper.startswith("MICROGRID_"):
                continue
            if upper.startswith("MICROGRID_TEMPERATURE_") or ("CHAR" in upper and upper.endswith(("_FILE", "_FILES"))):
                raise ConfigurationError(
                    f"{upper} is not a setting this service reads (misspelled?); it would be silently ignored. "
                    "Data-file settings are MICROGRID_RESSTOCK_CHARS_FILE, MICROGRID_COMSTOCK_CHARS_FILE and "
                    f"{data_vars}."
                )
        source = self.temperature_source
        if source not in TEMPERATURE_FIELDS:
            raise ConfigurationError(
                f"MICROGRID_TEMPERATURE_SOURCE must be one of {', '.join(TEMPERATURE_FIELDS)} (value not shown)."
            )
        required = TEMPERATURE_FIELDS[source]
        for field in TEMPERATURE_OPTIONAL_FIELDS:
            var = f"MICROGRID_{field.upper()}"
            value = getattr(self, field)
            if field in required and not value:
                raise ConfigurationError(f"{var} is required when MICROGRID_TEMPERATURE_SOURCE is '{source}'.")
            if field not in required and value is not None:
                raise ConfigurationError(
                    f"{var} is set but MICROGRID_TEMPERATURE_SOURCE is '{source}', which does not use it (it would "
                    "be silently ignored); unset it or change the source."
                )
        if self.temperature_units is not None and self.temperature_units not in ("C", "F"):
            raise ConfigurationError("MICROGRID_TEMPERATURE_UNITS must be 'C' or 'F' (value not shown).")
        for field in ("temperature_column", "temperature_time_column"):
            value = getattr(self, field)
            if value is not None and (len(value) > 200 or _CONTROL_CHARS.search(value)):
                raise ConfigurationError(
                    f"MICROGRID_{field.upper()} must be at most 200 characters without control characters."
                )
        weather = self.temperature_weather_file
        if weather is not None and not is_relative_data_path(weather):
            raise ConfigurationError(
                "MICROGRID_TEMPERATURE_WEATHER_FILE must be a path relative to MICROGRID_DATA_DIR (no leading '/', "
                "no '..', '.' or empty parts, no backslashes or control characters; value not shown)."
            )

    def require_database_url(self) -> str:
        assert self.database_url  # guaranteed by validation
        return self.database_url


def _location(loc: tuple[Any, ...]) -> str:
    """``("api_keys", 0, "key")`` -> ``MICROGRID_API_KEYS[0].key``: names and positions only."""
    if not loc:
        return "settings"
    head, *rest = loc
    out = f"MICROGRID_{str(head).upper()}"
    for part in rest:
        out += f"[{part}]" if isinstance(part, int) else f".{str(part)[:40]}"
    return out


def describe_settings_error(exc: ValidationError | SettingsError) -> str:
    """A value-free description of a settings failure: which setting, and pydantic's message (which, with
    hide_input_in_errors, never contains the input). For SettingsError (unparsable JSON in an env variable) only the
    field name is kept; the parser's own text is dropped."""
    if isinstance(exc, ValidationError):
        problems = []
        for err in exc.errors(include_input=False, include_url=False, include_context=False):
            problems.append(f"{_location(tuple(err.get('loc', ())))}: {err.get('msg', 'invalid')}")
        return "; ".join(problems[:10]) or "invalid settings"
    match = re.search(r'field "(\w+)"', str(exc))
    name = f"MICROGRID_{match.group(1).upper()}" if match else "a MICROGRID_ setting"
    return f"{name} could not be parsed (it must be valid JSON of the documented shape)"


def load_settings(**overrides: Any) -> Settings:
    """Settings for an entry point (API, worker, migrate, openapi export). Any failure becomes one ConfigurationError
    with no exception chain and no values in it, so nothing a traceback printer walks can show a secret."""
    message: str | None = None
    try:
        return Settings(**overrides)
    except ConfigurationError as exc:
        message = str(exc)  # our own messages never contain values
    except (ValidationError, SettingsError) as exc:
        message = f"invalid configuration (values not shown): {describe_settings_error(exc)}"
    raise ConfigurationError(message)


def placeholder_secret_settings(settings: Settings) -> list[str]:
    """Which secret settings still hold a placeholder (setting names and key SUBJECTS only, never values)."""
    found: list[str] = []
    jwt = settings.jwt_secret
    if jwt is not None and PLACEHOLDER_MARKER in jwt.get_secret_value().lower():
        found.append("MICROGRID_JWT_SECRET")
    found.extend(
        f"MICROGRID_API_KEYS (subject '{k.subject}')"
        for k in settings.api_keys
        if PLACEHOLDER_MARKER in k.key.get_secret_value().lower()
    )
    return found


def warn_if_placeholder_secrets_allowed(settings: Settings, logger: logging.Logger) -> None:
    """One WARNING when MICROGRID_ALLOW_PLACEHOLDER_SECRETS is true. Called once per start by the API (create_app) and
    the worker (celeryd_init), never from Settings itself, which is built many times per process."""
    if not settings.allow_placeholder_secrets:
        return
    found = placeholder_secret_settings(settings)
    logger.warning(
        "PLACEHOLDER SECRETS ALLOWED (MICROGRID_ALLOW_PLACEHOLDER_SECRETS=true): %s. This is only safe on a laptop "
        "nobody else can reach. Before anyone else can reach the app, replace them with long random values and "
        "remove the MICROGRID_ALLOW_PLACEHOLDER_SECRETS line. (Values not shown.)",
        "; ".join(found) if found else "none in use right now",
    )
