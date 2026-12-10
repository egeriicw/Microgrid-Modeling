"""Per-caller run limits (L2-4, FR-PLAT-6). One API-key subject may have at most N runs queued or running, and may
create at most M runs in a rolling 24 hours (per-role settings MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT and
MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY; admin unlimited unless set).

Race: the authoritative check runs inside the transaction that inserts the run (``services.runs.create_run`` calls
``enforce`` just before the insert; its commit ends the transaction), after taking a lock that serialises every
quota check of the same subject:
* PostgreSQL: ``pg_advisory_xact_lock(<64-bit key from the subject>)``, released at commit or rollback. The counts
  that follow are separate statements under READ COMMITTED (PostgreSQL's default and what this service uses), so
  they see a competing request's committed insert once its lock is released.
* SQLite: ``BEGIN IMMEDIATE`` takes the database's single write lock before counting (Python's sqlite3 would
  otherwise only start the transaction at the INSERT, after both requests had counted). Other writers wait (the
  driver's busy timeout, 5 s by default).
Any other database fails loudly. Requests of different subjects never wait for each other on PostgreSQL.
"""

from __future__ import annotations

import hashlib
import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from sqlalchemy import func, select, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from microgrid_api.db.models import Run, RunStatus

WINDOW = timedelta(hours=24)
# How long a create waits for SQLite's write lock before answering 503 "busy" (the driver's default is also 5 s).
SQLITE_BUSY_TIMEOUT_S = 5.0
BUSY_RETRY_AFTER_S = 2
ACTIVE = (RunStatus.queued.value, RunStatus.running.value)
LimitName = Literal["active_runs", "runs_per_day"]


@dataclass(frozen=True)
class RunLimits:
    role: str
    max_active: int | None
    max_per_day: int | None

    @property
    def unlimited(self) -> bool:
        return self.max_active is None and self.max_per_day is None


class DatabaseBusy(Exception):
    """SQLite's write lock stayed taken for longer than SQLITE_BUSY_TIMEOUT_S. Answered as 503 with Retry-After."""

    detail = "The server is busy saving other work; try again in a moment."
    retry_after_s = BUSY_RETRY_AFTER_S


class QuotaExceeded(Exception):
    """A run limit is reached. ``detail`` is a plain sentence safe to show the caller (their own counts only)."""

    def __init__(
        self, limit: LimitName, role: str, current: int, maximum: int, retry_after_s: int | None = None
    ) -> None:
        self.limit = limit
        self.role = role
        self.current = current
        self.maximum = maximum
        self.retry_after_s = retry_after_s
        super().__init__(self.detail)

    @property
    def detail(self) -> str:
        if self.limit == "active_runs":
            return (
                f"Too many runs in progress: you have {self.current} runs queued or running, and the limit for the "
                f"{self.role} role is {self.maximum}. Try again when one of them finishes, or cancel one from My runs."
            )
        assert self.retry_after_s is not None
        return (
            f"Daily run limit reached: you have created {self.current} runs in the last 24 hours, and the limit for "
            f"the {self.role} role is {self.maximum}. Try again in {_duration(self.retry_after_s)}."
        )

    def body(self) -> dict[str, object]:
        return {
            "detail": self.detail,
            "limit": self.limit,
            "current": self.current,
            "maximum": self.maximum,
            "retry_after_s": self.retry_after_s,
        }


def _duration(seconds: int) -> str:
    hours, rest = divmod(max(seconds, 1), 3600)
    minutes = math.ceil(rest / 60)
    if minutes == 60:
        hours, minutes = hours + 1, 0
    if hours and minutes:
        return f"about {hours} h {minutes} min"
    if hours:
        return f"about {hours} h"
    return f"about {max(minutes, 1)} min"


def subject_lock_key(subject: str) -> int:
    """A stable signed 64-bit key for PostgreSQL's advisory lock (namespaced so other locks cannot collide)."""
    digest = hashlib.sha256(b"microgrid.run_quota:" + subject.encode()).digest()
    return int.from_bytes(digest[:8], "big", signed=True)


def lock_subject_for_dialect(dialect: str, session: Session, subject: str) -> None:
    if dialect == "postgresql":
        session.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": subject_lock_key(subject)})
    elif dialect == "sqlite":
        raw = session.connection().connection.driver_connection
        # Already in a transaction means a write has happened in it, which holds SQLite's write lock already.
        if not getattr(raw, "in_transaction", False):
            session.execute(text(f"PRAGMA busy_timeout = {int(SQLITE_BUSY_TIMEOUT_S * 1000)}"))
            try:
                session.execute(text("BEGIN IMMEDIATE"))
            except OperationalError as exc:
                if "locked" in str(exc.orig).lower() or "busy" in str(exc.orig).lower():
                    raise DatabaseBusy() from None
                raise
    else:
        raise RuntimeError(f"run limits need PostgreSQL or SQLite to lock safely; the database is {dialect!r}")


def lock_subject(session: Session, subject: str) -> None:
    lock_subject_for_dialect(session.get_bind().dialect.name, session, subject)


def count_runs(session: Session, subject: str, since: datetime) -> tuple[int, int]:
    """(runs queued or running, runs created strictly after ``since``) for ``subject``. Strictly after: a run exactly
    24 hours old has left the window, so a caller who waits exactly Retry-After seconds gets in."""
    active = session.scalar(select(func.count()).select_from(Run).where(Run.owner == subject, Run.status.in_(ACTIVE)))
    recent = session.scalar(select(func.count()).select_from(Run).where(Run.owner == subject, Run.created_at > since))
    return int(active or 0), int(recent or 0)


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=UTC)  # SQLite returns naive UTC


def _retry_after(session: Session, subject: str, since: datetime, now: datetime, over_by: int) -> int:
    """Seconds until enough runs have left the window for one more: the (over_by + 1)-th oldest run in it."""
    created = session.scalar(
        select(Run.created_at)
        .where(Run.owner == subject, Run.created_at > since)
        .order_by(Run.created_at)
        .offset(over_by)
        .limit(1)
    )
    if created is None:
        return 60
    return max(1, math.ceil((_aware(created) + WINDOW - now).total_seconds()))


def check(session: Session, subject: str, limits: RunLimits, now: datetime | None = None) -> None:
    """Raise QuotaExceeded when a limit is reached. No lock: callers use ``enforce`` for the authoritative check."""
    if limits.unlimited:
        return
    now = now or datetime.now(UTC)
    since = now - WINDOW
    active, recent = count_runs(session, subject, since)
    if limits.max_active is not None and active >= limits.max_active:
        raise QuotaExceeded("active_runs", limits.role, active, limits.max_active)
    if limits.max_per_day is not None and recent >= limits.max_per_day:
        wait = _retry_after(session, subject, since, now, recent - limits.max_per_day)
        raise QuotaExceeded("runs_per_day", limits.role, recent, limits.max_per_day, retry_after_s=wait)


def enforce(session: Session, subject: str, limits: RunLimits) -> None:
    """Lock the subject's quota for the rest of this transaction, then check. Call just before the insert, in the
    same transaction; the insert's commit (or a rollback) releases the lock."""
    if limits.unlimited:
        return
    lock_subject(session, subject)
    check(session, subject, limits)
