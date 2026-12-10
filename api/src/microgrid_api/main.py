"""App factory. `uvicorn microgrid_api.main:app` or `uvicorn --factory microgrid_api.main:create_app`."""

from __future__ import annotations

import logging
import sys
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from microgrid.community_load.registry import default_registry
from sqlalchemy import create_engine
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session, sessionmaker

from microgrid_api import __version__
from microgrid_api.config import ConfigurationError, Settings, load_settings, warn_if_placeholder_secrets_allowed
from microgrid_api.db.models import Run
from microgrid_api.headers import NoStore
from microgrid_api.limits import BodySizeLimit
from microgrid_api.routers import v1
from microgrid_api.services.demo import load_demo_compositions
from microgrid_api.services.quotas import DatabaseBusy, QuotaExceeded

logger = logging.getLogger("microgrid_api")


def _enqueue(run_id: uuid.UUID) -> None:
    from microgrid_api import worker  # lazy: importing the worker builds the Celery app from the environment

    worker.enqueue_run(run_id)


def _cancel_run(session: Session, run_id: uuid.UUID) -> Run:
    from microgrid_api import worker

    return worker.cancel_run(session, run_id)


async def _validation_error(request: Request, exc: Exception) -> JSONResponse:
    """422 like FastAPI's default, minus the submitted ``input``: errors never echo what was sent (it may be large or
    sensitive, and a NaN/infinity in it made the default handler fail with a 500 while rendering JSON)."""
    assert isinstance(exc, RequestValidationError)
    errors = [{k: v for k, v in e.items() if k != "input"} for e in exc.errors()]
    return JSONResponse(status_code=422, content={"detail": jsonable_encoder(errors)})


async def _quota_exceeded(request: Request, exc: Exception) -> JSONResponse:
    """429 with a plain message (which limit, the caller's own count, when to retry). Retry-After only for the daily
    limit: the active-runs limit frees up when a run finishes, which the server cannot predict."""
    assert isinstance(exc, QuotaExceeded)
    headers = {"Retry-After": str(exc.retry_after_s)} if exc.retry_after_s is not None else None
    return JSONResponse(status_code=429, content=exc.body(), headers=headers)


async def _database_busy(request: Request, exc: Exception) -> JSONResponse:
    """SQLite's write lock was held too long by other work: a plain 503 with a short Retry-After, never a 500."""
    assert isinstance(exc, DatabaseBusy)
    return JSONResponse(
        status_code=503, content={"detail": exc.detail}, headers={"Retry-After": str(exc.retry_after_s)}
    )


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()
    warn_if_placeholder_secrets_allowed(settings, logger)  # once per start; Settings refused them unless allowed
    prefix = settings.api_prefix

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        yield
        app.state.engine.dispose()

    app = FastAPI(
        title="Microgrid Planner API",
        version=__version__,
        openapi_url=f"{prefix}/openapi.json",
        docs_url=f"{prefix}/docs",
        redoc_url=f"{prefix}/redoc",
        lifespan=lifespan,
    )
    app.state.settings = settings
    # Engine creation is lazy (no connection until first use), so /health works with the database down.
    url = settings.require_database_url()
    app.state.engine = create_engine(url, pool_pre_ping=True)
    # Backend name only (e.g. "postgresql"); never the host, path or credentials.
    app.state.session_factory = sessionmaker(app.state.engine, expire_on_commit=False)
    app.state.demo_compositions = load_demo_compositions(settings)  # fails loudly on a bad demo file
    # Building-type registry for the catalogue and for building scenarios from compositions (packaged data).
    app.state.building_registry = default_registry()
    app.state.enqueue = _enqueue
    app.state.cancel_run = _cancel_run
    logger.info("database backend: %s (environment=%s)", make_url(url).get_backend_name(), settings.environment)
    # Body cap before parsing (added before CORS, so CORS stays outermost and a 413 still carries CORS headers).
    app.add_middleware(BodySizeLimit, max_bytes=settings.max_request_bytes)
    # Compress responses for clients that ask (the results JSON is several MB). Starlette never compresses
    # text/event-stream, so the progress stream stays unbuffered (a test proves it).
    app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=6)
    # Outside the body cap, so its 413 is marked too: nothing under the API prefix may be cached.
    app.add_middleware(NoStore, prefix=prefix)
    app.add_exception_handler(RequestValidationError, _validation_error)
    app.add_exception_handler(QuotaExceeded, _quota_exceeded)
    app.add_exception_handler(DatabaseBusy, _database_busy)
    if settings.cors_origins:  # wildcard is rejected in Settings, so credentials are safe with explicit origins
        app.add_middleware(
            CORSMiddleware,
            allow_origins=settings.cors_origins,
            allow_credentials=True,
            allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
            allow_headers=["Authorization", "Content-Type"],
        )
    app.include_router(v1.router, prefix=prefix)
    return app


def __getattr__(name: str) -> FastAPI:
    # Lazy module-level `app` so importing this module never reads settings/env unless asked.
    if name == "app":
        try:
            return create_app()
        except ConfigurationError as exc:  # clean, value-free message and exit code 2, like migrate
            print(f"api: {exc}", file=sys.stderr)
            raise SystemExit(2) from None
    raise AttributeError(name)
