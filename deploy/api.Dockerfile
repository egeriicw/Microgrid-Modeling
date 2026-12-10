# One Dockerfile, two targets: `api` (uvicorn) and `worker` (Celery). Build context is the repo root
# (see .dockerignore: data/ is never sent). Slim Python, multi-arch (arm64 wheels exist for numpy/pandas/pyarrow).
FROM python:3.12-slim-bookworm AS base
# uv installs EXACTLY the versions in api/uv.lock (reproducible images). Pinned by version and digest; the digest is a
# multi-arch index with linux/amd64 and linux/arm64 (read from ghcr.io on 2026-12-10) [verify on the Mac with:
#   docker buildx imagetools inspect ghcr.io/astral-sh/uv:0.11.32 ].
COPY --from=ghcr.io/astral-sh/uv:0.11.32@sha256:df4cae8f3a96d175e2e5f992e597550000edbe78fdc2594d5cd8de1a217f504c /uv /usr/local/bin/uv
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    UV_PROJECT_ENVIRONMENT=/opt/venv UV_PYTHON_DOWNLOADS=never UV_PYTHON=/usr/local/bin/python3.12 \
    UV_LINK_MODE=copy UV_NO_CACHE=1 UV_COMPILE_BYTECODE=0 \
    PATH=/opt/venv/bin:$PATH
RUN useradd --create-home --uid 10001 app \
 && mkdir -p /outputs /data /db && chown app:app /outputs /db
WORKDIR /app

# WHY uv and api/uv.lock: `pip install .` re-resolved every dependency at build time, so two builds of the same commit
# could get different numpy/pandas/pyarrow. api/uv.lock pins the WHOLE runtime environment (the API's packages AND the
# engine's, because the engine `microgrid-planner` is a path dependency of the api project, `..`). `--locked` makes
# the build FAIL if api/uv.lock is out of date with either pyproject.toml, instead of quietly re-resolving.
# `--no-editable` copies both packages into the environment (no link back to /app). No `dev` extra is installed.
# (An exported requirements file with hashes was not chosen: pip cannot hash-check the local path packages.)
#
# Layer 1: third-party dependencies only (changes only when a lock file changes).
COPY pyproject.toml README.md uv.lock ./
COPY api/pyproject.toml api/uv.lock ./api/
RUN cd api && uv sync --locked --no-editable --no-install-project --no-install-package microgrid-planner
# Layer 2: the engine and API code. ORDER MATTERS: the api project builds the engine from `..` (this /app), so src/
# must be present before the second sync.
COPY src ./src
COPY api ./api
RUN cd api && uv sync --locked --no-editable

# No secrets here: everything arrives through environment variables at run time.
USER app
ENV MICROGRID_DATA_DIR=/data MICROGRID_OUTPUT_DIR=/outputs

FROM base AS api
EXPOSE 8000
# App factory: settings are read when uvicorn calls create_app, so production refuses to start with bad settings.
CMD ["uvicorn", "--factory", "microgrid_api.main:create_app", "--host", "0.0.0.0", "--port", "8000"]

FROM base AS worker
COPY --chown=app:app deploy/worker-entrypoint.sh /app/worker-entrypoint.sh
CMD ["sh", "/app/worker-entrypoint.sh"]
