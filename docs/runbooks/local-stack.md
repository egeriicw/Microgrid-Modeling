# Runbook: local Docker stack

> **Read this too if your `deploy/.env` is older than 2026-12-10.** The app now refuses to start while its secrets
> are still the example ones from the template (anyone who has read the template could use them). `make up` then
> shows the API, worker and migrate containers stopping with "Refusing to start: these settings still hold a
> placeholder secret". On a laptop nobody else can reach, add this line to `deploy/.env` and run `make up` again:
>
> ```
> MICROGRID_ALLOW_PLACEHOLDER_SECRETS=true
> ```
>
> Before the stack is reachable by anyone else, replace the secrets instead (the message says how) and remove that line.

> **Read this first if you ran the stack in Sprint 1.** Your `deploy/.env` was copied from the template back then
> and has no `API_KEYS` line. `make up` (and every other `make` target that calls Docker Compose: `ps`, `logs`, `down`,
> `smoke`) now stops immediately, before any container starts, with messages like:
>
> ```
> error while interpolating services.api.environment.MICROGRID_API_KEYS: required variable API_KEYS is missing a value: set in deploy/.env
> ```
>
> Nothing is broken and nothing was deleted. Fix it by adding this one line to `deploy/.env` (copy it exactly,
> including the single quotes; it is the same line as in `deploy/.env.example`):
>
> ```
> API_KEYS='[{"subject":"dev-admin","role":"admin","key":"dev-only-admin-key-change-me"},{"subject":"dev-client","role":"client","key":"dev-only-client-key-change-me"},{"subject":"dev-demo","role":"demo","key":"dev-only-demo-key-change-me"}]'
> ```
>
> Then run `make up` again. Check with `grep -c '^API_KEYS=' deploy/.env` (it should print 1). Do not delete
> `deploy/.env` to start over: it also holds your database password, which must match the existing database volume.
> If your `API_KEYS` line has no `dev-demo` entry (a `deploy/.env` from before December 2026), replace it with the line
> above to get the demo sign-in; nothing else changes.

The stack has six services:

| Service | What it is | Plain-language job |
|---|---|---|
| `db` | PostgreSQL with PostGIS and TimescaleDB | stores runs, settings and results summaries |
| `redis` | Redis | the job queue ("broker"): the API drops a run in, the worker picks it up |
| `migrate` | one-shot job | brings the database tables up to date, then exits (`exited (0)` is correct) |
| `api` | FastAPI on port 8000 | the HTTP API (`/api/v1/...`) |
| `worker` | Celery worker (image `microgrid-worker:dev`) | runs the engine in the background; also runs the stuck-run reaper every 5 minutes |
| `web` | the React app built with Vite, served by nginx (image `microgrid-web:dev`) | the web page on port 3000; it also forwards ("proxies") every `/api/` request to the `api` service |

Everything listens on `127.0.0.1` only, so nothing is reachable from other machines. Because `web` forwards `/api/`,
your browser only ever talks to http://127.0.0.1:3000 (one "origin", so no cross-site settings are needed).

**Settings names.** The API and the worker read environment variables with the `MICROGRID_` prefix
(`MICROGRID_DATABASE_URL`, `MICROGRID_REDIS_URL`, `MICROGRID_JWT_SECRET`, `MICROGRID_API_KEYS`, `MICROGRID_DATA_DIR`,
`MICROGRID_OUTPUT_DIR`, `MICROGRID_ENVIRONMENT`). Compose builds them from the values in `deploy/.env` and sets
`MICROGRID_ENVIRONMENT=production`, so `migrate`, `api` and `worker` all refuse to start without real settings. You
normally never edit these names; you edit the short names in `deploy/.env` (`POSTGRES_PASSWORD`, `JWT_SECRET`,
`API_KEYS`, ...).

**API keys (who may use the API).** `API_KEYS` in `deploy/.env` is a list of users, each with a name ("subject"), a role
(`admin`, `client` or `demo`) and a secret key of at least 16 characters. The template has three development-only
PLACEHOLDER keys (`dev-admin`, `dev-client` and `dev-demo`). A program or the web app sends a key as the header
`Authorization: Bearer <key>`. Keep the single quotes around the value in `deploy/.env`. Change the keys before anything
is ever reachable beyond this laptop (create a long random key with
`python3 -c "import secrets; print(secrets.token_urlsafe(32))"`). Note: the app does NOT itself refuse the template's
placeholder keys (or the placeholder database password and JWT secret); keeping the stack on `127.0.0.1` is what
protects them today.

**Demo sign-in, out of the box.** The `dev-demo` key signs in with the `demo` role: it cannot describe its own
neighbourhood, it can only run the ready-made ones in `deploy/demo-compositions.yaml` (three small examples: a quiet
residential street, a mixed main street, homes around a school), with a fixed random seed and small size caps (at most
50 buildings and 20 runs). Compose mounts that file read-only into `api` and `worker` at
`/config/demo-compositions.yaml` (`MICROGRID_DEMO_COMPOSITIONS_FILE`). To change the list, edit the file and restart
(`make down && make up`). **A mistake in that file stops the API at start-up, on purpose** (an unknown building type,
fixed counts above the total, sizes over the demo caps, a `data` section): `make logs s=api` names the neighbourhood
and the problem. The lite stack does not mount it: lite has no worker (nothing could run) and no keys (nobody can
sign in), so a demo list there would only mislead.

**Pinned images.** `db` is pinned to `timescale/timescaledb-ha:pg17.12-ts2.32.2-r637.1` plus its digest (PostgreSQL
17.12, TimescaleDB 2.32.2), the same image the floating `pg17` tag pointed to on 2026-12-10. Docker Hub lists an arm64
build for it, not yet confirmed on your Mac **[verify]**: run `make image-check` (it only prints commands) and run
`docker buildx imagetools inspect timescale/timescaledb-ha:pg17.12-ts2.32.2-r637.1` (look for `linux/arm64`). To upgrade
later, change both the tag and the digest in `deploy/docker-compose.yml`.

**Reproducible Python image.** `deploy/api.Dockerfile` installs exactly the versions written in `api/uv.lock` (which
covers both the API and the engine) with `uv sync --locked`. If someone changes a dependency in `pyproject.toml` or
`api/pyproject.toml` without updating the lock file (`cd api && uv lock`), the image build stops with a message saying
the lock file is out of date, instead of quietly picking new versions. (The root `uv.lock` is used for the engine's own
development; on 2026-12-10 it differs from `api/uv.lock` by patch versions of pandas and pyarrow.)

**Restarts.** `db`, `redis`, `api`, `worker` and `web` have `restart: unless-stopped`: after a crash or a Docker Desktop
restart they come back by themselves, but after `make down` (or `docker compose stop`) they stay stopped. `migrate` runs
once per start and is never restarted. A service that keeps failing at start-up (for example the API with a bad demo
file) restarts in a loop with growing pauses; `make ps` shows `restarting` and `make logs s=api` shows why.

## Prerequisites
- A Mac with Apple silicon (M-series) and Docker Desktop for Mac (Apple silicon build). In Docker Desktop settings,
  Resources: 6 or more CPUs and 8 GB or more memory is a reasonable start (the worker is capped at 8 GB by default).
- About 12 GB of free disk for the full stack (images, build cache, volumes; the preflight check enforces it) **[estimate; measure with `make disk`]**. Less than that: use the lite stack, see "Small disk" below. The owner's `data/`
  folder (about 11 GB) is separate: it is mounted read-only and never copied.
- `make` (ships with Xcode command line tools).

## First start
```bash
cd Microgrid-Modeling
make up        # creates deploy/.env from the template on first run, builds, starts all six services, waits for health
make ps        # db, redis, api, worker, web say "healthy"; migrate says "exited (0)"
```
`make up` starts `db redis migrate api worker web` and waits (up to 10 minutes) until each is healthy. The first build
takes several minutes: it builds three images (`microgrid-api:dev`, `microgrid-worker:dev`, `microgrid-web:dev`), and the
web build downloads Node packages inside a temporary build stage. `migrate` runs `python -m microgrid_api.db.migrate`
(alembic upgrade head) once per start; an `exited (0)` status is correct. If it fails, `api` and `worker` do not
start: see `make logs s=migrate`.

URLs: the web app http://127.0.0.1:3000 (the API through it: http://127.0.0.1:3000/api/v1/health), and the API
directly at http://127.0.0.1:8000/api/v1/health and `/api/v1/ready`.
To point at data elsewhere, edit `MICROGRID_DATA_DIR` in `deploy/.env` (default `./data`). It is mounted read-only
into `api` and `worker`. Run results are written by the worker to the `outputs` volume, which the API reads back.
The database password, JWT secret and API keys in the template are development-only values. Never commit `deploy/.env`
(it is git-ignored).

**Worker.** One worker runs `WORKER_CONCURRENCY` engine runs at a time (default 2, set in `deploy/.env`) and is capped
at `WORKER_MEM_LIMIT` (default 8g). Its health check asks Celery whether the worker answers (`celery inspect ping`).
Run only one worker: it also schedules the reaper that marks runs whose worker died as failed. Watch it with
`make logs s=worker`.

**Worker memory: `MICROGRID_LOADER_CACHE_MB` and `WORKER_MEM_LIMIT`.** While a run samples buildings, the engine keeps
recently read building load files in memory so it does not read the same file from disk again (a "cache"). Its size is
`MICROGRID_LOADER_CACHE_MB`, in whole MiB (default 512 when the line stays commented out; `0` turns it off; one building
takes about 0.4 MB, so 512 holds about 1,250 buildings). The limit is PER WORKER PROCESS, and the worker runs
`WORKER_CONCURRENCY` processes (default 2), so the cache can use up to `MICROGRID_LOADER_CACHE_MB x WORKER_CONCURRENCY`
(1 GiB with the defaults). That sits inside `WORKER_MEM_LIMIT` (default 8g), the hard ceiling for EVERYTHING the worker
does: the cache plus each run's own working memory (the sampled neighbourhoods and their load curves). Keep the cache
total well under the limit (a quarter or less is a sensible start **[estimate; to be measured on real data in the
acceptance run]**). If the worker is killed for memory (exit code 137), lower `MICROGRID_LOADER_CACHE_MB` or
`WORKER_CONCURRENCY` first; raise `WORKER_MEM_LIMIT` only if Docker Desktop has the memory to give. Only the worker
receives this setting (the API never reads load files). `make up` refuses a value that is not a whole number; the
worker itself only checks it when a run first reads a building.

**Web.** The `web` image is built from `deploy/web.Dockerfile`: Node 22 runs `npm ci && npm run build` in `web/`, and only
the finished files (`web/dist`) go into a small nginx image. nginx serves the app, sends every unknown path (for example
`/runs/123`) to the app's `index.html` so browser links work, adds security headers, and forwards `/api/` to the API
without buffering, so live progress (Server-Sent Events) arrives as it happens. The image sets no `VITE_API_MODE`, so
the app uses whatever its production default is. From the web story that adds the client switch (W1-WEB) on, that
default is the real API through `/api/v1`; an app build from before that story still shows the mock (demo) data even
inside this image. If the page shows data while `make logs s=api` shows no requests, you have the older app build.

Automated check: `make smoke` (or `./deploy/tests/test_compose_smoke.sh`). It first runs the free-disk preflight (full
mode) and stops if that refuses, before creating `deploy/.env` or calling Docker. Then it builds and starts all six
services; waits for each to be healthy; FAILS unless `/api/v1/ready` reports `"ready":true` with `db`, `schema`,
`redis` and `data_files` all `ok` (if `data_files` is the problem it prints which settings to check, see "Telling the
app which data files to use" below); and checks the web page, a browser link, the security headers (including the Content-Security-Policy)
and the `/api/` forwarding. It reads every API reply as JSON with `python3` (installed with the Xcode command line
tools). It stops the stack at the end but keeps volumes. `SMOKE_RUN=1 make smoke` also submits a small run
(4 buildings, 300 repetitions, several seconds) with the first key in `API_KEYS`, watches its live progress through the
web port while it runs, waits for it to finish and checks its results contain a filled-in hourly load curve; then it
submits a second, short run described the way the web app describes a neighbourhood (building types with counts or
share ranges, `deploy/tests/smoke-composition.json`) and requires that to succeed too. That needs your data folder in
the layout the API expects (`background/<ResStock spreadsheet>`, `background/<ComStock spreadsheet>`,
`input/resstock/timeseries_individual_buildings/...`, `input/comstock/timeseries_individual_buildings/...`).

**What GitHub CI checks.** The `compose-smoke` job generates a tiny made-up dataset
(`python deploy/ci/make_fixture_data.py tests/fixtures/data`, git-ignored) and runs the same script with `SMOKE_CI=1`:
it always submits the run through the web port, requires a live progress event to arrive through the web port while
the run is still running (a proxy that holds the stream back until the end fails this), waits until the run is
`succeeded`, checks the results document has a non-empty hourly time axis and load envelope, runs the short
custom-composition run as well, checks inside the `api` and `worker` containers that the optional settings the
template leaves commented out are really absent there, and prints the container logs if anything fails. It uses its
own project name (`microgrid-smoke`), so if you ever run it on your Mac it does not touch your database volume.
It then signs in with the template's demo key, requires a non-empty list of ready-made neighbourhoods, runs the first
one to `succeeded`, fetches its results, and downloads its hourly CSV through the web port
(`/api/v1/runs/{id}/download?resolution=hourly`): the file must start with `# run_id:` and hold exactly 8,760 hourly
rows after its header lines. (With `SMOKE_RUN=1` on your Mac the demo check runs too when your `API_KEYS` has a demo
key, and is skipped with a message when it has none.)

**Browser test against the real containers.** After the smoke test, the same CI job leaves the stack running and runs
`./deploy/tests/test_browser_e2e.sh`, which drives a real Chromium through http://127.0.0.1:3000 (the web container,
nginx, the API, the worker and the database; no mock): sign in with the template's client key, describe a 6-building
neighbourhood (single-family detached and multifamily 1-3 stories, 5 runs), start it, wait for "Estimate finished",
open the results and check the Summary (peak demand, annual energy), the "Load over the year" chart and the accuracy
caveat, then open My runs and find the run, finished, under its name. If it fails, CI keeps the Playwright report and
the container logs as a downloadable artifact for 7 days. It adds about 2 to 4 minutes to the job (Node packages,
Chromium download, the test itself) **[estimate; read the real time from the CI run]**.
On your Mac, with the stack up (`make up`): once, `npm --prefix web ci` and `npx --prefix web playwright install
chromium`; then `make e2e`. It uses the first `client` key in your `deploy/.env` and your own data, which must have
single-family detached and 1-3 story multifamily buildings.

## Telling the app which data files to use
The app reads two "building characteristics" spreadsheets (one row per NREL sample building: its type, size, age,
heating and so on) from the `background` folder inside your data folder. Two settings in `deploy/.env` name them:

| Setting | What it names | Default |
|---|---|---|
| `MICROGRID_RESSTOCK_CHARS_FILE` | the ResStock (homes) spreadsheet | `DC_upgrade0.xlsx` |
| `MICROGRID_COMSTOCK_CHARS_FILE` | the ComStock (commercial buildings) spreadsheet | `DC_upgrade0_agg.xlsx` |

They are plain file NAMES (no folders). The defaults are the names your copy is believed to use **[verify]**. To see the
real names, from the repo folder (if your data lives elsewhere, use that folder instead of `data`):

```bash
ls data/background
```

If the names differ, open `deploy/.env`, find the lines `# MICROGRID_RESSTOCK_CHARS_FILE=...` and
`# MICROGRID_COMSTOCK_CHARS_FILE=...` (copy them from `deploy/.env.example` if your file is older), remove the `# `
at the start (uncomment) and write the real names. Then restart: `make down && make up`. To go back to a default, put
the `# ` back (comment it out). Never leave a line empty (`NAME=` with nothing after it): an empty value counts as
"set" and the app refuses to start. `make up` also runs `./deploy/check-env.sh deploy/.env`, which stops with a list
of valid names if a `MICROGRID_` name in `deploy/.env` is misspelled (Docker Compose would otherwise drop it
silently).

**What it looks like when they are wrong.** The API still starts, but http://127.0.0.1:8000/api/v1/ready answers
"not ready" (HTTP 503) with, for example:

```
{"ready":false,"checks":{"db":"ok","schema":"ok","redis":"ok","data_files":"unavailable: data file 'resstock_chars_file' does not exist"}}
```

`make smoke` then stops with a plain message naming these settings and the folder it looked in, and new runs are
refused with "the server's ResStock characteristics file is not available".

**Temperature stays off for now.** `MICROGRID_TEMPERATURE_SOURCE` is `none` by default, so results say plainly that no
outdoor temperature is available. Leave it, and every other `MICROGRID_TEMPERATURE_` line, commented out until we have
confirmed from the data inspector report where your NREL data keeps temperature (a column in each building's load
file, or a separate weather file). Turning it on half-way (a source without its column and units, or a column without
a source) stops the app at startup on purpose, so a setting is never silently ignored.

The same section of `deploy/.env.example` also documents `MICROGRID_MAX_REQUEST_BYTES` (largest request accepted)
and `MICROGRID_PERMISSION_OVERRIDES` (for example, letting the `client` role use attribute filters). The lite stack
reads the same lines when `deploy/.env` exists.

## What only you can verify on your Mac
Only you can verify these; the cloud environment has no Docker daemon or Apple silicon:
- `make up` completes and `make ps` looks as described above on an M2 (first build takes several minutes).
- The web page at http://127.0.0.1:3000 loads and shows live progress for a run.
- `make image-check` output: arm64 manifest for every image, plus real image sizes (`make disk`).
- `make smoke` ends with `SMOKE OK`.
- After `make up`: `make e2e` passes (browser test; needs Node 22 and a Playwright Chromium, see above).
- After `make up`: `make logs s=api` shows no error about the demo compositions file.
- Memory and disk use under load (Docker Desktop settings, `docker stats`).

## Check disk use
```bash
make disk              # docker system df
docker system df -v    # per image and per volume
du -sh data            # the data folder (not counted by Docker)
```
Docker Desktop also shows total usage under Settings, Resources, Disk image size. The VM disk file only shrinks when
Docker Desktop reclaims it; deleting images may not immediately free space on macOS.

## Stop
```bash
make down              # stops and removes containers; the database and outputs volumes are KEPT
```

## Reclaim space safely
Run `make prune-help` to print options (it never runs them). Safe ones keep volumes:
```bash
docker builder prune   # build cache
docker image prune     # dangling images
```
**Never run `docker volume prune`, `docker system prune --volumes`, or `docker compose down -v`.** They delete named
volumes, and `pgdata` holds the database (configs, runs, results, calibration uploads) while `outputs` holds run
outputs. To wipe them on purpose, use `make nuke` (full stack) or `make lite-nuke` (lite stack only), which ask you to type DELETE
first. `make lite-nuke` removes only the `microgrid-lite_*` volumes and never touches the full stack's `microgrid_*` volumes.

## Small disk

A full disk can freeze macOS, so check before you start. With about 6.7 GB free (as `df` reports), do NOT run the full
stack. Use the lite stack.

**First commands to run on your Mac (in this order).** Run from the repo root. Nothing here deletes anything.
```bash
df -h /System/Volumes/Data                 # 1. real free space
make disk-plan                             # 2. prints the size plan (runs nothing)
docker system df                           # 3. what Docker already uses (BEFORE)
./deploy/preflight.sh lite                 # 4. expect: "preflight: OK (about 6.7 GB free, 5 GB needed for lite)." and exit 0
./deploy/preflight.sh full                 # 5. expect: "preflight: REFUSING to start the full stack: ... 12 GB needed" and exit 1
make -n lite-up                            # 6. prints the commands lite-up would run (runs nothing)
make lite-up && curl -fsS http://127.0.0.1:8000/api/v1/health   # 7. expect a small JSON health reply
docker system df                           # 8. Docker use AFTER
make lite-down                             # 9. stops the containers; KEEPS the volumes
```
Step 5 refusing is the correct, expected result at about 6.7 GB free. What to paste back (plain language): the output of
steps 1, 3 and 8 (so we can compare before and after); the two preflight messages from steps 4 and 5; the health reply
from step 7; how long `make lite-up` took the first time; and, if anything failed, the last 30 lines of its output.

**Preflight guard details.** It fails closed: any value it cannot read with certainty makes it refuse (exit non-zero).
`PREFLIGHT_MIN_FREE_GB` must be a whole number from 1 to 99999 with no leading zeros, spaces or signs, otherwise the
script refuses. `PREFLIGHT_MIN_FREE_GB=0` is the one explicit way to switch the guard off: it prints a loud
"DISABLED" warning and checks nothing. `make smoke` and `./deploy/tests/test_compose_smoke.sh` run the full-mode
preflight first, and `make up` runs it before creating `deploy/.env`, so a refused run leaves no new file behind.

**Where the thresholds come from.** The 12 GB (full) and 5 GB (lite) limits are headroom over the estimates below, not
measurements: roughly the estimate's upper end plus a few GB so macOS keeps free space. Measure with `docker system df`.

**Step 1: look, change nothing.**
```bash
df -h /System/Volumes/Data   # the real free space on the Mac's data volume
make disk-plan               # prints the expected need for full and lite (never runs anything)
docker system df             # what Docker already uses (images, containers, volumes, build cache)
```
`make up` and `make lite-up` first run `deploy/preflight.sh`, which only reads free space and refuses (non-zero exit,
clear message) below 12 GB for full and 5 GB for lite. It never deletes anything. Override the threshold on purpose with
`PREFLIGHT_MIN_FREE_GB=8 make up`; the script announces the override. If Docker's disk image lives on another drive,
point the check at it: `PREFLIGHT_PATH=/Volumes/External make up`.

**Step 2: run the lite stack.**
```bash
make lite-up     # api + migrate only, one image, SQLite file in a named volume; API at http://127.0.0.1:8000
make lite-down   # stops and removes containers; the lite volumes (SQLite file, outputs) are KEPT
make lite-nuke   # DESTRUCTIVE, asks you to type DELETE: removes ONLY the lite volumes (microgrid-lite_*); like `make nuke` for the full stack
```
What lite gives you: the same API image as the full stack, the data folder mounted read-only, loopback-only port,
healthcheck, non-root user and dropped capabilities. What you lose: PostGIS (spatial SQL), TimescaleDB (time-series
SQL), Redis, the web app, the worker (so runs cannot execute), and production mode. Lite sets `MICROGRID_ENVIRONMENT=development`
because the API only allows SQLite without a JWT secret in development; no secrets file is needed, and for that reason
lite is for this laptop on 127.0.0.1 only. Nothing in the engine or API uses PostGIS or TimescaleDB yet (the
migration runs on SQLite, checked in the cloud). Run the full stack when you have the space, or on a bigger disk, to
check the production-like setup. Lite and full both default to port 8000: run one at a time.

**Step 3: free space safely (only what you recognise).**
```bash
docker builder prune      # build cache only; volumes untouched
docker image prune        # dangling (untagged) images only
```
Never `docker volume prune`, `docker system prune --volumes`, or `docker compose down -v`: they delete the database and
outputs volumes. Ordinary macOS clean-up is fine: empty the Trash, Apple menu > About This Mac > Storage > Manage.
Do not delete anything inside `data/`.

**Step 4: move Docker's disk image to an external drive (Docker Desktop).** Docker Desktop > Settings > Resources >
Advanced > "Disk image location" > Browse > choose a folder on the external drive > Apply & restart. Docker Desktop
moves the file itself. Use a fast SSD (USB 3 or Thunderbolt), keep it plugged in while Docker runs, and do not pick a
network drive. Existing images and volumes move with it [verify the option name in your Docker Desktop version]. Then
set `PREFLIGHT_PATH` to that drive so the free-space check looks at the right place. Also note: the Docker disk file
grows but does not shrink by itself after you delete images (Settings > Resources > Disk image size shows usage).

### Measured and estimated sizes (checked 2026-11-11, linux/arm64)
"Compressed" is the sum of the layer sizes the registry reports for the arm64 image (this is the download size), read
through the registry API without a Docker daemon. "On disk" is the expanded size Docker Desktop stores; the expansion
ratio was MEASURED for the two images marked (m) by downloading and unpacking their layers, and is an ESTIMATE
(ratio 2.4 to 3.4) for the others. Docker Desktop with the containerd image store may also keep the compressed copy,
so allow for both [verify on your Mac with `docker system df`].

| Image (used by) | Compressed | On disk | Index digest (first 12) | Notes |
|---|---|---|---|---|
| timescale/timescaledb-ha:pg17 (full `db` until 2026-12-10) | 891.8 MB | about 2.1 to 3.0 GB ESTIMATE | 3f0b3f6bdf49 | PostgreSQL + PostGIS + TimescaleDB; floating tag, replaced by the pinned row below |
| timescale/timescaledb-ha:pg17.12-ts2.32.2-r637.1 (full `db`, pinned) | 863.6 MB arm64 (Docker Hub tag API, 2026-12-10) | about 2.1 to 3.0 GB ESTIMATE | 834fc21ed9b7 | same image `pg17` pointed to on 2026-12-10 |
| redis:7.4-alpine (full `redis`) | 16.9 MB | 40.7 MB (m) | 7b1753b4c5ad | |
| nginxinc/nginx-unprivileged:1.27-alpine (full `web`) | 21.8 MB | about 55 MB ESTIMATE | 65e3e85dbaed | runtime base of `microgrid-web:dev` |
| microgrid-web:dev (web; built locally) | not yet measured | not yet measured | n/a (built locally) | nginx base plus the built app files |
| microgrid-worker:dev (worker; built locally) | not yet measured | not yet measured | n/a (built locally) | same layers as `microgrid-api:dev` plus one script, so little extra disk |
| node:22-bookworm-slim (web build stage only) | not yet measured | not yet measured | not yet checked | kept in the build cache with the Node packages; `docker builder prune` reclaims it |
| python:3.12-slim-bookworm (api base) | 44.9 MB | 154 MB (m, layer tar bytes) | 935c3c5b1235 | |
| microgrid-api:dev (api, migrate, worker; shared layers) | about 170 MB ESTIMATE | about 0.6 to 0.7 GB ESTIMATE | n/a (built locally) | base + Python packages below |
| python:3.12-alpine | 18.5 MB | n/a | e064671ca452 | NOT usable: pyarrow publishes no musl wheels [verify] |
| postgres:17-alpine | 115.0 MB | about 280 MB ESTIMATE | 3540c0362c80 | no PostGIS, no TimescaleDB |
| postgres:17-bookworm | 154.2 MB | about 400 MB ESTIMATE | 665dc7b37ac5 | no PostGIS, no TimescaleDB |
| timescale/timescaledb:latest-pg17 | 549.5 MB | about 1.4 GB ESTIMATE | b56a3f51991d | TimescaleDB, no PostGIS |
| timescale/timescaledb:2.31.0-pg17-oss | 383 MB (Docker Hub tag API) | n/a | n/a | open-source subset, no PostGIS |
| postgis/postgis:17-3.5-alpine (official) | 189 MB (amd64 only) | n/a | n/a | NO arm64 build: would run emulated on an M2 |
| imresamu/postgis:17-3.5-alpine (community) | 192 MB arm64 (Docker Hub tag API) | n/a | n/a | PostGIS only, unofficial publisher |

Python packages in `microgrid-api` (arm64 wheels from PyPI, resolved with `uv pip compile`, 53 packages, 121 MB of
wheels in total; there is no scipy). Largest: pyarrow 51.8 MB, botocore 16.3 MB (from boto3, an API dependency), numpy
15.7 MB, pandas 11.5 MB, psycopg-binary 6.8 MB, sqlalchemy 4.7 MB, uvloop 4.4 MB. Unpacked, these are roughly 400 to 550 MB
ESTIMATE. The root package needs only numpy, pandas, pyarrow, pyyaml and openpyxl.

| Scenario | Estimated disk | Basis |
|---|---|---|
| Full stack: images + build cache + empty volumes | about 5.5 to 9 GB of new use, ESTIMATE | db 2.1 to 3.0 GB + api and worker 0.7 (shared layers) + small images 0.1 + Python build cache 0.5 to 1 + web build stage and Node packages 0.5 to 1 (not yet measured) + volumes 0.1 |
| Lite stack | about 1.5 to 3 GB of new use, ESTIMATE | api image 0.7 + build cache 0.5 to 1 + base image layers and build overhead (QA's more cautious range) |
| Your `data/` folder | about 11 GB, already used | read-only mount, never copied |

Lite saves roughly 4 GB, most of it the `db` image and the web build. A smaller real Postgres is possible (postgres:17-alpine, about
0.3 GB) but loses PostGIS and TimescaleDB, so it is not offered until the owner decides that trade.

## Troubleshooting
- **Port already in use** (for example a local Postgres on 5432): change `DB_PORT` (or `API_PORT`, `REDIS_PORT`,
  `WEB_PORT`) in `deploy/.env`, then `make up`.
- **Every `make` command fails with `required variable API_KEYS is missing a value`**: your `deploy/.env` predates
  Sprint 2. No container was started. Add the `API_KEYS` line shown at the top of this runbook, then `make up`.
- **`worker` unhealthy or exited**: `make logs s=worker`. A `ConfigurationError` or a validation error names the
  setting it cannot use (for example an `API_KEYS` value that is not valid JSON, a key shorter than 16 characters, or
  missing single quotes around the value). A worker killed for memory shows exit code 137: lower
  `WORKER_CONCURRENCY` or raise `WORKER_MEM_LIMIT` and Docker Desktop's memory.
- **`migrate` exits with a non-zero code**: `make logs s=migrate` names the setting it rejected (a line starting
  `migrate:`, or a validation error for a malformed `API_KEYS`). Compare that line in `deploy/.env` with
  `deploy/.env.example`.
- **Web page loads but API calls fail with 502**: the `api` service is down or restarting; `make logs s=api`.
- **Run stays `queued`**: the worker is not running or cannot reach Redis; `make ps`, then `make logs s=worker`.
- **`api` unhealthy or exited**: `make logs s=api`. If it never starts, check that `migrate` succeeded.
- **`db` slow on first start**: it initialises the data volume and extensions once (up to a minute).
- **Image arch warning** (`amd64` on `arm64`): the image lacks an arm64 build; report it, do not ignore it. Check with
  `docker buildx imagetools inspect <image>`.
- **Changed Postgres password has no effect**: the password is fixed when the volume is first created. Either reset it
  inside the database or (deliberately, with data loss) `make nuke`.
- **Out of memory kills**: lower the run size or raise Docker Desktop memory; adjust `WORKER_MEM_LIMIT`.
