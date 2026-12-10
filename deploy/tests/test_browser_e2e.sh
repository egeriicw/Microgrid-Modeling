#!/usr/bin/env bash
# Browser test against the REAL running stack (story L2-3): web/e2e/real-stack.spec.ts drives Chromium through the
# web container (nginx) to the API, worker and database. It does NOT start or stop anything.
#
#   Owner (Mac):  make up && make e2e          (uses deploy/.env; your data must have the building types the test
#                                               picks: single-family detached and multifamily 1-3 stories)
#   CI:           SMOKE_CI=1 ./deploy/tests/test_browser_e2e.sh   (after the smoke test left the stack up)
#
# Needs Node 22 and the web dependencies (npm --prefix web ci) and a Chromium for Playwright: once, on your Mac,
#   npx --prefix web playwright install chromium      (about 150 to 250 MB in your user cache [verify])
# The client key is read from API_KEYS in the env file (the first entry with role client) or E2E_CLIENT_KEY, and is
# passed to the browser test through the environment only (never printed, never written to a file).
# Env: E2E_BASE_URL (default http://127.0.0.1:$WEB_PORT), E2E_TRACE=1 to record a trace, PW_CHROMIUM_EXECUTABLE.
set -euo pipefail
cd "$(dirname "$0")/../.."

command -v python3 >/dev/null 2>&1 || { echo "e2e: python3 is needed to read API_KEYS (xcode-select --install)." >&2; exit 1; }
command -v npx >/dev/null 2>&1 || { echo "e2e: Node.js (npx) is needed; install Node 22." >&2; exit 1; }
[ -d web/node_modules/@playwright/test ] || { echo "e2e: run 'npm --prefix web ci' first." >&2; exit 1; }

if [ "${SMOKE_CI:-0}" = "1" ]; then ENV_FILE=deploy/.env.example; else ENV_FILE=deploy/.env; fi
[ -f "$ENV_FILE" ] || { echo "e2e: $ENV_FILE not found; start the stack first (make up)." >&2; exit 1; }
set -a
# shellcheck disable=SC1090
. "$ENV_FILE"
set +a

BASE="${E2E_BASE_URL:-http://127.0.0.1:${WEB_PORT:-3000}}"
# The stack must already be up and the API reachable through the web proxy.
curl -fsS -o /dev/null --max-time 10 "$BASE/api/v1/health" \
  || { echo "e2e: $BASE/api/v1/health is not reachable; start the stack first (make up)." >&2; exit 1; }

KEY="${E2E_CLIENT_KEY:-}"
if [ -z "$KEY" ]; then
  # shellcheck disable=SC2016
  KEY=$(printf '%s' "${API_KEYS:-}" | python3 -c '
import json, sys
try:
    keys = json.loads(sys.stdin.read())
except ValueError:
    sys.exit("e2e: API_KEYS is not valid JSON")
found = [e.get("key") for e in keys if isinstance(e, dict) and e.get("role") == "client"] if isinstance(keys, list) else []
if not found or not isinstance(found[0], str):
    sys.exit("e2e: API_KEYS has no client key; add one or set E2E_CLIENT_KEY")
print(found[0])
')
fi

cd web
E2E_REAL_STACK=1 E2E_CLIENT_KEY="$KEY" E2E_BASE_URL="$BASE" npx playwright test -c e2e/real-stack.config.ts
