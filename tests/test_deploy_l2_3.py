"""Story L2-3: the stack is demo-ready out of the box, the loader cache setting reaches the worker, a browser test runs
against the real containers in CI, the Python image installs locked versions, the database image is pinned, and the
long-running services restart.

No Docker daemon is needed: compose files are read as YAML (and with ``docker compose config`` when the CLI exists),
shell scripts run against stub programs on PATH. The real-container proof is the CI ``compose-smoke`` job.
"""

from __future__ import annotations

import copy
import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from microgrid.community_load.registry import default_registry, with_default_filters
from microgrid.community_load.synthetic import loader
from microgrid.community_load.synthetic.config import config_from_dict, config_to_dict

ROOT = Path(__file__).resolve().parents[1]
DEPLOY = ROOT / "deploy"
DEMO_FILE = DEPLOY / "demo-compositions.yaml"
FULL = yaml.safe_load((DEPLOY / "docker-compose.yml").read_text())
FULL_TEXT = (DEPLOY / "docker-compose.yml").read_text()
LITE = yaml.safe_load((DEPLOY / "docker-compose.lite.yml").read_text())
ENV_EXAMPLE = (DEPLOY / ".env.example").read_text()
CHECK_ENV = DEPLOY / "check-env.sh"
SMOKE_TEXT = (DEPLOY / "tests" / "test_compose_smoke.sh").read_text()
E2E_SCRIPT = DEPLOY / "tests" / "test_browser_e2e.sh"
DOCKERFILE = (DEPLOY / "api.Dockerfile").read_text()
CI = yaml.safe_load((ROOT / ".github" / "workflows" / "ci.yml").read_text())
API_CONFIG = (ROOT / "api" / "src" / "microgrid_api" / "config.py").read_text()
SPEC = (ROOT / "web" / "e2e" / "real-stack.spec.ts").read_text()
PW_CONFIG = (ROOT / "web" / "e2e" / "real-stack.config.ts").read_text()
MAKEFILE = (ROOT / "Makefile").read_text()
RUNBOOK = (ROOT / "docs" / "runbooks" / "local-stack.md").read_text()

DEMO_PATH = "/config/demo-compositions.yaml"
DEMO_MOUNT = f"./deploy/demo-compositions.yaml:{DEMO_PATH}:ro"
# Demo caps: the API Settings defaults demo_max_buildings / demo_max_runs (api/src/microgrid_api/config.py).
DEMO_MAX_BUILDINGS, DEMO_MAX_RUNS = 50, 20
# Building types the synthetic CI fixture has buildings for (tests/fixtures/synthetic_data.py defaults; the same list
# api/tests/test_w1_compose_composition.py relies on). A demo type outside it would fail the CI smoke's demo run.
FIXTURE_TYPES = {"sf_detached", "mf_small", "mf_mid", "commercial_private", "institutional_school"}
LONG_RUNNING = ("db", "redis", "api", "worker", "web")


def _demo() -> dict[str, dict[str, Any]]:
    raw = yaml.safe_load(DEMO_FILE.read_text())
    assert isinstance(raw, dict) and set(raw) == {"compositions"}
    comps = raw["compositions"]
    assert isinstance(comps, dict)
    return comps


# --- A. the demo compositions file -------------------------------------------------------------------------------


def test_demo_file_has_three_plain_language_neighbourhoods():
    comps = _demo()
    assert len(comps) == 3
    for name, cfg in comps.items():
        assert re.fullmatch(r"[a-z][a-z0-9_]{2,63}", name), name  # a safe id (shown and sent as composition_id)
        assert cfg["scenario"]["name"] and cfg["scenario"]["description"], name


@pytest.mark.parametrize("name", sorted(yaml.safe_load(DEMO_FILE.read_text())["compositions"]))
def test_each_demo_composition_is_valid_for_the_engine_and_the_demo_caps(name):
    cfg = _demo()[name]
    # What services/demo.py refuses before parsing: server-built sections.
    assert "data" not in cfg and "rng" not in cfg
    assert "base_dir" not in (cfg.get("output") or {})
    parsed = config_from_dict(copy.deepcopy(cfg), source=f"<demo {name}>")  # the engine's own strict parser
    assert parsed.composition.total_buildings <= DEMO_MAX_BUILDINGS
    assert parsed.ensemble.max_runs <= DEMO_MAX_RUNS
    registry = default_registry()
    cats = parsed.composition.categories
    for key, bounds in cats.items():
        assert key in registry and registry.get(key).active, key
        assert registry.get(key).source == bounds.source, key
    assert set(cats) <= FIXTURE_TYPES, set(cats) - FIXTURE_TYPES
    # The count rules the API applies to every run input (services/compositions.py check_category_counts).
    total = parsed.composition.total_buildings
    fixed = sum(b.fixed_count for b in cats.values() if b.fixed_count is not None)
    ranged = [b for b in cats.values() if b.fixed_count is None]
    assert fixed <= total and ranged
    assert sum(b.min_fraction for b in ranged) <= 1.0 <= sum(b.max_fraction for b in ranged)


@pytest.mark.parametrize("name", sorted(yaml.safe_load(DEMO_FILE.read_text())["compositions"]))
def test_each_demo_composition_uses_exactly_the_registry_default_filters_and_no_attribute_filters(name):
    cfg = copy.deepcopy(_demo()[name])
    filters = config_to_dict(config_from_dict(copy.deepcopy(cfg)))["archetype_filters"]
    bare = {k: v for k, v in cfg.items() if k != "archetype_filters"}
    defaults = config_to_dict(with_default_filters(config_from_dict(bare), default_registry()))["archetype_filters"]
    assert filters == defaults
    for kind in ("resstock", "comstock"):
        for cat, f in filters[kind].items():
            assert f["attributes"] == [], (kind, cat)  # the demo role may not use attribute filters


def test_the_engine_parser_refuses_fixed_counts_above_the_total_in_a_demo_entry():
    cfg = copy.deepcopy(_demo()["mixed_main_street"])
    cfg["composition"]["categories"]["commercial_private"]["fixed_count"] = cfg["composition"]["total_buildings"] + 1
    with pytest.raises(ValueError):
        config_from_dict(cfg)


def test_api_settings_still_read_the_demo_file_variable():
    assert re.search(r"^    demo_compositions_file: Path \| None", API_CONFIG, re.M)
    assert "MICROGRID_DEMO_COMPOSITIONS_FILE" in API_CONFIG


def test_compose_mounts_the_demo_file_read_only_into_api_and_worker_only():
    services = FULL["services"]
    for name in ("api", "worker"):
        assert services[name]["environment"]["MICROGRID_DEMO_COMPOSITIONS_FILE"] == DEMO_PATH, name
        assert DEMO_MOUNT in services[name]["volumes"], name
    for name in ("migrate", "db", "redis", "web"):
        assert "MICROGRID_DEMO_COMPOSITIONS_FILE" not in (services[name].get("environment") or {}), name
    # Lite: no worker and no keys, so no demo list (documented in the runbook).
    for svc in LITE["services"].values():
        assert "MICROGRID_DEMO_COMPOSITIONS_FILE" not in (svc.get("environment") or {})
        assert DEMO_MOUNT not in (svc.get("volumes") or [])
    assert "lite stack does not mount it" in RUNBOOK


def _compose_config(*files: str, env: dict[str, str] | None = None) -> dict[str, Any]:
    if shutil.which("docker") is None:
        pytest.skip("docker CLI not installed")
    cmd = ["docker", "compose", "--project-directory", ".", "--env-file", "deploy/.env.example"]
    for f in files:
        cmd += ["-f", f]
    full_env = {k: v for k, v in os.environ.items() if not k.startswith("MICROGRID_")} | (env or {})
    r = subprocess.run(
        [*cmd, "config", "--format", "json"], cwd=ROOT, capture_output=True, text=True, env=full_env, check=False
    )
    if r.returncode != 0 and "unknown flag" in r.stderr:
        pytest.skip("docker compose too old for --format json")
    assert r.returncode == 0, r.stderr
    return json.loads(r.stdout)


def test_ci_overlay_keeps_the_demo_mount_next_to_the_fixture_data():
    cfg = _compose_config("deploy/docker-compose.yml", "deploy/docker-compose.ci.yml")
    for name in ("api", "worker"):
        vols = {v["target"]: v for v in cfg["services"][name]["volumes"]}
        assert vols[DEMO_PATH]["source"] == str(DEMO_FILE) and vols[DEMO_PATH].get("read_only") is True, name
        assert vols["/data"]["source"] == str(ROOT / "tests" / "fixtures" / "data"), name


def test_env_template_has_exactly_one_demo_key_and_only_placeholders():
    line = next(ln for ln in ENV_EXAMPLE.splitlines() if ln.startswith("API_KEYS="))
    keys = json.loads(line.split("=", 1)[1].strip("'"))
    roles = [k["role"] for k in keys]
    assert roles.count("demo") == 1 and roles.count("client") >= 1 and roles.count("admin") >= 1
    for entry in keys:
        assert len(entry["key"]) >= 16
        # Placeholders only: never a real-looking secret in the repo.
        assert entry["key"].startswith("dev-only-") and entry["key"].endswith("-change-me"), entry["subject"]
    assert len({k["key"] for k in keys}) == len(keys)


def test_smoke_signs_in_as_demo_runs_and_downloads_the_hourly_csv():
    code = re.sub(r"(?m)^\s*#.*$", "", SMOKE_TEXT)
    for needle in (
        "role-key demo",
        "/api/v1/me",
        "/api/v1/demo-compositions",
        "check demo-list",
        '"demo run"',
        "/download?resolution=hourly",
        "check hourly-csv",
    ):
        assert needle in code, needle
    assert 'lines[0].startswith("# run_id:")' in SMOKE_TEXT
    assert "len(body) - 1 == 8760" in SMOKE_TEXT
    assert 'fail "no demo key in API_KEYS' in SMOKE_TEXT  # CI mode cannot silently skip the demo check


# --- B. the loader cache setting --------------------------------------------------------------------------------


def test_loader_cache_variable_matches_the_engine():
    assert loader.CACHE_ENV == "MICROGRID_LOADER_CACHE_MB"
    assert loader.DEFAULT_CACHE_MB == 512


def test_loader_cache_is_passed_through_to_the_worker_only():
    services = FULL["services"]
    env = services["worker"]["environment"]
    assert "MICROGRID_LOADER_CACHE_MB" in env and env["MICROGRID_LOADER_CACHE_MB"] is None  # pass-through form
    for name in ("api", "migrate"):
        assert "MICROGRID_LOADER_CACHE_MB" not in services[name]["environment"], name
    assert "MICROGRID_LOADER_CACHE_MB" not in FULL_TEXT.split("services:", 1)[0], "not in the shared x-app-env"


def test_loader_cache_reaches_the_worker_only_when_set():
    unset = _compose_config("deploy/docker-compose.yml")
    assert unset["services"]["worker"]["environment"].get("MICROGRID_LOADER_CACHE_MB") is None
    set_ = _compose_config("deploy/docker-compose.yml", env={"MICROGRID_LOADER_CACHE_MB": "64"})
    assert set_["services"]["worker"]["environment"]["MICROGRID_LOADER_CACHE_MB"] == "64"
    assert "MICROGRID_LOADER_CACHE_MB" not in set_["services"]["api"]["environment"]


def test_env_template_documents_the_cache_commented_out():
    assert re.search(r"^# MICROGRID_LOADER_CACHE_MB=512$", ENV_EXAMPLE, re.M)
    assert not re.search(r"^\s*(export\s+)?MICROGRID_LOADER_CACHE_MB=", ENV_EXAMPLE, re.M)
    i = ENV_EXAMPLE.index("# MICROGRID_LOADER_CACHE_MB=512")
    assert "WORKER_MEM_LIMIT" in ENV_EXAMPLE[i - 400 : i]


def _check_env(tmp_path: Path, text: str) -> subprocess.CompletedProcess[str]:
    f = tmp_path / "env"
    f.write_text(text)
    return subprocess.run([str(CHECK_ENV), str(f)], capture_output=True, text=True, check=False)


@pytest.mark.parametrize(
    "line",
    [
        "MICROGRID_LOADER_CACHE_MB=0",
        "MICROGRID_LOADER_CACHE_MB=512",
        "MICROGRID_LOADER_CACHE_MB=2048",
        'MICROGRID_LOADER_CACHE_MB="256"',
        "MICROGRID_LOADER_CACHE_MB='256'",
        "export MICROGRID_LOADER_CACHE_MB=1",
        "# MICROGRID_LOADER_CACHE_MB=not-a-number",
    ],
)
def test_check_env_accepts_a_whole_number_cache(tmp_path, line):
    r = _check_env(tmp_path, ENV_EXAMPLE + line + "\n")
    assert r.returncode == 0, r.stderr


@pytest.mark.parametrize(
    "value", ["", "-1", "1.5", "512MB", "abc", " 512", "512 ", "512 # comment", '"512', "1e3", "５１２"]
)
def test_check_env_refuses_a_cache_that_is_not_a_whole_number(tmp_path, value):
    r = _check_env(tmp_path, ENV_EXAMPLE + f"MICROGRID_LOADER_CACHE_MB={value}\n")
    assert r.returncode == 1
    assert "MICROGRID_LOADER_CACHE_MB" in r.stderr and "whole number" in r.stderr
    assert "dev-only" not in r.stderr  # never prints the file's secrets


def test_check_env_judges_the_last_assignment_like_compose(tmp_path):
    bad_last = "MICROGRID_LOADER_CACHE_MB=512\nMICROGRID_LOADER_CACHE_MB=big\n"
    assert _check_env(tmp_path, bad_last).returncode == 1
    good_last = "MICROGRID_LOADER_CACHE_MB=big\nMICROGRID_LOADER_CACHE_MB=512\n"
    assert _check_env(tmp_path, good_last).returncode == 0


def test_runbook_relates_the_cache_to_the_worker_memory_limit():
    i = RUNBOOK.index("MICROGRID_LOADER_CACHE_MB")
    section = RUNBOOK[i - 200 : i + 2000]
    for needle in ("WORKER_MEM_LIMIT", "WORKER_CONCURRENCY", "PER WORKER PROCESS", "512", "137"):
        assert needle in section, needle


# --- C. the browser test against the real containers ---------------------------------------------------------------


def _smoke_steps() -> list[dict[str, Any]]:
    return CI["jobs"]["compose-smoke"]["steps"]


def _index(steps: list[dict[str, Any]], needle: str) -> int:
    return next(i for i, s in enumerate(steps) if needle in (s.get("run") or ""))


def test_ci_runs_the_browser_test_after_the_smoke_on_the_same_stack():
    job = CI["jobs"]["compose-smoke"]
    steps = _smoke_steps()
    assert str(job["env"]["SMOKE_KEEP_UP"]) == "1", "the smoke must leave the stack up for the browser test"
    smoke = _index(steps, "./deploy/tests/test_compose_smoke.sh")
    npm = _index(steps, "npm --prefix web ci")
    browser = _index(steps, "npx playwright install --with-deps chromium")
    e2e = _index(steps, "./deploy/tests/test_browser_e2e.sh")
    assert smoke < npm < browser < e2e
    for i in (npm, browser, e2e):
        assert "if" not in steps[i], "blocking steps: no conditions"
        assert "continue-on-error" not in steps[i]
    assert job["timeout-minutes"] <= 45


def test_ci_uploads_the_playwright_report_and_container_logs_on_failure():
    steps = _smoke_steps()
    upload = next(s for s in steps if str(s.get("uses", "")).startswith("actions/upload-artifact@"))
    assert upload["if"] == "failure()"
    paths = upload["with"]["path"]
    for needle in ("web/playwright-report/real-stack", "web/test-results/real-stack", "ci-logs"):
        assert needle in paths, needle
    logs = next(s for s in steps if "ci-logs/containers.log" in (s.get("run") or ""))
    assert logs["if"] == "failure()" and steps.index(logs) < steps.index(upload)


def test_playwright_config_targets_the_real_stack_with_trace_off_by_default():
    assert "testMatch: /real-stack\\.spec\\.ts$/" in PW_CONFIG
    assert "webServer" not in PW_CONFIG, "no dev server: the web container is the server"
    assert "VITE_API_MODE" not in PW_CONFIG
    assert 'trace: env.E2E_TRACE === "1" ? "on" : "off"' in PW_CONFIG
    assert 'outputFolder: "../playwright-report/real-stack"' in PW_CONFIG


def test_spec_skips_without_the_stack_uses_roles_and_holds_no_key():
    assert "test.skip(!env.E2E_REAL_STACK" in SPEC
    assert "dev-only" not in SPEC and "change-me" not in SPEC, "keys come from the environment"
    for needle in (
        'getByRole("button", { name: "Sign in" })',
        'getByRole("form", { name: "Your own composition" })',
        'getByRole("progressbar", { name: "Run progress" })',
        '"Estimate finished"',
        'getByRole("region", { name: "Summary" })',
        'getByRole("img", { name: /^Load over the year/ })',
        'getByRole("note")',
        'getByRole("link", { name: "My runs" })',
        'getByRole("list", { name: "Runs, newest first" })',
    ):
        assert needle in SPEC, needle
    assert "getByTestId" not in SPEC and "locator(" not in SPEC


def _e2e_with_stubs(tmp_path: Path, *, curl_exit: int) -> tuple[subprocess.CompletedProcess[str], str]:
    work = tmp_path / "repo"
    for rel in ("deploy/.env.example", "deploy/tests/test_browser_e2e.sh"):
        (work / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / rel, work / rel)
    (work / "web" / "node_modules" / "@playwright" / "test").mkdir(parents=True)
    bindir = tmp_path / "bin"
    bindir.mkdir()
    seen = tmp_path / "npx_env"
    (bindir / "curl").write_text(f"#!/bin/sh\nexit {curl_exit}\n")
    (bindir / "npx").write_text(
        "#!/bin/sh\n"
        f'printf "%s\\n" "REAL=$E2E_REAL_STACK" "KEY=$E2E_CLIENT_KEY" "BASE=$E2E_BASE_URL" "PWD=$PWD" "ARGS=$*" > {seen}\n'
    )
    for exe in bindir.iterdir():
        exe.chmod(0o755)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("E2E_", "API_", "WEB_", "SMOKE_"))}
    env |= {"PATH": f"{bindir}:{os.environ['PATH']}", "SMOKE_CI": "1"}
    r = subprocess.run(
        [str(work / "deploy" / "tests" / "test_browser_e2e.sh")],
        capture_output=True,
        text=True,
        env=env,
        timeout=60,
        check=False,
    )
    return r, seen.read_text() if seen.exists() else ""


def test_browser_script_passes_the_template_client_key_through_the_environment_only(tmp_path):
    r, seen = _e2e_with_stubs(tmp_path, curl_exit=0)
    assert r.returncode == 0, r.stderr
    assert "REAL=1" in seen and "KEY=dev-only-client-key-change-me" in seen
    assert "BASE=http://127.0.0.1:3000" in seen
    assert seen.rstrip().endswith("ARGS=playwright test -c e2e/real-stack.config.ts")
    assert re.search(r"PWD=.*/repo/web$", seen, re.M)
    assert "dev-only" not in r.stdout + r.stderr, "the key is never printed"


def test_browser_script_refuses_when_the_stack_is_not_up(tmp_path):
    r, seen = _e2e_with_stubs(tmp_path, curl_exit=7)
    assert r.returncode != 0 and "start the stack first" in r.stderr
    assert seen == "", "playwright must not run against nothing"


def test_make_e2e_runs_the_browser_script():
    m = re.search(r"^e2e:.*?(?=^\S|\Z)", MAKEFILE, re.M | re.S)
    assert m and "./deploy/tests/test_browser_e2e.sh" in m.group(0)
    assert re.search(r"^\.PHONY:.*\be2e\b", MAKEFILE, re.M)


# --- D. reproducible images --------------------------------------------------------------------------------------


def test_api_image_installs_exactly_the_locked_versions():
    assert not re.search(r"^RUN .*pip install", DOCKERFILE, re.M), "pip re-resolves; use the lock file"
    syncs = re.findall(r"^RUN cd api && uv sync (.*)$", DOCKERFILE, re.M)
    assert len(syncs) == 2 and all("--locked" in s and "--no-editable" in s for s in syncs), syncs
    assert all("--extra" not in s and "--all-extras" not in s for s in syncs), "no dev tools in the image"
    assert "COPY pyproject.toml README.md uv.lock ./" in DOCKERFILE
    assert "COPY api/pyproject.toml api/uv.lock ./api/" in DOCKERFILE
    assert "UV_PROJECT_ENVIRONMENT=/opt/venv" in DOCKERFILE and "PATH=/opt/venv/bin:$PATH" in DOCKERFILE
    assert "UV_PYTHON_DOWNLOADS=never" in DOCKERFILE  # the base image's Python, never a downloaded one
    # The engine is a path dependency of the api project, so api/uv.lock pins both packages' dependencies.
    assert 'microgrid-planner = { path = ".."' in (ROOT / "api" / "pyproject.toml").read_text()
    assert 'name = "microgrid-planner"' in (ROOT / "api" / "uv.lock").read_text()


def test_uv_installer_image_is_pinned_by_version_and_digest():
    m = re.search(r"^COPY --from=ghcr\.io/astral-sh/uv:(\S+)@sha256:([0-9a-f]{64}) /uv ", DOCKERFILE, re.M)
    assert m, "the uv image must be pinned to a version and a digest"
    assert re.fullmatch(r"\d+\.\d+\.\d+", m.group(1))
    assert "[verify" in DOCKERFILE and "docker buildx imagetools inspect ghcr.io/astral-sh/uv:" in DOCKERFILE


def test_database_image_is_pinned_to_a_release_tag_and_digest_with_a_verify_command():
    image = FULL["services"]["db"]["image"]
    m = re.fullmatch(r"timescale/timescaledb-ha:(pg17\.\d+-ts\d+\.\d+\.\d+-r\d+\.\d+)@sha256:[0-9a-f]{64}", image)
    assert m, image
    tag = m.group(1)
    assert f"docker buildx imagetools inspect timescale/timescaledb-ha:{tag}" in FULL_TEXT
    assert "[verify" in FULL_TEXT.split("image: timescale/timescaledb-ha:", 1)[0].rsplit("db:", 1)[1]
    assert f"timescale/timescaledb-ha:{tag}" in MAKEFILE  # make image-check prints the command for the owner


# --- E. restart policy -------------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", LONG_RUNNING)
def test_long_running_services_restart_unless_stopped(name):
    assert FULL["services"][name]["restart"] == "unless-stopped"


def test_one_shot_migrate_never_restarts():
    assert FULL["services"]["migrate"]["restart"] == "no"
