"""L2-4: the placeholder-secret switch and the per-caller run limits are wired through deploy/ (template, compose
pass-through, typo guard). What the API does with them is tested in api/tests/test_l2_4_*.py."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
DEPLOY = ROOT / "deploy"
FULL = yaml.safe_load((DEPLOY / "docker-compose.yml").read_text())
ENV_EXAMPLE = (DEPLOY / ".env.example").read_text()
CI_OVERLAY = (DEPLOY / "docker-compose.ci.yml").read_text()
SMOKE = (DEPLOY / "tests" / "test_compose_smoke.sh").read_text()
CHECK_ENV = DEPLOY / "check-env.sh"
API_CONFIG = (ROOT / "api" / "src" / "microgrid_api" / "config.py").read_text()

SWITCH = "MICROGRID_ALLOW_PLACEHOLDER_SECRETS"
LIMITS = ("MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT", "MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY")


def test_full_stack_app_services_pass_the_settings_through():
    for name in ("migrate", "api", "worker"):
        env = FULL["services"][name]["environment"]
        for var in (SWITCH, *LIMITS):
            assert var in env and env[var] is None, f"{name}.{var} must be the pass-through form `{var}:`"


def test_they_are_real_api_settings():
    for var in (SWITCH, *LIMITS):
        assert re.search(rf"^    {var.removeprefix('MICROGRID_').lower()}:", API_CONFIG, re.M), var


def test_template_allows_placeholders_on_the_laptop_with_the_warning_comment():
    lines = ENV_EXAMPLE.splitlines()
    i = lines.index(f"{SWITCH}=true")
    assert lines[i - 1] == "# laptop only: remove this line before anyone else can reach the app"
    assert sum(1 for line in lines if line.startswith(f"{SWITCH}=")) == 1


def test_template_documents_the_limits_commented_out_with_the_defaults():
    assert """# MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT='{"client":4,"demo":2}'""" in ENV_EXAMPLE
    assert """# MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY='{"client":200,"demo":50}'""" in ENV_EXAMPLE
    for var in LIMITS:
        assert not re.search(rf"^\s*{var}=", ENV_EXAMPLE, re.M), f"{var} must stay commented out"
    # the documented defaults are the API's own
    assert 'DEFAULT_MAX_ACTIVE_RUNS: dict[str, int | None] = {"admin": None, "client": 4, "demo": 2}' in API_CONFIG
    assert 'DEFAULT_MAX_RUNS_PER_DAY: dict[str, int | None] = {"admin": None, "client": 200, "demo": 50}' in API_CONFIG


def test_ci_uses_the_template_so_ci_starts_with_the_switch_on():
    """CI renders compose with --env-file deploy/.env.example (the CI overlay header and the smoke script), so the
    template's switch line is what lets the CI stack start with its placeholder keys."""
    assert "--env-file deploy/.env.example" in CI_OVERLAY
    assert "ENV_FILE=deploy/.env.example" in SMOKE


def test_check_env_accepts_the_new_names(tmp_path):
    f = tmp_path / "env"
    f.write_text(
        ENV_EXAMPLE
        + """MICROGRID_MAX_ACTIVE_RUNS_PER_SUBJECT='{"client":6}'\n"""
        + """MICROGRID_MAX_RUNS_PER_SUBJECT_PER_DAY='{"demo":10}'\n"""
    )
    r = subprocess.run([str(CHECK_ENV), str(f)], capture_output=True, text=True, check=False)
    assert r.returncode == 0, r.stderr
    f.write_text(ENV_EXAMPLE + "MICROGRID_MAX_ACTIVE_RUNS=3\n")  # a typo is still refused
    r = subprocess.run([str(CHECK_ENV), str(f)], capture_output=True, text=True, check=False)
    assert r.returncode != 0 and "MICROGRID_MAX_ACTIVE_RUNS" in r.stderr
