"""What the tools do before they write a file: ask git without running anything, and follow the umask (S1-15)."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

from microgrid.datasets.manifest import Manifest, write_manifest
from microgrid.datasets.outputs import GitState, git_state, replacement
from microgrid.stock.output import replace_file

ROOT = Path(__file__).resolve().parents[1]


def git(folder: Path, *command: str) -> None:
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    who = ["-c", "user.name=a", "-c", "user.email=a@example.invalid"]
    subprocess.run(["git", "-C", str(folder), *who, *command], check=True, capture_output=True, env=env)


@pytest.fixture
def repo(tmp_path):
    folder = tmp_path / "repo"
    (folder / "sub").mkdir(parents=True)
    git(folder, "init", "-q")
    (folder / "sub/kept.csv").write_text("x")
    git(folder, "add", "-f", "sub/kept.csv")
    return folder


# --- git ----------------------------------------------------------------------------------------------------------------


def test_the_four_answers(repo, tmp_path, monkeypatch):
    assert git_state(tmp_path / "x.csv") is GitState.OUTSIDE
    assert git_state(repo / "sub/kept.csv") is GitState.TRACKED
    assert git_state(repo / "sub") is GitState.TRACKED  # a folder with a tracked file in it
    assert git_state(repo / "sub/new.csv") is GitState.UNTRACKED
    assert git_state(repo / "not/there/yet") is GitState.UNTRACKED
    monkeypatch.setenv("PATH", "")
    assert git_state(repo / "sub/new.csv") is GitState.UNKNOWN


def test_no_program_that_the_repository_names_is_run(repo, tmp_path):
    ran, program = tmp_path / "ran", tmp_path / "program.sh"
    program.write_text(f"#!/bin/sh\necho \"$0\" >> '{ran}'\ncat\n")
    program.chmod(0o755)
    hooks = tmp_path / "hooks"
    hooks.mkdir()
    for name in ("post-index-change", "pre-commit", "fsmonitor-watchman"):
        (hooks / name).symlink_to(program)
    (repo / ".gitattributes").write_text("* filter=x diff=x\n")
    settings = {
        "core.fsmonitor": program,
        "core.hooksPath": hooks,
        "core.pager": program,
        "pager.ls-files": program,
        "filter.x.clean": program,
        "filter.x.smudge": program,
        "diff.x.textconv": program,
        "alias.ls-files": f"!{program}",
        "core.sshCommand": program,
        "credential.helper": program,
    }
    for name, value in settings.items():
        git(repo, "config", name, str(value))
    (repo / "sub/kept.csv").write_text("changed")
    ran.unlink(missing_ok=True)
    assert git_state(repo / "sub/kept.csv") is GitState.TRACKED
    assert git_state(repo / "sub/new.csv") is GitState.UNTRACKED
    assert not ran.exists()


def test_a_missing_object_is_not_fetched_with_the_repositorys_own_command(repo, tmp_path):
    """A partial clone with a sparse index may have to fetch a folder's list of files, by a command of its own config."""
    ran, program = tmp_path / "ran", tmp_path / "ssh.sh"
    program.write_text(f"#!/bin/sh\necho ran >> '{ran}'\nexit 1\n")
    program.chmod(0o755)
    (repo / "top.txt").write_text("x")
    git(repo, "add", "top.txt")
    git(repo, "commit", "-q", "-m", "x")
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    tree = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD:sub"], check=True, capture_output=True, text=True, env=env
    ).stdout.strip()
    git(repo, "sparse-checkout", "set", "--cone", "--sparse-index", "elsewhere")
    git(repo, "config", "core.repositoryFormatVersion", "1")
    git(repo, "config", "extensions.partialClone", "origin")
    git(repo, "config", "remote.origin.url", "ssh://nowhere.invalid/x")
    git(repo, "config", "remote.origin.promisor", "true")
    git(repo, "config", "core.sshCommand", str(program))
    (repo / ".git/objects" / tree[:2] / tree[2:]).unlink()
    subprocess.run(["git", "-C", str(repo), "ls-files"], capture_output=True, env=env)
    assert ran.exists()  # plain git does run it, so this test is about something
    ran.unlink()
    assert git_state(repo / "sub/kept.csv") is GitState.UNKNOWN  # not "nothing is tracked there"
    assert not ran.exists()


def test_the_users_own_git_settings_still_count(repo, tmp_path, monkeypatch):
    """Such as safe.directory, without which git refuses a repository of another user. Another repository's do not."""
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "other"))
    assert git_state(repo / "sub/kept.csv") is GitState.TRACKED
    config = tmp_path / "config"
    config.write_text("this is not a settings file")
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(config))
    assert git_state(repo / "sub/kept.csv") is GitState.UNKNOWN  # so the file was read


# --- what git ignores in this repository --------------------------------------------------------------------------------


def ignored(name: str) -> bool:
    done = subprocess.run(["git", "-C", str(ROOT), "check-ignore", "-q", "--no-index", name], capture_output=True)
    if done.returncode not in (0, 1):
        pytest.skip("not a git repository")
    return done.returncode == 0


@pytest.mark.parametrize(
    "name",
    [
        "meter.csv", "meter.CSV", "a/meter.xml", "meter.XML", "meter.xls", "meter.XLSX", "interval.csv.gz", "a.zip",
        "a.ZIP", "table.parquet", "table.PARQUET", "x.TSV", "private/meter.json", "private/a/b/places.yaml",
        "site/index.html", "stage-1-site/data/place-dc.json", "data/manifest.json",
    ],
)  # fmt: skip
def test_the_owners_data_and_results_are_ignored(name):
    assert ignored(name)


@pytest.mark.parametrize(
    "name",
    ["private/README.md", "web/package.json", "api/openapi.json", "tests/fixtures/x.json", "docs/a.md",
     "src/microgrid/reports/site/new.py", "src/microgrid/reports/site/assets/new.json"],
)  # fmt: skip
def test_the_repositorys_own_files_are_not_ignored(name):
    assert not ignored(name)


# --- who may read what is written ---------------------------------------------------------------------------------------


@pytest.mark.parametrize(("umask", "mode"), [(0o077, 0o600), (0o022, 0o644), (0o027, 0o640)])
def test_files_follow_the_umask(tmp_path, umask, mode):
    before = os.umask(umask)
    try:
        write_manifest(Manifest(), tmp_path / "manifest.json", root=tmp_path)
        replace_file(tmp_path / "a.csv", lambda out: out.write(b"x"))
    finally:
        os.umask(before)
    assert [(tmp_path / n).stat().st_mode & 0o777 for n in ("manifest.json", "a.csv")] == [mode, mode]


def test_a_file_is_replaced_whole_or_not_at_all(tmp_path):
    path = tmp_path / "a.txt"
    path.write_text("old")
    with pytest.raises(RuntimeError), replacement(path) as out:
        out.write(b"half")
        raise RuntimeError
    assert path.read_text() == "old" and [p.name for p in tmp_path.iterdir()] == ["a.txt"]
    with replacement(path) as out:
        out.write(b"new")
    assert path.read_text() == "new" and [p.name for p in tmp_path.iterdir()] == ["a.txt"]
