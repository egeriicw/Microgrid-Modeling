"""Before and while a file is written: whether git has a say about the place, and replacing a file whole."""

from __future__ import annotations

import enum
import os
import re
import subprocess
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import IO

ALLOW_OPTION = "--allow-in-repository"

# Settings in the folder's own .git/config that name a program. The folder may come from somebody else, so none may run.
# What ``ls-files`` could run: the file monitor, whenever it reads the index; a hook, if it wrote the index; a pager;
# and the remote's command, when a partial clone lacks a folder's list of files. Filters, text converters and merge
# drivers run only for commands that look into files, and an alias cannot replace a command of git's own.
_NO_PROGRAMS = ("-c", "core.fsmonitor=false", "-c", f"core.hooksPath={os.devnull}", "--no-pager", "--no-optional-locks")
_NO_FETCHING = {"GIT_NO_LAZY_FETCH": "1", "GIT_ALLOW_PROTOCOL": "", "GIT_TERMINAL_PROMPT": "0"}
# The user's own settings and the system's are trusted and stay in use: without safe.directory, for example, git
# refuses a folder of another user. These name where they are; every other GIT_ variable could name another repository.
_KEPT_VARIABLES = ("GIT_CONFIG_GLOBAL", "GIT_CONFIG_SYSTEM", "GIT_CONFIG_NOSYSTEM")


class GitState(enum.Enum):
    """What git says about a file or folder, whether it exists or not."""

    OUTSIDE = "not in a git repository"
    UNTRACKED = "in a git repository, and git tracks nothing there"
    TRACKED = "git tracks it, or files in it"
    UNKNOWN = "in a git repository, and git gives no answer"


def run_git(folder: Path, *command: str) -> subprocess.CompletedProcess[bytes]:
    """Run a git command that only reads, in a folder that need not be trusted. Raises OSError if there is no git."""
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_") or k in _KEPT_VARIABLES}
    full = ["git", *_NO_PROGRAMS, "-C", str(folder), "--literal-pathspecs", *command]
    return subprocess.run(full, capture_output=True, check=False, env=env | _NO_FETCHING | {"LC_ALL": "C"})


def git_state(path: Path) -> GitState:
    """``path`` is taken as it is: resolve links first where they should count."""
    path = Path(os.path.abspath(path))
    here = next(p for p in (path, *path.parents) if p.is_dir())
    if not any((p / ".git").exists() for p in (here, *here.parents)):
        return GitState.OUTSIDE
    try:
        done = run_git(here, "ls-files", "-z", "--", str(path))
    except OSError:
        return GitState.UNKNOWN
    if done.returncode or re.search(rb"^(error|fatal):", done.stderr, re.M):  # an incomplete answer can end with 0
        return GitState.UNKNOWN
    return GitState.TRACKED if done.stdout else GitState.UNTRACKED


@contextmanager
def replacement(path: Path) -> Iterator[IO[bytes]]:
    """A new file that takes the place of ``path`` once it is written whole; after an error ``path`` is as it was.

    Who may read it follows the user's umask. The name itself is replaced, so a link at ``path`` is never written
    through, and the temporary name is new, so neither is a link there.
    """
    tmp = path.with_name(f".{path.name}.{uuid.uuid4().hex[:12]}.tmp")
    with open(tmp, "xb") as out:
        try:
            yield out
            out.flush()
            os.fsync(out.fileno())
            os.replace(tmp, path)
        except BaseException:
            tmp.unlink(missing_ok=True)
            raise
