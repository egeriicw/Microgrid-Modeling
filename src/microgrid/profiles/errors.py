from __future__ import annotations


class ProfileError(ValueError):
    """An hourly profile cannot be made or read without risking a wrong number."""


class ClockError(RuntimeError):
    """A file is not on the clock all files are taken to be on. Not the fault of one model, so it stops a download."""
