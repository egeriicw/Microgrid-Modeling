from __future__ import annotations


class ReferenceDataError(ValueError):
    """A reference file, a place, a tract code or a question about them is not what it should be."""


class MissingFileError(ReferenceDataError):
    """A file that is needed is not on disk. The message names it."""
