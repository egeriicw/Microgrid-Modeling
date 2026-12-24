from __future__ import annotations

from microgrid.ontology import Problem


class MappingError(ValueError):
    """A mapping profile is wrong, or a source table cannot be imported through it.

    ``problems`` lists every value that stopped an import, one entry per concept and distinct value; the message shows
    only the most frequent ones.
    """

    def __init__(self, message: str, problems: tuple[Problem, ...] = ()) -> None:
        super().__init__(message)
        self.problems = problems
