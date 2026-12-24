from __future__ import annotations


class StockError(ValueError):
    """A stock table cannot be built, or a summary cannot be made, without risking a wrong number."""
