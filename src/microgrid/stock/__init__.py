"""The building stock of a state: one table in ontology terms, and weighted summaries of it with their uncertainty
(docs/stage-1-design.md section 6).

Imports only microgrid.ontology, microgrid.mapping and microgrid.datasets from the rest of the package. The command
(``__main__.py``) also uses microgrid.reference, for the known problems with the data.
"""

from microgrid.stock.errors import StockError
from microgrid.stock.output import format_summary, write_summary
from microgrid.stock.store import load_stock_table
from microgrid.stock.summary import (
    DEFAULT_MAX_SINGLE_MODEL_SHARE,
    DEFAULT_MIN_MODELS,
    DEFAULT_RESAMPLES,
    DEFAULT_SEED,
    MISSING,
    TOTAL,
    Summary,
    summarize,
)
from microgrid.stock.table import Provenance, SourceFile, StockTable, build_stock_table

__all__ = [
    "DEFAULT_MAX_SINGLE_MODEL_SHARE",
    "DEFAULT_MIN_MODELS",
    "DEFAULT_RESAMPLES",
    "DEFAULT_SEED",
    "MISSING",
    "TOTAL",
    "Provenance",
    "SourceFile",
    "StockError",
    "StockTable",
    "Summary",
    "build_stock_table",
    "format_summary",
    "load_stock_table",
    "summarize",
    "write_summary",
]
