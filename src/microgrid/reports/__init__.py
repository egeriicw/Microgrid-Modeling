"""Reports for a reader, joined from the results of ``stock`` and ``reference``.

This package formats and joins. It works out no figure of its own, with three stated exceptions: the census count of
homes divided by NREL's, the multiplication by it that ``scale_homes_to_census`` asks for, and NREL's totals for a state
divided by what utilities sold.

Uses only stock, reference, ontology and datasets; nothing imports it. Guide: docs/runbooks/make-a-stock-report.md.
"""

from microgrid.reports.errors import ReportError
from microgrid.reports.stock_report import StockReport, build_stock_report

__all__ = ["ReportError", "StockReport", "build_stock_report"]
