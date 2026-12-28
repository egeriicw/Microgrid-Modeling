"""A read-only website of the stage 1 results: the stock reports of some places, and their hourly electricity (S1-10).

The figures come from the data of the stock reports, which are formatted there already, and from the hourly profiles.
The only arithmetic is in ``hourly.py`` and is listed there: adding, averaging and sorting the hours of a place.

Plain files that need no network. Guide: docs/runbooks/view-stage-1-results.md.
"""

from microgrid.reports.site.build import build_site
from microgrid.reports.site.server import make_server

__all__ = ["build_site", "make_server"]
