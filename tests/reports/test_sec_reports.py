"""Security review of stage 1: reports, the site and its server. Each test fails until its finding is fixed.

See docs/security/s1-security-review.md.
"""

from __future__ import annotations

import http.client
import threading

import pytest

from microgrid.reports.site import build_site, make_server
from microgrid.reports.stock_report import build_stock_report
from tests.reports.helpers import write_data


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    root = tmp_path_factory.mktemp("owner-name") / "data"
    write_data(root)
    return root


def test_a_report_does_not_say_where_the_data_is_on_this_computer(root) -> None:
    """S1-SEC-07: the census files that are missing are named with their full path."""
    report = build_stock_report(root, place="montgomery", census_vintage=2019, resamples=200)
    assert str(root) not in str(report.data) and str(root) not in report.markdown


def test_the_pages_cannot_be_framed_by_another_site(root, tmp_path) -> None:
    """S1-SEC-08: default-src does not cover framing or where a form is sent."""
    build_site(root, tmp_path / "site", places=["montgomery"], census_vintage=2019, resamples=200)
    server = make_server(tmp_path / "site", 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        connection.request("GET", "/")
        policy = connection.getresponse().headers["Content-Security-Policy"]
        connection.close()
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
    assert "frame-ancestors" in policy and "form-action" in policy
