"""Fixes of the first security review in the reports, the site and its server (S1-15)."""

from __future__ import annotations

import os
import socket
import subprocess
import threading

import pytest

from microgrid.reports import ReportError, build_stock_report
from microgrid.reports.output import check_output, write_report
from microgrid.reports.site import build_site, make_server
from tests.reports.helpers import write_data


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    root = tmp_path_factory.mktemp("made") / "data"
    write_data(root)
    return root


@pytest.fixture(scope="module")
def report(root):
    return build_stock_report(root, place="montgomery", census_vintage=2019, resamples=200)


@pytest.fixture
def repo(tmp_path):
    folder = tmp_path / "repo"
    folder.mkdir()
    subprocess.run(["git", "init", "-q", str(folder)], check=True, capture_output=True)
    return folder


def test_a_report_goes_into_a_repository_only_when_allowed(root, report, repo):
    path = repo / "a.md"
    with pytest.raises(ReportError, match="git repository"):
        write_report(report, path, root)
    assert not path.exists()
    write_report(report, path, root, allow_in_repository=True)
    assert path.exists() and path.with_suffix(".json").exists()


@pytest.mark.parametrize("name", ["a.md", "a.json"])
def test_neither_file_of_a_report_replaces_a_tracked_one(root, report, repo, name):
    path = repo / "a.md"
    write_report(report, path, root, allow_in_repository=True)
    subprocess.run(["git", "-C", str(repo), "add", "-f", name], check=True, capture_output=True)
    with pytest.raises(ReportError, match="git keeps"):
        check_output(path, root, overwrite=True, allow_in_repository=True)


def test_a_site_can_still_be_made_in_a_repository_when_allowed(root, repo):
    options = {"places": ["montgomery"], "census_vintage": 2019, "resamples": 200}
    with pytest.raises(ReportError, match="--allow-in-repository"):
        build_site(root, repo / "site", **options)
    assert build_site(root, repo / "site", allow_in_repository=True, **options)


def test_the_files_that_are_missing_are_named_from_the_data_root(root, report):
    missing = report.data["census"]["missing"]
    assert missing and all("needs outside/census/" in m or "read from outside/census/" in m for m in missing)


def test_a_report_follows_the_umask(root, report, tmp_path):
    before = os.umask(0o077)
    try:
        paths = write_report(report, tmp_path / "a.md", root)
    finally:
        os.umask(before)
    assert [p.stat().st_mode & 0o777 for p in paths] == [0o600, 0o600]


def test_an_idle_connection_is_let_go(root, tmp_path, monkeypatch):
    build_site(root, tmp_path / "site", places=["montgomery"], census_vintage=2019, resamples=200)
    server = make_server(tmp_path / "site", 0)
    assert server.RequestHandlerClass.timeout == 30
    monkeypatch.setattr(server.RequestHandlerClass, "timeout", 0.2)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with socket.create_connection(("127.0.0.1", server.server_port), timeout=10) as idle:
            assert idle.recv(1) == b""  # closed by the server, without a word from here
        with socket.create_connection(("127.0.0.1", server.server_port), timeout=10) as slow:
            slow.sendall(b"GET / HT")
            assert slow.recv(1) == b""
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
