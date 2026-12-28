"""python -m microgrid.reports site and serve"""

from __future__ import annotations

import http.client
import json
import threading

import pytest

from microgrid.reports import ReportError
from microgrid.reports.__main__ import main
from microgrid.reports.site import make_server
from tests.reports.helpers import write_data


@pytest.fixture
def folder(tmp_path):
    site = tmp_path / "site"
    (site / "data").mkdir(parents=True)
    (tmp_path / "secret.txt").write_text("secret")
    (site / "index.html").write_text("<p>home</p>")
    (site / "data/a.md").write_text("# text")
    (site / "not-listed.txt").write_text("secret")
    (site / "link.html").write_text("<p>a page</p>")
    names = ["index.html", "data/a.md", "link.html"]
    (site / "site.json").write_text(json.dumps({"made_by": "python -m microgrid.reports site", "files": names}))
    return site


@pytest.fixture
def get(folder):
    server = make_server(folder, 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    (folder / "link.html").unlink()  # a page that is swapped for a way out of the folder
    (folder / "link.html").symlink_to(folder.parent / "secret.txt")

    def ask(path, method="GET", **headers):
        connection = http.client.HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        connection.request(method, path, headers=headers)
        answer = connection.getresponse()
        return answer.status, answer.read().decode(), answer.headers

    yield ask
    server.shutdown()
    server.server_close()
    thread.join()


def test_the_server_is_on_this_computer_only(folder):
    with make_server(folder, 0) as server:
        assert server.server_address[0] == "127.0.0.1"


def test_the_files_of_the_site_are_given_out(get):
    status, body, headers = get("/")
    assert (status, body) == (200, "<p>home</p>") and "default-src 'self'" in headers["Content-Security-Policy"]
    assert get("/index.html?x=1")[0] == 200
    status, body, headers = get("/data/a.md")
    assert body == "# text" and headers["Content-Type"] == "text/plain; charset=utf-8"  # shown, not downloaded


@pytest.mark.parametrize(
    "path",
    [
        "/../secret.txt",
        "/%2e%2e/secret.txt",
        "/data/../../secret.txt",
        "/link.html",
        "/not-listed.txt",
        "/data/",
        "/data",
    ]
    + ["/site.json", "//etc/passwd", "/nothing.html"],
)
def test_nothing_else_is_given_out(get, path):
    status, body, _ = get(path)
    assert status == 404 and "secret" not in body
    assert get(path, "HEAD")[0] == 404


def test_other_methods_and_other_names_of_the_computer_are_refused(get):
    assert get("/", "POST")[0] == 501
    assert get("/", Host="evil.example:80")[0] == 403


def test_a_folder_without_a_site_and_a_bad_port_are_refused(folder, tmp_path):
    with pytest.raises(ReportError, match="no site"):
        make_server(tmp_path, 0)
    with pytest.raises(ReportError, match="port"):
        make_server(folder, 70000)


def test_the_site_command(tmp_path, capsys):
    root, out = tmp_path / "data", tmp_path / "out"
    write_data(root)
    base = ["site", "--census-vintage", "2015-2019", "--data-root", str(root), "--out", str(out)]
    assert main([*base, "--place", "montgomery", "--state", "MD", "--seed", "5"]) == 0
    printed = capsys.readouterr().out
    assert "made Montgomery County, MD" in printed and "microgrid.reports serve" in printed
    assert json.loads((out / "data/state-md.json").read_text())["options"]["seed"] == 5
    assert main([*base, "--place", "montgomery"]) == 2 and "--force" in capsys.readouterr().err
    with pytest.raises(SystemExit):
        main(base)
    with pytest.raises(SystemExit):
        main([*base, "--place", "montgomery", "--all-places"])


def test_the_serve_command(folder, tmp_path, capsys, monkeypatch):
    from http.server import ThreadingHTTPServer

    def stop(self):
        raise KeyboardInterrupt

    monkeypatch.setattr(ThreadingHTTPServer, "serve_forever", stop)
    assert main(["serve", "--dir", str(folder), "--port", "0"]) == 0
    assert "http://127.0.0.1:" in capsys.readouterr().out
    assert main(["serve", "--dir", str(tmp_path)]) == 2 and "no site" in capsys.readouterr().err
