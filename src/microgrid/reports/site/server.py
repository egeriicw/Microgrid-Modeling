"""Show a site in a browser on this computer. Nobody else on the network can reach it."""

from __future__ import annotations

import os
import sys
from http import HTTPStatus
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from microgrid.reports.errors import ReportError
from microgrid.reports.site.build import own_files

ADDRESS = "127.0.0.1"
POLICY = "default-src 'self'; img-src data:; base-uri 'none'; frame-ancestors 'none'; form-action 'none'"


def make_server(folder: Path | str, port: int) -> ThreadingHTTPServer:
    """A server of the site in ``folder``, on this computer only. Port 0 takes any free one."""
    root = Path(folder).resolve()
    names = own_files(root)
    if names is None:
        raise ReportError(f"{folder} has no site; make one with python -m microgrid.reports site")
    if not 0 <= port <= 65535:
        raise ReportError(f"a port is a number from 0 to 65535, not {port}")
    allowed = frozenset(names)

    class Handler(_Handler):
        site = root
        files = allowed

        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, directory=str(root), **kwargs)

    return _Server((ADDRESS, port), Handler)


class _Server(ThreadingHTTPServer):
    def handle_error(self, request: Any, client_address: Any) -> None:
        """A browser may break off at any time, for example when its reader goes on to another page."""
        if not isinstance(sys.exception(), ConnectionError):
            super().handle_error(request, client_address)


class _Handler(SimpleHTTPRequestHandler):
    """Gives out the files that the site's marker lists, and nothing else that may be in or beside the folder."""

    timeout = 30  # seconds without a word from the browser, after which the connection and its thread are let go
    site: Path
    files: frozenset[str]
    extensions_map = SimpleHTTPRequestHandler.extensions_map | {".md": "text/plain; charset=utf-8"}

    def send_head(self) -> Any:
        host = (self.headers.get("Host") or "").rsplit(":", 1)[0]
        if host not in (ADDRESS, "localhost"):  # a page elsewhere that points its own name at this computer
            self.send_error(HTTPStatus.FORBIDDEN)
            return None
        if self.path.split("?")[0] == "/":
            self.path = "/index.html"
        path = Path(self.translate_path(self.path))
        name = os.path.relpath(path, self.site).replace(os.sep, "/")
        if name not in self.files or not path.is_file() or not path.resolve().is_relative_to(self.site):
            self.send_error(HTTPStatus.NOT_FOUND)
            return None
        return super().send_head()

    def end_headers(self) -> None:
        self.send_header("Content-Security-Policy", POLICY)
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Cache-Control", "no-cache")
        super().end_headers()

    def log_message(self, format: str, *args: Any) -> None:
        """Say nothing about each file."""
