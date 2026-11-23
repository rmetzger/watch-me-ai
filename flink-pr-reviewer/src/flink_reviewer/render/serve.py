"""Minimal static file server for the review site.

Binds to localhost only; the public entry point is the Cloudflare Tunnel.
Serves files from the site directory, no directory listings, GET/HEAD only,
and strict security headers (no scripts, no framing, no sniffing).
"""

from __future__ import annotations

from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

SECURITY_HEADERS = {
    "Content-Security-Policy": (
        "default-src 'none'; style-src 'self'; img-src 'self'; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    ),
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "X-Robots-Tag": "noindex",
    "Cache-Control": "no-cache",
}


class SiteHandler(SimpleHTTPRequestHandler):
    server_version = "flink-pr-reviewer"
    sys_version = ""

    def end_headers(self) -> None:
        for name, value in SECURITY_HEADERS.items():
            self.send_header(name, value)
        super().end_headers()

    def list_directory(self, path):  # no directory listings
        self.send_error(404)
        return None

    def do_POST(self) -> None:
        self.send_error(405)

    do_PUT = do_DELETE = do_PATCH = do_POST


def make_server(site_dir: Path, host: str, port: int) -> ThreadingHTTPServer:
    handler = partial(SiteHandler, directory=str(site_dir))
    return ThreadingHTTPServer((host, port), handler)
