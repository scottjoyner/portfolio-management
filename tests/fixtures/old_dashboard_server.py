#!/usr/bin/env python3
"""Minimal stand-in for the dashboard server *before* the /static split.

The preflight asset check exists because a running server from before the split
served the new three-file HTML while 404ing its stylesheet and script. To test
that failure mode we need a server that answers /health and / but has no
/static route.

This used to be fetched from a hard-coded git SHA with ``git show``, which made
CI depend on fetch-depth: 0. Keeping the tiny stand-in in the repo makes the
test hermetic: it needs no history, only the Python standard library.

Serve ``dashboard.html`` from the same directory as this script, mirroring the
real server's lookup so tests can swap the page under the running process.
"""
from __future__ import annotations

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class PreSplitHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = self.path.split("?", 1)[0].rstrip("/")
        if path == "/health":
            self._send(200, "application/json", '{"status": "healthy"}')
            return
        if path == "" or path == "/dashboard":
            page = Path(__file__).resolve().parent / "dashboard.html"
            if page.exists():
                self._send(200, "text/html; charset=utf-8", page.read_text(encoding="utf-8"))
            else:
                self._send(404, "text/plain", "Dashboard not found")
            return
        # No split-asset route in this revision: /static/* must 404.
        self._send(404, "text/plain", "not found")

    def _send(self, status, content_type, body):
        payload = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    with ThreadingHTTPServer((args.host, args.port), PreSplitHandler) as httpd:
        httpd.serve_forever()


if __name__ == "__main__":
    main()
