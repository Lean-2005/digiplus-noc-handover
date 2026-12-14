"""Tiny JSON API + static console, standard library only (no install step).

Contract: EVERY JSON document we return has the top-level field "handover_ref".
`send_json` is the single place that writes JSON, and it adds the field, so an endpoint
(or an error response) cannot forget it.
"""
from __future__ import annotations

import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from . import config

WEB_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "web")


def make_handler(results: dict):
    incidents = results["incidents"]
    sleeping = {s["cell"]: s for s in results["sleeping"]}
    cells = {c["id"]: c for c in results["cells"]}

    class Handler(BaseHTTPRequestHandler):
        server_version = "nightshift/1.0"

        def log_message(self, fmt, *args):             # keep the console quiet
            pass

        # -- helpers -------------------------------------------------------
        def send_json(self, payload: dict, status: int = 200) -> None:
            body = {"handover_ref": config.HANDOVER_REF, **payload}   # <- the output contract
            raw = json.dumps(body, separators=(",", ":")).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(raw)

        def send_file(self, path: str, ctype: str) -> None:
            try:
                with open(path, "rb") as fh:
                    raw = fh.read()
            except OSError:
                return self.send_json({"error": "not found"}, 404)
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        # -- routes --------------------------------------------------------
        def do_GET(self):                               # noqa: N802 (stdlib naming)
            url = urlparse(self.path)
            path = url.path.rstrip("/") or "/"
            q = parse_qs(url.query)

            if path == "/":
                return self.send_file(os.path.join(WEB_DIR, "index.html"), "text/html; charset=utf-8")
            if path == "/api/status":
                return self.send_json({"ready": True, "generated_at": results["generated_at"]})
            if path == "/api/summary":
                return self.send_json({"time": results["time"], "pipeline": results["pipeline"],
                                       "summary": results["summary"]})
            if path == "/api/incidents":
                items = incidents
                kind = (q.get("kind") or [""])[0]
                if kind in ("planned", "unplanned"):
                    items = [i for i in items if i["kind"] == kind]
                site = (q.get("site") or [""])[0]
                if site:
                    items = [i for i in items if i["site"] == site]
                return self.send_json({"count": len(items), "incidents": items})
            if path == "/api/windows":
                return self.send_json({"windows": results["windows"],
                                       "without_incident": results["summary"]["windows_without_incident"]})
            if path == "/api/sleeping":
                return self.send_json({"count": len(sleeping),
                                       "quiet_cells_ignored": results["summary"]["quiet_cells_correctly_ignored"],
                                       "suspects": results["sleeping"]})
            if path == "/api/cells":
                return self.send_json({"count": len(cells), "cells": results["cells"]})
            if path == "/api/grid":
                return self.send_json({"time": results["time"], "cells": results["cells"], **results["grid"]})
            if path.startswith("/api/cell/"):
                cid = path[len("/api/cell/"):]
                if cid not in cells:
                    return self.send_json({"error": f"unknown cell {cid}"}, 404)
                return self.send_json({
                    "cell": cells[cid],
                    "status": results["grid"]["status"][cid],
                    "traffic": results["grid"]["traffic"][cid],
                    "incidents": [i for i in incidents if cid in i["cells"]],
                    "sleeping": sleeping.get(cid)})
            return self.send_json({"error": "not found", "path": path}, 404)

    return Handler


def serve(results_path: str, port: int = 8000) -> None:
    with open(results_path, encoding="utf-8") as fh:
        results = json.load(fh)
    httpd = ThreadingHTTPServer(("127.0.0.1", port), make_handler(results))
    print(f"Console: http://127.0.0.1:{port}/   (Ctrl+C to stop)")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nbye")
