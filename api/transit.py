"""/api/transit - real-time TransLink departures (Vercel Python function, stdlib only).

GET  /api/transit?stop=60654               every route at the stop, soonest first
GET  /api/transit?stop=60654&route=R1      one route, plus a computed plan
     optional: arrive_by=12:30  ride_min=20  walk_min=4  not_before=11:45  n=6  simulate=1
POST /api/transit  {"input": {"stop": "60654", "route": "R1", ...}}   <- Keiki webhook tool
     (a bare {"stop": ..., "route": ...} body works too)

Answers 200 with {"ok": false, "message": ...} for wrong stops/routes so an agent
can relay the message; 400 only when stop is missing.
"""
import json
import os
import sys
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlparse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from agent.tools.translink import get_departures  # noqa: E402

PARAMS = ("stop", "route", "n", "arrive_by", "ride_min", "walk_min",
          "not_before", "exclude_trip", "simulate")


def respond(params: dict):
    """(status, body) for already-parsed parameters."""
    p = {k: params[k] for k in PARAMS if params.get(k) not in (None, "")}
    if "stop" not in p:
        return 400, {"ok": False, "error": "missing_params",
                     "message": "stop is required (route is optional)",
                     "example": "/api/transit?stop=60654 or /api/transit?stop=60654&route=R1"}
    body = get_departures(
        p["stop"], p.get("route"), n=p.get("n", 6 if p.get("route") else 10),
        arrive_by=p.get("arrive_by"), ride_min=p.get("ride_min"),
        walk_min=p.get("walk_min"), not_before=p.get("not_before"),
        exclude_trip=p.get("exclude_trip"),
        simulate=str(p.get("simulate", "")).lower() in ("1", "true", "yes"),
    )
    return 200, body


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        q = {k: v[0] for k, v in parse_qs(urlparse(self.path).query).items()}
        self._send(*respond(q))

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        try:
            data = json.loads(self.rfile.read(length) or b"{}") if length else {}
        except ValueError:
            return self._send(400, {"ok": False, "error": "bad_json", "message": "Body must be JSON"})
        if not isinstance(data, dict):
            data = {}
        given = data.get("input") if isinstance(data.get("input"), dict) else data
        params = {k: v[0] for k, v in parse_qs(urlparse(self.path).query).items()}
        params.update({k: v for k, v in given.items() if v is not None})
        self._send(*respond(params))

    def do_OPTIONS(self):
        self._send(204, None)

    def _send(self, status, body):
        data = b"" if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)
