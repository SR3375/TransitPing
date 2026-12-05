"""/api/skytrain - SkyTrain network topology, scheduled departures, and live GTFS-RT v3 alerts.

GET /api/skytrain                    network map data + live per-line alerts
GET /api/skytrain?station=12034      next scheduled departures + live alerts for Waterfront
    optional: n=12
"""
import json
import os
import sys
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlparse

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from agent.tools.skytrain import get_network, get_station_departures  # noqa: E402


def respond(params: dict):
    station = (params.get("station") or "").strip()
    if not station:
        return 200, get_network()
    try:
        n = max(1, min(30, int(params.get("n") or 12)))
    except ValueError:
        n = 12
    return 200, get_station_departures(station, n=n)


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
