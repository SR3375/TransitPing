"""/api/mcp - Streamable HTTP MCP server for TransitPing (stdlib only).

Exposes two tools over JSON-RPC 2.0 (POST /api/mcp):
  - get_departures: real-time TransLink GTFS-RT v3 bus departures & trip plan
  - get_skytrain:   SkyTrain live line alerts & scheduled station departures
"""
import json
import os
import sys
from http.server import BaseHTTPRequestHandler

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from api.skytrain import respond as skytrain_respond  # noqa: E402
from api.transit import respond as transit_respond  # noqa: E402

PROTOCOL_VERSION = "2025-03-26"

TOOLS = [
    {
        "name": "get_departures",
        "description": (
            "Get real-time TransLink bus departures (GTFS-RT v3) and optional trip plan "
            "for a 5-digit Metro Vancouver stop number and optional route short name."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "stop": {
                    "type": "string",
                    "description": "5-digit TransLink bus stop number, e.g. 60654",
                },
                "route": {
                    "type": "string",
                    "description": "Optional bus route short name, e.g. R1 or 99. Omit to see all routes at the stop.",
                },
                "arrive_by": {
                    "type": "string",
                    "description": "Optional target arrival time in HH:MM (24h local time)",
                },
                "ride_min": {
                    "type": "integer",
                    "description": "Optional bus ride duration in minutes",
                },
                "walk_min": {
                    "type": "integer",
                    "description": "Optional walking time to the stop in minutes",
                },
            },
            "required": ["stop"],
        },
    },
    {
        "name": "get_skytrain",
        "description": (
            "Get Metro Vancouver SkyTrain (Expo, Millennium, Canada Line) live GTFS-RT v3 "
            "service alerts or scheduled departures for a specific parent station ID."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "station": {
                    "type": "string",
                    "description": (
                        "Optional SkyTrain parent station ID (e.g. 12034 for Waterfront, "
                        "99917 for Commercial-Broadway). Omit to get all 54 station IDs and live per-line alerts."
                    ),
                },
                "n": {
                    "type": "integer",
                    "description": "Optional number of upcoming scheduled departures to return (default 12, max 30).",
                },
            },
        },
    },
]


def _handle_rpc(msg: dict):
    if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
        return {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid Request"}}

    req_id = msg.get("id")
    method = msg.get("method")
    params = msg.get("params") if isinstance(msg.get("params"), dict) else {}

    # Notifications have no id -> no JSON-RPC response body
    if req_id is None and isinstance(method, str) and method.startswith("notifications/"):
        return None

    if method == "initialize":
        client_ver = params.get("protocolVersion") or PROTOCOL_VERSION
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": client_ver,
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "transitping", "version": "1.0.0"},
            },
        }

    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}

    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS}}

    if method == "tools/call":
        name = params.get("name")
        args = params.get("arguments") if isinstance(params.get("arguments"), dict) else {}
        if name == "get_departures":
            status, body = transit_respond(args)
        elif name == "get_skytrain":
            status, body = skytrain_respond(args)
        else:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32602, "message": f"Unknown tool: {name}"},
            }
        is_err = (status >= 400) or (isinstance(body, dict) and body.get("ok") is False)
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "content": [{"type": "text", "text": json.dumps(body, ensure_ascii=False)}],
                "isError": is_err,
            },
        }

    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self._send(405, {"error": "Use POST for MCP Streamable HTTP JSON-RPC requests"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        try:
            payload = json.loads(self.rfile.read(length) or b"{}") if length else {}
        except ValueError:
            return self._send(400, {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}})

        if isinstance(payload, list):
            responses = [r for r in (_handle_rpc(m) for m in payload) if r is not None]
            if not responses:
                return self._send(202, None)
            return self._send(200, responses)

        resp = _handle_rpc(payload)
        if resp is None:
            return self._send(202, None)
        return self._send(200, resp)

    def do_OPTIONS(self):
        self._send(204, None)

    def _send(self, status, body):
        data = b"" if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Accept, Mcp-Session-Id, MCP-Protocol-Version")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)
