"""Local stand-in for Vercel: serves web/ and /api/transit on one port.

    python3 dev_server.py            # http://localhost:3000
    PORT=8080 python3 dev_server.py

Also plan B for the demo: if Vercel or the venue Wi-Fi misbehaves, run this
and open localhost (the feed falls back to data/cache/). Stdlib only.
"""
from __future__ import annotations

import os
import sys
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)

from agent.config import load_env  # noqa: E402

load_env()

from api.transit import handler as TransitHandler  # noqa: E402
from api.skytrain import handler as SkytrainHandler  # noqa: E402
from api.mcp import handler as McpHandler  # noqa: E402


class DevHandler(SimpleHTTPRequestHandler):
    _send = TransitHandler._send

    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=os.path.join(ROOT, "web"), **kwargs)

    def end_headers(self):
        if not any(h.lower().startswith(b"cache-control:") for h in getattr(self, "_headers_buffer", [])):
            self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def _api_path(self) -> str:
        return urlparse(self.path).path.rstrip("/")

    def do_GET(self):
        path = self._api_path()
        if path == "/api/transit":
            return TransitHandler.do_GET(self)
        if path == "/api/skytrain":
            return SkytrainHandler.do_GET(self)
        if path == "/api/mcp":
            return McpHandler.do_GET(self)
        if path == "/api/watchlog":  # board's watcher panel
            try:
                with open(os.path.join(ROOT, "tmp", "watcher.log")) as f:
                    lines = f.read().splitlines()[-40:]
            except OSError:
                lines = []
            return self._send(200, lines)
        return super().do_GET()

    def do_POST(self):
        path = self._api_path()
        if path == "/api/transit":
            return TransitHandler.do_POST(self)
        if path == "/api/skytrain":
            return SkytrainHandler.do_POST(self)
        if path == "/api/mcp":
            return McpHandler.do_POST(self)
        self.send_error(404)

    def do_OPTIONS(self):
        return TransitHandler.do_OPTIONS(self)


if __name__ == "__main__":
    port = int(os.environ.get("PORT") or 3000)
    print(f"TransitPing dev server: http://localhost:{port}   api: /api/transit?stop=60654&route=R1")
    ThreadingHTTPServer(("127.0.0.1", port), DevHandler).serve_forever()
