"""/api/keiki - Keiki External Harness Push endpoint (runs on Vercel serverless).

Keiki sends POST /api/keiki with headers:
  Keiki-Turn-Id, Keiki-Turn-Token, Keiki-Signature (optional HMAC-SHA256)
and a JSON keiki.turn payload. We run agent.brain.handle() using GEMINI_API_KEY
(or OPENAI_API_KEY / AI_GATEWAY_API_KEY) and local TransLink GTFS-RT v3 tools,
then POST the reply + complete back to turn.keiki.turnUrl.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import sys
from http.server import BaseHTTPRequestHandler

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from agent import brain  # noqa: E402
from channels import keiki  # noqa: E402


def _verify_signature(raw: bytes, sig_header: str, secret: str) -> bool:
    if not secret:
        return True
    if not sig_header:
        return False
    parts = dict(p.split("=", 1) for p in sig_header.split(",") if "=" in p)
    ts, v1 = parts.get("t"), parts.get("v1")
    if not ts or not v1:
        return False
    signed = f"{ts}.".encode("utf-8") + raw
    expected = hmac.new(secret.encode("utf-8"), signed, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, v1)


def _extract_text(turn: dict) -> str:
    msgs = turn.get("messages") or []
    parts = []
    for m in msgs:
        if not isinstance(m, dict) or m.get("silent"):
            continue
        t = (m.get("text") or m.get("content") or "").strip()
        if t:
            parts.append(t)
    return "\n".join(parts).strip()


def _seed_history(conv_id: str, turn: dict) -> None:
    """Populate brain's in-memory history from Keiki's bounded turn.history (stateless serverless)."""
    hist = turn.get("history")
    if not isinstance(hist, list) or not hist:
        return
    seeded = []
    for item in hist[-brain.HISTORY_MESSAGES:]:
        if not isinstance(item, dict):
            continue
        role = item.get("role")
        if role not in ("user", "assistant"):
            continue
        content = (item.get("content") or item.get("text") or "").strip()
        if content:
            seeded.append({"role": role, "content": content})
    if seeded:
        brain._histories[conv_id] = seeded


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        self._send(200, {"ok": True, "service": "transitping-keiki-push"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b"{}"

        secret = (os.environ.get("KEIKI_SIGNING_SECRET") or "").strip()
        if secret and not _verify_signature(raw, self.headers.get("Keiki-Signature") or "", secret):
            return self._send(401, {"ok": False, "error": "invalid_signature"})

        try:
            turn = json.loads(raw or b"{}")
        except ValueError:
            return self._send(400, {"ok": False, "error": "bad_json"})
        if not isinstance(turn, dict):
            return self._send(400, {"ok": False, "error": "bad_payload"})

        # Ignore non-turn events (e.g. cancellations) cleanly
        if not turn.get("keiki") and not turn.get("turnUrl"):
            return self._send(200, {"ok": True, "ignored": True})

        tok = (self.headers.get("Keiki-Turn-Token") or "").strip()
        if tok and not turn.get("turnToken"):
            turn["turnToken"] = tok

        text = _extract_text(turn)
        if not text:
            try:
                keiki.complete(turn)
            except Exception:
                pass
            return self._send(200, {"ok": True, "empty": True})

        conv_id = str(turn.get("conversationId") or turn.get("turnId") or "keiki")
        _seed_history(conv_id, turn)

        try:
            reply_text = brain.handle(text, conversation_id=conv_id)
            keiki.reply(turn, reply_text)
            keiki.complete(turn)
            return self._send(200, {"ok": True})
        except Exception as e:
            try:
                keiki.complete(turn, error=str(e))
            except Exception:
                pass
            return self._send(500, {"ok": False, "error": str(e)[:300]})

    def do_OPTIONS(self):
        self._send(204, None)

    def _send(self, status, body):
        data = b"" if body is None else json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)
