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
import re
import sys
import time
import urllib.request
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from agent import brain  # noqa: E402
from channels import keiki  # noqa: E402

_RECENT: list[dict] = []


def _record(entry: dict) -> None:
    _RECENT.append({"t": round(time.time(), 1), **entry})
    if len(_RECENT) > 10:
        del _RECENT[:-10]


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


_LL_RE = re.compile(r"(?:ll=|q=|geo:|center=)(-?\d+\.\d+)[,%2C]+(-?\d+\.\d+)", re.I)
_ADR_RE = re.compile(r"^ADR[^:]*:(.*)$", re.I | re.M)


def _parse_vcard(raw_text: str) -> str:
    bits = []
    m_ll = _LL_RE.search(raw_text)
    if m_ll:
        bits.append(f"lat={m_ll.group(1)}, lon={m_ll.group(2)}")
    m_adr = _ADR_RE.search(raw_text)
    if m_adr:
        addr = ", ".join(p.strip() for p in m_adr.group(1).split(";") if p.strip())
        if addr:
            bits.append(f"address={addr}")
    return f"[Shared location: {'; '.join(bits)}]" if bits else ""


def _extract_msg_parts(m: dict) -> list[str]:
    parts: list[str] = []
    text = (m.get("text") or "").strip()
    content = (m.get("content") or "").strip()
    if text:
        parts.append(text)
    if content and content != text:
        parts.append(content)
    loc = m.get("location")
    if isinstance(loc, dict):
        lat = loc.get("latitude") if loc.get("latitude") is not None else loc.get("lat")
        lon = loc.get("longitude") if loc.get("longitude") is not None else loc.get("lon")
        bits = []
        if lat is not None and lon is not None:
            bits.append(f"lat={lat}, lon={lon}")
        for k in ("name", "address"):
            if loc.get(k):
                bits.append(f"{k}={loc[k]}")
        if bits:
            parts.append(f"[Shared location: {'; '.join(bits)}]")
    for att in m.get("attachments") or []:
        if not isinstance(att, dict):
            continue
        for k in ("description", "extractedText", "caption", "title"):
            val = (att.get(k) or "").strip()
            if val and val not in parts:
                parts.append(val)
        fname = str(att.get("filename") or att.get("name") or "").lower()
        mime = str(att.get("mimeType") or att.get("contentType") or "").lower()
        url = str(att.get("url") or "").strip()
        if url and (fname.endswith(".vcf") or "vcard" in mime or "location" in fname):
            try:
                req = urllib.request.Request(url, headers={"User-Agent": "TransitPing/1.0"})
                with urllib.request.urlopen(req, timeout=3) as resp:
                    raw_vcf = resp.read(32768).decode("utf-8", "replace")
                parsed = _parse_vcard(raw_vcf)
                if parsed:
                    parts.append(parsed)
            except Exception:
                pass
    return parts


def _extract_text(turn: dict) -> str:
    msgs = turn.get("messages") or []
    parts = []
    for m in msgs:
        if not isinstance(m, dict) or m.get("silent"):
            continue
        parts.extend(_extract_msg_parts(m))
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
        content = "\n".join(_extract_msg_parts(item)).strip()
        if content:
            seeded.append({"role": role, "content": content})
    if seeded:
        brain._histories[conv_id] = seeded


def _read_body(req_handler: BaseHTTPRequestHandler) -> bytes:
    cl = req_handler.headers.get("Content-Length")
    if cl is not None and str(cl).strip().isdigit():
        n = int(str(cl).strip())
        if n > 0:
            return req_handler.rfile.read(n)
    te = (req_handler.headers.get("Transfer-Encoding") or "").lower()
    if "chunked" in te:
        first = req_handler.rfile.readline()
        if not first:
            return b"{}"
        try:
            size = int(first.strip().split(b";", 1)[0], 16)
        except ValueError:
            # Vercel's shim may already de-chunk rfile while leaving the header intact
            return first + (req_handler.rfile.read() or b"")
        chunks = []
        while size > 0:
            chunks.append(req_handler.rfile.read(size))
            req_handler.rfile.read(2)
            line = req_handler.rfile.readline()
            if not line:
                break
            size = int(line.strip().split(b";", 1)[0], 16)
        return b"".join(chunks) or b"{}"
    return req_handler.rfile.read() or b"{}"


class handler(BaseHTTPRequestHandler):
    def do_GET(self):
        q = parse_qs(urlparse(self.path).query)
        out = {"ok": True, "service": "transitping-keiki-push"}
        if q.get("debug"):
            out["recent"] = _RECENT
        self._send(200, out)

    def do_POST(self):
        t0 = time.monotonic()
        raw = _read_body(self)

        secret = (os.environ.get("KEIKI_SIGNING_SECRET") or "").strip()
        if secret and not _verify_signature(raw, self.headers.get("Keiki-Signature") or "", secret):
            _record({"status": 401, "error": "invalid_signature"})
            return self._send(401, {"ok": False, "error": "invalid_signature"})

        try:
            turn = json.loads(raw or b"{}")
        except ValueError:
            _record({"status": 400, "error": "bad_json"})
            return self._send(400, {"ok": False, "error": "bad_json"})
        if not isinstance(turn, dict):
            return self._send(400, {"ok": False, "error": "bad_payload"})

        ev_type = turn.get("type") or turn.get("event")
        keys = sorted(turn.keys())[:15]
        tok = (self.headers.get("Keiki-Turn-Token") or "").strip()
        if tok and not turn.get("turnToken"):
            turn["turnToken"] = tok

        # Ignore non-turn events (e.g. cancellations / arrivals without turnUrl) cleanly
        if not turn.get("keiki") and not turn.get("turnUrl"):
            _record({"status": 200, "ignored": True, "type": ev_type, "keys": keys, "has_tok": bool(tok)})
            return self._send(200, {"ok": True, "ignored": True})

        text = _extract_text(turn)
        if not text:
            try:
                keiki.complete(turn)
            except Exception:
                pass
            _record({"status": 200, "empty": True, "type": ev_type, "keys": keys, "has_tok": bool(tok)})
            return self._send(200, {"ok": True, "empty": True})

        conv_id = str(turn.get("conversationId") or turn.get("turnId") or "keiki")
        _seed_history(conv_id, turn)

        try:
            reply_text = brain.handle(text, conversation_id=conv_id)
            keiki.reply(turn, reply_text)
            keiki.complete(turn)
            _record({"status": 200, "type": ev_type, "ms": int((time.monotonic() - t0) * 1000), "has_tok": bool(tok)})
            return self._send(200, {"ok": True})
        except Exception as e:
            err = str(e)[:300]
            try:
                keiki.complete(turn, error=err)
            except Exception:
                pass
            _record({"status": 500, "type": ev_type, "keys": keys, "has_tok": bool(tok), "error": err})
            return self._send(500, {"ok": False, "error": err})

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
