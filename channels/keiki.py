"""Keiki channel: iMessage in and out (stdlib only). Delivery only, no business logic.

Docs read 2026-12-05: https://onkeiki.com/docs/external-harness.md (inbox mode,
turn routes) and the developer messaging API.

  next_turn(wait)              long-poll the harness inbox for the next inbound turn
  reply(turn, text)            answer inside that turn
  complete(turn)               close the turn
  send(conversation_id, text)  proactive push from the watcher.
                               NOTE: counts against Keiki's outbound quota
                               (a plan-less agent gets 5 outbound over its lifetime).

Env: KEIKI_API_KEY (developer key), KEIKI_HARNESS_KEY (agent Setup -> Connect
your agent -> Pull -> Create key), optional KEIKI_API_BASE.
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request
import uuid
from typing import Optional


class KeikiError(Exception):
    pass


def _base() -> str:
    return (os.environ.get("KEIKI_API_BASE") or "https://onkeiki.com").rstrip("/")


def _key(name: str) -> str:
    k = (os.environ.get(name) or "").strip()
    if not k or not k.isascii() or " " in k:
        raise KeikiError(f"{name} in .env is empty or not a key")
    return k


def _call(method: str, url: str, token: str, body: Optional[dict] = None,
          timeout: float = 15, headers: Optional[dict] = None) -> dict:
    h = {"Authorization": f"Bearer {token}", "Accept": "application/json",
         "User-Agent": "TransitPing/0.1"}
    if body is not None:
        h["Content-Type"] = "application/json"
    h.update(headers or {})
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method, headers=h)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8") or "{}"
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", "replace")[:300]
        raise KeikiError(f"{method} {url.split('?')[0]} -> HTTP {e.code}: {detail}") from e
    try:
        return json.loads(raw)
    except ValueError:
        return {"raw": raw[:300]}


# ── proactive push (watcher) ──────────────────────────────────────────────
def send(conversation_id: str, text: str) -> dict:
    return _call("POST", f"{_base()}/api/v1/developer/messaging/messages", _key("KEIKI_API_KEY"),
                 {"target": {"conversationId": conversation_id}, "text": text[:4000]},
                 headers={"Idempotency-Key": uuid.uuid4().hex})


# ── harness inbox (inbound turns) ─────────────────────────────────────────
def next_turn(wait: int = 25) -> Optional[dict]:
    """Next inbound turn, or None when nothing arrived within `wait` seconds."""
    token = os.environ.get("KEIKI_HARNESS_KEY") or _key("KEIKI_API_KEY")
    data = _call("GET", f"{_base()}/api/v1/harness/inbox/next?wait={int(wait)}", token,
                 timeout=wait + 10)
    return data.get("turn") or None


def _turn_url(turn: dict) -> str:
    url = (turn.get("keiki") or {}).get("turnUrl") or turn.get("turnUrl")
    if not url:
        raise KeikiError(f"turn has no turnUrl (keys: {sorted(turn)})")
    return url.rstrip("/")


def _turn_token(turn: dict) -> str:
    tok = turn.get("turnToken") or turn.get("token")
    if not tok:
        raise KeikiError(f"turn has no turnToken (keys: {sorted(turn)})")
    return tok


def reply(turn: dict, text: str) -> dict:
    return _call("POST", f"{_turn_url(turn)}/messages", _turn_token(turn),
                 {"text": text[:4000], "idempotencyKey": uuid.uuid4().hex})


def complete(turn: dict, error: Optional[str] = None) -> dict:
    body = {"status": "failed", "error": error[:500]} if error else {"status": "completed"}
    return _call("POST", f"{_turn_url(turn)}/complete", _turn_token(turn), body)


def typing(turn: dict) -> None:
    try:
        _call("POST", f"{_turn_url(turn)}/typing", _turn_token(turn), {}, timeout=5)
    except (KeikiError, OSError):
        pass  # cosmetic only


def turn_text(turn: dict) -> str:
    msgs = [m for m in (turn.get("messages") or []) if not m.get("silent")]
    parts = [m.get("text") if isinstance(m.get("text"), str) else "" for m in msgs]
    return "\n".join(p.strip() for p in parts if p and p.strip())


def turn_conversation(turn: dict) -> str:
    conv = turn.get("conversation") if isinstance(turn.get("conversation"), dict) else {}
    return str(turn.get("conversationId") or conv.get("id") or turn.get("turnId") or "unknown")
