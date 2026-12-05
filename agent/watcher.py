"""Watcher: re-checks watched departures and pushes a new plan when one breaks.

Runs as a thread inside `python3 -m agent.brain --keiki` (and the chat REPL),
or on its own:  python3 -m agent.watcher
Watches live in tmp/watches.json; tmp/watcher.log feeds the board's log panel.

Alerts when the watched departure is cancelled, or a live prediction runs
DELAY_THRESHOLD_MIN+ late. Messages are composed here in Python (no model),
so every number and label is exact.

SIMULATE_DELAY=1 (demo only): the first check of each new watch reports the
watched departure as CANCELLED. Every message and log line says SIMULATED.
"""
from __future__ import annotations

import json
import os
import threading
import time
from datetime import datetime
from typing import Callable, Optional

from agent.config import ROOT, load_env
from agent.tools.translink import get_departures

load_env()

STATE_DIR = ROOT / "tmp"
WATCH_FILE = STATE_DIR / "watches.json"
LOG_FILE = STATE_DIR / "watcher.log"
_lock = threading.Lock()


def _env_int(name: str, default: int) -> int:
    try:
        return int(float(os.environ.get(name) or default))
    except ValueError:
        return default


def _simulating() -> bool:
    return (os.environ.get("SIMULATE_DELAY") or "0").strip().lower() in ("1", "true", "yes")


def log(line: str) -> None:
    text = f"{datetime.now().strftime('%H:%M:%S')} {line}"
    print(text, flush=True)
    STATE_DIR.mkdir(exist_ok=True)
    with open(LOG_FILE, "a") as f:
        f.write(text + "\n")


def _load() -> list:
    try:
        data = json.loads(WATCH_FILE.read_text())
        return data if isinstance(data, list) else []
    except (OSError, ValueError):
        return []


def _save(watches: list) -> None:
    STATE_DIR.mkdir(exist_ok=True)
    tmp = WATCH_FILE.with_suffix(".tmp")
    tmp.write_text(json.dumps(watches, indent=1))
    tmp.replace(WATCH_FILE)


def _key(w: dict) -> tuple:
    return (w["conversation_id"], w["created"])


def _params(w: dict) -> dict:
    return {"arrive_by": w.get("arrive_by"), "ride_min": w.get("ride_min"),
            "walk_min": w.get("walk_min")}


def add_watch(conversation_id: str, stop, route, trip_id, arrive_by=None,
              ride_min=None, walk_min=None) -> dict:
    """Start watching one departure for one conversation (replaces its old watch)."""
    res = get_departures(stop, route, n=25, arrive_by=arrive_by, ride_min=ride_min, walk_min=walk_min)
    if not res.get("ok"):
        return {"ok": False, "message": res.get("message")}
    trip = next((t for t in res["trips"] if t["trip_id"] == str(trip_id)), None)
    if not trip:
        return {"ok": False, "message": f"trip {trip_id} is not in the current departures; "
                                        "call get_departures again and use a listed trip_id."}
    w = {"conversation_id": conversation_id, "created": time.time(),
         "stop": res["stop"], "stop_name": res["stop_name"], "route": res["route"],
         "trip_id": trip["trip_id"], "time": trip["time"], "epoch": trip["epoch"],
         "arrive_by": arrive_by, "ride_min": ride_min, "walk_min": walk_min,
         "checks": 0, "simulated_done": False, "alerted_delay": None}
    with _lock:
        watches = [x for x in _load() if x.get("conversation_id") != conversation_id]
        _save(watches + [w])
    poll = _env_int("POLL_SECONDS", 60)
    log(f"[watch] + {w['route']} {w['time']} at stop {w['stop']} for {conversation_id} (every {poll}s)")
    return {"ok": True, "watching": f"{w['route']} {w['time']} [{trip['label']}] at {w['stop_name']}",
            "check_every_s": poll,
            "alert_when": f"cancelled, or {_env_int('DELAY_THRESHOLD_MIN', 6)}+ min late"}


def check(w: dict, simulate: bool = False) -> Optional[str]:
    """Check one watch. Returns the message to push, or None."""
    res = get_departures(w["stop"], w["route"], n=25, **_params(w))
    w["checks"] = w.get("checks", 0) + 1
    if not res.get("ok"):
        log(f"[watch] {w['route']} {w['time']}: no data ({res.get('message')})")
        return None
    trip = next((t for t in res["trips"] if t["trip_id"] == w["trip_id"]), None)
    if trip is None:
        if time.time() > w["epoch"] - 60:
            w["done"] = True
            log(f"[watch] {w['route']} {w['time']} has left; watch ended")
        else:
            log(f"[watch] {w['route']} {w['time']} is missing from the feed; will check again")
        return None

    simulated = False
    if simulate and not w.get("simulated_done"):
        trip = dict(trip, cancelled=True)
        simulated = w["simulated_done"] = True

    threshold = _env_int("DELAY_THRESHOLD_MIN", 6)
    late = trip["live"] and trip["delay_min"] >= threshold
    already = (not trip["cancelled"] and w.get("alerted_delay") is not None
               and trip["delay_min"] < w["alerted_delay"] + 3)
    if not (trip["cancelled"] or late) or already:
        state = trip["label"] + (f", {trip['delay_min']} min late" if trip["delay_min"] > 0 else "")
        log(f"[watch] {w['route']} {trip['time']} ok ({state}, in {trip['in_min']} min)")
        w["epoch"] = trip["epoch"]
        return None

    # The ride broke: replan with the same constraints. A cancelled trip is
    # excluded; a late one stays in (it may still be the best bus).
    alt = get_departures(w["stop"], w["route"], n=25, **_params(w),
                         exclude_trip=w["trip_id"] if trip["cancelled"] else None)
    rec = (alt.get("plan") or {}).get("recommended") if alt.get("ok") else None
    tag = " (SIMULATED for demo)" if simulated else ""
    what = "is CANCELLED" if trip["cancelled"] else f"is now {trip['delay_min']} min late (live)"
    msg = f"Heads up{tag}: your {w['time']} {w['route']} at {w['stop_name']} {what}."
    if rec:
        msg += f" New plan: take the {rec['time']} ({rec['label']}), leave in {rec['leave_in_min']} min"
        if rec.get("arrive_est"):
            msg += f", arrive about {rec['arrive_est']}"
        if "spare_min" in rec:
            s = rec["spare_min"]
            msg += f" ({s} min spare)" if s >= 0 else f" ({-s} min late)"
        src = "TransLink" if alt["source"] == "translink" else "cached timetable"
        msg += f". As of {alt['as_of_local']}, {src}. I'll keep watching."
        new = next((t for t in alt["trips"] if t["trip_id"] == rec["trip_id"]), None)
        if rec["trip_id"] != w["trip_id"]:
            w.update(trip_id=rec["trip_id"], time=rec["time"], alerted_delay=None)
        else:
            w["alerted_delay"] = trip["delay_min"]
        if new:
            w["epoch"] = new["epoch"]
    else:
        msg += " I can't find another departure in the feed right now."
        w["done"] = True
    log(f"[push] {msg}")
    return msg


def run_forever(send: Optional[Callable[[str, str], object]] = None) -> None:
    """Poll every POLL_SECONDS. `send(conversation_id, text)` pushes; None = log only."""
    poll = _env_int("POLL_SECONDS", 60)
    simulate = _simulating()
    log(f"[watcher] started: every {poll}s, alert on cancel or "
        f"{_env_int('DELAY_THRESHOLD_MIN', 6)}+ min late"
        + ("  ** SIMULATE_DELAY=1: first check of each watch fakes a cancellation **" if simulate else ""))
    while True:
        with _lock:
            watches = [w for w in _load() if not w.get("done")]
        for w in watches:
            try:
                msg = check(w, simulate)
            except Exception as e:  # keep the loop alive no matter what
                log(f"[watch] check failed: {e}")
                continue
            if msg and send and not str(w["conversation_id"]).startswith("cli"):
                try:
                    send(w["conversation_id"], msg)
                    log("[push] sent via Keiki")
                except Exception as e:
                    log(f"[push] send failed: {e}")
        with _lock:  # merge back; a watch replaced meanwhile wins
            current = {_key(w): w for w in _load()}
            for w in watches:
                if _key(w) in current:
                    current[_key(w)] = w
            _save([w for w in current.values() if not w.get("done")])
        time.sleep(poll)


if __name__ == "__main__":
    from channels import keiki
    run_forever(send=keiki.send if os.environ.get("KEIKI_API_KEY") else None)
