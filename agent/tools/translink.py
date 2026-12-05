"""TransLink realtime departures: fetch, normalise, label, plan.

Stdlib only, so the same module runs on the laptop (agent, watcher) and in
the Vercel function (api/transit.py).

House rules (TransitPing-HANDOFF.md):
  * All arithmetic happens here, never in the model.
  * Every time carries a label - live / scheduled / cached - plus as_of.
  * If the feed fails, answer from data/cache/<stop>_<route>.json, labelled cached.

Raw feed (checked by hand 2026-12-05):
  GET https://getaway.translink.ca/api/gtfs/stop/{stop}/route/{route}/realtimeschedules?querySize=N
  [{"sc": "60654", "sn": "King George Station @ Bay 1",
    "sd": "2026-12-05T11:10:22.64",   # TransLink's local wall clock
    "r": [{"rs": "R1", "dn": "Newton Exchange",
           "t": [{"ti": "15507747", "dt": "11:12", "ut": 1796494349,
                  "dl": -38, "rt": true, "cs": false, "ba": 1}]}]}]
  ut = departure epoch, dl = delay (s), rt = live GPS prediction,
  cs = cancelled, ba = bay. Unknown stop/route -> HTTP 200 with [].
"""
from __future__ import annotations

import json
import os
import re
import shutil
import ssl
import subprocess
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

FEED_URL = ("https://getaway.translink.ca/api/gtfs/stop/{stop}/route/{route}"
            "/realtimeschedules?querySize={n}")
FETCH_N = 25                 # plan over this many departures, show fewer
BUFFER_MIN = 5               # aim to arrive at least this early
CACHE_DIR = Path(__file__).resolve().parents[2] / "data" / "cache"

_STOP_RE = re.compile(r"^\d{5}$")
_ROUTE_RE = re.compile(r"^[A-Z0-9]{1,4}$")
_CLOCK_RE = re.compile(r"^(\d{1,2})(?:[:.h](\d{2}))?\s*([ap])?\.?\s*m?\.?$", re.I)


class FeedError(Exception):
    """TransLink could not be reached or sent something unreadable."""


def _flag(name: str, default: bool = False) -> bool:
    v = (os.environ.get(name) or "").strip().lower()
    return default if not v else v in ("1", "true", "yes", "on")


def _int(v) -> Optional[int]:
    try:
        return None if v is None or v == "" else int(float(v))
    except (TypeError, ValueError):
        return None


# ── time helpers ──────────────────────────────────────────────────────────
def utc_offset_min(stop: dict, fetched_at: float) -> int:
    """Metro Vancouver's UTC offset in minutes, read from the feed itself.

    Vercel runs in UTC and tz databases differ between hosts, so trust
    TransLink's own wall clock ("sd") rather than the host's time zone.
    """
    sd = stop.get("sd")
    if isinstance(sd, str) and len(sd) >= 19:
        try:
            local = datetime.strptime(sd[:19], "%Y-%m-%dT%H:%M:%S")
            utc = datetime.fromtimestamp(fetched_at, timezone.utc).replace(tzinfo=None)
            return int(round((local - utc).total_seconds() / 900.0)) * 15
        except ValueError:
            pass
    off = datetime.now().astimezone().utcoffset()
    return int(off.total_seconds() // 60) if off else 0


def clock(epoch: float, offset_min: int) -> str:
    d = datetime.fromtimestamp(epoch, timezone.utc) + timedelta(minutes=offset_min)
    return f"{d.hour}:{d.minute:02d}"


def parse_clock(text, now: float, offset_min: int) -> Optional[dict]:
    """'12:30' / '8:40pm' / '20:40' -> next occurrence.

    Returns {'epoch', 'local', 'day', 'assumed'}. With no am/pm and an hour of
    1-11, the nearest future reading wins ("8:40" at 11:00 -> 20:40 today) and
    'assumed' says so, so the agent tells the user instead of guessing silently.
    """
    m = _CLOCK_RE.match(str(text or "").strip())
    if not m:
        return None
    hour, minute, ap = int(m.group(1)), int(m.group(2) or 0), (m.group(3) or "").lower()
    if hour > 23 or minute > 59 or (ap and not 1 <= hour <= 12):
        return None
    if ap == "p" and hour < 12:
        hour += 12
    elif ap == "a" and hour == 12:
        hour = 0
    local_now = datetime.fromtimestamp(now, timezone.utc) + timedelta(minutes=offset_min)
    base = local_now.replace(second=0, microsecond=0)
    hours = [hour, hour + 12] if (not ap and 1 <= hour <= 11) else [hour]
    candidates = [base.replace(hour=h, minute=minute) for h in hours]
    future = [c for c in candidates if c >= local_now - timedelta(minutes=1)]
    if future:
        target, day = future[0], "today"
    else:
        target, day = candidates[0] + timedelta(days=1), "tomorrow"
    local = f"{target.hour}:{target.minute:02d}"
    assumed = f"{local} {day}" if (len(hours) == 2 or day == "tomorrow") else None
    epoch = int((target - timedelta(minutes=offset_min)).timestamp())
    return {"epoch": epoch, "local": local, "day": day, "assumed": assumed}


# ── feed + cache ──────────────────────────────────────────────────────────
_use_curl = False  # flips on after the first TLS failure, see _get_json


def _get_json(url: str, headers: dict, timeout: float):
    """GET + parse JSON. Falls back to the curl binary when Python's TLS is too old.

    macOS's built-in Python 3.9 ships LibreSSL 2.8 (no TLS 1.3) and TransLink
    only accepts TLS 1.3. curl handles it. On Vercel (Python 3.12, OpenSSL 3)
    the curl path never runs.
    """
    global _use_curl
    if not _use_curl:
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as e:
            if not (isinstance(getattr(e, "reason", None), ssl.SSLError) and shutil.which("curl")):
                raise
            _use_curl = True
    cmd = ["curl", "-sS", "--fail", "-m", str(timeout)]
    for k, v in headers.items():
        cmd += ["-H", f"{k}: {v}"]
    out = subprocess.run(cmd + [url], capture_output=True, timeout=timeout + 1, check=True)
    return json.loads(out.stdout.decode("utf-8"))


def fetch_raw(stop: str, route: str, n: int = FETCH_N) -> list:
    """Raw TransLink JSON. [] means no such stop/route (or service over for today)."""
    headers = {
        "Referer": os.environ.get("TRANSITLINK_REFERER") or "https://www.translink.ca/",
        "User-Agent": "TransitPing/0.1",
        "Accept": "application/json",
    }
    timeout = float(os.environ.get("FEED_TIMEOUT_S") or 4)  # keep replies under 5 s
    try:
        data = _get_json(FEED_URL.format(stop=stop, route=route, n=n), headers, timeout)
    except urllib.error.HTTPError as e:
        raise FeedError(f"TransLink answered HTTP {e.code}") from e
    except (urllib.error.URLError, OSError, ValueError,
            subprocess.SubprocessError) as e:  # timeout, DNS, TLS, bad JSON, curl failure
        raise FeedError(f"TransLink unreachable ({type(e).__name__})") from e
    if not isinstance(data, list):
        raise FeedError("TransLink sent an unexpected payload")
    return data


def cache_path(stop: str, route: str) -> Path:
    return CACHE_DIR / f"{stop}_{route.upper()}.json"


def save_cache(stop: str, route: str, raw: list, captured_at: float) -> Path:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    path = cache_path(stop, route)
    path.write_text(json.dumps({"stop": stop, "route": route.upper(),
                                "captured_at": int(captured_at), "raw": raw}, indent=1))
    return path


def load_cache(stop: str, route: str) -> Optional[dict]:
    try:
        data = json.loads(cache_path(stop, route).read_text())
    except (OSError, ValueError):
        return None
    return data if isinstance(data.get("raw"), list) and data["raw"] else None


# ── normalise ─────────────────────────────────────────────────────────────
def normalise(raw: list, route: str, fetched_at: float, now: float,
              cached: bool = False) -> dict:
    stop = raw[0]
    offset = utc_offset_min(stop, fetched_at)
    trips = []
    for r in stop.get("r") or []:
        for t in r.get("t") or []:
            try:
                ut = int(t["ut"])
            except (KeyError, TypeError, ValueError):
                continue
            secs = ut - now
            if secs < -30:  # already left
                continue
            live = bool(t.get("rt")) and not cached
            trips.append({
                "trip_id": str(t.get("ti") or ""),
                "route": str(r.get("rs") or route),
                "to": str(r.get("dn") or ""),
                "time": clock(ut, offset),
                "epoch": ut,
                "in_min": max(0, int(secs // 60)),
                "live": live,
                "label": "cached" if cached else ("live" if live else "scheduled"),
                "delay_min": int(round(float(t.get("dl") or 0) / 60.0)) if live else 0,
                "cancelled": bool(t.get("cs")),
                "bay": t.get("ba"),
            })
    trips.sort(key=lambda x: x["epoch"])
    return {
        "ok": True,
        "stop": str(stop.get("sc") or ""),
        "stop_name": str(stop.get("sn") or ""),
        "route": route,
        "source": "cache" if cached else "translink",
        "as_of": datetime.fromtimestamp(fetched_at, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "as_of_local": clock(fetched_at, offset),
        "age_min": max(0, int((now - fetched_at) // 60)),
        "utc_offset_min": offset,
        "simulated": False,
        "trips": trips,
    }


# ── plan ──────────────────────────────────────────────────────────────────
def _option(t: dict, now: float, walk: int, ride: Optional[int],
            by: Optional[dict], offset: int) -> dict:
    o = {k: t[k] for k in ("trip_id", "time", "label", "in_min", "delay_min", "bay")}
    o["leave_in_min"] = max(0, int((t["epoch"] - walk * 60 - now) // 60))
    if ride is not None:
        arrive = t["epoch"] + ride * 60
        o["arrive_est"] = clock(arrive, offset)
        if by:
            o["spare_min"] = int((by["epoch"] - arrive) // 60)
    return o


def plan(result: dict, now: float, arrive_by=None, ride_min=None, walk_min=None,
         not_before=None, exclude_trip=None, buffer_min: int = BUFFER_MIN) -> dict:
    """Pick a departure. Pure arithmetic; the model only phrases the result."""
    offset = result["utc_offset_min"]
    walk = max(0, _int(walk_min) or 0)
    ride = _int(ride_min)
    ride = None if ride is None else max(0, ride)
    out = {"recommended": None, "backup": None, "needs": None, "note": "",
           "constraints": {"walk_min": walk, "ride_min": ride, "buffer_min": buffer_min}}

    earliest = now + walk * 60
    if not_before:
        nb = parse_clock(not_before, now, offset)
        if not nb:
            out["needs"] = "not_before"
            out["note"] = f"Could not read the time {not_before!r}; ask the user for HH:MM."
            return out
        out["constraints"]["not_before"] = f"{nb['local']} {nb['day']}"
        earliest = max(earliest, nb["epoch"])

    by = None
    if arrive_by:
        by = parse_clock(arrive_by, now, offset)
        if not by:
            out["needs"] = "arrive_by"
            out["note"] = f"Could not read the time {arrive_by!r}; ask the user for HH:MM."
            return out
        out["constraints"]["arrive_by"] = f"{by['local']} {by['day']}"
        if by["assumed"]:
            out["constraints"]["assumed"] = f"read {arrive_by!r} as {by['assumed']}"
        if ride is None:
            out["needs"] = "ride_min"
            out["note"] = ("Need the ride length (minutes on the bus) to plan an arrival; "
                           "ask the user. The TransLink stop feed has departures only.")
            return out

    usable = [t for t in result["trips"]
              if not t["cancelled"] and t["epoch"] >= earliest
              and t["trip_id"] != (exclude_trip or "")]
    if not usable:
        out["note"] = ("No usable departure in the feed window (cancelled, too soon "
                       "to walk there, or before the not_before time).")
        return out

    if by is None:
        pick = usable[0]
        out["note"] = "Next departure you can make."
    else:
        def arrive(t):
            return t["epoch"] + ride * 60
        on_time = [t for t in usable if arrive(t) <= by["epoch"]]
        comfy = [t for t in on_time if by["epoch"] - arrive(t) >= buffer_min * 60]
        if comfy:
            pick = comfy[-1]
            out["note"] = f"Latest departure that still arrives {buffer_min}+ min early."
        elif on_time:
            pick = on_time[0]
            out["note"] = f"On time, but with less than {buffer_min} min to spare."
        else:
            pick = usable[0]
            out["late"] = True
            out["note"] = "No departure arrives in time; this is the earliest one."
    idx = usable.index(pick)
    out["recommended"] = _option(pick, now, walk, ride, by, offset)
    if idx + 1 < len(usable):
        out["backup"] = _option(usable[idx + 1], now, walk, ride, by, offset)
    if ride is not None:
        out["note"] += " arrive_est = departure + ride_min (an estimate, not a TransLink arrival time)."
    return out


# ── text ──────────────────────────────────────────────────────────────────
def summarise(result: dict) -> str:
    """One plain-text paragraph with every time labelled. For SMS and tool results."""
    if not result.get("ok"):
        return result.get("message", "No data.")
    trips = result["trips"]
    dest = trips[0]["to"] if trips else ""
    head = f"{result['route']}{' to ' + dest if dest else ''} at {result['stop_name']} (stop {result['stop']})"
    bits = []
    for t in trips[:3]:
        if t["cancelled"]:
            bits.append(f"{t['time']} CANCELLED" + (" (SIMULATED)" if t.get("simulated") else ""))
        else:
            late = f", {t['delay_min']} min late" if t["delay_min"] > 0 else ""
            bits.append(f"{t['time']} in {t['in_min']} min [{t['label']}{late}]")
    body = "; ".join(bits) if bits else "no upcoming departures listed"
    if result["source"] == "cache":
        src = (f"Source: cached TransLink timetable captured {result['as_of_local']} "
               f"({result['age_min']} min old). Live feed unreachable, so nothing here is live.")
    else:
        src = f"Source: TransLink, as of {result['as_of_local']}."
    text = f"{head}: {body}. {src}"
    p = result.get("plan") or {}
    rec = p.get("recommended")
    if rec:
        line = f" Plan: take the {rec['time']} [{rec['label']}], leave in {rec['leave_in_min']} min"
        if "arrive_est" in rec:
            line += f", arrive about {rec['arrive_est']}"
        if "spare_min" in rec:
            s = rec["spare_min"]
            line += f" ({s} min spare)" if s >= 0 else f" ({-s} min late)"
        text += line + "."
    elif p.get("needs"):
        text += f" Needs: {p['needs']}."
    if result.get("simulated"):
        text = "[SIMULATED for demo] " + text
    return text


def _simulate(result: dict) -> None:
    """DEMO ONLY (?simulate=1): cancel the next departure. Always labelled."""
    for t in result["trips"]:
        if not t["cancelled"]:
            t["cancelled"] = True
            t["simulated"] = True
            break
    result["simulated"] = True
    result["simulated_note"] = "SIMULATED disruption for the demo - not real TransLink data."


def _fail(code: str, message: str) -> dict:
    return {"ok": False, "error": code, "message": message, "summary": message}


# ── the one entry point ───────────────────────────────────────────────────
def get_departures(stop, route, n: int = 6, *, arrive_by=None, ride_min=None,
                   walk_min=None, not_before=None, exclude_trip=None,
                   simulate: bool = False, allow_cache: Optional[bool] = None,
                   now: Optional[float] = None) -> dict:
    """Used by the API endpoint, the agent's tool loop and the watcher."""
    stop = str(stop or "").strip()
    route = str(route or "").strip().upper()
    if not _STOP_RE.match(stop):
        return _fail("bad_stop", f"Stop numbers are 5 digits, printed on the bus-stop sign (got {stop!r}).")
    if not _ROUTE_RE.match(route):
        return _fail("bad_route", f"Route should look like R1, 99 or 25 (got {route!r}).")
    now = time.time() if now is None else now
    if allow_cache is None:
        allow_cache = _flag("OFFLINE_FALLBACK", True)
    try:
        raw = fetch_raw(stop, route)
        if not raw:
            return _fail("not_found", f"TransLink lists no route {route} departures at stop {stop}. "
                                      "The stop number or route may be wrong, or service has ended for today.")
        result = normalise(raw, route, fetched_at=now, now=now)
    except FeedError as e:
        cached = load_cache(stop, route) if allow_cache else None
        if not cached:
            return _fail("feed_down", f"{e}, and there is no cached copy for stop {stop} route {route}.")
        result = normalise(cached["raw"], route, fetched_at=float(cached["captured_at"]),
                           now=now, cached=True)
        result["fallback_reason"] = str(e)
    if simulate:
        _simulate(result)
    result["plan"] = plan(result, now, arrive_by=arrive_by, ride_min=ride_min,
                          walk_min=walk_min, not_before=not_before, exclude_trip=exclude_trip)
    result["trips"] = result["trips"][:max(1, min(_int(n) or 6, FETCH_N))]
    result["summary"] = summarise(result)
    return result


if __name__ == "__main__":  # python3 -m agent.tools.translink 60654 R1 [arrive_by ride_min]
    import sys
    a = sys.argv[1:] + [None] * 4
    print(json.dumps(get_departures(a[0] or "60654", a[1] or "R1", arrive_by=a[2], ride_min=a[3]),
                     indent=1, ensure_ascii=False))
