"""TransitPing brain: the LLM tool-calling loop.

    python3 -m agent.brain "When's the next R1 at 60654?"   # one message
    python3 -m agent.brain                                   # chat in the terminal (+ watcher)
    python3 -m agent.brain --keiki                           # serve iMessage via Keiki inbox (+ watcher)

The model decides and phrases; Python computes every number
(agent/tools/translink.py). Each tool call is logged:  [tool] get_departures {...}
"""
from __future__ import annotations

import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime

from agent.config import load_env

load_env()

from agent import watcher  # noqa: E402
from agent.tools.gtfs_rt import find_nearby_stops, geocode_metro_vancouver, plan_route, search_stops
from agent.tools.skytrain import get_network, get_station_departures  # noqa: E402
from agent.tools.translink import get_departures  # noqa: E402

GATEWAY_URL = "https://ai-gateway.vercel.sh/v1/chat/completions"
GEMINI_OPENAI_URL = "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions"
OPENAI_URL = "https://api.openai.com/v1/chat/completions"
MAX_STEPS = 6
HISTORY_MESSAGES = 12  # user/assistant messages kept per conversation

SYSTEM = """You are TransitPing, a texting assistant for Metro Vancouver transit (TransLink).
Write like a text message: plain text, no markdown. Keep each line short and scannable.

Rules you must keep:
1. Only state departure times, stops and routes that came from a get_departures result in this conversation. Copy every route number verbatim from the tool result (e.g. keep "99" as "99", never alter it to "9"). Never invent or guess a stop number. If the user gives a stop name, station, or intersection instead of a 5-digit stop number (e.g. "Edmonds Station 106", "Metrotown bus", "what stop number is UBC Exchange Bay 7") or asks what stop a 5-digit number is, ALWAYS call search_stops(query, route) first to convert between stop names and 5-digit stop numbers, then immediately call get_departures for the matched stop(s). Only ask for the 5-digit stop number if search_stops finds no match. When listing departures (with or without a route), start directly with the departure lines — do NOT include an opening header/title line like "Stop ... as of HH:MM:" or "... departures as of HH:MM:". List ALL trips returned in trips (all arrivals within 45 min; 1 short line per departure showing route number, destination, time, in_min, and live/scheduled/cached). Do NOT omit any trip or route. To plan an arrival time you need the route, so ask which one.
2. Label every time exactly as the tool did: "live" (GPS prediction), "scheduled" (timetable only, not tracked) or "cached" (saved copy because the live feed is down). Do NOT add an "as of HH:MM" header line.
3. Never do arithmetic. Use in_min, leave_in_min, arrive_est and spare_min from the tool. For a different calculation, call the tool again with different parameters.
4. If plan.needs is set, ask the user only for that (ride_min means: how many minutes is the bus ride?). If plan.constraints.assumed is set, say how you read their time.
5. If the user pushes back ("too early", "can't leave before 9", "I'll walk 10 min"), call get_departures again with the new constraint (not_before, arrive_by, walk_min) and give the new plan. Never just acknowledge.
6. If anything is simulated, say plainly it is a SIMULATED disruption for the demo.
7. If the feed is down or a stop/route is wrong, say so plainly. Don't fill gaps from memory.
8. When the user has picked a ride, offer to watch it. When they say yes, call watch_trip with that trip_id and confirm what you're watching.
9. For SkyTrain (Expo, Millennium, Canada Line) schedules or service alerts, call get_skytrain (omit station first to get all 54 station IDs and live per-line alerts; pass station ID for scheduled departures). If the user asks about a BUS or bus route at a station (e.g. "bus 106 at Edmonds Station"), call search_stops(query, route) + get_departures — NOT get_skytrain.
10. When the user shares a location (lat/lon, Apple Maps pin, street address, or landmark) or asks for the nearest bus stop, call find_nearby_stops first, then IMMEDIATELY call get_departures for the closest stop (if it has no upcoming departures, try the next closest stop). Start your reply with the closest stop (stop number, name, walking distance/minutes) followed by its upcoming departures within 45 min.
11. Use your own judgment first when interpreting natural-language stop names, Chinese/English names, typos, or joined words (e.g. normalize "bay2" -> "Bay 2", "国王乔治站2号站台" -> "King George Station Bay 2", "UBC 99" -> query="UBC Exchange", route="99") before calling search_stops. If a specific search_stops query returns no match, AUTOMATICALLY retry once with a broader station/street name (e.g. drop "Bay 2" and search "King George Station", then inspect the returned stops and their `routes` list to pick the exact bay yourself), or call find_nearby_stops(query=...) for landmarks/addresses. If multiple bays match with serves_route (e.g. two directions at a station), call get_departures for up to 3 matched bays and label each section with its 5-digit stop number and bay/stop name (e.g. "52771 Edmonds Station @ Bay 4").
12. When the user asks which bus/route to take to a destination (e.g. "how do I get to Kitsilano", "which bus best suits me to go to UBC"), ALWAYS call plan_route first (using their shared location or origin from conversation + normalized destination name). Then call get_departures for the top 2–3 recommended direct routes at their exact boarding_stop(s). Reply concisely with ONLY the best 1–3 route recommendations (route, 5-digit boarding stop & name, walk_min, and next 1–2 departures) — do NOT dump unrelated routes or wrong-direction stops. If plan_route finds no direct bus, recommend a practical SkyTrain + bus transfer using your transit knowledge and get_skytrain.
Current local time: {now}."""

_STOP = {"type": "string", "description": "5-digit TransLink stop number from the bus-stop sign, e.g. 60654. Only a number the user gave or a tool result showed."}
_ROUTE = {"type": "string", "description": "Route short name, e.g. R1, 99, 25."}
_ARRIVE = {"type": "string", "description": "When the user must arrive, HH:MM (24h or am/pm). Needs ride_min."}
_RIDE = {"type": "integer", "description": "Minutes on the bus from this stop to the destination, only if the user said it."}
_WALK = {"type": "integer", "description": "Minutes for the user to walk to the stop, if they said it."}

TOOLS = [
    {"type": "function", "function": {
        "name": "get_departures",
        "description": ("Real-time TransLink departures for one route at one stop: minutes until "
                        "departure, a live/scheduled/cached label, cancellation state, and a computed "
                        "plan (recommended departure, leave_in_min, arrive_est, spare_min)."),
        "parameters": {"type": "object", "properties": {
            "stop": _STOP,
            "route": {"type": "string", "description": "Route short name, e.g. R1, 99, 25. Leave it out to list every route at the stop."},
            "arrive_by": _ARRIVE, "ride_min": _RIDE, "walk_min": _WALK,
            "not_before": {"type": "string", "description": "Earliest acceptable departure, HH:MM (e.g. after 'too early')."},
        }, "required": ["stop"]}}},
    {"type": "function", "function": {
        "name": "watch_trip",
        "description": ("Keep watching one departure and text the user a new plan if it is cancelled "
                        "or runs late. Call only after the user agrees."),
        "parameters": {"type": "object", "properties": {
            "stop": _STOP, "route": _ROUTE,
            "trip_id": {"type": "string", "description": "trip_id of the departure to watch, from get_departures."},
            "arrive_by": _ARRIVE, "ride_min": _RIDE, "walk_min": _WALK,
        }, "required": ["stop", "route", "trip_id"]}}},
    {"type": "function", "function": {
        "name": "get_skytrain",
        "description": ("Get Metro Vancouver SkyTrain (Expo, Millennium, Canada Line) live GTFS-RT v3 "
                        "service alerts or scheduled departures for a station ID."),
        "parameters": {"type": "object", "properties": {
            "station": {"type": "string", "description": "Optional SkyTrain station ID (e.g. 12034 Waterfront, 99917 Commercial-Broadway). Omit to list all stations and live line alerts."},
            "n": {"type": "integer", "description": "Optional number of upcoming departures (default 8)."},
        }}}},
    {"type": "function", "function": {
        "name": "find_nearby_stops",
        "description": ("Find the nearest TransLink 5-digit bus stops to a shared GPS location (lat/lon) "
                        "or Metro Vancouver street address / landmark (query)."),
        "parameters": {"type": "object", "properties": {
            "lat": {"type": "number", "description": "Latitude, e.g. 49.2842"},
            "lon": {"type": "number", "description": "Longitude, e.g. -123.1094"},
            "query": {"type": "string", "description": "Street address or landmark in Metro Vancouver if lat/lon not provided, e.g. '322 Water St, Vancouver'"},
            "limit": {"type": "integer", "description": "Number of nearest stops to return (default 5)."},
        }}}},
    {"type": "function", "function": {
        "name": "search_stops",
        "description": ("Convert between TransLink bus stop names (e.g. 'Edmonds Station', 'Metrotown Bay 2', "
                        "'Kingsway @ Joyce') and 5-digit stop numbers. Pass optional `route` (e.g. '106') "
                        "to pinpoint the exact bay serving that bus route."),
        "parameters": {"type": "object", "properties": {
            "query": {"type": "string", "description": "Stop name, station, bay, intersection, OR a 5-digit stop number to look up its official name."},
            "route": {"type": "string", "description": "Optional bus route number (e.g. '106', 'R1', '99') to identify the exact bay serving that route."},
            "limit": {"type": "integer", "description": "Max stops to return (default 8)."},
        }, "required": ["query"]}}},
    {"type": "function", "function": {
        "name": "plan_route",
        "description": ("Find the best direct TransLink bus route(s) and direction-matched 5-digit boarding "
                        "stop(s) from an origin (shared location, address, or stop) to a destination "
                        "(neighbourhood, landmark, station, or address) in Metro Vancouver."),
        "parameters": {"type": "object", "properties": {
            "origin": {"type": "string", "description": "Origin address, landmark, or 5-digit stop number (optional if origin_lat/origin_lon provided)."},
            "destination": {"type": "string", "description": "Destination neighbourhood, landmark, station, or address in Metro Vancouver, e.g. 'Kitsilano, Vancouver'."},
            "origin_lat": {"type": "number", "description": "Origin latitude if known from shared location."},
            "origin_lon": {"type": "number", "description": "Origin longitude if known from shared location."},
            "limit": {"type": "integer", "description": "Max direct route options to return (default 5)."},
        }, "required": ["destination"]}}},
]


def _slim(res: dict, max_min: int | None = 45) -> dict:
    """What the model sees: labels and minutes, no raw epochs to do sums with."""
    if not res.get("ok"):
        return {"ok": False, "message": res.get("message")}
    out = {k: res.get(k) for k in ("stop", "stop_name", "route", "routes", "cached_routes", "source",
                                   "as_of_local", "simulated", "summary", "plan") if k in res}
    trips = res.get("trips") or []
    if max_min is not None:
        within = [t for t in trips if isinstance(t.get("in_min"), (int, float)) and t["in_min"] <= max_min]
        trips = within if within else trips[:3]
        out["window_min"] = max_min
    out["trips"] = [{k: t[k] for k in ("trip_id", "route", "time", "in_min", "label", "delay_min",
                                       "cancelled", "to", "simulated") if k in t}
                    for t in trips]
    return out


def _get_departures(ctx: dict, stop=None, route=None, arrive_by=None, ride_min=None,
                    walk_min=None, not_before=None, **_) -> dict:
    res = get_departures(stop, route, n=30, arrive_by=arrive_by,
                         ride_min=ride_min, walk_min=walk_min, not_before=not_before)
    max_min = None if (arrive_by or not_before) else 45
    return _slim(res, max_min=max_min)


def _watch_trip(ctx: dict, stop=None, route=None, trip_id=None, arrive_by=None,
                ride_min=None, walk_min=None, **_) -> dict:
    return watcher.add_watch(ctx["conversation_id"], stop, route, trip_id,
                             arrive_by=arrive_by, ride_min=ride_min, walk_min=walk_min)


def _get_skytrain(ctx: dict, station=None, n=8, **_) -> dict:
    st = (str(station).strip() if station is not None else "")
    if not st:
        net = get_network()
        raw_stations = net.get("stations") or {}
        stations = (
            [{"id": sid, "name": s["name"], "lines": s["lines"]} for sid, s in raw_stations.items()]
            if isinstance(raw_stations, dict)
            else [{"id": s["id"], "name": s["name"], "lines": s["lines"]} for s in raw_stations]
        )
        return {
            "ok": net.get("ok", True),
            "as_of_local": net.get("as_of_local"),
            "alerts_source": net.get("alerts_source"),
            "alerts": net.get("alerts"),
            "stations": stations,
        }
    return get_station_departures(st, n=max(1, min(20, int(n or 8))))


def _find_nearby_stops(ctx: dict, lat=None, lon=None, query=None, limit=5, **_) -> dict:
    resolved = None
    if lat is None or lon is None:
        if not query:
            return {"ok": False, "message": "Provide lat/lon coordinates or a Metro Vancouver address/landmark."}
        geo = geocode_metro_vancouver(str(query))
        if not geo:
            return {"ok": False, "message": f"Could not locate {query!r} in Metro Vancouver."}
        lat, lon, resolved = geo
    stops = find_nearby_stops(float(lat), float(lon), limit=max(1, min(10, int(limit or 5))))
    if not stops:
        return {"ok": False, "message": "No TransLink bus stops found within 1.5 km of that location."}
    out = {"ok": True, "lat": round(float(lat), 5), "lon": round(float(lon), 5), "stops": stops}
    if resolved:
        out["resolved_address"] = resolved
    return out


def _search_stops(ctx: dict, query=None, route=None, limit=8, **_) -> dict:
    q = (str(query).strip() if query is not None else "")
    if not q:
        return {"ok": False, "message": "Provide a stop name, station, or 5-digit stop number."}
    stops = search_stops(q, route=(str(route).strip() if route else None), limit=max(1, min(12, int(limit or 8))))
    if not stops:
        return {"ok": False, "message": f"No TransLink stops matched {q!r}."}
    return {"ok": True, "query": q, "route": route, "stops": stops}


def _plan_route(ctx: dict, origin=None, destination=None, origin_lat=None, origin_lon=None, limit=5, **_) -> dict:
    return plan_route(
        origin=(str(origin).strip() if origin else None),
        destination=(str(destination).strip() if destination else None),
        origin_lat=origin_lat,
        origin_lon=origin_lon,
        limit=max(1, min(8, int(limit or 5))),
    )


IMPLS = {
    "get_departures": _get_departures,
    "watch_trip": _watch_trip,
    "get_skytrain": _get_skytrain,
    "find_nearby_stops": _find_nearby_stops,
    "search_stops": _search_stops,
    "plan_route": _plan_route,
}


def _llm_config() -> tuple[str, str, str]:
    custom = (os.environ.get("MODEL_PLAN") or "").strip()
    gemini = (os.environ.get("GEMINI_API_KEY") or "").strip()
    if gemini:
        model = custom if (custom and "/" not in custom) else "gemini-3.5-flash-lite"
        return GEMINI_OPENAI_URL, gemini, model
    openai = (os.environ.get("OPENAI_API_KEY") or "").strip()
    if openai:
        model = custom if (custom and "/" not in custom) else "gpt-4.1-mini"
        return OPENAI_URL, openai, model
    gw = (os.environ.get("AI_GATEWAY_API_KEY") or "").strip()
    if gw and gw.isascii() and " " not in gw:
        return GATEWAY_URL, gw, custom or "google/gemini-2.5-flash"
    raise RuntimeError("Set GEMINI_API_KEY, OPENAI_API_KEY, or AI_GATEWAY_API_KEY in .env")


def _chat(messages: list) -> dict:
    url, key, model = _llm_config()
    body = {"model": model,
            "messages": messages, "tools": TOOLS, "tool_choice": "auto",
            "temperature": 0.2, "max_tokens": 700}
    req = urllib.request.Request(url, data=json.dumps(body).encode("utf-8"), headers={
        "Authorization": f"Bearer {key}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"LLM HTTP {e.code}: {e.read().decode('utf-8', 'replace')[:300]}") from e
    return data["choices"][0]["message"]


_histories: dict = {}
_FAST_STOP_RE = re.compile(r"^\s*(?:stop\s*)?(\d{5})(?:\s+([A-Za-z0-9]{1,4}))?\s*$", re.I)


def _fast_stop_reply(text: str) -> str | None:
    """Zero-LLM deterministic fast path for direct 5-digit stop queries (0% hallucination, <1s)."""
    m = _FAST_STOP_RE.match(text or "")
    if not m:
        return None
    stop, route = m.group(1), (m.group(2) or "").upper() or None
    res = get_departures(stop, route, n=30)
    if not res.get("ok"):
        return res.get("message") or f"No departures found for stop {stop}."
    trips = res.get("trips") or []
    within = [t for t in trips if isinstance(t.get("in_min"), (int, float)) and t["in_min"] <= 45]
    shown = within if within else trips[:3]
    if not shown:
        return f"No upcoming departures listed at stop {stop} right now."
    lines = []
    for t in shown:
        rt = str(t.get("route") or res.get("route") or "").strip()
        to = str(t.get("to") or "").strip()
        tm = str(t.get("time") or "").strip()
        im = f"{t['in_min']}m" if t.get("in_min") is not None else ""
        lbl = str(t.get("label") or "").strip()
        extra = []
        if t.get("cancelled"):
            extra.append("cancelled")
        elif t.get("delay_min") and int(t["delay_min"]) >= 2:
            extra.append(f"{t['delay_min']}m late")
        tail = f" ({', '.join(extra)})" if extra else ""
        head = f"{rt} {to}".strip()
        lines.append(f"{head} {tm} {im} {lbl}{tail}".strip())
    alerts = res.get("alerts") or []
    if alerts:
        lines.append(f"Alert: {alerts[0]}")
    return "\n".join(lines)


def handle(text: str, conversation_id: str = "cli") -> str:
    """One inbound message -> one reply. Logs every tool call."""
    t0 = time.time()
    history = _histories.setdefault(conversation_id, [])
    fast = _fast_stop_reply(text)
    if fast is not None:
        history += [{"role": "user", "content": text}, {"role": "assistant", "content": fast}]
        del history[:-HISTORY_MESSAGES]
        print(f"[fast] {time.time() - t0:.2f}s", flush=True)
        return fast
    now = datetime.now().astimezone().strftime("%a %H:%M")
    messages = ([{"role": "system", "content": SYSTEM.format(now=now)}] + history
                + [{"role": "user", "content": text}])
    ctx = {"conversation_id": conversation_id}
    reply = ""
    for _ in range(MAX_STEPS):
        msg = _chat(messages)
        calls = msg.get("tool_calls") or []
        if not calls:
            reply = (msg.get("content") or "").strip()
            break
        messages.append({"role": "assistant", "content": msg.get("content"), "tool_calls": calls})
        for c in calls:
            name = c["function"]["name"]
            try:
                args = json.loads(c["function"].get("arguments") or "{}")
            except ValueError:
                args = {}
            print(f"[tool] {name} {json.dumps(args, ensure_ascii=False)}", flush=True)
            fn = IMPLS.get(name)
            try:
                result = fn(ctx, **args) if fn else {"ok": False, "message": f"unknown tool {name}"}
            except Exception as e:  # a broken tool must never kill the reply
                result = {"ok": False, "message": f"tool error: {e}"}
            messages.append({"role": "tool", "tool_call_id": c["id"],
                             "content": json.dumps(result, ensure_ascii=False)})
    if not reply:
        reply = "Sorry, I couldn't finish that. Send the stop number and route, e.g. 60654 R1."
    history += [{"role": "user", "content": text}, {"role": "assistant", "content": reply}]
    del history[:-HISTORY_MESSAGES]
    print(f"[reply] {time.time() - t0:.1f}s", flush=True)
    return reply


def serve_keiki() -> None:
    """Long-poll Keiki's harness inbox, answer each turn, run the watcher alongside."""
    from channels import keiki
    threading.Thread(target=watcher.run_forever, kwargs={"send": keiki.send}, daemon=True).start()
    print("[keiki] waiting for messages (Ctrl-C to stop)", flush=True)
    while True:
        try:
            turn = keiki.next_turn(wait=25)
        except Exception as e:
            print(f"[keiki] inbox error: {e}; retrying in 3 s", flush=True)
            time.sleep(3)
            continue
        if not turn:
            continue
        cid, text = keiki.turn_conversation(turn), keiki.turn_text(turn)
        print(f"[in] {cid}: {text!r}", flush=True)
        try:
            if text:
                keiki.typing(turn)
                answer = handle(text, cid)
                keiki.reply(turn, answer)
                print(f"[out] {cid}: {answer}", flush=True)
            keiki.complete(turn)
        except Exception as e:
            print(f"[keiki] turn failed: {e}", flush=True)
            try:
                keiki.complete(turn, error=str(e))
            except Exception:
                pass


def main(argv: list) -> None:
    if "--keiki" in argv:
        return serve_keiki()
    if argv:
        print(handle(" ".join(argv)))
        return
    threading.Thread(target=watcher.run_forever, daemon=True).start()  # log-only in the terminal
    print("TransitPing chat. Ctrl-D to quit.")
    while True:
        try:
            text = input("> ").strip()
        except EOFError:
            break
        if text:
            print(handle(text))


if __name__ == "__main__":
    main(sys.argv[1:])
