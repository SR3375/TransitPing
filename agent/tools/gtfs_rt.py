"""Official TransLink GTFS-RT v3 client (stdlib only, no protobuf dependency).

Endpoints (https://developer.translink.ca):
  * TripUpdates:   https://gtfsapi.translink.ca/v3/gtfsrealtime?apikey=<KEY>
  * ServiceAlerts: https://gtfsapi.translink.ca/v3/gtfsalerts?apikey=<KEY>
  * Static GTFS:   https://gtfs-static.translink.ca/gtfs/google_transit.zip

A compact gzipped JSON index (data/gtfs_index.json.gz) maps 5-digit stop_code
to internal stop_id + stop_name, route_short_name to route_id(s), and
(route_id, direction_id) to destination headsign. If missing, it is built
automatically from TransLink's official google_transit.zip.
"""
from __future__ import annotations

import csv
import gzip
import io
import json
import math
import os
import re
import shutil
import ssl
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

RT_URL = "https://gtfsapi.translink.ca/v3/gtfsrealtime"
ALERTS_URL = "https://gtfsapi.translink.ca/v3/gtfsalerts"
STATIC_ZIP_URL = "https://gtfs-static.translink.ca/gtfs/google_transit.zip"

DATA_DIR = Path(__file__).resolve().parents[2] / "data"
INDEX_PATH = DATA_DIR / "gtfs_index.json.gz"
TMP_INDEX_PATH = Path(tempfile.gettempdir()) / "transitping_gtfs_index.json.gz"

VANCOUVER_TZ = ZoneInfo("America/Vancouver")
USER_AGENT = "TransitPing/0.2"

RT_TTL_S = 15.0
ALERTS_TTL_S = 60.0

_BAY_RE = re.compile(r"\bBay\s+(\d+)\b", re.I)

_lock = threading.Lock()
_use_curl = False
_index_cache: Optional[dict] = None
_feed_cache: dict[str, tuple[float, bytes]] = {}


class GtfsError(Exception):
    """Official GTFS-RT v3 feed or static index could not be fetched/parsed."""


# ── minimal protobuf wire-format decoder ──────────────────────────────────
def _read_varint(buf: bytes, i: int) -> tuple[int, int]:
    shift = 0
    val = 0
    n = len(buf)
    while i < n:
        b = buf[i]
        i += 1
        val |= (b & 0x7F) << shift
        if not (b & 0x80):
            return val, i
        shift += 7
        if shift > 70:
            raise GtfsError("Malformed protobuf varint")
    raise GtfsError("Truncated protobuf varint")


def _s32(v: int) -> int:
    """Decode unsigned protobuf varint as signed 32-bit int."""
    if v >= (1 << 63):
        v -= 1 << 64
    elif v >= (1 << 31):
        v -= 1 << 32
    return int(v)


def _decode_fields(buf: bytes) -> list[tuple[int, int, object]]:
    i, n = 0, len(buf)
    out: list[tuple[int, int, object]] = []
    while i < n:
        tag, i = _read_varint(buf, i)
        fnum, wtype = tag >> 3, tag & 7
        if wtype == 0:
            v, i = _read_varint(buf, i)
        elif wtype == 1:
            v, i = buf[i:i + 8], i + 8
        elif wtype == 2:
            ln, i = _read_varint(buf, i)
            v, i = buf[i:i + ln], i + ln
        elif wtype == 5:
            v, i = buf[i:i + 4], i + 4
        else:
            raise GtfsError(f"Unsupported protobuf wire type {wtype}")
        out.append((fnum, wtype, v))
    return out


def _as_str(v: object) -> str:
    return v.decode("utf-8", "replace") if isinstance(v, (bytes, bytearray)) else str(v)


# ── HTTP helper (with TLS 1.3 curl fallback) ──────────────────────────────
def _http_get_bytes(url: str, timeout: float) -> bytes:
    global _use_curl
    headers = {"User-Agent": USER_AGENT, "Accept": "*/*"}
    if not _use_curl:
        req = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except urllib.error.HTTPError as e:
            raise GtfsError(f"TransLink GTFS-RT v3 answered HTTP {e.code}") from None
        except urllib.error.URLError as e:
            if not (isinstance(getattr(e, "reason", None), ssl.SSLError) and shutil.which("curl")):
                raise GtfsError(f"TransLink GTFS-RT v3 unreachable ({type(e).__name__})") from None
            _use_curl = True
        except (OSError, ValueError) as e:
            raise GtfsError(f"TransLink GTFS-RT v3 unreachable ({type(e).__name__})") from None
    cmd = ["curl", "-sS", "--fail", "-m", str(timeout), "-H", f"User-Agent: {USER_AGENT}", url]
    try:
        out = subprocess.run(cmd, capture_output=True, timeout=timeout + 1, check=True)
    except subprocess.SubprocessError as e:
        raise GtfsError(f"TransLink GTFS-RT v3 unreachable ({type(e).__name__})") from None
    return out.stdout


def _fetch_feed_bytes(endpoint_url: str, api_key: str, ttl_s: float, timeout: float) -> bytes:
    now = time.time()
    with _lock:
        hit = _feed_cache.get(endpoint_url)
        if hit and now - hit[0] < ttl_s:
            return hit[1]
    data = _http_get_bytes(f"{endpoint_url}?apikey={api_key}", timeout=timeout)
    with _lock:
        _feed_cache[endpoint_url] = (time.time(), data)
    return data


# ── static GTFS index ─────────────────────────────────────────────────────
def normalize_route_key(route: str) -> str:
    s = str(route or "").strip().upper()
    return s.lstrip("0") or s


def _clean_headsign(hs: str) -> str:
    if "/To " in hs:
        return hs.split("/To ", 1)[1].strip()
    if " To " in hs:
        return hs.split(" To ", 1)[1].strip()
    return hs.strip()


def build_index_from_zip(zip_bytes: bytes) -> dict:
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        stops_rows = csv.DictReader(io.TextIOWrapper(zf.open("stops.txt"), encoding="utf-8-sig"))
        stops = {}
        sid_to_code: dict[str, str] = {}
        for r in stops_rows:
            code = (r.get("stop_code") or "").strip()
            if not code:
                continue
            sid = r["stop_id"].strip()
            sid_to_code[sid] = code
            entry = [sid, r["stop_name"].strip()]
            try:
                entry.extend([round(float(r["stop_lat"]), 5), round(float(r["stop_lon"]), 5)])
            except (KeyError, TypeError, ValueError):
                pass
            stops[code] = entry
        routes_rows = csv.DictReader(io.TextIOWrapper(zf.open("routes.txt"), encoding="utf-8-sig"))
        routes: dict[str, list[str]] = {}
        rid_to_key: dict[str, str] = {}
        for r in routes_rows:
            short = (r.get("route_short_name") or "").strip().upper()
            if not short:
                continue
            key = normalize_route_key(short)
            rid = r["route_id"].strip()
            routes.setdefault(key, []).append(rid)
            rid_to_key[rid] = key
        trips_rows = csv.DictReader(io.TextIOWrapper(zf.open("trips.txt"), encoding="utf-8-sig"))
        headsigns: dict[str, str] = {}
        tid_to_rkey: dict[str, str] = {}
        for t in trips_rows:
            rid = t["route_id"].strip()
            tid = t["trip_id"].strip()
            if rid in rid_to_key:
                tid_to_rkey[tid] = rid_to_key[rid]
            k = f"{rid}:{(t.get('direction_id') or '0').strip()}"
            if k not in headsigns and (t.get("trip_headsign") or "").strip():
                headsigns[k] = _clean_headsign(t["trip_headsign"])
        stop_routes_sets: dict[str, set[str]] = {}
        if "stop_times.txt" in zf.namelist():
            st_reader = csv.reader(io.TextIOWrapper(zf.open("stop_times.txt"), encoding="utf-8-sig"))
            hdr = next(st_reader, None) or []
            try:
                ti_i = hdr.index("trip_id")
                si_i = hdr.index("stop_id")
                for row in st_reader:
                    if len(row) <= max(ti_i, si_i):
                        continue
                    code = sid_to_code.get(row[si_i])
                    if not code:
                        continue
                    rkey = tid_to_rkey.get(row[ti_i])
                    if rkey:
                        stop_routes_sets.setdefault(code, set()).add(rkey)
            except ValueError:
                pass
        stop_routes = {c: sorted(rs) for c, rs in stop_routes_sets.items()}
    return {
        "built_at": int(time.time()),
        "stops": stops,
        "routes": routes,
        "headsigns": headsigns,
        "stop_routes": stop_routes,
    }


def refresh_index(dest: Path = INDEX_PATH, timeout: float = 30.0) -> dict:
    zip_bytes = _http_get_bytes(STATIC_ZIP_URL, timeout=timeout)
    idx = build_index_from_zip(zip_bytes)
    payload = gzip.compress(json.dumps(idx, separators=(",", ":")).encode("utf-8"))
    for target in (dest, TMP_INDEX_PATH):
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
            break
        except OSError:
            continue
    global _index_cache
    with _lock:
        _index_cache = idx
    return idx


def load_index() -> dict:
    global _index_cache
    with _lock:
        if _index_cache is not None:
            return _index_cache
    for path in (INDEX_PATH, TMP_INDEX_PATH):
        if path.exists():
            try:
                idx = json.loads(gzip.decompress(path.read_bytes()).decode("utf-8"))
                with _lock:
                    _index_cache = idx
                return idx
            except (OSError, ValueError):
                continue
    return refresh_index()


# ── GTFS-RT v3 parsing ────────────────────────────────────────────────────
def _parse_stop_time_event(buf: bytes) -> tuple[Optional[int], int]:
    delay = 0
    epoch: Optional[int] = None
    for f, _, v in _decode_fields(buf):
        if f == 1 and isinstance(v, int):
            delay = _s32(v)
        elif f == 2 and isinstance(v, int):
            epoch = v
    return epoch, delay


def _parse_trip_updates(pb_bytes: bytes, stop_id: str, route_ids: set[str],
                        headsigns: dict[str, str], bay: Optional[int]) -> tuple[float, list[dict]]:
    feed_ts = time.time()
    trips: list[dict] = []
    for f, _, v in _decode_fields(pb_bytes):
        if f == 1 and isinstance(v, (bytes, bytearray)):
            for hf, _, hv in _decode_fields(v):
                if hf == 3 and isinstance(hv, int):
                    feed_ts = float(hv)
        elif f == 2 and isinstance(v, (bytes, bytearray)):
            tu_bytes = None
            for ef, _, ev in _decode_fields(v):
                if ef == 3 and isinstance(ev, (bytes, bytearray)):
                    tu_bytes = ev
                    break
            if not tu_bytes:
                continue
            trip_id = ""
            route_id = ""
            direction_id = "0"
            trip_sched_rel = 0
            stus: list[bytes] = []
            for tuf, _, tuv in _decode_fields(tu_bytes):
                if tuf == 1 and isinstance(tuv, (bytes, bytearray)):
                    for tf, _, tv in _decode_fields(tuv):
                        if tf == 1:
                            trip_id = _as_str(tv)
                        elif tf == 4 and isinstance(tv, int):
                            trip_sched_rel = tv
                        elif tf == 5:
                            route_id = _as_str(tv)
                        elif tf == 6 and isinstance(tv, int):
                            direction_id = str(tv)
                elif tuf == 2 and isinstance(tuv, (bytes, bytearray)):
                    stus.append(tuv)
            if route_id not in route_ids:
                continue
            for stu in stus:
                stu_stop_id = ""
                dep_epoch: Optional[int] = None
                dep_delay = 0
                arr_epoch: Optional[int] = None
                arr_delay = 0
                stu_sched_rel = 0
                for sf, _, sv in _decode_fields(stu):
                    if sf == 4:
                        stu_stop_id = _as_str(sv)
                    elif sf == 2 and isinstance(sv, (bytes, bytearray)):
                        arr_epoch, arr_delay = _parse_stop_time_event(sv)
                    elif sf == 3 and isinstance(sv, (bytes, bytearray)):
                        dep_epoch, dep_delay = _parse_stop_time_event(sv)
                    elif sf == 5 and isinstance(sv, int):
                        stu_sched_rel = sv
                if stu_stop_id != stop_id:
                    continue
                epoch = dep_epoch if dep_epoch is not None else arr_epoch
                delay = dep_delay if dep_epoch is not None else arr_delay
                if epoch is None:
                    continue
                cancelled = (trip_sched_rel == 3) or (stu_sched_rel == 1)
                dt_local = datetime.fromtimestamp(epoch, timezone.utc).astimezone(VANCOUVER_TZ)
                trips.append({
                    "ti": trip_id,
                    "dt": f"{dt_local.hour}:{dt_local.minute:02d}",
                    "ut": int(epoch),
                    "dl": int(delay),
                    "rt": True,
                    "cs": cancelled,
                    "ba": bay,
                    "_dn": headsigns.get(f"{route_id}:{direction_id}", ""),
                })
    trips.sort(key=lambda x: x["ut"])
    return feed_ts, trips


def _translated_text(buf: bytes) -> str:
    for f, _, v in _decode_fields(buf):
        if f == 1 and isinstance(v, (bytes, bytearray)):
            for tf, _, tv in _decode_fields(v):
                if tf == 1:
                    return _as_str(tv).strip()
    return ""


def _parse_alerts(pb_bytes: bytes, stop_id: str, route_ids: set[str], now: float) -> list[str]:
    alerts: list[str] = []
    seen: set[str] = set()
    for f, _, v in _decode_fields(pb_bytes):
        if f != 2 or not isinstance(v, (bytes, bytearray)):
            continue
        alert_bytes = None
        for ef, _, ev in _decode_fields(v):
            if ef == 5 and isinstance(ev, (bytes, bytearray)):
                alert_bytes = ev
                break
        if not alert_bytes:
            continue
        periods: list[tuple[int, int]] = []
        matched = False
        header = ""
        for af, _, av in _decode_fields(alert_bytes):
            if af == 1 and isinstance(av, (bytes, bytearray)):
                start, end = 0, 0
                for pf, _, pv in _decode_fields(av):
                    if pf == 1 and isinstance(pv, int):
                        start = pv
                    elif pf == 2 and isinstance(pv, int):
                        end = pv
                periods.append((start, end))
            elif af == 5 and isinstance(av, (bytes, bytearray)):
                ie_route, ie_stop = "", ""
                for ief, _, iev in _decode_fields(av):
                    if ief == 2:
                        ie_route = _as_str(iev)
                    elif ief == 5:
                        ie_stop = _as_str(iev)
                if (ie_stop and ie_stop == stop_id) or (ie_route and ie_route in route_ids):
                    matched = True
            elif af == 10 and isinstance(av, (bytes, bytearray)):
                header = _translated_text(av)
        if not matched or not header or header in seen:
            continue
        if periods and not any((s == 0 or now >= s) and (e == 0 or now <= e) for s, e in periods):
            continue
        seen.add(header)
        alerts.append(header)
        if len(alerts) >= 5:
            break
    return alerts


def fetch_gtfs_rt(stop_code: str, route_short: str, api_key: str,
                  timeout: float = 8.0) -> tuple[list, float, list[str]]:
    """Return (raw_stop_list, feed_timestamp, alerts) in translink.normalise() shape."""
    idx = load_index()
    stop_info = idx["stops"].get(stop_code)
    route_ids = set(idx["routes"].get(normalize_route_key(route_short), []))
    if not stop_info or not route_ids:
        return [], time.time(), []

    stop_id, stop_name = stop_info[0], stop_info[1]
    bay_m = _BAY_RE.search(stop_name)
    bay = int(bay_m.group(1)) if bay_m else None

    rt_bytes = _fetch_feed_bytes(RT_URL, api_key, RT_TTL_S, timeout=timeout)
    feed_ts, trips = _parse_trip_updates(rt_bytes, stop_id, route_ids, idx["headsigns"], bay)

    alerts: list[str] = []
    try:
        al_bytes = _fetch_feed_bytes(ALERTS_URL, api_key, ALERTS_TTL_S, timeout=timeout)
        alerts = _parse_alerts(al_bytes, stop_id, route_ids, now=time.time())
    except GtfsError:
        pass  # alerts are best-effort; never block departures

    if not trips:
        return [], feed_ts, alerts

    dest = trips[0].pop("_dn", "")
    for t in trips[1:]:
        t.pop("_dn", None)

    sd = datetime.fromtimestamp(feed_ts, timezone.utc).astimezone(VANCOUVER_TZ).strftime("%Y-%m-%dT%H:%M:%S")
    raw = [{
        "sc": stop_code,
        "sn": stop_name,
        "sd": sd,
        "r": [{
            "rs": route_short.upper(),
            "dn": dest,
            "t": trips,
        }],
    }]
    return raw, feed_ts, alerts


def fetch_gtfs_rt_routes(stop_code: str, api_key: str, timeout: float = 8.0) -> list[str]:
    """Return sorted route short names with active GTFS-RT v3 departures at stop_code."""
    idx = load_index()
    stop_info = idx["stops"].get(stop_code)
    if not stop_info:
        return []
    stop_id = stop_info[0]
    rid_to_short: dict[str, str] = {}
    for short, rids in idx["routes"].items():
        for rid in rids:
            rid_to_short[rid] = short

    rt_bytes = _fetch_feed_bytes(RT_URL, api_key, RT_TTL_S, timeout=timeout)
    found: set[str] = set()
    for f, _, v in _decode_fields(rt_bytes):
        if f != 2 or not isinstance(v, (bytes, bytearray)):
            continue
        tu_bytes = None
        for ef, _, ev in _decode_fields(v):
            if ef == 3 and isinstance(ev, (bytes, bytearray)):
                tu_bytes = ev
                break
        if not tu_bytes:
            continue
        route_id = ""
        hits_stop = False
        for tuf, _, tuv in _decode_fields(tu_bytes):
            if tuf == 1 and isinstance(tuv, (bytes, bytearray)):
                for tf, _, tv in _decode_fields(tuv):
                    if tf == 5:
                        route_id = _as_str(tv)
                        break
            elif tuf == 2 and isinstance(tuv, (bytes, bytearray)):
                for sf, _, sv in _decode_fields(tuv):
                    if sf == 4 and _as_str(sv) == stop_id:
                        hits_stop = True
                        break
            if hits_stop and route_id:
                break
        if hits_stop and route_id in rid_to_short:
            found.add(rid_to_short[route_id])
    return sorted(found)


def _haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def geocode_metro_vancouver(query: str, timeout: float = 4.0) -> Optional[tuple[float, float, str]]:
    """Geocode a street address or landmark in Metro Vancouver via OpenStreetMap Nominatim."""
    q = (query or "").strip()
    if not q:
        return None
    params = urllib.parse.urlencode({
        "q": q if ("bc" in q.lower() or "vancouver" in q.lower() or "surrey" in q.lower() or "burnaby" in q.lower() or "richmond" in q.lower()) else f"{q}, Metro Vancouver, BC, Canada",
        "format": "json",
        "limit": 1,
        "viewbox": "-123.35,49.45,-122.40,49.00",
        "bounded": 1,
    })
    req = urllib.request.Request(
        f"https://nominatim.openstreetmap.org/search?{params}",
        headers={"User-Agent": "TransitPing/1.0 (https://transitping.vercel.app)"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            items = json.loads(resp.read().decode("utf-8"))
        if not isinstance(items, list) or not items:
            return None
        top = items[0]
        return float(top["lat"]), float(top["lon"]), str(top.get("display_name") or q)
    except Exception:
        return None


def find_nearby_stops(lat: float, lon: float, limit: int = 5, max_m: int = 1500) -> list[dict]:
    """Return nearest 5-digit TransLink bus stops sorted by walking distance."""
    idx = load_index()
    scored = []
    for code, info in idx["stops"].items():
        if len(info) < 4 or not code.isdigit() or len(code) != 5:
            continue
        slat, slon = info[2], info[3]
        # Fast bounding-box pre-filter (~2 km)
        if abs(slat - lat) > 0.02 or abs(slon - lon) > 0.03:
            continue
        dist = _haversine_m(lat, lon, slat, slon)
        if dist <= max_m:
            scored.append((dist, code, info[1], slat, slon))
    scored.sort(key=lambda x: x[0])
    return [
        {
            "stop": code,
            "name": name,
            "distance_m": int(round(dist)),
            "walk_min": max(1, int(round(dist / 80.0))),
            "lat": slat,
            "lon": slon,
        }
        for dist, code, name, slat, slon in scored[:max(1, min(limit, 10))]
    ]


_SEARCH_NOISE = {"bus", "buses", "stop", "stops", "the", "at", "in", "of", "for", "near", "translink", "time", "times", "and"}
_ABBREV = {
    "street": "st", "avenue": "ave", "road": "rd", "boulevard": "blvd",
    "drive": "dr", "highway": "hwy", "stn": "station",
    "west": "w", "east": "e", "north": "n", "south": "s",
}


def _tokenize_stop_query(q: str) -> tuple[list[str], list[str]]:
    """Split query into tokens, separating letter-digit joins (e.g. bay2 -> bay, 2) and normalizing abbreviations."""
    s = re.sub(r"([a-zA-Z])(\d)", r"\1 \2", q.lower())
    s = re.sub(r"(\d)([a-zA-Z])", r"\1 \2", s)
    raw = [t for t in re.findall(r"[a-z0-9]+", s) if t]
    tokens = [_ABBREV.get(t, t) for t in raw if t not in _SEARCH_NOISE]
    if not tokens:
        tokens = [_ABBREV.get(t, t) for t in raw]
    return raw, tokens


def _match_route_in_rt(stop_ids: set[str], route: str, api_key: str, timeout: float = 5.0) -> set[str]:
    """Return subset of stop_ids currently served by route in live GTFS-RT v3."""
    if not stop_ids or not route or not api_key:
        return set()
    idx = load_index()
    rkey = normalize_route_key(route)
    route_ids = set(idx["routes"].get(rkey) or [])
    if not route_ids:
        return set()
    try:
        rt_bytes = _fetch_feed_bytes(RT_URL, api_key, RT_TTL_S, timeout=timeout)
    except Exception:
        return set()
    matched: set[str] = set()
    for f, _, v in _decode_fields(rt_bytes):
        if f != 2 or not isinstance(v, (bytes, bytearray)):
            continue
        tu_bytes = None
        for ef, _, ev in _decode_fields(v):
            if ef == 3 and isinstance(ev, (bytes, bytearray)):
                tu_bytes = ev
                break
        if not tu_bytes:
            continue
        route_id = ""
        stus: list[bytes] = []
        for tuf, _, tuv in _decode_fields(tu_bytes):
            if tuf == 1 and isinstance(tuv, (bytes, bytearray)):
                for tf, _, tv in _decode_fields(tuv):
                    if tf == 5:
                        route_id = _as_str(tv)
                        break
            elif tuf == 2 and isinstance(tuv, (bytes, bytearray)):
                stus.append(tuv)
        if route_id not in route_ids:
            continue
        for stu in stus:
            for sf, _, sv in _decode_fields(stu):
                if sf == 4:
                    sid = _as_str(sv)
                    if sid in stop_ids:
                        matched.add(sid)
                    break
    return matched


def search_stops(query: str, route: Optional[str] = None, limit: int = 8) -> list[dict]:
    """Bidirectional lookup between 5-digit TransLink stop numbers and stop names.

    Supports letter-digit splitting (bay2 -> bay 2), abbreviation normalization,
    instant static route-to-bay lookup, partial-match candidates, and landmark geocoding fallback.
    """
    q = (query or "").strip()
    if not q:
        return []
    idx = load_index()
    stop_routes = idx.get("stop_routes") or {}

    # Direct 5-digit stop code lookup (stop number -> stop name + routes)
    m_code = re.fullmatch(r"(?:stop\s*)?(\d{5})", q, re.I)
    if m_code:
        code = m_code.group(1)
        info = idx["stops"].get(code)
        if not info:
            return []
        item: dict = {"stop": code, "name": info[1]}
        if len(info) >= 4:
            item["lat"], item["lon"] = info[2], info[3]
        if code in stop_routes:
            item["routes"] = stop_routes[code]
        return [item]

    q_low = q.lower()
    raw_tokens, tokens = _tokenize_stop_query(q)
    if not tokens:
        return []

    rkey = normalize_route_key(route) if route else ""
    wants_platform = "platform" in raw_tokens or "skytrain" in raw_tokens

    exact_scored = []
    partial_scored = []
    for code, info in idx["stops"].items():
        if not code.isdigit() or len(code) != 5:
            continue
        name = info[1]
        nlow = name.lower()
        # Match tokens as substrings (with word-boundary bonus for short tokens like '2' or 'w')
        hits = 0
        boundary_bonus = 0
        for t in tokens:
            if len(t) == 1:
                if re.search(rf"(?<![a-z0-9]){re.escape(t)}(?![a-z0-9])", nlow):
                    hits += 1
                    boundary_bonus += 15
            elif t in nlow:
                hits += 1
                if re.search(rf"(?<![a-z0-9]){re.escape(t)}(?![a-z0-9])", nlow):
                    boundary_bonus += 10
        if hits == 0:
            continue
        score = hits * 100 + boundary_bonus
        if q_low in nlow:
            score += 60
        if nlow.startswith(tokens[0]):
            score += 20
        if "unload only" in nlow:
            score -= 80
        if not wants_platform and "platform" in nlow:
            score -= 70
        if "@ bay" in nlow:
            score += 15
        if rkey and code in stop_routes and rkey in stop_routes[code]:
            score += 250
        entry = (-score, name, code, info)
        if hits == len(tokens):
            exact_scored.append(entry)
        elif hits >= max(1, len(tokens) - 1):
            partial_scored.append(entry)

    scored = exact_scored if exact_scored else partial_scored
    scored.sort(key=lambda x: (x[0], x[1]))
    candidates = scored[:20]

    # If no name match, fall back to Metro Vancouver geocoding -> nearby stops
    if not candidates:
        geo = geocode_metro_vancouver(q)
        if geo:
            glat, glon, _ = geo
            nearby = find_nearby_stops(glat, glon, limit=10, max_m=1000)
            if rkey and stop_routes:
                filtered = [s for s in nearby if rkey in (stop_routes.get(s["stop"]) or [])]
                if filtered:
                    nearby = filtered
            out = []
            for s in nearby[:max(1, min(limit, 10))]:
                item = dict(s)
                if s["stop"] in stop_routes:
                    item["routes"] = stop_routes[s["stop"]]
                if rkey and rkey in (stop_routes.get(s["stop"]) or []):
                    item["serves_route"] = rkey
                out.append(item)
            return out
        return []

    matched_codes: set[str] = set()
    if rkey:
        if stop_routes:
            matched_codes = {code for _, _, code, _ in candidates if rkey in (stop_routes.get(code) or [])}
        else:
            # Legacy fallback when static stop_routes isn't present
            sid_to_code = {info[0]: code for _, _, code, info in candidates}
            api_key = (os.environ.get("TRANSLINK_API_KEY") or "").strip()
            for sid in _match_route_in_rt(set(sid_to_code.keys()), rkey, api_key):
                matched_codes.add(sid_to_code[sid])
        if matched_codes:
            candidates = [c for c in candidates if c[2] in matched_codes]

    results = []
    for _, name, code, info in candidates[:max(1, min(limit, 12))]:
        item = {"stop": code, "name": name}
        if len(info) >= 4:
            item["lat"], item["lon"] = info[2], info[3]
        if code in stop_routes:
            item["routes"] = stop_routes[code]
        if rkey and code in matched_codes:
            item["serves_route"] = rkey
        results.append(item)
    return results


def _resolve_point(query: Optional[str], lat: Optional[float], lon: Optional[float]) -> Optional[tuple[float, float, str]]:
    if lat is not None and lon is not None:
        return float(lat), float(lon), query or f"{float(lat):.5f},{float(lon):.5f}"
    q = (query or "").strip()
    if not q:
        return None
    idx = load_index()
    m_code = re.fullmatch(r"(?:stop\s*)?(\d{5})", q, re.I)
    if m_code and m_code.group(1) in idx["stops"]:
        info = idx["stops"][m_code.group(1)]
        if len(info) >= 4:
            return float(info[2]), float(info[3]), f"{m_code.group(1)} {info[1]}"
    geo = geocode_metro_vancouver(q)
    if geo:
        return geo
    # Fallback: match against known station/stop names
    hits = search_stops(q, limit=1)
    if hits and "lat" in hits[0] and "lon" in hits[0]:
        return float(hits[0]["lat"]), float(hits[0]["lon"]), hits[0]["name"]
    return None


def _direction_penalty(stop_name: str, dlat: float, dlon: float) -> float:
    """Penalize stops explicitly facing the opposite direction of travel."""
    nlow = stop_name.lower()
    pen = 0.0
    if "unload only" in nlow:
        pen += 5000.0
    if abs(dlon) > 0.004:
        if dlon < 0:  # heading West
            if "eastbound" in nlow or nlow.startswith("eb "):
                pen += 1200.0
            elif "westbound" in nlow or nlow.startswith("wb "):
                pen -= 150.0
        else:  # heading East
            if "westbound" in nlow or nlow.startswith("wb "):
                pen += 1200.0
            elif "eastbound" in nlow or nlow.startswith("eb "):
                pen -= 150.0
    if abs(dlat) > 0.004:
        if dlat > 0:  # heading North
            if "southbound" in nlow or nlow.startswith("sb "):
                pen += 1200.0
            elif "northbound" in nlow or nlow.startswith("nb "):
                pen -= 150.0
        else:  # heading South
            if "northbound" in nlow or nlow.startswith("nb "):
                pen += 1200.0
            elif "southbound" in nlow or nlow.startswith("sb "):
                pen -= 150.0
    return pen


def plan_route(
    origin: Optional[str] = None,
    destination: Optional[str] = None,
    origin_lat: Optional[float] = None,
    origin_lon: Optional[float] = None,
    dest_lat: Optional[float] = None,
    dest_lon: Optional[float] = None,
    limit: int = 5,
) -> dict:
    """Find direct TransLink bus routes connecting an origin to a destination with direction-matched boarding stops."""
    o_pt = _resolve_point(origin, origin_lat, origin_lon)
    if not o_pt:
        return {"ok": False, "message": f"Could not locate origin {origin!r} in Metro Vancouver."}
    d_pt = _resolve_point(destination, dest_lat, dest_lon)
    if not d_pt:
        return {"ok": False, "message": f"Could not locate destination {destination!r} in Metro Vancouver."}

    olat, olon, o_label = o_pt
    dlat_p, dlon_p, d_label = d_pt
    dlat = dlat_p - olat
    dlon = dlon_p - olon

    idx = load_index()
    stop_routes = idx.get("stop_routes") or {}

    origin_by_route: dict[str, list[tuple[float, float, str, str]]] = {}
    dest_by_route: dict[str, list[tuple[float, str, str]]] = {}

    for code, info in idx["stops"].items():
        if len(info) < 4 or not code.isdigit() or len(code) != 5:
            continue
        rts = stop_routes.get(code)
        if not rts:
            continue
        slat, slon = info[2], info[3]
        name = info[1]
        if abs(slat - olat) <= 0.01 and abs(slon - olon) <= 0.015:
            od = _haversine_m(olat, olon, slat, slon)
            if od <= 750:
                pen = _direction_penalty(name, dlat, dlon)
                for r in rts:
                    origin_by_route.setdefault(r, []).append((od + pen, od, code, name))
        if abs(slat - dlat_p) <= 0.015 and abs(slon - dlon_p) <= 0.022:
            dd = _haversine_m(dlat_p, dlon_p, slat, slon)
            if dd <= 1200:
                for r in rts:
                    dest_by_route.setdefault(r, []).append((dd, code, name))

    shared = set(origin_by_route.keys()) & set(dest_by_route.keys())
    options = []
    for r in shared:
        o_best = min(origin_by_route[r], key=lambda x: x[0])
        d_best = min(dest_by_route[r], key=lambda x: x[0])
        # Skip night-only routes if daytime alternatives exist via soft penalty
        night_pen = 600.0 if r.startswith("N") else 0.0
        rank_score = o_best[0] + 0.35 * d_best[0] + night_pen
        options.append((
            rank_score,
            {
                "route": r,
                "boarding_stop": o_best[2],
                "boarding_stop_name": o_best[3],
                "walk_min": max(1, int(round(o_best[1] / 80.0))),
                "distance_m": int(round(o_best[1])),
                "alighting_stop": d_best[1],
                "alighting_stop_name": d_best[2],
                "dest_walk_min": max(1, int(round(d_best[0] / 80.0))),
            },
        ))

    options.sort(key=lambda x: x[0])
    top = [o for _, o in options[:max(1, min(limit, 8))]]
    heading_ew = "west" if dlon < -0.004 else ("east" if dlon > 0.004 else "")
    heading_ns = "north" if dlat > 0.004 else ("south" if dlat < -0.004 else "")
    heading = "-".join(h for h in (heading_ns, heading_ew) if h) or "nearby"

    return {
        "ok": True,
        "origin": o_label,
        "destination": d_label,
        "travel_direction": heading,
        "direct_routes": top,
        "nearest_origin_stops": find_nearby_stops(olat, olon, limit=4) if not top else [],
    }


if __name__ == "__main__":
    import sys
    if "--refresh-index" in sys.argv:
        idx = refresh_index()
        print(f"Refreshed {INDEX_PATH}: {len(idx['stops'])} stops, {len(idx['routes'])} routes")
