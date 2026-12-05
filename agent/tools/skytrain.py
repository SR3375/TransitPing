"""TransLink SkyTrain scheduled departures (static GTFS) + live GTFS-RT v3 alerts.

Stdlib only. Static SkyTrain schedules (Expo, Millennium, Canada Lines) are
pre-compiled into data/skytrain_schedule.json.gz (~55 KB) from TransLink's
official google_transit.zip, and live service alerts are fetched from
TransLink's official GTFS-RT v3 gtfsalerts feed.

    python3 -m agent.tools.skytrain --refresh     # rebuild data/skytrain_schedule.json.gz
    python3 -m agent.tools.skytrain               # print network + live alerts summary
    python3 -m agent.tools.skytrain 12034         # next scheduled departures at Waterfront
"""
from __future__ import annotations

import csv
import gzip
import io
import json
import os
import sys
import threading
import time
import zipfile
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional
from zoneinfo import ZoneInfo

from agent.tools import gtfs_rt

VANCOUVER_TZ = ZoneInfo("America/Vancouver")
DATA_DIR = Path(__file__).resolve().parents[2] / "data"
SCHEDULE_PATH = DATA_DIR / "skytrain_schedule.json.gz"

# Official TransLink GTFS route_ids and colors for the 3 SkyTrain lines.
SKYTRAIN_LINES = {
    "expo": {
        "id": "expo",
        "name": "Expo Line",
        "route_id": "30053",
        "color": "#0060a9",
        "text_color": "#ffffff",
    },
    "millennium": {
        "id": "millennium",
        "name": "Millennium Line",
        "route_id": "30052",
        "color": "#ffcd00",
        "text_color": "#111827",
    },
    "canada": {
        "id": "canada",
        "name": "Canada Line",
        "route_id": "13686",
        "color": "#009ac8",
        "text_color": "#ffffff",
    },
}
ROUTE_ID_TO_LINE = {v["route_id"]: k for k, v in SKYTRAIN_LINES.items()}
LINE_KEYWORDS = {
    "expo": ("expo line", "expo "),
    "millennium": ("millennium line", "millennium "),
    "canada": ("canada line",),
}

_lock = threading.Lock()
_sched_cache: Optional[dict] = None


def _clean_headsign(line: str, headsign: str) -> str:
    """Turn 'Expo Line To King George' into 'King George'."""
    s = (headsign or "").strip()
    low = s.lower()
    marker = " to "
    idx = low.find(marker)
    if idx != -1:
        return s[idx + len(marker):].strip()
    return s or SKYTRAIN_LINES[line]["name"]


def build_schedule_from_zip(zip_bytes: bytes) -> dict:
    """Extract all 3 SkyTrain lines' stations, branches, and wk/sat/sun schedules."""
    zf = zipfile.ZipFile(io.BytesIO(zip_bytes))

    stops: dict[str, dict] = {}
    with zf.open("stops.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            stops[row["stop_id"]] = row

    cal_rows: dict[str, dict] = {}
    with zf.open("calendar.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            cal_rows[row["service_id"]] = row

    cal_dates_by_sid: dict[str, list[list[str]]] = defaultdict(list)
    with zf.open("calendar_dates.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            cal_dates_by_sid[row["service_id"]].append([row["date"], row["exception_type"]])

    trips: dict[str, tuple[str, str, str]] = {}
    used_services: set[str] = set()
    with zf.open("trips.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            line = ROUTE_ID_TO_LINE.get(row.get("route_id", ""))
            sid = row.get("service_id", "")
            if line and sid:
                trips[row["trip_id"]] = (line, sid, _clean_headsign(line, row.get("trip_headsign", "")))
                used_services.add(sid)

    # Compact calendar metadata for only SkyTrain service_ids.
    calendar_out: dict[str, dict] = {}
    for sid in sorted(used_services):
        c = cal_rows.get(sid)
        if c:
            days = [int(c.get(d) == "1") for d in ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")]
            calendar_out[sid] = {
                "days": days,
                "start": c.get("start_date", ""),
                "end": c.get("end_date", ""),
            }
    cal_dates_out = {sid: cal_dates_by_sid[sid] for sid in sorted(used_services) if sid in cal_dates_by_sid}

    # Group stop_times by trip so we can skip the final arrival stop of each trip.
    trip_stops: dict[str, list[tuple[int, str, int]]] = defaultdict(list)
    with zf.open("stop_times.txt") as f:
        for row in csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig")):
            tid = row["trip_id"]
            if tid not in trips:
                continue
            st = stops.get(row["stop_id"])
            if not st:
                continue
            pid = st.get("parent_station") or row["stop_id"]
            parts = row["departure_time"].split(":")
            if len(parts) < 2:
                continue
            mins = int(parts[0]) * 60 + int(parts[1])
            trip_stops[tid].append((int(row["stop_sequence"]), pid, mins))

    stations: dict[str, dict] = {}
    sched: dict[str, dict[str, dict[str, set[int]]]] = defaultdict(
        lambda: defaultdict(lambda: defaultdict(set))
    )
    # Track longest sequence per (line, destination) for line topology.
    longest_seq: dict[tuple[str, str], list[str]] = {}

    for tid, seq in trip_stops.items():
        seq.sort(key=lambda x: x[0])
        line, sid, dest = trips[tid]
        pids = [pid for _, pid, _ in seq]

        key = (line, dest)
        if key not in longest_seq or len(pids) > len(longest_seq[key]):
            longest_seq[key] = pids

        for idx, (_, pid, mins) in enumerate(seq):
            if pid not in stations:
                p = stops.get(pid, {})
                raw_name = (p.get("stop_name") or pid).split(" @")[0]
                name = raw_name.replace(" Station", "").strip()
                stations[pid] = {
                    "id": pid,
                    "name": name,
                    "lat": round(float(p.get("stop_lat") or 0), 5),
                    "lon": round(float(p.get("stop_lon") or 0), 5),
                    "lines": set(),
                }
            stations[pid]["lines"].add(line)
            # Only record boardable departures (skip final terminus arrival).
            if idx < len(seq) - 1:
                sched[pid][sid][f"{line}|{dest}"].add(mins)

    # Canonical branches for drawing the network map.
    def _pick(line: str, dest: str) -> list[str]:
        return longest_seq.get((line, dest), [])

    branches = {
        "expo": [
            _pick("expo", "King George"),
            _pick("expo", "Production Way-University"),
        ],
        "millennium": [
            _pick("millennium", "Lafarge Lake-Douglas"),
        ],
        "canada": [
            _pick("canada", "Richmond-Brighouse"),
            _pick("canada", "YVR-Airport"),
        ],
    }

    station_out = {}
    for pid, m in stations.items():
        lines_sorted = sorted(m["lines"])
        station_out[pid] = {
            "id": pid,
            "name": m["name"],
            "lat": m["lat"],
            "lon": m["lon"],
            "lines": lines_sorted,
            "transfer": len(lines_sorted) > 1 or pid in _branch_junctions(branches),
        }

    sched_out = {
        pid: {
            dt: {k: sorted(v) for k, v in d.items()}
            for dt, d in dts.items()
        }
        for pid, dts in sched.items()
    }

    return {
        "built_at": datetime.now(VANCOUVER_TZ).strftime("%Y-%m-%d"),
        "lines": SKYTRAIN_LINES,
        "branches": branches,
        "stations": station_out,
        "calendar": calendar_out,
        "calendar_dates": cal_dates_out,
        "sched": sched_out,
    }


def _branch_junctions(branches: dict[str, list[list[str]]]) -> set[str]:
    """Identify branch split stations (e.g. Columbia, Bridgeport)."""
    junctions: set[str] = set()
    for line_branches in branches.values():
        if len(line_branches) < 2:
            continue
        b0, b1 = line_branches[0], line_branches[1]
        last_common = None
        for a, b in zip(b0, b1):
            if a == b:
                last_common = a
            else:
                break
        if last_common:
            junctions.add(last_common)
    return junctions


def refresh_schedule(zip_path: Optional[str] = None) -> dict:
    """Rebuild data/skytrain_schedule.json.gz from local zip or TransLink static GTFS."""
    if zip_path and os.path.exists(zip_path):
        with open(zip_path, "rb") as f:
            raw = f.read()
    else:
        raw = gtfs_rt._http_get_bytes(gtfs_rt.STATIC_ZIP_URL, timeout=30.0)
    data = build_schedule_from_zip(raw)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with gzip.open(SCHEDULE_PATH, "wt", encoding="utf-8", compresslevel=9) as f:
        json.dump(data, f, separators=(",", ":"))
    global _sched_cache
    with _lock:
        _sched_cache = data
    return data


def load_schedule() -> dict:
    global _sched_cache
    with _lock:
        if _sched_cache is not None:
            return _sched_cache
    with gzip.open(SCHEDULE_PATH, "rt", encoding="utf-8") as f:
        data = json.load(f)
    with _lock:
        _sched_cache = data
    return data


def fetch_skytrain_alerts(api_key: Optional[str] = None, timeout: float = 8.0) -> tuple[dict[str, list[str]], str]:
    """Fetch live GTFS-RT v3 service alerts grouped by SkyTrain line."""
    key = (api_key if api_key is not None else os.environ.get("TRANSLINK_API_KEY", "")).strip()
    empty = {k: [] for k in SKYTRAIN_LINES}
    if not key:
        return empty, "no_api_key"
    try:
        al_bytes = gtfs_rt._fetch_feed_bytes(gtfs_rt.ALERTS_URL, key, gtfs_rt.ALERTS_TTL_S, timeout)
    except Exception:
        return empty, "unavailable"

    by_line: dict[str, list[str]] = {k: [] for k in SKYTRAIN_LINES}
    seen: dict[str, set[str]] = {k: set() for k in SKYTRAIN_LINES}
    now_ts = time.time()

    for fn, wt, val in gtfs_rt._decode_fields(al_bytes):
        if fn != 2 or wt != 2:
            continue
        for efn, ewt, eval_ in gtfs_rt._decode_fields(val):
            if efn != 5 or ewt != 2:
                continue
            rids: set[str] = set()
            periods: list[tuple[Optional[int], Optional[int]]] = []
            hdr = ""
            desc = ""
            for afn, awt, aval in gtfs_rt._decode_fields(eval_):
                if afn == 1 and awt == 2:
                    st = en = None
                    for pfn, pwt, pval in gtfs_rt._decode_fields(aval):
                        if pfn == 1 and pwt == 0:
                            st = pval
                        elif pfn == 2 and pwt == 0:
                            en = pval
                    periods.append((st, en))
                elif afn == 5 and awt == 2:
                    for ifn, iwt, ival in gtfs_rt._decode_fields(aval):
                        if ifn == 2 and iwt == 2:
                            rids.add(gtfs_rt._as_str(ival))
                elif afn == 10 and awt == 2:
                    hdr = gtfs_rt._translated_text(aval)
                elif afn == 11 and awt == 2:
                    desc = gtfs_rt._translated_text(aval)
            if periods and not any((s is None or s <= now_ts) and (e is None or now_ts <= e) for s, e in periods):
                continue
            text = (hdr or desc).strip()
            if not text:
                continue
            low = text.lower()
            matched_lines: set[str] = set()
            for rid in rids:
                if rid in ROUTE_ID_TO_LINE:
                    matched_lines.add(ROUTE_ID_TO_LINE[rid])
            if not matched_lines:
                for line_id, kws in LINE_KEYWORDS.items():
                    if any(kw in low for kw in kws):
                        matched_lines.add(line_id)
                if not matched_lines and "skytrain" in low:
                    matched_lines.update(("expo", "millennium"))
            for line_id in matched_lines:
                if text not in seen[line_id]:
                    seen[line_id].add(text)
                    by_line[line_id].append(text)

    return by_line, "gtfs-rt-v3"


def _active_services_for(dt: datetime, data: dict) -> tuple[list[str], str]:
    """Return (active service_ids, human day label) honoring GTFS calendar + calendar_dates."""
    ymd = dt.strftime("%Y%m%d")
    wd = dt.weekday()
    cal = data.get("calendar") or {}
    cal_dates = data.get("calendar_dates") or {}

    active: set[str] = set()
    for sid, info in cal.items():
        if info["start"] <= ymd <= info["end"] and info["days"][wd]:
            active.add(sid)
    for sid, exc_list in cal_dates.items():
        for d, etype in exc_list:
            if d == ymd:
                if etype == "1":
                    active.add(sid)
                elif etype == "2":
                    active.discard(sid)

    # Fallback if date is past the GTFS schedule end_date: match weekday/sat/sun by day-of-week.
    if not active:
        for sid, info in cal.items():
            if info["days"][wd]:
                active.add(sid)

    if wd == 5:
        label = "Saturday"
    elif wd == 6:
        label = "Sunday"
    elif "3" in active and "1" not in active:
        label = "Holiday / Sunday"
    else:
        label = "Weekday"
    return sorted(active), label


def _fmt_gtfs_min(mins: int) -> str:
    m = mins % 1440
    return f"{m // 60:02d}:{m % 60:02d}"


def get_network(api_key: Optional[str] = None) -> dict:
    """Return full SkyTrain map topology + live per-line GTFS-RT v3 alerts."""
    data = load_schedule()
    now = datetime.now(VANCOUVER_TZ)
    alerts, alerts_source = fetch_skytrain_alerts(api_key=api_key)
    return {
        "ok": True,
        "as_of_local": now.strftime("%H:%M"),
        "schedule_built_at": data.get("built_at"),
        "lines": data["lines"],
        "branches": data["branches"],
        "stations": data["stations"],
        "alerts": alerts,
        "alerts_source": alerts_source,
    }


def get_station_departures(
    station_id: str,
    n: int = 12,
    api_key: Optional[str] = None,
    now: Optional[datetime] = None,
) -> dict:
    """Return next N scheduled departures for a SkyTrain station + live line alerts."""
    data = load_schedule()
    sid = str(station_id).strip()
    station = data["stations"].get(sid)
    if not station:
        return {"ok": False, "error": "unknown_station", "message": f"Unknown SkyTrain station: {sid}"}

    now_local = now or datetime.now(VANCOUVER_TZ)
    now_min = now_local.hour * 60 + now_local.minute
    today_sids, day_label = _active_services_for(now_local, data)
    prev_sids, _ = _active_services_for(now_local - timedelta(days=1), data)
    next_sids, _ = _active_services_for(now_local + timedelta(days=1), data)

    st_sched = data["sched"].get(sid, {})
    candidates: list[tuple[int, str, str, str]] = []  # (in_min, hh:mm, line, dest)

    # 1. Early-morning (00:00-02:30) check yesterday's post-midnight (24:xx / 25:xx) trips.
    if now_min < 180:
        for svc in prev_sids:
            for key, mins_list in st_sched.get(svc, {}).items():
                line, dest = key.split("|", 1)
                for m in mins_list:
                    if m >= 1440:
                        diff = (m - 1440) - now_min
                        if 0 <= diff <= 180:
                            candidates.append((diff, _fmt_gtfs_min(m), line, dest))

    # 2. Today's upcoming departures across all active services (including calendar_dates exceptions).
    for svc in today_sids:
        for key, mins_list in st_sched.get(svc, {}).items():
            line, dest = key.split("|", 1)
            for m in mins_list:
                diff = m - now_min
                if diff >= 0:
                    candidates.append((diff, _fmt_gtfs_min(m), line, dest))

    # 3. Late-night wrap into tomorrow's first trains.
    if len(candidates) < n:
        for svc in next_sids:
            for key, mins_list in st_sched.get(svc, {}).items():
                line, dest = key.split("|", 1)
                for m in mins_list[:int(n)]:
                    diff = (m + 1440) - now_min
                    if diff >= 0:
                        candidates.append((diff, _fmt_gtfs_min(m), line, dest))

    candidates.sort(key=lambda x: (x[0], x[2], x[3]))
    # Deduplicate identical (in_min, line, dest) entries.
    trips = []
    seen_trip = set()
    for diff, hhmm, line, dest in candidates:
        tk = (diff, line, dest)
        if tk in seen_trip:
            continue
        seen_trip.add(tk)
        lm = SKYTRAIN_LINES[line]
        trips.append({
            "line": line,
            "line_name": lm["name"],
            "color": lm["color"],
            "text_color": lm["text_color"],
            "to": dest,
            "time": hhmm,
            "in_min": diff,
            "live": False,
            "label": "scheduled",
        })
        if len(trips) >= int(n):
            break

    all_alerts, alerts_source = fetch_skytrain_alerts(api_key=api_key)
    station_name_low = station["name"].lower()
    station_alerts = []
    other_line_alerts = []
    seen_alert = set()
    for line_id in station["lines"]:
        for txt in all_alerts.get(line_id, []):
            if txt in seen_alert:
                continue
            seen_alert.add(txt)
            entry = {"line": line_id, "line_name": SKYTRAIN_LINES[line_id]["name"], "text": txt}
            if station_name_low in txt.lower():
                station_alerts.append(entry)
            else:
                other_line_alerts.append(entry)

    return {
        "ok": True,
        "station": station,
        "day_type": day_label,
        "as_of_local": now_local.strftime("%H:%M"),
        "source": "static-gtfs",
        "trips": trips,
        "alerts": station_alerts + other_line_alerts,
        "alerts_source": alerts_source,
    }


if __name__ == "__main__":
    from agent.config import load_env
    load_env()
    if "--refresh" in sys.argv:
        zp = "/tmp/google_transit.zip" if os.path.exists("/tmp/google_transit.zip") else None
        d = refresh_schedule(zip_path=zp)
        print(f"Wrote {SCHEDULE_PATH} ({SCHEDULE_PATH.stat().st_size:,} bytes): {len(d['stations'])} stations")
    elif len(sys.argv) > 1:
        print(json.dumps(get_station_departures(sys.argv[1]), indent=2, ensure_ascii=False))
    else:
        net = get_network()
        print(f"Stations: {len(net['stations'])} | Alerts source: {net['alerts_source']}")
        for lid, al in net["alerts"].items():
            print(f"  {lid}: {len(al)} alerts")
