"""Save real TransLink responses to data/cache/ for the offline fallback.

    python3 scripts/capture_cache.py 60654          # every route at the stop
    python3 scripts/capture_cache.py 60654:R1 ...   # one route

Run it again on the afternoon of the demo and commit data/cache/:
querySize=40 covers roughly the next 7 hours of departures.
"""
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from agent.tools.translink import (  # noqa: E402
    FeedError, clock, fetch_raw, fetch_routes, save_cache, utc_offset_min)

for arg in sys.argv[1:] or ["60654"]:
    stop, _, route = arg.partition(":")
    try:
        routes = [route.upper()] if route else fetch_routes(stop)
    except FeedError as e:
        print(f"{stop}: route list FAILED {e}")
        continue
    if not routes:
        print(f"{stop}: TransLink doesn't know this stop - nothing saved")
    for r in routes:
        now = time.time()
        try:
            raw = fetch_raw(stop, r, n=40)
        except FeedError as e:
            print(f"{stop}:{r}: FAILED {e}")
            continue
        if not raw:
            print(f"{stop}:{r}: TransLink returned [] (route doesn't serve this stop?) - not saved")
            continue
        path = save_cache(stop, r, raw, now)
        uts = sorted(int(t["ut"]) for x in raw[0].get("r", []) for t in x.get("t", []) if t.get("ut"))
        off = utc_offset_min(raw[0], now)
        trips = uts
        span = f"{clock(uts[0], off)}-{clock(uts[-1], off)}" if uts else "no trips"
        print(f"{stop}:{r}: {raw[0].get('sn')} - {len(trips)} departures {span} -> {path.relative_to(ROOT)}")
