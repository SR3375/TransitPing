"""Save real TransLink responses to data/cache/ for the offline fallback.

    python3 scripts/capture_cache.py 60654:R1 [more stop:route pairs]

Run it again on the afternoon of the demo and commit data/cache/:
querySize=40 covers roughly the next 7 hours of departures.
"""
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from agent.tools.translink import FeedError, clock, fetch_raw, save_cache, utc_offset_min  # noqa: E402

for pair in sys.argv[1:] or ["60654:R1"]:
    stop, route = pair.split(":")
    now = time.time()
    try:
        raw = fetch_raw(stop, route.upper(), n=40)
    except FeedError as e:
        print(f"{pair}: FAILED {e}")
        continue
    if not raw:
        print(f"{pair}: TransLink returned [] (wrong stop/route?) - not saved")
        continue
    path = save_cache(stop, route, raw, now)
    trips = [t for r in raw[0].get("r", []) for t in r.get("t", [])]
    off = utc_offset_min(raw[0], now)
    span = f"{clock(trips[0]['ut'], off)}-{clock(trips[-1]['ut'], off)}" if trips else "no trips"
    print(f"{pair}: {raw[0].get('sn')} - {len(trips)} departures {span} -> {path.relative_to(ROOT)}")
