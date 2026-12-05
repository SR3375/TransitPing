# TransitPing

Text a goal, get a real-time TransLink plan, and get pinged if the ride breaks.
Built in one day at the BIOS SPHERE Agent Building Competition (Dec 5 2026).

```
iMessage ──▶ Keiki (channel) ──▶ agent/brain.py (LLM + tools loop)
                                    ├─▶ agent/tools/translink.py  (data + all arithmetic)
                                    └─▶ channels/keiki.py         (send)
browser  ──▶ web/index.html ──▶ /api/transit (Vercel function)
```

| Path | What it does |
|---|---|
| `api/transit.py` | Vercel function. `GET /api/transit?stop=60654&route=R1`; also takes Keiki's webhook-tool `POST {"input": {...}}` |
| `agent/tools/translink.py` | Fetch (official GTFS-RT v3), normalise, label, plan. Every number is computed here, never by the model |
| `agent/tools/gtfs_rt.py` | Stdlib-only GTFS-RT v3 protobuf client (`gtfsrealtime` + `gtfsalerts`) and static GTFS stop/route index |
| `web/index.html` | Status board: next departures, live/scheduled/cached badge, `as_of`, watcher log |
| `data/cache/` | Real captured responses, used when the live feed fails (labelled `cached`) |
| `dev_server.py` | Local stand-in for Vercel (board + API on one port) |
| `scripts/capture_cache.py` | Refresh `data/cache/` before the demo |

## Run locally

Stdlib only, so the macOS system `python3` works.

```bash
cp .env.example .env               # then fill in TRANSLINK_API_KEY (and agent keys)
python3 dev_server.py              # http://localhost:3000
python3 -m agent.tools.translink 60654        # every route at the stop
python3 -m agent.tools.translink 60654 R1     # one route + plan
python3 -m agent.tools.gtfs_rt --refresh-index   # refresh data/gtfs_index.json.gz
python3 scripts/capture_cache.py 60654        # cache every route at the stop
```

## Agent: brain + Keiki + watcher

Keys go in `.env`: `AI_GATEWAY_API_KEY` (Vercel AI Gateway), `KEIKI_API_KEY`
(watcher pushes) and `KEIKI_HARNESS_KEY` (Keiki agent → Setup → Connect your
agent → Pull → Create key).

```bash
python3 -m agent.brain "When is the next R1 at 60654?"   # one message; logs [tool] lines
python3 -m agent.brain                                     # terminal chat + watcher (log only)
python3 -m agent.brain --keiki                             # iMessage via Keiki inbox + watcher pushes
SIMULATE_DELAY=1 POLL_SECONDS=20 python3 -m agent.brain --keiki   # demo: fake cancel, labelled SIMULATED
```

The watcher re-checks a watched departure every `POLL_SECONDS` and texts a new
plan when it is cancelled or a live prediction runs `DELAY_THRESHOLD_MIN`+ late.
Its log (`tmp/watcher.log`) shows on the board when served by `dev_server.py`.
Keiki's plan-less shared line allows 5 inbound + 5 outbound messages per agent
in total, so rehearse pushes sparingly.

## `/api/transit`

`GET /api/transit?stop=60654` lists the next departures across **every route** at
the stop, soonest first (route and destination on each trip). Add `&route=R1` for
one route plus a computed plan.

| Param | Meaning |
|---|---|
| `stop` | Required. 5-digit stop number (on the sign) |
| `route` | Optional route short name. Without it: all routes at the stop, no plan (ask which route) |
| `arrive_by`, `ride_min` | Plan an arrival: latest departure that still arrives 5+ min early |
| `walk_min` | Minutes to walk to the stop (shifts "leave in") |
| `not_before` | Earliest acceptable departure (for "too early" objections) |
| `n` | Departures to return (default 6) |
| `simulate=1` | Demo only: cancels the next departure, labelled SIMULATED everywhere |

Each trip has `time`, `in_min`, `live`, `label` (`live` / `scheduled` / `cached`),
`delay_min` and `cancelled`; the response carries `as_of`, `source` and a
ready-to-send `summary`. Wrong stops or routes answer `200` with `ok: false` and a
message an agent can relay; only a missing `stop` returns `400`.

Board URL options: `?stop=60654` (all routes), `&route=R1`, `&simulate=1`, and
`&tel=+16045550123` for a QR code that texts the agent.

## Rules the code keeps

- Arithmetic never runs in the model.
- Every time is labelled `live` / `scheduled` / `cached` with `as_of`.
- Ambiguity is surfaced, not guessed (an "8:40" with no am/pm is reported as assumed).
- If TransLink is unreachable, answer from `data/cache/` and say so.
- Simulated disruptions are always labelled as simulated.
