"""
Raids and invasions re-sent by Golbat are counted once.

Sends through /webhook, one POST per step (Golbat's order):
  raid A    no RSVPs, then RSVPs, then RSVPs cleared (battle start)  -> 1
  raid B    first seen already carrying RSVPs                        -> 1
  invasion  unconfirmed (character 4), expiration update, confirmed as
            a decoy (character 45), then a late unconfirmed copy       -> 1, as 45 confirmed
  invasion  never confirmed, expiration updates                      -> 1, as unconfirmed

then checks the Redis counters (weekly / daily / hourly), the timeseries and
the SQL rows.

  python test/check_dupes.py
"""
import os
import random
import sys
import time

import httpx

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness as h  # noqa: E402
from feeder import Feeder  # noqa: E402


def post(*events):
    r = httpx.post(h.WEBHOOK_URL, json=list(events), timeout=30)
    assert r.status_code == 200, r.text
    time.sleep(0.5)


def hash_sum(r, pattern, field_filter=lambda f: True):
    out = {}
    for key in r.scan_iter(pattern, count=1000):
        for f, v in r.hgetall(key).items():
            if field_filter(f):
                out[f] = out.get(f, 0) + int(v)
    return out


def main() -> int:
    h.up(build=True)
    f = Feeder(seed=11)
    r = h.rds()
    now = int(time.time())
    rsvps = [{"timeslot": (now + 900) * 1000, "going_count": 3, "maybe_count": 1}]

    raid_a = f.raid()
    raid_a.update(pokemon_id=150, level=5, rsvps=None, is_exclusive=0, ex_raid_eligible=0)
    post({"type": "raid", "message": dict(raid_a)})
    post({"type": "raid", "message": dict(raid_a, rsvps=rsvps)})
    post({"type": "raid", "message": dict(raid_a, rsvps=None)})
    raid_b = f.raid()
    raid_b.update(pokemon_id=151, level=5, rsvps=rsvps, is_exclusive=0, ex_raid_eligible=0)
    post({"type": "raid", "message": raid_b})

    inv = f.invasion()
    inv.update(id="incident-decoy", character=4, grunt_type=4, confirmed=False, display_type=1)
    post({"type": "invasion", "message": dict(inv)})
    post({"type": "invasion", "message": dict(inv, incident_expire_timestamp=inv["incident_expire_timestamp"] + 60)})
    post({"type": "invasion", "message": dict(inv, character=45, grunt_type=45, confirmed=True)})
    post({"type": "invasion", "message": dict(inv)})
    inv2 = f.invasion()
    inv2.update(id="incident-plain", character=10, grunt_type=10, confirmed=False, display_type=1)
    for extra in (0, 60, 120):
        post({"type": "invasion", "message": dict(inv2, incident_expire_timestamp=inv2["incident_expire_timestamp"] + extra)})

    time.sleep(15)          # flush interval is 5s in the test config

    failures = []

    def check(label, got, want):
        ok = got == want
        print(("PASS" if ok else "FAIL"), label, got, "" if ok else f"(want {want})")
        if not ok:
            failures.append(label)

    for tier in ("raid_total", "raid_daily", "raid_hourly"):
        got = hash_sum(r, f"counter:{tier}:*")
        check(f"{tier} counters", {k: v for k, v in got.items() if v}, {"150:5:0:0:0:0:total": 1, "151:5:0:0:0:0:total": 1})
    check("raid timeseries total", sum(hash_sum(r, "ts:raids_total:total:*").values()), 2)
    check("raid SQL rows", h.sql_val("SELECT COUNT(*) FROM raids_daily_events"), 2)

    for tier in ("invasion", "invasion_daily", "invasion_hourly"):
        got = hash_sum(r, f"counter:{tier}:*")
        check(f"{tier} counters", {k: v for k, v in got.items() if v}, {"1:45:45:1:total": 1, "1:10:10:0:total": 1})
    ts = {}
    for key in r.scan_iter("ts:invasion:total:*", count=1000):
        n = sum(int(v) for v in r.hgetall(key).values())
        if n:
            ts[":".join(key.split(":")[-3:])] = n
    check("invasion timeseries", ts, {"1:45:1": 1, "1:10:0": 1})
    rows = h.sql("SELECT pokestop, `character`, grunt, confirmed FROM invasions_daily_events ORDER BY `character`")
    check("invasion SQL rows", [tuple(x[1:]) for x in rows], [(10, 10, 0), (45, 45, 1)])

    if failures:
        print("\n".join(line for line in h.app_logs().splitlines() if "nvasion" in line or "❌" in line)[-4000:])
    h.down()
    print("RESULT:", "PASS" if not failures else f"FAIL {failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
