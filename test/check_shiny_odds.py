"""
Shiny odds: Redis hourly counters -> shiny_odds_hourly -> /api/sql/get_shiny_rate_data.

Seeds six days of hourly counters for the test areas (Europe/Lisbon):
  species 1  1/512, with a 1/25 event yesterday 14h-17h
  species 2  too few shinies for odds
  species 4  only seen on the event day: 1/512 with the same event
  species 5  40 shinies halfway between 1/512 and 1/1024: a guess
and, straight in SQL, a second timezone where species 1 has a different event
(1/128 all day, three days ago). Then migrates a shiny_username_rates history
(migrate_shiny_rates) with an old month and a partly collected one, and checks the collected rows, that a Redis
with lower counts does not lower them, and both shiny_rate_source modes.

  python test/check_shiny_odds.py
"""
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import httpx

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness as h  # noqa: E402
from areas import AREAS  # noqa: E402

CONFIG = os.path.join(h.HERE, "config.json")
API = "http://127.0.0.1:15050/api/sql/get_shiny_rate_data"
TZ, OTHER_TZ = "Europe/Lisbon", "Australia/Sydney"
PER_HOUR = 51200


def api(**params):
    return httpx.get(API, params={"start_time": START, "end_time": END, "pokemon_id": "1,2,4,5", **params}, timeout=60)


def wait_collected(oldest, timeout=180):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if h.sql_val("SELECT COUNT(*) FROM shiny_odds_hourly WHERE pokemon_id = 1 AND timezone = %s AND local_hour <= %s",
                     (TZ, oldest)):
            return
        time.sleep(2)
    raise TimeoutError("collector did not reach the oldest seeded hour")


def migrate(*args):
    p = subprocess.run(["docker", "exec", h.APP_CONTAINER, "python", "-m", "sql.utils.migrate_shiny_rates", *args],
                       capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
    assert p.returncode == 0, p.stdout[-2000:] + p.stderr[-2000:]


def main() -> int:
    global START, END
    with open(CONFIG, "rb") as f:
        original = f.read()
    failures = []

    def check(label, got, want):
        ok = got == want
        print(("PASS" if ok else "FAIL"), label, got, "" if ok else f"(want {want})")
        if not ok:
            failures.append(label)

    try:
        h.up(build=True)
        r = h.rds()
        this_hour = datetime.now(timezone.utc).astimezone(ZoneInfo(TZ)).replace(minute=0, second=0, microsecond=0, tzinfo=None)
        today = this_hour.replace(hour=0)
        event_day, first = today - timedelta(days=1), today - timedelta(days=6)
        event = (event_day + timedelta(hours=14), event_day + timedelta(hours=17))
        START, END = first.strftime("%Y%m"), today.strftime("%Y%m")

        hours = []
        hour = first
        while hour < this_hour:
            hours.append(hour)
            hour += timedelta(hours=1)
        with r.pipeline() as pipe:
            for hour in hours:
                one_in = 25 if event[0] <= hour < event[1] else 512
                for i, a in enumerate(AREAS[:2]):       # split over two areas: they must be summed
                    key = f"counter:pokemon_hourly:{a['name']}:{hour:%Y%m%d%H}"
                    pipe.hset(key, mapping={"1:0:total": PER_HOUR // 2, "1:0:shiny": PER_HOUR // one_in // 2,
                                            "1:0:iv100": 7, "2:5:total": 10})
                    if hour.date() == event_day.date():
                        pipe.hset(key, mapping={"4:0:total": PER_HOUR // 2, "4:0:shiny": PER_HOUR // one_in // 2})
                if hour >= hours[0] + timedelta(hours=100):
                    continue
                pipe.hset(f"counter:pokemon_hourly:{AREAS[0]['name']}:{hour:%Y%m%d%H}",
                          mapping={"5:0:total": 290, "5:0:shiny": int(hour.hour % 5 < 2)})
            pipe.execute()
        h.restart_app()
        wait_collected(first)

        rows = h.sql("SELECT local_hour, total, shiny FROM shiny_odds_hourly WHERE pokemon_id = 1 AND timezone = %s ORDER BY local_hour", (TZ,))
        check("hours collected", [x[0] for x in rows] == hours, True)
        check("totals", {x[1] for x in rows}, {PER_HOUR})
        check("shinies", sum(x[2] for x in rows),
              sum(2 * (PER_HOUR // (25 if event[0] <= x < event[1] else 512) // 2) for x in hours))

        # Redis with lower counts for the newest hours (collected again on start)
        for a in AREAS[:2]:
            r.hset(f"counter:pokemon_hourly:{a['name']}:{hours[-1]:%Y%m%d%H}", mapping={"1:0:total": 1, "1:0:shiny": 0})

        other_day = today - timedelta(days=3)
        for hour in (first + timedelta(hours=n) for n in range(24 * 6)):
            one_in = 128 if hour.date() == other_day.date() else 512
            h.sql("INSERT INTO shiny_odds_hourly VALUES (%s, 1, '0', %s, 0, %s, %s, %s)",
                  (int(hour.strftime("%y%m")), OTHER_TZ, hour, PER_HOUR, PER_HOUR // one_in))

        res = api().json()
        check("usernames mode is the default", ("source" in res, res["rows"]), (False, 0))

        # Username history: an old month (species 3), and the first seeded month
        # with 1,000 encounters (10 shinies) from before the collected hours
        old = (first.replace(day=1) - timedelta(days=40)).replace(day=1)
        month = int(first.strftime("%y%m"))
        total, shiny = h.sql("SELECT SUM(total), SUM(shiny) FROM shiny_odds_hourly WHERE month_year = %s AND pokemon_id = 1 AND timezone = %s",
                             (month, TZ))[0]
        area_ids = [h.sql_val("SELECT id FROM area_names WHERE name = %s", (a["name"],)) for a in AREAS[:2]]
        for user, pid, is_shiny, area_id, month_year, n in (
            ("a", 3, 0, area_ids[0], int(old.strftime("%y%m")), 300), ("b", 3, 0, area_ids[1], int(old.strftime("%y%m")), 195),
            ("b", 3, 1, area_ids[1], int(old.strftime("%y%m")), 5),
            ("a", 1, 0, area_ids[0], month, int(total - shiny) + 990), ("a", 1, 1, area_ids[0], month, int(shiny) + 10),
        ):
            h.sql("INSERT INTO shiny_username_rates (username, pokemon_id, form, shiny, area_id, month_year, total_count) "
                  "VALUES (%s, %s, '0', %s, %s, %s, %s)", (user, pid, is_shiny, area_id, month_year, n))
        extra = 0 if first.day == 1 else 1000     # a completely collected month is skipped
        migrated = "SELECT month_year, pokemon_id, timezone, total, shiny FROM shiny_odds_hourly WHERE whole_month = 1 ORDER BY 1, 2"
        want = [(int(old.strftime("%y%m")), 3, TZ, 500, 5)] + ([(month, 1, TZ, 1000, 10)] if extra else [])
        migrate()
        check("migration dry run writes nothing", list(h.sql(migrated)), [])
        migrate("--apply")
        check("migration", list(h.sql(migrated)), want)
        migrate("--apply")
        check("migration again changes nothing", list(h.sql(migrated)), want)

        config = json.loads(original)
        config["SQL"]["shiny_rate_source"] = "odds"
        with open(CONFIG, "w", encoding="utf-8") as f:
            json.dump(config, f, indent=4)
        h.restart_app()
        time.sleep(10)
        check("lower counts do not lower the table",
              h.sql_val("SELECT total FROM shiny_odds_hourly WHERE pokemon_id = 1 AND timezone = %s AND local_hour = %s", (TZ, hours[-1])),
              PER_HOUR)

        def fmt(d):
            return d.strftime("%Y-%m-%d %H:%M")
        lisbon = (TZ, fmt(event[0]), fmt(event[1]), 25)
        sydney = (OTHER_TZ, fmt(other_day), fmt(other_day + timedelta(days=1)), 128)

        def events(row):
            return [(e["timezone"], e["start"], e["end"], e["odds_one_in"]) for e in row["events"]]
        res = api(area="global").json()
        one, two, four, five = res["data"]
        check("global usual odds", (one["odds_one_in"], one["odds_confidence"]), (512, "high"))
        check("event day only", (four["odds_one_in"], four["odds_confidence"], events(four)), (512, "high", [lisbon]))
        check("a guess is marked", (five["total_shinies"] >= 30, five["odds_confidence"], five["events"]), (True, "low", []))
        check("global events", events(one), [sydney, lisbon])
        check("global encounters", one["total_encounters"], PER_HOUR * (len(hours) + 24 * 6) + extra)
        history = api(start_time=old.strftime("%Y%m"), end_time=old.strftime("%Y%m"), pokemon_id="3").json()["data"][0]
        check("history has totals but no odds", (history["total_encounters"], history["shiny_pct_pooled"], history["odds_one_in"], history["events"]),
              (500, 1.0, None, []))
        check("too few shinies", (two["odds_one_in"], two["odds_confidence"], two["shiny_pct_pooled"], two["total_encounters"]), (None, None, 0.0, 20 * len(hours)))
        res = api(area=AREAS[5]["name"]).json()
        check("area answers for its timezone", (res["timezone"], events(res["data"][0]), res["data"][0]["total_encounters"]),
              (TZ, [lisbon], PER_HOUR * len(hours) + extra))
        check("text format", api(response_format="text").status_code, 200)
        check("username filter refused", api(username="acct0001").status_code, 400)
        check("min_user_n refused", api(min_user_n=5).status_code, 400)
        check("unknown area refused", api(area="Nowhere").status_code, 400)
        if failures:
            print("\n".join(line for line in h.app_logs().splitlines() if "hiny" in line or "❌" in line)[-4000:])
    finally:
        with open(CONFIG, "wb") as f:
            f.write(original)
        h.down()
    print("RESULT:", "PASS" if not failures else f"FAIL {failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
