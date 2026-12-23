"""
Carry the history of shiny_username_rates over to shiny_odds_hourly.

Optional: the shiny odds collector already fills the table with every hour
still in Redis. This adds what came before that.

shiny_username_rates only knows the month of an encounter, not its day or
hour, so its counts are stored as one whole-month row per timezone and
species. Those count towards total_encounters, total_shinies and
shiny_pct_pooled, but never towards odds_one_in or events: a month's total
cannot tell a Community Day from normal days.

Nothing is counted twice: hours still in Redis are collected first, months
they cover completely are skipped, and for a partly covered month only the
difference is stored. Safe to run again. Run it while store_sql_pokemon_shiny
is still on (or right after turning it off): the difference is too small once
the username table has stopped growing and the hourly one has not. The old
table is only read. Areas no longer in Koji are skipped (no timezone).

Start PsyduckV2 once on the new version before (it creates the table), then:

    python -m sql.utils.migrate_shiny_rates            # dry run
    python -m sql.utils.migrate_shiny_rates --apply
"""
from __future__ import annotations

import argparse
import asyncio
import json
from collections import defaultdict
from datetime import datetime

import config as AppConfig
import sql.connect_db as ConnectDB
from my_redis.connect_redis import RedisManager
from server_fastapi import global_state
from sql.connect_db import fetch_all, fetch_one, transaction
from sql.tasks.shiny_odds_collector import INSERT_CHUNK, RECHECK_HOURS, ShinyOddsCollector

# Month and area lead ix_sur_my_area_pid_form_user_shiny_cnt: one area at a
# time reads a slice of that index instead of scanning the table
_AREA_MONTH = """
    SELECT pokemon_id, form, SUM(total_count) AS total,
           SUM(CASE WHEN shiny = 1 THEN total_count ELSE 0 END) AS shiny
    FROM shiny_username_rates
    WHERE month_year = %s AND area_id = %s
    GROUP BY pokemon_id, form
"""
_INSERT = """
    INSERT INTO shiny_odds_hourly (month_year, pokemon_id, form, timezone, whole_month, local_hour, total, shiny)
    VALUES (%s, %s, %s, %s, 1, %s, %s, %s)
"""


async def _months() -> list[int]:
    """Months in the username table, hopping along the index instead of scanning it."""
    months, last = [], 0
    while (row := await fetch_one("SELECT MIN(month_year) AS m FROM shiny_username_rates WHERE month_year > %s", (last,)))["m"]:
        last = int(row["m"])
        months.append(last)
    return months


async def migrate(apply: bool, log=print) -> None:
    collector = ShinyOddsCollector()
    if apply:
        hours, _ = await collector.collect()
        log(f"Hours collected from Redis: {hours}")
    else:
        zones = {g["timezone"] for g in global_state.geofences}
        missing = max(0, len(await collector.pending()) - RECHECK_HOURS * len(zones))
        if missing:
            log(f"{missing} hours are not in shiny_odds_hourly yet; --apply looks for them in Redis first, "
                "so it can store less than shown here")

    areas = defaultdict(list)
    for g in global_state.geofences:
        areas[g["timezone"]].append(g["id"])

    for month_year in await _months():
        first = datetime.strptime(str(month_year), "%y%m")
        for tz, area_ids in sorted(areas.items()):
            stored = await fetch_one(
                "SELECT MIN(CASE WHEN whole_month = 0 THEN local_hour END) AS oldest, MAX(whole_month) AS migrated "
                "FROM shiny_odds_hourly WHERE month_year = %s AND timezone = %s", (month_year, tz))
            if stored["oldest"] == first:
                log(f"{first:%Y-%m} {tz}: every hour is stored already, skipped")
                continue
            if stored["migrated"] and not AppConfig.store_sql_pokemon_shiny:
                log(f"{first:%Y-%m} {tz}: migrated before, skipped")
                continue

            counts = defaultdict(lambda: [0, 0])
            for area_id in area_ids:
                for r in await fetch_all(_AREA_MONTH, (month_year, area_id)):
                    counts[r["pokemon_id"], r["form"]][0] += int(r["total"])
                    counts[r["pokemon_id"], r["form"]][1] += int(r["shiny"])
            for r in await fetch_all(
                "SELECT pokemon_id, form, SUM(total) AS total, SUM(shiny) AS shiny FROM shiny_odds_hourly "
                "WHERE month_year = %s AND timezone = %s AND whole_month = 0 GROUP BY pokemon_id, form", (month_year, tz)):
                counts[r["pokemon_id"], r["form"]][0] -= int(r["total"])
                counts[r["pokemon_id"], r["form"]][1] -= int(r["shiny"])

            rows = [(month_year, pid, form, tz, first, total, max(0, shiny))
                    for (pid, form), (total, shiny) in sorted(counts.items()) if total > 0]
            log(f"{first:%Y-%m} {tz}: {len(rows)} species, {sum(r[5] for r in rows):,} encounters, "
                f"{sum(r[6] for r in rows):,} shinies {'stored' if apply else 'to store'}")
            if apply:
                async with transaction(isolation="READ COMMITTED") as cur:
                    await cur.execute("DELETE FROM shiny_odds_hourly WHERE month_year = %s AND timezone = %s AND whole_month = 1",
                                      (month_year, tz))
                    for i in range(0, len(rows), INSERT_CHUNK):
                        await cur.executemany(_INSERT, rows[i:i + INSERT_CHUNK])


async def _main(apply: bool) -> None:
    manager = RedisManager()
    await manager.init_redis()
    client = await manager.check_redis_connection()
    if not client:
        raise SystemExit("Redis not reachable")
    geofences = json.loads(await client.get("koji_geofences") or "[]")
    if not geofences or "timezone" not in geofences[0]:
        raise SystemExit("No geofences with a timezone in Redis: start PsyduckV2 on this version first")
    global_state.geofences = geofences
    await ConnectDB.init_db()
    await migrate(apply)
    await ConnectDB.close_db()
    await manager.close_redis()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--apply", action="store_true", help="write the rows (default: dry run)")
    asyncio.run(_main(ap.parse_args().apply))
