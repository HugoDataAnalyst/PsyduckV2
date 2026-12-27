"""
Fills shiny_odds_hourly from the Redis hourly Pokémon counters (leader only).

Every hour, the finished hours are summed over the areas of each timezone, so
the ingest path does no extra work. Hours missing from the table (first start,
downtime) are filled in as far back as the counters go.
"""
from __future__ import annotations

import asyncio
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

import config as AppConfig
from my_redis.connect_redis import RedisManager
from server_fastapi import global_state
from sql.connect_db import fetch_all, transaction
from utils.logger import logger

# Counters are bucketed by spawn time but written at the encounter, so a
# finished hour still grows for a while: the last ones are collected again.
RECHECK_HOURS = 3
MAX_BACKFILL_HOURS = 1440
AREAS_PER_PIPELINE = 10
INSERT_CHUNK = 1000
# Pause after each hour while catching up, to leave Redis and the event loop to ingest
BACKFILL_PAUSE_S = 0.2
RUN_AT_MINUTE = 5

# GREATEST: a Redis that lost data must not lower what is already stored
_UPSERT = """
    INSERT INTO shiny_odds_hourly (month_year, pokemon_id, form, timezone, local_hour, total, shiny)
    VALUES (%s, %s, %s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE total = GREATEST(total, VALUES(total)), shiny = GREATEST(shiny, VALUES(shiny))
"""


async def _collect_hour(client, tz: str, areas: list[str], hour: datetime) -> int:
    """Sum one local hour over the timezone's areas and store it. Returns the rows written."""
    counts: dict[tuple[int, str], list[int]] = defaultdict(lambda: [0, 0])
    suffix = hour.strftime("%Y%m%d%H")
    for i in range(0, len(areas), AREAS_PER_PIPELINE):
        async with client.pipeline(transaction=False) as pipe:
            for area in areas[i:i + AREAS_PER_PIPELINE]:
                pipe.hgetall(f"counter:pokemon_hourly:{area}:{suffix}")
            for fields in await pipe.execute():
                for field, value in fields.items():
                    pokemon_id, form, metric = field.split(":")
                    if metric == "total":
                        counts[int(pokemon_id), form][0] += int(value)
                    elif metric == "shiny":
                        counts[int(pokemon_id), form][1] += int(value)

    month_year = int(hour.strftime("%y%m"))
    rows = [(month_year, pid, form[:15], tz, hour, total, shiny)
            for (pid, form), (total, shiny) in sorted(counts.items())]
    if rows:
        async with transaction(isolation="READ COMMITTED") as cur:
            for i in range(0, len(rows), INSERT_CHUNK):
                await cur.executemany(_UPSERT, rows[i:i + INSERT_CHUNK])
    return len(rows)


class ShinyOddsCollector:
    def __init__(self):
        self._task: asyncio.Task | None = None
        self._done: set[tuple[str, datetime]] | None = None

    async def _load_done(self):
        oldest = datetime.now(timezone.utc) - timedelta(hours=MAX_BACKFILL_HOURS + 24)
        rows = await fetch_all(
            "SELECT DISTINCT timezone, local_hour FROM shiny_odds_hourly WHERE month_year >= %s AND whole_month = 0",
            (int(oldest.strftime("%y%m")),),
        )
        self._done = {(r["timezone"], r["local_hour"]) for r in rows}

    async def pending(self) -> list[tuple[str, list[str], datetime]]:
        """(timezone, areas, local hour) still to collect, newest first."""
        if self._done is None:
            await self._load_done()

        zones: dict[str, list[str]] = defaultdict(list)
        offsets: dict[str, int] = {}
        for g in global_state.geofences:
            zones[g["timezone"]].append(g["name"])
            offsets[g["timezone"]] = g["offset"]

        back = min(AppConfig.counter_pokemon_hourly_retention_hours or MAX_BACKFILL_HOURS, MAX_BACKFILL_HOURS)
        utc_hour = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0, tzinfo=None)
        todo = []
        for ago in range(1, back + 1):
            for tz, areas in zones.items():
                hour = utc_hour + timedelta(hours=offsets[tz] - ago)
                if ago <= RECHECK_HOURS or (tz, hour) not in self._done:
                    todo.append((tz, areas, hour))
        return todo

    async def collect(self) -> tuple[int, int]:
        """Store every finished hour still missing. Returns (hours, rows)."""
        client = await RedisManager().check_redis_connection()
        if not client:
            raise RuntimeError("Redis not reachable")
        todo = await self.pending()
        rows = 0
        for tz, areas, hour in todo:
            written = await _collect_hour(client, tz, areas, hour)
            self._done.add((tz, hour))
            rows += written
            if written:
                await asyncio.sleep(BACKFILL_PAUSE_S)
        return len(todo), rows

    async def _loop(self):
        while True:
            try:
                t0 = time.perf_counter()
                hours, rows = await self.collect()
                logger.info(f"✨ Shiny odds: {hours} hour(s), {rows} rows in {time.perf_counter() - t0:.1f}s")
            except Exception as e:
                logger.error(f"❌ Shiny odds collection failed, next try in an hour at most: {e!r}")
            await asyncio.sleep((RUN_AT_MINUTE * 60 - time.time()) % 3600 or 3600)

    async def start(self):
        self._task = asyncio.create_task(self._loop())
        logger.info("🚀 Started Shiny odds collector")

    async def stop(self):
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
