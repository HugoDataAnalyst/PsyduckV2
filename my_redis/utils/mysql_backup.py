"""
Redis → MySQL backup and restore utilities.

Backs up counter:* and ts:* HASH keys to MySQL so Redis can run with
persistence disabled (REDIS_MYSQL_BACKUPS = true in config.json).

Buffer keys (buffer:*) are intentionally excluded — they are transient
staging data that is always flushed to MySQL before being discarded.

Live keys (active:*) are intentionally excluded too. They are sorted sets,
not hashes, so they cannot flow through the HGETALL/HSET paths here; every
member despawns within 60 minutes, so a restore would be stale by definition;
and the sets rebuild themselves from the webhook feed within one despawn
cycle, unlike the counter/timeseries families where a lost hour is lost.

Performance:
    HGETALL calls are pipelined in chunks of _CHUNK_SIZE, so we send
    one round trip per chunk instead of one per key.  HSET restores are
    pipelined the same way.  asyncio.sleep(0) is inserted between chunks
    during periodic backups so webhook coroutines keep running.
"""

import asyncio
import uuid
import json
import re
import time
from functools import lru_cache
from datetime import datetime, timedelta, timezone
import config as AppConfig
from utils.logger import logger
from sql.connect_db import execute, fetch_all, fetch_val, transaction

# ── Key patterns to back up ───────────────────────────────────────────────────

COUNTER_PATTERNS: list[str] = ["counter:*"]

TIMESERIES_PATTERNS: list[str] = [
    "ts:pokemon:*",
    "ts:tth_pokemon:*",
    "ts:raids_total:*",
    "ts:invasion:*",
    "ts:quests_total:*",
]

_CHUNK_SIZE = 500   # keys per pipeline batch / rows per executemany batch


# ── Internal helpers ──────────────────────────────────────────────────────────

async def _scan_keys(client, patterns: list[str]) -> list[str]:
    """SCAN Redis for all keys matching any of the given glob patterns."""
    found: list[str] = []
    for pattern in patterns:
        cursor = 0
        while True:
            cursor, keys = await client.scan(cursor, match=pattern, count=500)
            for k in keys:
                found.append(k.decode() if isinstance(k, bytes) else k)
            if cursor == 0:
                break
    return found


@lru_cache(maxsize=200_000)
def _parse_stamp(stamp: str, fmt: str) -> datetime | None:
    """Key time stamps repeat across areas and families (552k keys, a few thousand distinct stamps)."""
    try:
        return datetime.strptime(stamp, fmt)
    except ValueError:
        return None


async def _filter_yielding(items: list, keep, every: int = 5000) -> list:
    """[x for x in items if keep(x)], letting the event loop run between slices."""
    out = []
    for i in range(0, len(items), every):
        out.extend(x for x in items[i:i + every] if keep(x))
        await asyncio.sleep(0)
    return out


def _is_counter_key_recent(key: str, now: datetime) -> bool:
    """
    Returns True if this counter key should be included in the backup.

    - Hourly keys (YYYYMMDDHH suffix): filtered per-type using AppConfig retention values.
      0 = disabled = always include.
    - Daily (YYYYMMDD) and monthly (YYYYMM) keys: always included — only ~11K total,
      no filtering needed.
    - Unrecognised format: always included (safe default).
    """
    parts = key.split(":")
    if len(parts) < 4:
        return True

    key_type = parts[1]   # e.g. "pokemon_hourly", "raid_total", "pokemon_weather_iv"
    date_str = parts[-1]

    # Hourly keys have a 10-digit YYYYMMDDHH suffix
    if len(date_str) == 10 and date_str.isdigit():
        _retention_map: dict[str, int] = {
            "pokemon_hourly":     AppConfig.counter_pokemon_hourly_retention_hours,
            "tth_pokemon_hourly": AppConfig.counter_tth_pokemon_hourly_retention_hours,
            "raid_hourly":        AppConfig.counter_raid_hourly_retention_hours,
            "invasion_hourly":    AppConfig.counter_invasion_hourly_retention_hours,
            "quest_hourly":       AppConfig.counter_quest_hourly_retention_hours,
            "tappable_hourly":    AppConfig.counter_tappable_hourly_retention_hours,
        }
        retention_hours = _retention_map.get(key_type, 168)
        if retention_hours == 0:
            return True   # 0 = keep all for this type
        start = _parse_stamp(date_str, "%Y%m%d%H")
        return True if start is None else start >= now - timedelta(hours=retention_hours)

    # 8-digit suffix: could be a *_daily key (apply retention) or *_total/*_weather_iv (always keep)
    if len(date_str) == 8 and date_str.isdigit():
        _daily_retention: dict[str, int] = {
            "pokemon_daily":     AppConfig.counter_pokemon_daily_retention_days,
            "tth_pokemon_daily": AppConfig.counter_tth_pokemon_daily_retention_days,
            "raid_daily":        AppConfig.counter_raid_daily_retention_days,
            "invasion_daily":    AppConfig.counter_invasion_daily_retention_days,
            "quest_daily":       AppConfig.counter_quest_daily_retention_days,
            "max_battle_daily":  AppConfig.counter_max_battle_daily_retention_days,
            "tappable_daily":    AppConfig.counter_tappable_daily_retention_days,
        }
        if key_type in _daily_retention:
            retention_days = _daily_retention[key_type]
            if retention_days == 0:
                return True
            start = _parse_stamp(date_str, "%Y%m%d")
            return True if start is None else start >= now - timedelta(days=retention_days)
        # weekly totals (pokemon_total, raid_total, etc.) and weather — always keep
        return True

    # Monthly (6-digit YYYYMM) — always keep
    return True


async def _hgetall_pipeline(client, keys: list[str]) -> list[dict[str, str] | None]:
    """
    Pipeline HGETALL for a batch of keys in a single round trip.
    Returns a list parallel to `keys`; entry is None when the key is empty/missing.
    """
    pipe = client.pipeline(transaction=False)
    for key in keys:
        pipe.hgetall(key)
    results = await pipe.execute()

    decoded: list[dict[str, str] | None] = []
    for raw in results:
        if not raw:
            decoded.append(None)
            continue
        decoded.append({
            (k.decode() if isinstance(k, bytes) else k): (v.decode() if isinstance(v, bytes) else v)
            for k, v in raw.items()
        })
    return decoded


class DatasetChanged(Exception):
    """Redis no longer holds (all of) the data this backup started from: it restarted empty."""


# Held while a chunk is read from Redis and written to MySQL. A restore passes
# through it before reading, so no chunk from before the Redis restart is still
# on its way to a row the restore has already read.
_chunk_lock = asyncio.Lock()

# backed_up_at is when the chunk was read, not written: a restore takes the
# rows read before Redis restarted, however late they were written. Plain %s only:
# with a function around one, aiomysql sends every row as a statement of its own
_BACKUP_UPSERT = """
    INSERT INTO {table} (redis_key, hash_data, backed_up_at)
    VALUES (%s, %s, %s)
    ON DUPLICATE KEY UPDATE
        hash_data    = VALUES(hash_data),
        backed_up_at = VALUES(backed_up_at)
"""


async def check_dataset(client, dataset_id: str | None, pending: str | None = None) -> None:
    """Raise DatasetChanged unless Redis (still) holds dataset_id, with its restore finished (or at `pending`)."""
    if dataset_id is not None and await client.mget(DATASET_KEY, RESTORE_KEY) != [dataset_id, pending]:
        raise DatasetChanged("Redis lost the data this backup started from - stopped, so good rows are not overwritten")


async def _read_chunk(client, keys: list[str], dataset_id: str | None, pending: str | None) -> list[dict[str, str] | None]:
    data = await _hgetall_pipeline(client, keys)
    await check_dataset(client, dataset_id, pending)
    return data


async def _live_prefixes(table: str) -> list[str]:
    """Prefixes of the rows save_unrestored() left in the table (normally none)."""
    rows = await fetch_all(f"SELECT DISTINCT LEFT(redis_key, 38) AS prefix FROM {table} WHERE redis_key LIKE 'live:%%'")
    return [r["prefix"] for r in rows]


async def _write_chunk(table: str, rows: list[tuple[str, str, datetime]], live: list[str]) -> None:
    # The new row includes the key's "live:" rows: both at once, or a restore
    # after a backup cut off here would miss them or count them twice
    async with transaction(dict_cursor=False) as cur:
        # backed_up_at in UTC: a local time is ambiguous when the clocks go back
        await cur.execute("SET time_zone = '+00:00'")
        try:
            await cur.executemany(_BACKUP_UPSERT.format(table=table), rows)
            for prefix in live:
                await cur.execute(f"DELETE FROM {table} WHERE redis_key IN ({', '.join(['%s'] * len(rows))})",
                                  [prefix + row[0] for row in rows])
        except Exception:
            await cur.execute("SET time_zone = DEFAULT")
            raise
        await cur.execute("SET time_zone = DEFAULT")


# ── Incremental backup: which keys can still have changed ─────────────────────
#
# Counter keys are time buckets (an hour, a day, a week, a month) that stop
# changing once the bucket is over, and a timeseries hash stops changing once
# its series goes quiet. A key whose last possible write came before the
# previous backup started is already in MySQL exactly as it is now, so an
# incremental backup skips it instead of rewriting all ~550k rows every hour.
#
# Bucket times in key names (and timeseries fields) are in the area's local
# time: UTC + the geofence offset in hours. They are converted back to UTC with
# the area's offset; for an area not in the geofences, assume the most
# westerly offset so a key is never judged closed too early.

BACKUP_GRACE_S = 2 * 3600           # writes can trail their bucket (Golbat re-sends, slow batches)
_UNKNOWN_AREA_SLACK_S = 14 * 3600   # worst case for an area with no known offset (UTC-12, plus margin)

_DAILY_FAMILIES = {"pokemon_daily", "tth_pokemon_daily", "raid_daily", "invasion_daily", "quest_daily",
                   "max_battle_daily", "tappable_daily"}
# position of the area in ts:* keys, per family
_TS_AREA_INDEX = {"pokemon": 3, "tth_pokemon": 2, "raids_total": 3, "invasion": 3, "quests_total": 3}


def area_offsets() -> dict[str, int]:
    """Area name -> UTC offset in hours, from the current geofences (empty if unknown)."""
    try:
        from server_fastapi import global_state
        return {g["name"]: int(g.get("offset") or 0) for g in (global_state.geofences or []) if g.get("name")}
    except Exception:
        return {}


async def area_offsets_from_redis(client) -> dict[str, int]:
    """
    Area offsets from the geofences the app publishes in Redis - for the
    standalone tools, which have no in-process geofences. Empty if not found
    (every area then gets the cautious unknown-offset treatment).
    """
    try:
        raw = await client.get("koji_geofences")
        geofences = json.loads(raw) if raw else []
        return {g["name"]: int(g.get("offset") or 0) for g in geofences if g.get("name")}
    except Exception:
        return {}


def _local_to_utc(local_epoch: float, area: str | None, offsets: dict[str, int]) -> float:
    if area is not None and area in offsets:
        return local_epoch - offsets[area] * 3600
    return local_epoch + _UNKNOWN_AREA_SLACK_S


def counter_last_write_utc(key: str, offsets: dict[str, int]) -> float | None:
    """Latest moment (UTC epoch) this counter key can still be written to; None = unknown (always back up)."""
    parts = key.split(":")
    if len(parts) < 4:
        return None
    family, area = parts[1], parts[2]
    stamp = parts[-2] if family == "pokemon_weather_iv" else parts[-1]
    if len(stamp) == 10:
        span = "hour"
    elif len(stamp) == 8:
        span = "day" if family in _DAILY_FAMILIES else "week"
    elif len(stamp) == 6:
        span = "month"
    else:
        return None
    end_local = _bucket_end_local(stamp, span)
    return None if end_local is None else _local_to_utc(end_local, area, offsets)


@lru_cache(maxsize=200_000)
def _bucket_end_local(stamp: str, span: str) -> float | None:
    fmt = {"hour": "%Y%m%d%H", "day": "%Y%m%d", "week": "%Y%m%d", "month": "%Y%m"}[span]
    start = _parse_stamp(stamp, fmt)
    if start is None:
        return None
    if span == "hour":
        end = start + timedelta(hours=1)
    elif span == "day":
        end = start + timedelta(days=1)
    elif span == "week":
        end = start + timedelta(days=7)                                    # totals: week from Monday
    else:
        end = (start.replace(day=28) + timedelta(days=4)).replace(day=1)   # next month
    return end.replace(tzinfo=timezone.utc).timestamp()


def timeseries_last_write_utc(key: str, data: dict[str, str], offsets: dict[str, int]) -> float | None:
    """UTC epoch of the newest minute bucket in a ts:* hash; None = unknown (always back up)."""
    parts = key.split(":")
    idx = _TS_AREA_INDEX.get(parts[1]) if len(parts) > 1 else None
    area = parts[idx] if idx is not None and len(parts) > idx else None
    try:
        newest = max(int(field) for field in data)
    except ValueError:
        return None
    return _local_to_utc(newest + 60, area, offsets)


def unchanged_since(last_write_utc: float | None, since_utc: float | None) -> bool:
    """True when the key's final value was already captured by the backup that started at since_utc."""
    if since_utc is None or last_write_utc is None:
        return False
    return last_write_utc + BACKUP_GRACE_S < since_utc


# ── Backup count check ────────────────────────────────────────────────────────

async def check_backup_counts() -> tuple[int, int] | None:
    """
    Returns (counter_rows, timeseries_rows) on a successful MySQL query.
    Returns None on ANY error (connection failure, missing table, etc.).

    Used at startup to decide the restore strategy:
      None     → MySQL unreachable/broken  — skip restore, do not touch MySQL
      (0, 0)   → tables empty             — seed MySQL from Redis, no restore needed
      (n, m)   → tables have data         — restore from MySQL into Redis
    """
    try:
        counter_rows = await fetch_val("SELECT COUNT(*) FROM redis_counter_backup")
        ts_rows      = await fetch_val("SELECT COUNT(*) FROM redis_timeseries_backup")
        return (int(counter_rows or 0), int(ts_rows or 0))
    except Exception as e:
        logger.error("Failed to check MySQL backup table counts: {}", e)
        return None


# ── Backup ────────────────────────────────────────────────────────────────────

class MySQLBackup:
    """Redis → MySQL backup of counter and timeseries hashes."""

    @staticmethod
    async def counters(client, *, yield_between_chunks: bool = True, since_utc: float | None = None,
                       dataset_id: str | None = None, pending: str | None = None, prefix: str = "") -> int:
        """
        SCAN counter:* → pipelined HGETALL → upsert into redis_counter_backup.
        Returns number of keys backed up.

        since_utc: start of the previous successful backup (incremental mode) -
        keys whose bucket closed before it are skipped; None backs up everything.

        dataset_id: stop with DatasetChanged as soon as Redis holds other data.
        pending, prefix: see save_unrestored().

        yield_between_chunks: set False during startup seeding (we want to finish
        fast); leave True for periodic background backups so webhooks keep flowing.
        """
        all_keys = await _scan_keys(client, COUNTER_PATTERNS)
        if not all_keys:
            logger.debug("Redis backup: no counter keys found")
            return 0

        now  = datetime.now(timezone.utc).replace(tzinfo=None)
        # Both filters walk every counter key (~550k in production): slices,
        # so webhook processing keeps running in between.
        keys = await _filter_yielding(all_keys, lambda k: _is_counter_key_recent(k, now))
        in_retention = len(keys)
        if since_utc is not None:
            offsets = area_offsets()
            keys = await _filter_yielding(
                keys, lambda k: not unchanged_since(counter_last_write_utc(k, offsets), since_utc))
        logger.info(
            "Redis backup: {} counter keys, {} within retention, {} to write ({} closed before the last backup)",
            len(all_keys), in_retention, len(keys), in_retention - len(keys),
        )

        if not keys:
            return 0

        live = [] if prefix else await _live_prefixes("redis_counter_backup")

        backed_up = 0
        skipped   = 0

        for i in range(0, len(keys), _CHUNK_SIZE):
            chunk_keys = keys[i:i + _CHUNK_SIZE]
            async with _chunk_lock:
                read_at = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
                results = await _read_chunk(client, chunk_keys, dataset_id, pending)

                rows: list[tuple[str, str, datetime]] = []
                for key, data in zip(chunk_keys, results):
                    if data is None:
                        skipped += 1
                    else:
                        rows.append((prefix + key, json.dumps(data), read_at))

                if rows:
                    await _write_chunk("redis_counter_backup", rows, live)
                    backed_up += len(rows)

            if yield_between_chunks:
                await asyncio.sleep(0)   # yield to event loop between chunks

        logger.debug(
            "Redis backup: {} counter keys saved ({} empty skipped)",
            backed_up, skipped,
        )
        return backed_up

    @staticmethod
    async def timeseries(client, *, yield_between_chunks: bool = True, since_utc: float | None = None,
                         dataset_id: str | None = None, pending: str | None = None, prefix: str = "") -> int:
        """
        SCAN ts:* patterns → pipelined HGETALL → upsert into redis_timeseries_backup.
        Returns number of keys backed up.

        since_utc: start of the previous successful backup (incremental mode) -
        series with no bucket written after it are skipped; None writes all.
        A skipped row may still hold buckets that cleanup has since removed
        from Redis; they are past retention and are cleaned again after any
        restore, and the row itself expires via MySQLCleanup.timeseries.
        """
        offsets = area_offsets() if since_utc is not None else {}
        unchanged = 0
        keys = await _scan_keys(client, TIMESERIES_PATTERNS)
        if not keys:
            logger.debug("Redis backup: no timeseries keys found")
            return 0

        live = [] if prefix else await _live_prefixes("redis_timeseries_backup")

        backed_up = 0
        skipped   = 0

        for i in range(0, len(keys), _CHUNK_SIZE):
            chunk_keys = keys[i:i + _CHUNK_SIZE]
            async with _chunk_lock:
                read_at = datetime.now(timezone.utc).replace(tzinfo=None, microsecond=0)
                results = await _read_chunk(client, chunk_keys, dataset_id, pending)

                rows: list[tuple[str, str, datetime]] = []
                for key, data in zip(chunk_keys, results):
                    if data is None:
                        skipped += 1
                    elif unchanged_since(timeseries_last_write_utc(key, data, offsets), since_utc):
                        unchanged += 1
                    else:
                        rows.append((prefix + key, json.dumps(data), read_at))

                if rows:
                    await _write_chunk("redis_timeseries_backup", rows, live)
                    backed_up += len(rows)

            if yield_between_chunks:
                await asyncio.sleep(0)

        logger.info(
            "Redis backup: {} timeseries keys, {} written, {} unchanged since the last backup, {} empty",
            len(keys), backed_up, unchanged, skipped,
        )
        return backed_up


# ── Cleanup ───────────────────────────────────────────────────────────────────

class MySQLCleanup:
    """Delete stale rows from MySQL backup tables."""

    @staticmethod
    async def counters() -> int:
        """
        Delete stale rows from redis_counter_backup using pure SQL date parsing.
        Uses STR_TO_DATE(SUBSTRING_INDEX(redis_key, ':', -1), fmt) to extract the
        date suffix from the key name server-side — no Python row fetching needed.
        Returns total rows deleted.
        """
        total = 0

        hourly: list[tuple[str, int]] = [
            ("counter:pokemon_hourly:%",     AppConfig.counter_pokemon_hourly_retention_hours),
            ("counter:tth_pokemon_hourly:%", AppConfig.counter_tth_pokemon_hourly_retention_hours),
            ("counter:raid_hourly:%",        AppConfig.counter_raid_hourly_retention_hours),
            ("counter:invasion_hourly:%",    AppConfig.counter_invasion_hourly_retention_hours),
            ("counter:quest_hourly:%",       AppConfig.counter_quest_hourly_retention_hours),
            ("counter:tappable_hourly:%",    AppConfig.counter_tappable_hourly_retention_hours),
        ]
        daily: list[tuple[str, int]] = [
            ("counter:pokemon_daily:%",     AppConfig.counter_pokemon_daily_retention_days),
            ("counter:tth_pokemon_daily:%", AppConfig.counter_tth_pokemon_daily_retention_days),
            ("counter:raid_daily:%",        AppConfig.counter_raid_daily_retention_days),
            ("counter:invasion_daily:%",    AppConfig.counter_invasion_daily_retention_days),
            ("counter:quest_daily:%",       AppConfig.counter_quest_daily_retention_days),
            ("counter:max_battle_daily:%",  AppConfig.counter_max_battle_daily_retention_days),
            ("counter:tappable_daily:%",    AppConfig.counter_tappable_daily_retention_days),
        ]

        for prefix, hours in hourly:
            if hours == 0:
                continue
            result = await execute(
                """
                DELETE FROM redis_counter_backup
                WHERE redis_key LIKE %s
                  AND STR_TO_DATE(SUBSTRING_INDEX(redis_key, ':', -1), '%%Y%%m%%d%%H')
                      < NOW() - INTERVAL %s HOUR
                """,
                (prefix, hours),
            )
            total += result.rowcount or 0

        for prefix, days in daily:
            if days == 0:
                continue
            result = await execute(
                """
                DELETE FROM redis_counter_backup
                WHERE redis_key LIKE %s
                  AND STR_TO_DATE(SUBSTRING_INDEX(redis_key, ':', -1), '%%Y%%m%%d')
                      < NOW() - INTERVAL %s DAY
                """,
                (prefix, days),
            )
            total += result.rowcount or 0

        logger.debug("MySQL counter backup cleanup: {} rows deleted", total)
        return total

    @staticmethod
    async def timeseries(backup_interval_sec: int) -> int:
        """
        Delete stale rows from redis_timeseries_backup using backed_up_at as a
        liveness proxy: active Redis keys are refreshed every backup cycle, so a
        row that hasn't been updated in retention + buffer hours is safe to remove.

        buffer = 2 * backup_interval_hours + 1  (prevents false positives during
        slow or back-to-back cycles).
        Returns total rows deleted.
        """
        total = 0
        buffer_hours = (2 * backup_interval_sec // 3600) + 1

        ts_types: list[tuple[str, int]] = [
            ("ts:pokemon:%",      AppConfig.timeseries_pokemon_retention_ms     // 3_600_000),
            ("ts:tth_pokemon:%",  AppConfig.tth_timeseries_retention_ms         // 3_600_000),
            ("ts:raids_total:%",  AppConfig.raid_timeseries_retention_ms        // 3_600_000),
            ("ts:invasion:%",     AppConfig.invasion_timeseries_retention_ms    // 3_600_000),
            ("ts:quests_total:%", AppConfig.quests_timeseries_retention_ms      // 3_600_000),
        ]

        for prefix, retention_hours in ts_types:
            if retention_hours == 0:
                continue
            threshold = retention_hours + buffer_hours
            result = await execute(
                """
                DELETE FROM redis_timeseries_backup
                WHERE redis_key LIKE %s
                  AND backed_up_at < NOW() - INTERVAL %s HOUR
                """,
                (prefix, threshold),
            )
            total += result.rowcount or 0

        logger.debug("MySQL timeseries backup cleanup: {} rows deleted", total)
        return total


# ── Backup provenance ─────────────────────────────────────────────────────────
#
# Which Redis dataset the MySQL backup belongs to. The id lives in Redis itself
# (DATASET_KEY) and is recorded in redis_backup_meta, so it travels with the
# data: a Redis that restarts and reloads its data (RDB/AOF persistence, or an
# RDB restored by hand) keeps the key and still matches, while a Redis that
# lost its data no longer has it. Redis's run_id can't tell these apart - it
# changes on every restart, data or not, and merging the backup into a Redis
# that still holds the data would count everything twice.

META_DATASET_ID = "redis_dataset_id"
DATASET_KEY = "psyduckv2:dataset_id"
DATA_PATTERNS = ("counter:*", "ts:*")


async def redis_dataset_id(client) -> str | None:
    return await client.get(DATASET_KEY)


async def redis_uptime_s(client) -> int | None:
    try:
        info = await client.info("server")
        return int(info.get("uptime_in_seconds"))
    except Exception as e:
        logger.warning("Could not read Redis uptime: {}", e)
        return None


async def get_backup_dataset_id() -> str | None:
    return await fetch_val("SELECT value FROM redis_backup_meta WHERE name = %s", (META_DATASET_ID,))


async def set_backup_dataset_id(dataset_id: str) -> None:
    await execute(
        "INSERT INTO redis_backup_meta (name, value) VALUES (%s, %s) "
        "ON DUPLICATE KEY UPDATE value = VALUES(value)",
        (META_DATASET_ID, dataset_id),
    )


META_LAST_BACKUP = "backup_last_started_at"   # epoch of the last complete backup's start
META_LAST_FULL = "backup_last_full_at"          # epoch of the last complete full backup's start
META_BACKED_UP = "backed_up_dataset_id"   # dataset last backed up, so its restore had finished
META_SAVED_AT = "restore_saved_at"        # state of the restore at the last save_unrestored()


async def get_meta(name: str) -> str | None:
    return await fetch_val("SELECT value FROM redis_backup_meta WHERE name = %s", (name,))


async def set_meta(name: str, value: str | None) -> None:
    """Set (or, with None, remove) one redis_backup_meta entry."""
    if value is None:
        await execute("DELETE FROM redis_backup_meta WHERE name = %s", (name,))
        return
    await execute(
        "INSERT INTO redis_backup_meta (name, value) VALUES (%s, %s) "
        "ON DUPLICATE KEY UPDATE value = VALUES(value)",
        (name, value),
    )


# KEYS: DATASET_KEY, RESTORE_KEY. ARGV: id Redis must hold now ('' = none), new id, restore state ('' = none).
# Checked in Redis, so a command redis-py sends twice cannot rewind a restore that has moved on
_MINT_SCRIPT = """
local current = redis.call('GET', KEYS[1]) or ''
if current == ARGV[2] and ARGV[1] ~= ARGV[2] then return 0 end
if current ~= ARGV[1] then return redis.error_reply('dataset id changed') end
redis.call('SET', KEYS[1], ARGV[2])
if ARGV[3] == '' then redis.call('DEL', KEYS[2]) else redis.call('SET', KEYS[2], ARGV[3]) end
return 1
"""


async def adopt_dataset(client, dataset_id: str) -> None:
    """Record the data Redis holds as the backup's source, as it is."""
    await client.eval(_MINT_SCRIPT, 2, DATASET_KEY, RESTORE_KEY, dataset_id, dataset_id, "")
    await set_backup_dataset_id(dataset_id)


async def begin_restore(client, older_than_s: int | None = None, only_absent: bool = False) -> str:
    """
    Tag untagged Redis data with a new dataset id and the state of the restore
    it needs. Redis first, both at once: if recording the id in MySQL then
    fails, the next attempt finds the state (its `replaces` is still the
    recorded id) and goes on with this same restore. Returns the state.

    older_than_s limits the restore to rows read from Redis at least that many
    seconds ago - i.e. before the current Redis process started. Newer rows
    were taken from this same Redis, so their counts are already live and
    merging them would count them twice.
    """
    dataset_id = uuid.uuid4().hex
    state = json.dumps({
        "table": _RESTORE_TABLES[0], "after": "",
        "before": None if older_than_s is None else int(time.time()) - int(older_than_s),
        "only_absent": only_absent, "replaces": await get_backup_dataset_id(),
        "dataset": dataset_id, "began": int(time.time()),
    })
    await client.eval(_MINT_SCRIPT, 2, DATASET_KEY, RESTORE_KEY, "", dataset_id, state)
    await set_backup_dataset_id(dataset_id)
    return state


async def first_data_key(client) -> str | None:
    """Any counter:/ts: key in Redis, or None when Redis holds no PsyduckV2 data."""
    for pattern in DATA_PATTERNS:
        cursor = 0
        while True:
            cursor, keys = await client.scan(cursor=cursor, match=pattern, count=1000)
            if keys:
                return keys[0]
            if cursor == 0:
                break
    return None


# ── Restore (merge) ───────────────────────────────────────────────────────────
#
# A restore adds counts, so no row may be applied twice - not after a crash,
# and not when a command times out after Redis already ran it (redis-py sends
# it again on its own). Its state (table, last key done, which rows) therefore
# lives in Redis under RESTORE_KEY and moves in the same atomic script that
# applies a batch: a repeated batch finds the state already moved and does
# nothing, and an interrupted restore resumes after the last batch applied. If
# Redis loses its data, the state goes with it and the restore starts over.
#
# Backups wait for the restore, so a row read from Redis after the restore began
# means Redis went back to an older snapshot of itself, taken half way through a
# restore that did finish. Such a row already includes the live counts: the
# higher value of each field is kept instead of adding, also for the keys the
# snapshot's restore had passed.
#
# A shutdown that cannot wait for the restore saves what Redis counted under
# "live:<dataset id>:<key>" (save_unrestored). Those rows are added like any
# other if Redis loses that dataset, and left out while it still holds it.

RESTORE_KEY = "psyduckv2:restore"
_RESTORE_TABLES = ("redis_counter_backup", "redis_timeseries_backup")
_LIVE_PREFIX = re.compile(r"^live:[0-9a-f]{32}:")
# Not only growing: a confirmed invasion moves from its unconfirmed field to another
_MOVING = re.compile(r"^(live:[0-9a-f]{32}:)?(counter|ts):invasion")
_RESTORE_BATCH_BYTES = 256 * 1024   # per script call: Redis serves nothing else while one runs

# KEYS: RESTORE_KEY, then the rows' keys. ARGV: state before, state after ('' = finished), a letter per row, then the rows' JSON
#   key absent  -> HSET the backed-up hash (restores it)
#   key present -> HINCRBY each field: counts from before a Redis restart are
#                  added to counts written since. Every backed-up family is a
#                  pure counter, so the two never overlap (letter a). Letter m:
#                  keep the higher value of each field. Letter s: skipped.
#                  Letter r: the row replaces the hash. Letter k: nothing, even
#                  if the key is absent
# The state is written first: if Redis refuses writes (out of memory), nothing
# has been applied yet. After it nothing may raise, as Redis does not undo a
# script that fails half way: what cannot be written is skipped and returned
_RESTORE_SCRIPT = """
local state = redis.call('GET', KEYS[1]) or ''
if state == ARGV[2] and ARGV[1] ~= ARGV[2] then return {0, 0, {}} end
if state ~= ARGV[1] then return redis.error_reply('restore state changed') end
if ARGV[2] == '' then redis.call('DEL', KEYS[1]) else redis.call('SET', KEYS[1], ARGV[2]) end
local restored, merged, bad = 0, 0, {}
local function apply(key, json, how)
    local data = cjson.decode(json)
    if how == 'k' then return end
    if how == 'r' then redis.call('DEL', key) end
    if redis.call('EXISTS', key) == 0 then
        local args = {}
        for field, value in pairs(data) do
            args[#args + 1] = field
            args[#args + 1] = value
            if #args == 1000 then
                redis.call('HSET', key, unpack(args))
                args = {}
            end
        end
        if #args > 0 then redis.call('HSET', key, unpack(args)) end
        restored = restored + 1
    elseif how ~= 's' then
        local failed, held = false, {}
        if how == 'm' then   -- read once: HGET scans the whole of a listpack hash
            local all = redis.call('HGETALL', key)
            for n = 1, #all, 2 do held[all[n]] = all[n + 1] end
        end
        for field, value in pairs(data) do
            local ok = pcall(function()
                if how == 'a' then
                    redis.call('HINCRBY', key, field, value)
                elseif tonumber(value) > tonumber(held[field] or '0') then
                    redis.call('HSET', key, field, value)
                end
            end)
            if not ok then failed = true end
        end
        merged = merged + 1
        if failed then error('field') end
    end
end
for i = 2, #KEYS do
    if not pcall(apply, KEYS[i], ARGV[i + 2], string.sub(ARGV[3], i - 1, i - 1)) then bad[#bad + 1] = KEYS[i] end
end
return {restored, merged, bad}
"""


async def pending_restore(client) -> str | None:
    """State of a restore that has not finished, if any."""
    return await client.get(RESTORE_KEY)


async def behind_backup(state: str) -> str | None:
    """
    Did Redis go back to a snapshot older than what MySQL has of this dataset?
    "backup": a backup followed the restore; "save": save_unrestored() ran when
    the restore was further on; None: no, Redis is up to date.
    """
    progress = json.loads(state)
    if await get_meta(META_BACKED_UP) == progress["dataset"]:
        return "backup"
    saved = json.loads(await get_meta(META_SAVED_AT) or "{}")
    if saved.get("dataset") != progress["dataset"]:
        return None
    if saved["table"] != progress["table"]:
        return "save" if progress["table"] == _RESTORE_TABLES[0] else None
    earlier = await fetch_val("SELECT CONVERT(%s USING utf8mb4) COLLATE utf8mb4_general_ci "
                              "< CONVERT(%s USING utf8mb4) COLLATE utf8mb4_general_ci", (progress["after"], saved["after"]))
    return "save" if earlier else None


def _batches(rows: list[dict]):
    """The rows in runs of about _RESTORE_BATCH_BYTES, one per script call."""
    batch, size = [], 0
    for row in rows:
        batch.append(row)
        size += len(row["hash_data"])
        if size >= _RESTORE_BATCH_BYTES:
            yield batch
            batch, size = [], 0
    if batch:
        yield batch


async def run_restore(client, state: str) -> None:
    """Merge the MySQL backup into Redis from `state` on, until done."""
    # Let a backup chunk already under way finish; later ones stop by themselves
    async with _chunk_lock:
        pass

    async def advance(new_state: str, batch=()) -> tuple[int, int, list[str]]:
        return await client.eval(
            _RESTORE_SCRIPT, len(batch) + 1, RESTORE_KEY, *(_LIVE_PREFIX.sub("", b["redis_key"]) for b in batch),
            state, new_state, "".join(b.get("how") or how(b) for b in batch), *(b["hash_data"] for b in batch))

    progress = json.loads(state)
    add = "s" if progress["only_absent"] else "a"

    behind = await behind_backup(state)

    def how(row) -> str:
        if not row["newer"]:
            return add
        if _MOVING.match(row["redis_key"]):
            return "r" if behind else "k"   # absent: its invasions have moved to another key
        return "m"

    # First what an old snapshot lacks: counts of this dataset saved at a
    # shutdown, and newer rows of keys already passed. Nothing is added here, so
    # this needs no progress of its own (and changes nothing without a reload)
    current = _RESTORE_TABLES.index(progress["table"])
    for i, table in enumerate(_RESTORE_TABLES):
        checks = [("redis_key LIKE %s", [f"live:{progress['dataset']}:%"])]
        if i <= current:
            checks.append(("UNIX_TIMESTAMP(backed_up_at) > %s AND redis_key NOT LIKE 'live:%%' "
                           "AND redis_key NOT LIKE 'park:%%'", [progress["began"]]))
        if i == current:
            checks[1][1].append(progress["after"])
            checks[1] = (checks[1][0] + " AND redis_key <= %s", checks[1][1])
        for n, (where, params) in enumerate(checks):
            after = ""
            while True:
                rows = await fetch_all(
                    f"SELECT redis_key, hash_data, 1 AS newer FROM {table} FORCE INDEX (PRIMARY) "
                    f"WHERE {where} AND redis_key > %s ORDER BY redis_key LIMIT {_CHUNK_SIZE}", [*params, after])
                if not rows:
                    break
                after = rows[-1]["redis_key"]
                if n == 0:
                    for row in rows:
                        row["how"] = "m" if not _MOVING.match(row["redis_key"]) else "r" if behind == "save" else "k"
                for batch in _batches(rows):
                    await advance(state, batch)

    for table in _RESTORE_TABLES[_RESTORE_TABLES.index(progress["table"]):]:
        if table != progress["table"]:
            progress.update(table=table, after="")
            moved = json.dumps(progress)
            await advance(moved)
            state = moved
        restored = merged = 0
        while True:
            # Pages, not one long result set: a stream abandoned half way is
            # read to its end before its connection can be used again
            sql = (f"SELECT redis_key, hash_data, UNIX_TIMESTAMP(backed_up_at) > %s AS newer "
                   f"FROM {table} FORCE INDEX (PRIMARY) WHERE redis_key > %s "
                   "AND redis_key NOT LIKE 'park:%%' AND redis_key NOT LIKE %s")
            params = [progress["began"], progress["after"], f"live:{progress['dataset']}:%"]
            if progress["before"] is not None:
                sql += " AND (UNIX_TIMESTAMP(backed_up_at) <= %s OR UNIX_TIMESTAMP(backed_up_at) > %s)"
                params += [progress["before"], progress["began"]]
            rows = await fetch_all(f"{sql} ORDER BY redis_key LIMIT {_CHUNK_SIZE}", params)
            if not rows:
                break
            for batch in _batches(rows):
                progress["after"] = batch[-1]["redis_key"]
                done = json.dumps(progress)
                r, m, bad = await advance(done, batch)
                if bad:
                    logger.error("❌ Redis restore: {} key(s) hold or received something that is not a count, "
                                 "skipped what could not be added: {}", len(bad), bad[:5])
                restored += r
                merged += m
                state = done
        what = "counter" if table == _RESTORE_TABLES[0] else "timeseries"
        logger.info("Redis restore: {} {} keys restored from MySQL, {} merged into live keys", restored, what, merged)
    await advance("")


async def save_unrestored(client, state: str, since_utc: float | None) -> None:
    """
    Shutdown with the restore stopped at `state`: write Redis' counts to MySQL
    without losing what is not restored yet. A key the restore has passed holds
    everything and replaces its row; any other holds only its live counts, which
    go into a "live:" row next to it. All rows of a key together then always add
    up to its true count, should Redis lose its data before the restore ends.
    """
    progress = json.loads(state)
    current = _RESTORE_TABLES.index(progress["table"])
    own = f"live:{progress['dataset']}:"
    for i, (table, backup) in enumerate(zip(_RESTORE_TABLES, (MySQLBackup.counters, MySQLBackup.timeseries))):
        # Under "park:" first, which nothing reads: half of this would not add up
        await execute(f"DELETE FROM {table} WHERE redis_key LIKE 'park:%%'")
        await backup(client, since_utc=since_utc, dataset_id=progress["dataset"], pending=state, prefix="park:")
        async with transaction(dict_cursor=False) as cur:
            await cur.execute(f"DELETE FROM {table} WHERE redis_key LIKE %s", (own + "%",))
            # only_absent: keys Redis holds stay as they are, so they count as passed
            if i <= current or progress["only_absent"]:
                # Compared by MySQL: "passed" follows its collation, not Python's order
                passed, params = ("", ()) if i < current or progress["only_absent"] else (" AND {} <= %s", (progress["after"],))
                parked = "redis_key LIKE 'park:%%'" + passed.format("SUBSTRING(redis_key, 6)")
                await cur.execute(f"""
                    INSERT INTO {table} (redis_key, hash_data, backed_up_at)
                    SELECT SUBSTRING(redis_key, 6), hash_data, backed_up_at FROM {table} WHERE {parked}
                    ON DUPLICATE KEY UPDATE hash_data = VALUES(hash_data), backed_up_at = VALUES(backed_up_at)
                """, params)
                await cur.execute(f"DELETE FROM {table} WHERE {parked}", params)
                # "live:" rows of earlier datasets that are in Redis by now
                await cur.execute(f"DELETE FROM {table} WHERE redis_key LIKE 'live:%%'" + passed.format("redis_key"), params)
            await cur.execute(f"UPDATE {table} SET redis_key = CONCAT(%s, SUBSTRING(redis_key, 6)), "
                              "backed_up_at = backed_up_at WHERE redis_key LIKE 'park:%%'", (own,))
    # The column holds 255 characters: a cut key only makes the mark a little earlier
    await set_meta(META_SAVED_AT, json.dumps({"dataset": progress["dataset"], "table": progress["table"],
                                              "after": progress["after"][:150]}, ensure_ascii=False))


async def discard_unrestored(client, dataset_id: str | None) -> None:
    """After a full backup: what save_unrestored() set aside for keys Redis no longer holds."""
    async with _chunk_lock:
        await check_dataset(client, dataset_id)
        for table in _RESTORE_TABLES:
            await execute(f"DELETE FROM {table} WHERE redis_key LIKE 'live:%%' OR redis_key LIKE 'park:%%'")
