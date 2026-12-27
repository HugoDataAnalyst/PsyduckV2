"""
An interrupted MySQL -> Redis restore continues where it stopped and never
counts a row twice; a shutdown never backs up next to a running cycle.

Against Redis db 3 and the backup tables of the test stack:
  1. merge into a refilled Redis while commands time out at random - before
     reaching Redis, or after it already ran them - with live traffic on top
  2. shutdown half way: no final backup over the good rows, then resumed
  3. Redis loses its data half way: the restore starts over
  4. stop() during a backup cycle: the cycle ends before the final backup starts
Redis must end up with exactly backup + live counts every time.

  python test/check_restore_resume.py         (stops the test app while it runs)
"""
import asyncio
import json
import os
import random
import sys
import time
import uuid
import warnings
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.chdir(os.path.dirname(os.path.abspath(__file__)))   # no repo .env (see check_counter_retrieval.py)
os.environ.update(REDIS_HOST="127.0.0.1", REDIS_SERVER_PORT="16379", REDIS_PASSWORD="testpass", REDIS_DB="3",
                  DB_HOST="127.0.0.1", DB_PORT="13306", DB_USER="psyduck", DB_PASSWORD="psyduck",
                  DB_NAME="PsyduckV2", LOG_FILE="False", LOG_LEVEL="ERROR")

import redis.exceptions  # noqa: E402
from loguru import logger  # noqa: E402
import harness as h  # noqa: E402
import sql.connect_db as db  # noqa: E402
from my_redis.connect_redis import RedisManager  # noqa: E402
from my_redis.utils import mysql_backup as mb, redis_backup_service as svc  # noqa: E402

logger.remove()
warnings.filterwarnings("ignore", module="aiomysql")
rng = random.Random(7)
failures = []


def check(label, ok, detail=""):
    print("PASS" if ok else "FAIL", label, detail)
    if not ok:
        failures.append(label)


def make_rows():
    counters = {f"counter:pokemon_daily:Área {i % 40}:{date(2026, 1, 1) + timedelta(days=i // 40):%Y%m%d}":
                {f"{p}:0:total": str(rng.randint(1, 10 ** 6)) for p in range(rng.choice((3, 50, 900)))}
                for i in range(2500)}
    series = {f"ts:pokemon:total:Area{i % 40}:{i}:0": {str(1790000000 + 60 * m): str(rng.randint(1, 50)) for m in range(20)}
              for i in range(2500)}
    return counters, series


async def seed(client, rows, live):
    """Backup rows taken an hour ago, a Redis that has lost them and refilled a little since."""
    await client.flushdb()
    for table, data in zip(mb._RESTORE_TABLES, rows):
        await db.execute(f"DELETE FROM {table}")
        items = list(data.items())
        for i in range(0, len(items), 500):
            await db.executemany(f"INSERT INTO {table} (redis_key, hash_data, backed_up_at) VALUES (%s, %s, NOW() - INTERVAL 1 HOUR)",
                                 [(k, json.dumps(v)) for k, v in items[i:i + 500]])
    # a row backed up from this same Redis: already live, must not be merged
    await db.execute("INSERT INTO redis_counter_backup (redis_key, hash_data) VALUES ('counter:raid_daily:Fresh:20261225', '{\"1:total\": \"5\"}')")
    async with client.pipeline(transaction=False) as pipe:
        for k, fields in live.items():
            pipe.hset(k, mapping=fields)
        await pipe.execute()
    await mb.set_backup_dataset_id(uuid.uuid4().hex)


def total(rows, live):
    want = {}
    for source in (*rows, live):
        for k, fields in source.items():
            for f, v in fields.items():
                want.setdefault(k, {})[f] = want.get(k, {}).get(f, 0) + int(v)
    return want


async def content(client):
    out = {}
    for pattern in mb.DATA_PATTERNS:
        keys = [k async for k in client.scan_iter(pattern, count=1000)]
        for i in range(0, len(keys), 500):
            for k, data in zip(keys[i:i + 500], await mb._hgetall_pipeline(client, keys[i:i + 500])):
                out[k] = {f: int(v) for f, v in data.items()}
    return out


async def main() -> int:
    h.stop("app")
    await db.init_db()
    manager = RedisManager()
    await manager.init_redis()
    client = await manager.check_redis_connection()
    svc.AppConfig.redis_mysql_backups = True
    svc._INITIAL_RETRY_DELAY = 0.01

    async def uptime(_):
        return 1800
    svc.redis_uptime_s = uptime

    rows = make_rows()
    live = {k: dict(list(v.items())[:2]) for r in rows for k, v in list(r.items())[::7]}
    real_eval = client.eval
    calls = {"n": 0, "lost": 0, "applied": 0}

    # 1. random timeouts, live traffic
    async def flaky_eval(*args):
        calls["n"] += 1
        dice = rng.random()
        if dice < 0.15:
            calls["lost"] += 1
            raise redis.exceptions.TimeoutError("before Redis got it")
        result = await real_eval(*args)
        if dice > 0.7:
            calls["applied"] += 1
            if dice > 0.85:
                await real_eval(*args)      # what redis-py does by itself after a timeout
            else:
                raise redis.exceptions.TimeoutError("after Redis ran it")
        return result

    traffic = {}
    stop_traffic = asyncio.Event()

    async def writer():
        keys = [k for r in rows for k in r]
        while not stop_traffic.is_set():
            k = rng.choice(keys)
            await client.hincrby(k, "999:0:total" if k.startswith("counter") else "1799999940", 1)
            traffic.setdefault(k, {}).setdefault("999:0:total" if k.startswith("counter") else "1799999940", 0)
            traffic[k][next(iter(traffic[k]))] += 1
            await asyncio.sleep(0)

    await seed(client, rows, live)
    client.eval = flaky_eval
    task = asyncio.create_task(writer())
    results = []
    while True:
        try:
            results.append(await svc.reconcile_with_backup(client, "test"))
            break
        except redis.exceptions.TimeoutError:
            results.append("gave up")       # the next backup cycle tries again
    stop_traffic.set()
    await task
    client.eval = real_eval
    want = total(rows, live)
    for k, fields in traffic.items():
        for f, v in fields.items():
            want.setdefault(k, {})[f] = want[k].get(f, 0) + v
    check("random timeouts: every count exact", await content(client) == want,
          f"{calls['n']} batches, {calls['lost']} lost, {calls['applied']} repeated or timed out after running, "
          f"{sum(sum(f.values()) for f in traffic.values())} live writes, runs {results}")
    check("restore marked finished", await mb.pending_restore(client) is None)
    check("then nothing left to restore", await svc.reconcile_with_backup(client, "test") == "skip:same-dataset")

    # 2. shutdown half way
    async def slow_eval(*args):
        await asyncio.sleep(0.02)
        return await real_eval(*args)

    async def interrupted_service():
        await seed(client, rows, live)
        client.eval = slow_eval
        service = svc.RedisBackupService(manager, interval=0)
        await service.start()
        while len(await client.keys("counter:*")) < 1200:
            await asyncio.sleep(0.05)
        return service

    service = await interrupted_service()
    before = await db.fetch_val("SELECT SUM(CRC32(hash_data)) FROM redis_counter_backup")
    t0 = time.perf_counter()
    await service.stop()
    took = time.perf_counter() - t0
    client.eval = real_eval
    pending = await mb.pending_restore(client)
    check("shutdown half way is quick and keeps the backup", pending is not None and took < 5
          and before == await db.fetch_val("SELECT SUM(CRC32(hash_data)) FROM redis_counter_backup"), f"{took:.2f}s, stopped at {pending}")
    check("next start resumes", await svc.reconcile_with_backup(client, "startup") == "resumed")
    check("resumed: every count exact", await content(client) == total(rows, live))

    # 3. Redis loses its data half way
    service = await interrupted_service()
    await service.stop()
    client.eval = real_eval
    await client.flushdb()
    check("data lost half way: starts over", await svc.reconcile_with_backup(client, "startup") == "restored")
    want = total(rows, {"counter:raid_daily:Fresh:20261225": {"1:total": "5"}})   # empty Redis: every row is missing
    check("started over: every count exact", await content(client) == want)

    # 4. stop() during a cycle
    events, real_counters = [], mb.MySQLBackup.counters

    async def counters(*args, **kwargs):
        n = sum(e.startswith("start") for e in events)
        events.append(f"start{n}")
        try:
            if n == 0:
                await asyncio.sleep(60)
            return await real_counters(*args, **kwargs)
        finally:
            events.append(f"end{n}")
    mb.MySQLBackup.counters = staticmethod(counters)
    await client.hincrby("counter:raid_daily:Fresh:20261225", "1:total", 1)
    service = svc.RedisBackupService(manager, interval=0)
    await service.start()
    while not events:
        await asyncio.sleep(0.05)
    t0 = time.perf_counter()
    await service.stop()
    check("stop() ends the running cycle first", events == ["start0", "end0", "start1", "end1"],
          f"{events} in {time.perf_counter() - t0:.1f}s")
    check("final backup written", json.loads(await db.fetch_val(
        "SELECT hash_data FROM redis_counter_backup WHERE redis_key = 'counter:raid_daily:Fresh:20261225'")) == {"1:total": "6"})

    for table in mb._RESTORE_TABLES:
        await db.execute(f"DELETE FROM {table}")
    await db.execute("DELETE FROM redis_backup_meta")
    await client.flushdb()
    await manager.close_redis()
    await db.close_db()
    print("RESULT:", "PASS" if not failures else f"FAIL {failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
