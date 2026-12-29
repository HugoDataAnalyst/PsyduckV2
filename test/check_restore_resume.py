"""
An interrupted MySQL -> Redis restore continues where it stopped and never
counts a row twice; a shutdown never backs up next to a running cycle.

Against Redis db 3 and the backup tables of the test stack:
  1. merge into a refilled Redis while commands time out at random - before
     reaching Redis, or after it already ran them - with live traffic on top
  2. shutdown half way: live counts saved next to the good rows, then resumed
  3. Redis loses its data half way, once and twice in a row: starts over, live
     counts of every round included
  4. stop() during a backup cycle: the cycle ends before the final backup starts
  5. commands of a finished restore reach Redis again, late
  6. Redis restarts empty in the middle of a backup: before a chunk is read, and
     while one is being written
  7. MySQL is down at startup: startup goes on, the restore follows; and at
     shutdown: only a few seconds of retries
  8. shutdown with a restore still to do: finished first, then backed up
  9. rows that cannot be applied, and Redis out of memory half way
 10. first run: MySQL or Redis fails while the restore is being set up
 11. Redis goes back to a snapshot taken half way through a finished restore
 12. the maintenance tools refuse to write while a restore is unfinished
Redis must end up with exactly backup + live counts every time.

  python test/check_restore_resume.py         (stops the test app while it runs)
"""
import asyncio
import contextlib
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
FRESH = f"counter:raid_daily:Fresh:{date.today() - timedelta(days=2):%Y%m%d}"
failures = []


def check(label, ok, detail=""):
    print("PASS" if ok else "FAIL", label, detail)
    if not ok:
        failures.append(label)


def make_rows():
    counters = {f"counter:pokemon_daily:Área Metropolitana Número {i % 60}, São João da Conceição:{date.today() - timedelta(days=i // 60):%Y%m%d}":
                {f"{p}:0:total": str(rng.randint(1, 10 ** 6)) for p in range(rng.choice((3, 50, 600)))}
                for i in range(1200)}
    series = {f"ts:pokemon:total:Area{i % 40}:{i}:0": {str(1790000000 + 60 * m): str(rng.randint(1, 50)) for m in range(20)}
              for i in range(1200)}
    return counters, series


async def seed(client, rows, live):
    """Backup rows taken an hour ago, a Redis that has lost them and refilled a little since."""
    await client.flushdb()
    hour_ago = await db.fetch_val("SELECT NOW() - INTERVAL 1 HOUR")
    for table, data in zip(mb._RESTORE_TABLES, rows):
        await db.execute(f"DELETE FROM {table}")
        items = list(data.items())
        for i in range(0, len(items), 500):
            await db.executemany(f"INSERT INTO {table} (redis_key, hash_data, backed_up_at) VALUES (%s, %s, %s)",
                                 [(k, json.dumps(v), hour_ago) for k, v in items[i:i + 500]])
    # a row backed up from this same Redis: already live, must not be merged
    # (stamped by this clock, as the app does: Docker's can be most of a second off)
    await db.execute("INSERT INTO redis_counter_backup (redis_key, hash_data, backed_up_at) "
                     "VALUES (%s, '{\"1:total\": \"5\"}', FROM_UNIXTIME(%s))", (FRESH, int(time.time()) - 1))
    async with client.pipeline(transaction=False) as pipe:
        for k, fields in live.items():
            pipe.hset(k, mapping=fields)
        await pipe.execute()
    await mb.set_meta(mb.META_LAST_BACKUP, None)
    await mb.set_meta(mb.META_LAST_FULL, None)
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
    sent = []

    # 1. random timeouts, live traffic
    async def flaky_eval(*args):
        calls["n"] += 1
        sent.append((real_eval, args))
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

    def remember(command):
        async def send(*args):
            sent.append((command, args))
            return await command(*args)
        return send

    await seed(client, rows, live)
    client.eval = flaky_eval
    real_set, real_delete = client.set, client.delete
    client.set, client.delete = remember(real_set), remember(real_delete)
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
    client.eval, client.set, client.delete = real_eval, real_set, real_delete
    want = total(rows, live)
    for k, fields in traffic.items():
        for f, v in fields.items():
            want.setdefault(k, {})[f] = want[k].get(f, 0) + v
    check("random timeouts: every count exact", await content(client) == want,
          f"{calls['n']} batches, {calls['lost']} lost, {calls['applied']} repeated or timed out after running, "
          f"{sum(sum(f.values()) for f in traffic.values())} live writes, runs {results}")
    check("restore marked finished", await mb.pending_restore(client) is None)
    check("then nothing left to restore", await svc.reconcile_with_backup(client, "test") == "skip:same-dataset")

    # 5. late duplicates
    before = await content(client)
    unchanged = True
    for command, args in sent:
        try:
            await command(*args)
        except redis.exceptions.ResponseError:
            pass
        unchanged = unchanged and await mb.pending_restore(client) is None
    check("late duplicates change nothing", unchanged and await content(client) == before,
          f"{len(sent)} commands sent again")

    async def backup_sum():
        """What a Redis that lost everything would get back."""
        out = {}
        for table in mb._RESTORE_TABLES:
            for r in await db.fetch_all(f"SELECT redis_key, hash_data FROM {table}"):
                fields = out.setdefault(mb._LIVE_PREFIX.sub("", r["redis_key"]), {})
                for f, v in json.loads(r["hash_data"]).items():
                    fields[f] = fields.get(f, 0) + int(v)
        return out

    fresh = {FRESH: {"1:total": "5"}}

    # 2. shutdown half way
    svc._SHUTDOWN_RESTORE_S = 0.5
    async def slow_eval(*args):
        await asyncio.sleep(0.04)
        return await real_eval(*args)

    async def interrupted_service(fresh_seed=True, during="counter:*"):
        if fresh_seed:
            await seed(client, rows, live)
        client.eval = slow_eval
        service = svc.RedisBackupService(manager, interval=0)
        await service.start()
        while len(await client.keys(during)) < 500:
            await asyncio.sleep(0.005)
        return service

    service = await interrupted_service()
    t0 = time.perf_counter()
    await service.stop()
    took = time.perf_counter() - t0
    client.eval = real_eval
    pending = await mb.pending_restore(client)
    check("shutdown half way is quick and saves every count", pending is not None and took < 5
          and await backup_sum() == total((*rows, fresh), live), f"{took:.2f}s, stopped at {pending}")
    check("next start resumes", await svc.reconcile_with_backup(client, "startup") == "resumed")
    check("resumed: every count exact", await content(client) == total(rows, live))

    # the restore's last command reaches Redis after the shutdown gave up on it
    late, saving = [], asyncio.Event()

    async def lands_late(*args):
        async def send():
            await saving.wait()
            return await real_eval(*args)
        late.append(asyncio.create_task(send()))
        return await asyncio.shield(late[-1])

    real_read_chunk = mb._read_chunk

    async def read_after_it_landed(*args):
        saving.set()
        await asyncio.gather(*late)
        return await real_read_chunk(*args)

    service = await interrupted_service()
    client.eval, mb._read_chunk = lands_late, read_after_it_landed
    seen = []
    sink = logger.add(lambda m: seen.append(m.record["message"]), level="ERROR")
    svc._SHUTDOWN_RESTORE_S = 0.15
    await service.stop()
    svc._SHUTDOWN_RESTORE_S = 0.5
    logger.remove(sink)
    client.eval, mb._read_chunk = real_eval, real_read_chunk
    await asyncio.gather(*late)
    check("last command lands during the shutdown: every count saved", await mb.pending_restore(client) is not None
          and await backup_sum() == total((*rows, fresh), live), f"{len(late)} commands, {[e[:160] for e in seen]}")

    # ... and is the one that finishes the restore
    saving.clear()
    late.clear()

    async def last_one_lands_late(*args):
        return await (lands_late if args[1] == 1 and args[4] == "" else real_eval)(*args)

    await seed(client, rows, live)
    client.eval, mb._read_chunk = last_one_lands_late, read_after_it_landed
    service = svc.RedisBackupService(manager, interval=3600)
    await service.start()
    await asyncio.sleep(0.01)
    svc._SHUTDOWN_RESTORE_S = 5
    await service.stop()
    svc._SHUTDOWN_RESTORE_S = 0.5
    client.eval, mb._read_chunk = real_eval, real_read_chunk
    want = total(rows, live)
    want[FRESH] = {"1:total": 5}
    check("the restore's very last command lands late: final backup written", len(late) == 1
          and await mb.pending_restore(client) is None and await backup_sum() == want)

    # 3. Redis loses its data half way
    service = await interrupted_service()
    await service.stop()
    client.eval = real_eval
    await client.flushdb()
    check("data lost half way: starts over", await svc.reconcile_with_backup(client, "startup") == "restored")
    want = total((*rows, fresh), live)   # empty Redis: every row is missing
    check("started over: every count exact", await content(client) == want)

    async def just_started(_):
        return 0

    async def refill():
        await client.flushdb()
        async with client.pipeline(transaction=False) as pipe:
            for k, fields in live.items():
                pipe.hset(k, mapping=fields)
            await pipe.execute()

    svc.redis_uptime_s = just_started
    service = await interrupted_service()
    await service.stop()
    for n, during in ((2, "counter:*"), (3, "ts:*")):
        await refill()
        service = await interrupted_service(False, during)
        svc._SHUTDOWN_RESTORE_S = 0.02
        await service.stop()
        svc._SHUTDOWN_RESTORE_S = 0.5
        client.eval = real_eval
        want = total((*rows, fresh, *[live] * (n - 1)), live)
        check(f"data lost {n - 1}x during the restore: saved counts add up", await backup_sum() == want)
    pending = await mb.pending_restore(client)
    outcome = await svc.reconcile_with_backup(client, "startup")
    check("then resumed: every count exact", "timeseries" in (pending or "") and outcome == "resumed"
          and await content(client) == want, f"{outcome} from {pending}")
    # that backup is cut off by Redis losing its data once more
    n, real_read = 0, mb._hgetall_pipeline

    async def lost_half_way(*args):
        nonlocal n
        n += 1
        if n == 6:      # among the timeseries, where the saved rows are
            await refill()
        return await real_read(*args)

    async def saved_rows():
        return sum([await db.fetch_val(f"SELECT COUNT(*) FROM {t} WHERE redis_key NOT LIKE 'counter:%%' "
                                       "AND redis_key NOT LIKE 'ts:%%'") for t in mb._RESTORE_TABLES])

    had = await saved_rows()
    mb._hgetall_pipeline = lost_half_way
    try:
        await svc.RedisBackupService(manager, interval=0)._backup_once(client)
        cut = False
    except mb.DatasetChanged:
        cut = True
    mb._hgetall_pipeline = real_read
    check("backup after it cut off: saved counts still add up", cut and 0 < await saved_rows() < had
          and await backup_sum() == want, f"{had} saved rows, {await saved_rows()} left")
    n, snapshot = 0, {}

    async def snapshot_early(*args):
        nonlocal n
        n += 1
        result = await real_eval(*args)
        if n == 6:
            snapshot.update(data=await content(client), state=await mb.pending_restore(client))
        return result

    async def back_to_snapshot():
        dataset = await mb.redis_dataset_id(client)
        await client.flushdb()
        async with client.pipeline(transaction=False) as pipe:
            for k, fields in snapshot["data"].items():
                pipe.hset(k, mapping=fields)
            pipe.set(mb.DATASET_KEY, dataset)
            pipe.set(mb.RESTORE_KEY, snapshot["state"])
            await pipe.execute()

    client.eval = snapshot_early
    await svc.reconcile_with_backup(client, "restart")
    client.eval = real_eval
    want = total((*rows, fresh, live, live, live), live)
    check("... and restored: every count exact", await content(client) == want)
    await asyncio.sleep(1.1)
    await svc.RedisBackupService(manager, interval=0)._backup_once(client)
    await back_to_snapshot()
    check("old snapshot from before the saved counts were added: nothing lost",
          await svc.reconcile_with_backup(client, "startup") == "resumed" and await content(client) == want)
    await svc.RedisBackupService(manager, interval=0)._backup_once(client)
    check("next backup: no saved rows left over", await backup_sum() == want
          and not await saved_rows())
    svc.redis_uptime_s = uptime
    await client.flushdb()
    await client.hset(FRESH, "1:total", 5)
    await client.set(mb.DATASET_KEY, await mb.get_backup_dataset_id())
    await mb.set_meta(mb.META_LAST_FULL, None)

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
    await client.hincrby(FRESH, "1:total", 1)
    service = svc.RedisBackupService(manager, interval=0)
    await service.start()
    while not events:
        await asyncio.sleep(0.05)
    t0 = time.perf_counter()
    await service.stop()
    check("stop() ends the running cycle first", events == ["start0", "end0", "start1", "end1"],
          f"{events} in {time.perf_counter() - t0:.1f}s")
    check("final backup written", json.loads(await db.fetch_val(
        "SELECT hash_data FROM redis_counter_backup WHERE redis_key = %s", (FRESH,))) == {"1:total": "6"})

    mb.MySQLBackup.counters = staticmethod(real_counters)
    svc._SHUTDOWN_RESTORE_S = 60

    async def backup_rows():
        out = {}
        for table in mb._RESTORE_TABLES:
            for r in await db.fetch_all(f"SELECT redis_key, hash_data FROM {table}"):
                out[r["redis_key"]] = {f: int(v) for f, v in json.loads(r["hash_data"]).items()}
        return out

    # 6. Redis restarts empty in the middle of a backup
    real_read, real_write = mb._hgetall_pipeline, mb._write_chunk
    for when in ("before a chunk is read", "while a chunk is written"):
        await seed(client, rows, {})
        await client.flushdb()
        await svc.reconcile_with_backup(client, "test")
        service = svc.RedisBackupService(manager, interval=0)
        await service._backup_once(client)
        good = await backup_rows()
        assert len(good) > 2400, len(good)
        async with client.pipeline(transaction=False) as pipe:
            for k in good:
                pipe.hincrby(k, next(iter(good[k])), 7)
            await pipe.execute()
        await mb.set_meta(mb.META_LAST_FULL, None)
        svc.redis_uptime_s = just_started
        n, tasks = 0, []

        async def read(*args):
            nonlocal n
            n += 1
            if n == 2:
                await refill()
            return await real_read(*args)

        async def write(*args):
            nonlocal n
            n += 1
            if n == 2:
                await refill()
                tasks.append(asyncio.create_task(svc.reconcile_with_backup(client, "restart noticed")))
                await asyncio.sleep(2)
            return await real_write(*args)

        if when.startswith("before"):
            mb._hgetall_pipeline = read
        else:
            mb._write_chunk = write
        try:
            await service._backup_once(client)
            stopped = "ran to the end"
        except Exception as e:
            stopped = type(e).__name__
        mb._hgetall_pipeline, mb._write_chunk = real_read, real_write
        await asyncio.gather(*tasks)
        await svc.reconcile_with_backup(client, "test")
        saved = await backup_rows()
        check(f"Redis restarts {when}: no good row overwritten",
              saved.keys() == good.keys() and all(
                  saved[k].get(f, 0) - v in (0, 7) for k in good for f, v in good[k].items()), stopped)
        check(f"Redis restarts {when}: every count exact", await content(client) == total((saved,), live))
        svc.redis_uptime_s = uptime

    # 7. MySQL down at startup
    real_recorded = svc.get_backup_dataset_id
    fails = 6       # more than the 5 tries startup makes to find out if this is a first run

    async def mysql_down():
        nonlocal fails
        if fails:
            fails -= 1
            raise OSError("MySQL is down")
        return await real_recorded()

    await seed(client, rows, live)
    svc._INITIAL_RETRY_DELAY = 1
    svc.get_backup_dataset_id = mysql_down
    svc._stopping = False
    startup = svc.RedisRestoreService(manager)
    t0 = time.perf_counter()
    await startup.restore()
    took = time.perf_counter() - t0
    check("MySQL down: startup goes on after a few seconds", took < 5, f"{took:.2f}s")
    for _ in range(300):
        if not fails and await mb.redis_dataset_id(client) and not await mb.pending_restore(client):
            break
        await asyncio.sleep(0.1)
    check("MySQL down: restored in the background", await content(client) == total(rows, live))

    fails = 10 ** 6
    svc._stopping = False
    retry = asyncio.create_task(svc.reconcile_now(manager, "test"))
    service = svc.RedisBackupService(manager, interval=3600)
    await service.start()
    await asyncio.sleep(0.2)
    t0 = time.perf_counter()
    await service.stop()
    took = time.perf_counter() - t0
    check("MySQL down: shutdown gives up after a few seconds", took < 5 and retry.done(), f"{took:.2f}s")
    svc.get_backup_dataset_id = real_recorded
    svc._INITIAL_RETRY_DELAY = 0.01

    # 8. shutdown with a restore still to do
    await seed(client, rows, live)
    service = svc.RedisBackupService(manager, interval=3600)
    await service.start()
    await asyncio.sleep(0)
    service._running = True
    await service.stop()
    want = total(rows, live)
    check("shutdown finishes the restore", await content(client) == want)
    saved = await backup_rows()
    check("then backs up the counts since the restart", all(saved.get(k) == v for k, v in want.items()))

    # ... too long, with two more restores under way
    await seed(client, rows, live)
    client.eval = slow_eval
    svc._stopping, svc._SHUTDOWN_RESTORE_S = False, 0.1
    others = [asyncio.create_task(svc.reconcile_now(manager, f"test {i}")) for i in range(2)]
    service = svc.RedisBackupService(manager, interval=3600)
    await service.start()
    await asyncio.sleep(0.2)
    t0 = time.perf_counter()
    await service.stop()
    took = time.perf_counter() - t0
    client.eval = real_eval
    svc._SHUTDOWN_RESTORE_S = 60
    check("shutdown takes over from restores in the background", all(t.done() for t in others) and took < 3
          and await mb.pending_restore(client) is not None and await backup_sum() == total((*rows, fresh), live), f"{took:.2f}s")

    # ... and MySQL fails once while saving
    await seed(client, rows, live)
    real_save, fails = svc.save_unrestored, 1

    async def save(*args):
        nonlocal fails
        if fails:
            fails -= 1
            raise OSError("Lock wait timeout")
        await real_save(*args)

    real_meta, meta_fails = svc.get_meta, 1

    async def meta(name):
        nonlocal meta_fails
        if meta_fails:
            meta_fails -= 1
            raise OSError("Lost connection")
        return await real_meta(name)

    svc.get_meta = meta
    svc.save_unrestored, client.eval, svc._SHUTDOWN_RESTORE_S = save, slow_eval, 0.1
    service = svc.RedisBackupService(manager, interval=3600)
    await service.start()
    await asyncio.sleep(0.01)
    await service.stop()
    svc.get_meta = real_meta
    svc.save_unrestored, client.eval, svc._SHUTDOWN_RESTORE_S = real_save, real_eval, 60
    check("MySQL errors while saving the live counts: retried", not fails and not meta_fails and await backup_sum() == total((*rows, fresh), live))

    # ... and the restore was only being set up
    for when in ("before", "after"):
        await seed(client, rows, live)
        real_uptime, real_record = svc.redis_uptime_s, mb.set_backup_dataset_id
        hang = True

        async def stuck_once(real, *args):
            nonlocal hang
            if hang:
                hang = False
                await asyncio.sleep(60)
            return await real(*args)

        if when == "before":
            svc.redis_uptime_s = lambda c: stuck_once(real_uptime, c)
        else:
            mb.set_backup_dataset_id = lambda d: stuck_once(real_record, d)
        svc._SHUTDOWN_RESTORE_S = 0.3
        service = svc.RedisBackupService(manager, interval=3600)
        await service.start()
        await asyncio.sleep(0.01)
        await service.stop()
        svc.redis_uptime_s, mb.set_backup_dataset_id, svc._SHUTDOWN_RESTORE_S = real_uptime, real_record, 60
        check(f"shutdown {when} Redis was tagged: every count saved", not hang
              and await mb.redis_dataset_id(client) == await mb.get_backup_dataset_id() and await backup_sum() == total((*rows, fresh), live))
        try:
            await svc.RedisBackupService(manager, interval=0)._backup_once(client)
            refused = False
        except mb.DatasetChanged:
            refused = True
        check("no backup recorded during a restore", refused
              and await mb.get_meta(mb.META_BACKED_UP) != await mb.redis_dataset_id(client))

    # ... on the first run
    await seed(client, rows, live)
    await db.execute("DELETE FROM redis_backup_meta")
    new_key = f"counter:raid_daily:New:{date.today():%Y%m%d}"
    await client.hset(new_key, "1:total", 9)
    client.eval, svc._SHUTDOWN_RESTORE_S = slow_eval, 0.1
    service = svc.RedisBackupService(manager, interval=3600)
    await service.start()
    await asyncio.sleep(0.01)
    await service.stop()
    client.eval, svc._SHUTDOWN_RESTORE_S = real_eval, 60
    want = total((*rows, fresh), {})
    want.update({k: {f: int(v) for f, v in fields.items()} for k, fields in live.items()})
    want[new_key] = {"1:total": 9}
    check("first run, shutdown half way: what Redis holds is saved", await mb.pending_restore(client) is not None
          and await backup_sum() == want)

    # ... whose restore, still unfinished, fails once at the next start: before webhooks start
    fails, svc._INITIAL_RETRY_DELAY = 1, 0.01
    real_run = svc.run_restore

    async def fails_once(*args):
        nonlocal fails
        if fails:
            fails -= 1
            raise OSError("MySQL is down")
        await real_run(*args)

    svc.run_restore = fails_once
    await svc.RedisRestoreService(manager).restore()
    svc.run_restore = real_run
    check("first run, next start: retried before going on", not fails and await mb.pending_restore(client) is None)

    # ... and one where only the look at MySQL fails, once
    await seed(client, rows, live)
    await db.execute("DELETE FROM redis_backup_meta")
    fails = 1
    svc.get_backup_dataset_id = mysql_down
    startup = svc.RedisRestoreService(manager)
    await startup.restore()
    svc.get_backup_dataset_id = real_recorded
    want = total(rows, {})
    want.update({k: {f: int(v) for f, v in fields.items()} for k, fields in live.items()})
    check("first run, MySQL error at the start: restored before going on", not fails
          and await mb.pending_restore(client) is None and await content(client) == want)

    # invasions confirmed between an interrupted restore and its retry: their old keys are gone
    passed_key, waiting_key = f"counter:invasion:Area:{date.today():%Y%m%d}", "ts:invasion:total:Area:1:4:0"
    await seed(client, rows, {**live, passed_key: {"1:4:0:total": "1"}, waiting_key: {"1799999940": "1"}})
    client.eval, svc._SHUTDOWN_RESTORE_S = slow_eval, 0.3
    service = svc.RedisBackupService(manager, interval=3600)
    await service.start()
    await asyncio.sleep(0.01)
    await service.stop()
    client.eval, svc._SHUTDOWN_RESTORE_S = real_eval, 60
    state = json.loads(await mb.pending_restore(client))
    await client.delete(passed_key, waiting_key)
    await client.hset(waiting_key[:-1] + "1", "1799999940", 1)
    outcome = await svc.reconcile_with_backup(client, "test")
    check("confirmed invasions do not come back as unconfirmed", outcome == "resumed" and state["after"] > passed_key
          and state["table"] == mb._RESTORE_TABLES[0] and not await client.exists(passed_key, waiting_key), f"stopped at {ascii(state['after'])}")

    # 9. rows that cannot be applied, out of memory
    errors = []
    sink = logger.add(lambda m: errors.append(str(m)), level="ERROR")
    await seed(client, rows, live)
    broken, wrong_type, mixed = (f"counter:raid_daily:{n}:20260101" for n in ("Broken", "WrongType", "Mixed"))
    await db.executemany("INSERT INTO redis_counter_backup (redis_key, hash_data, backed_up_at) VALUES (%s, %s, NOW() - INTERVAL 1 HOUR)",
                         [(broken, '{"a": {"b": 1}}'), (wrong_type, '{"a": "1"}'), (mixed, '{"a": "2", "b": "1.5", "c": "3"}')])
    await client.set(wrong_type, "text")
    await client.hset(mixed, mapping={"a": 1, "c": 1})
    try:
        await svc.reconcile_with_backup(client, "test")
    except Exception as e:
        print("  restore failed:", e)
    got = await client.hgetall(mixed)
    text = "".join(errors)
    logger.remove(sink)
    await client.delete(broken, wrong_type, mixed)
    check("bad rows are skipped and logged", all(k in text for k in (broken, wrong_type, mixed)) and got == {"a": "3", "c": "4"}, got)
    check("bad rows: everything else exact", await content(client) == total(rows, live))

    await seed(client, rows, live)
    limit = (await client.config_get("maxmemory"))["maxmemory"]
    n = 0

    async def memory_runs_out(*args):
        nonlocal n
        n += 1
        if n == 5:
            await client.config_set("maxmemory", "1mb")
        return await real_eval(*args)

    client.eval = memory_runs_out
    try:
        await svc.reconcile_with_backup(client, "test")
        outcome = "no error"
    except redis.exceptions.RedisError as e:
        outcome = type(e).__name__
    finally:
        client.eval = real_eval
        await client.config_set("maxmemory", limit)
    again = await svc.reconcile_with_backup(client, "test")
    check("out of memory half way: resumed, every count exact",
          again == "resumed" and await content(client) == total(rows, live), f"{outcome}, then {again}")

    # 10. first run, cut off between tagging Redis and recording the tag in MySQL
    real_record, real_pipeline = mb.set_backup_dataset_id, client.pipeline
    want = total(rows, {})
    want.update({k: {f: int(v) for f, v in fields.items()} for k, fields in live.items()})
    for down in ("MySQL", "Redis"):
        await seed(client, rows, live)
        await db.execute("DELETE FROM redis_backup_meta")
        fails = 1

        def fail_once():
            nonlocal fails
            if fails:
                fails -= 1
                raise redis.exceptions.ConnectionError(f"{down} is down")

        async def record(dataset_id):
            fail_once()
            await real_record(dataset_id)

        async def tag(*args):
            fail_once()
            return await real_eval(*args)

        def pipeline(transaction=True, **kwargs):
            if transaction:
                fail_once()
            return real_pipeline(transaction=transaction, **kwargs)

        if down == "MySQL":
            mb.set_backup_dataset_id = record
        else:
            client.eval, client.pipeline = tag, pipeline
        outcome = await svc.reconcile_with_backup(client, "test")
        mb.set_backup_dataset_id, client.eval, client.pipeline = real_record, real_eval, real_pipeline
        check(f"first run, {down} fails: missing keys restored, live keys left alone",
              not fails and await content(client) == want, outcome)

    # 11. Redis goes back to a snapshot taken half way through a finished restore
    invasion = f"counter:invasion:Area:{date.today():%Y%m%d}"
    with_invasion = ({**rows[0], invasion: {"1:4:0:total": "10"}}, rows[1])
    for kind, start in (("merge", live), ("empty Redis", {})):
        await seed(client, with_invasion, start)
        n = 0
        snapshot.clear()
        client.eval = snapshot_early
        await svc.reconcile_with_backup(client, "test")
        client.eval = real_eval
        await asyncio.sleep(1.1)
        true = await content(client)
        async with client.pipeline(transaction=False) as pipe:
            for k, fields in true.items():
                f = next(iter(fields))
                fields[f] += 1
                pipe.hincrby(k, f, 1)
            await pipe.execute()
        # six of the invasions are confirmed: they move to another field
        await client.hset(invasion, mapping={"1:4:0:total": 4, "1:4:1:total": 6})
        true[invasion] = {"1:4:0:total": 4, "1:4:1:total": 6}
        await svc.RedisBackupService(manager, interval=0)._backup_once(client)
        await back_to_snapshot()
        good = await backup_sum()
        client.eval, svc._SHUTDOWN_RESTORE_S = slow_eval, 0.02
        service = svc.RedisBackupService(manager, interval=3600)
        await service.start()
        await asyncio.sleep(0.01)
        await service.stop()
        client.eval, svc._SHUTDOWN_RESTORE_S = real_eval, 60
        check(f"old snapshot ({kind}), shutdown before it caught up: backup untouched",
              await mb.pending_restore(client) is not None and await backup_sum() == good)
        outcome = await svc.reconcile_with_backup(client, "test")
        check(f"old snapshot ({kind}): nothing lost or counted twice", outcome == "resumed" and await content(client) == true)

    # ... or to one from before the live counts were saved at a shutdown
    service = await interrupted_service()
    svc._SHUTDOWN_RESTORE_S = 0.02
    await service.stop()
    client.eval, svc._SHUTDOWN_RESTORE_S = real_eval, 60
    snapshot.update(data=await content(client), state=await mb.pending_restore(client))
    want = total(rows, live)
    for k in live:
        f = next(iter(live[k]))
        await client.hincrby(k, f, 3)
        want[k][f] += 3
    await asyncio.sleep(1.1)
    saved = await svc.RedisBackupService._save_unrestored(client)
    await back_to_snapshot()
    outcome = await svc.reconcile_with_backup(client, "test")
    check("snapshot older than the saved live counts: nothing lost", saved and outcome == "resumed" and await content(client) == want)

    # ... also with invasions, and with another shutdown before it caught up
    await seed(client, with_invasion, {**live, invasion: {"1:4:0:total": "5"}})
    n = 0
    snapshot.clear()

    async def snapshot_at_start(*args):
        nonlocal n
        n += 1
        result = await slow_eval(*args)
        if n == 1:
            snapshot.update(data=await content(client), state=await mb.pending_restore(client))
            await asyncio.sleep(1.1)    # saved in a later second than it began
        return result

    client.eval, svc._SHUTDOWN_RESTORE_S = snapshot_at_start, 1.6
    service = svc.RedisBackupService(manager, interval=3600)
    await service.start()
    await asyncio.sleep(0.01)
    await service.stop()
    good = await backup_sum()
    want = total(with_invasion, {**live, invasion: {"1:4:0:total": "5"}})
    passed = json.loads(await mb.pending_restore(client))["after"] > invasion
    await back_to_snapshot()
    client.eval, svc._SHUTDOWN_RESTORE_S = slow_eval, 0.02
    service = svc.RedisBackupService(manager, interval=3600)
    await service.start()
    await asyncio.sleep(0.01)
    await service.stop()
    client.eval, svc._SHUTDOWN_RESTORE_S = real_eval, 60
    check("snapshot older than the save, shutdown again: saved rows untouched",
          passed and good == {**want, **total((fresh,), {})} and await backup_sum() == good)
    outcome = await svc.reconcile_with_backup(client, "test")
    check("... then resumed: every count exact, invasions too", outcome == "resumed" and await content(client) == want)

    # ... and a key of the longest kind can be recorded
    state = json.dumps({**json.loads(snapshot["state"]), "after": f"live:{uuid.uuid4().hex}:counter:pokemon_daily:" + "é" * 690})
    await client.set(mb.RESTORE_KEY, state)
    await mb.save_unrestored(client, state, time.time())
    check("very long key recorded", await mb.behind_backup(snapshot["state"]) == "save")
    await client.delete(mb.RESTORE_KEY)

    # a task cancelled at the very end of a transaction
    used = len(db._pool._used)
    ending = asyncio.Event()

    async def cancelled_at_the_end():
        async with db.transaction() as cur:
            connection = cur.connection

            async def autocommit(value):
                ending.set()
                await asyncio.sleep(60)
            connection.autocommit = autocommit

    task = asyncio.create_task(cancelled_at_the_end())
    await ending.wait()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    check("cancelled transaction gives its connection back", len(db._pool._used) == used)

    # backup times when the clocks go back: 00:30 and 01:30 UTC are both 01:30 in Lisbon
    from datetime import datetime, timezone
    from unittest import mock

    @contextlib.asynccontextmanager
    async def lisbon(**kwargs):
        async with real_transaction(**kwargs) as cur:
            async def execute(sql, *params):
                if sql == "SET time_zone = DEFAULT":
                    sql = "SET time_zone = 'Europe/Lisbon'"
                return await real_execute(sql, *params)
            real_execute = cur.execute
            await real_execute("SET time_zone = 'Europe/Lisbon'")
            cur.execute = execute
            yield cur
            cur.execute = real_execute
            await cur.execute("SELECT UNIX_TIMESTAMP(backed_up_at) FROM redis_counter_backup WHERE redis_key = %s", (FRESH,))
            stamps.append(int((await cur.fetchone())[0]))
            await cur.execute("SET time_zone = DEFAULT")

    real_transaction, stamps, epochs = mb.transaction, [], [1792884600, 1792888200]
    for epoch in epochs:
        read_at = datetime.fromtimestamp(epoch, timezone.utc).replace(tzinfo=None)
        with mock.patch.object(mb, "transaction", lisbon):
            await mb._write_chunk("redis_counter_backup", [(FRESH, "{}", read_at)], [])
    check("backup times exact when the clocks go back", stamps == epochs, stamps)

    # a resumed restore reads large rows in small script calls
    sizes = []

    async def measure(*args):
        sizes.append(sum(len(a) for a in args[3 + args[1]:] if isinstance(a, str)))
        return await real_eval(*args)

    big = {f"counter:pokemon_daily:Big{i}:{date.today():%Y%m%d}": {f"{p}:0:total": "7" for p in range(2600)} for i in range(120)}
    await seed(client, (big, {}), {})
    client.eval = measure
    await svc.reconcile_with_backup(client, "test")
    await asyncio.sleep(1.1)
    await svc.RedisBackupService(manager, interval=0)._backup_once(client)
    first = next(iter(big))
    await client.hset(first, "0:0:total", 1)
    keys = sorted(big, key=str.lower)
    dataset = await mb.redis_dataset_id(client)
    await client.set(mb.RESTORE_KEY, json.dumps({"table": mb._RESTORE_TABLES[0], "after": keys[-1], "before": None, "only_absent": False,
                                                 "replaces": None, "dataset": dataset, "began": int(time.time()) - 3600}))
    sizes.clear()
    t0 = time.perf_counter()
    await svc.reconcile_with_backup(client, "test")
    client.eval = real_eval
    check("recheck of large keys: small script calls", max(sizes) < 2 * mb._RESTORE_BATCH_BYTES and len(sizes) > 5
          and await client.hget(first, "0:0:total") == "7", f"{len(sizes)} calls, largest {max(sizes) // 1024} KB, {time.perf_counter() - t0:.2f}s")

    # 12. maintenance tools
    from my_redis.utils import reencode_hashes, repair_weekly_totals
    await client.set(mb.RESTORE_KEY, "{}")
    for name, run in (("reencode_hashes", lambda: reencode_hashes._main(True, "counter:none:*")),
                      ("repair_weekly_totals", lambda: repair_weekly_totals._main(True, False))):
        try:
            await run()
            refused = ""
        except SystemExit as e:
            refused = str(e)
        check(f"{name} --apply refuses during a restore", "still being restored" in refused)

    client = await manager.check_redis_connection()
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
