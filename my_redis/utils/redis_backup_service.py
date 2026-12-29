"""
Periodic Redis → MySQL backup service.

Runs on the configured interval (default 3600s / 1 hour) and also
performs a final backup on graceful shutdown. Only active when
REDIS_MYSQL_BACKUPS = true and the worker is the leader.
"""

import asyncio
import json
import time
from datetime import datetime, timedelta, timezone

import config as AppConfig
from my_redis.connect_redis import RedisManager
from my_redis.utils import maintenance
from my_redis.utils.mysql_backup import (
    MySQLBackup, MySQLCleanup,
    check_backup_counts, begin_restore, pending_restore, run_restore, DatasetChanged,
    save_unrestored, discard_unrestored, check_dataset,
    redis_dataset_id, adopt_dataset, redis_uptime_s, get_backup_dataset_id, first_data_key,
    set_backup_dataset_id, get_meta, set_meta, META_LAST_BACKUP, META_LAST_FULL, META_BACKED_UP, behind_backup,
)
from utils.logger import logger

_INITIAL_RETRY_DELAY = 5   # seconds
_MAX_RETRY_DELAY     = 60  # seconds (exponential cap)
_MAX_ATTEMPTS        = 5
_SHUTDOWN_RESTORE_S  = 5   # longest a shutdown waits for an unfinished restore before saving what Redis has


async def _run_with_retry(label: str, coro_factory, *args, **kwargs) -> bool:
    """
    Run an async job with exponential backoff.

    coro_factory is called fresh on each attempt so exhausted coroutines
    are never re-awaited. Returns True on success, False after all attempts
    are exhausted (caller continues — jobs are independent).
    """
    delay = _INITIAL_RETRY_DELAY
    for attempt in range(1, _MAX_ATTEMPTS + 1):
        try:
            await coro_factory(*args, **kwargs)
            logger.success("✅ {} complete", label)
            return True
        except DatasetChanged:
            raise
        except Exception as e:
            if attempt < _MAX_ATTEMPTS:
                logger.warning(
                    "⚠️ {} failed (attempt {}/{}): {} — retrying in {}s",
                    label, attempt, _MAX_ATTEMPTS, e, delay,
                )
                await asyncio.sleep(delay)
                delay = min(delay * 2, _MAX_RETRY_DELAY)
            else:
                logger.error(
                    "❌ {} failed after {} attempts: {} — will retry at next scheduled interval",
                    label, _MAX_ATTEMPTS, e,
                )
    return False


class RedisBackupService:
    def __init__(self, redis_manager: RedisManager, interval: int = 3600):
        self._redis_manager = redis_manager
        self._interval      = interval
        self._running       = False
        self._task: asyncio.Task | None = None

    async def _backup_loop(self) -> None:
        self._running = True
        logger.info("⏳ Redis backup service started — interval: {}s", self._interval)

        while self._running:
            try:
                next_run = datetime.now(timezone.utc) + timedelta(seconds=self._interval)
                logger.info(
                    "⏳ Next backup cycle scheduled at {} UTC (~{}s)",
                    next_run.strftime("%Y-%m-%d %H:%M:%S"), self._interval,
                )
                await asyncio.sleep(self._interval)
                if not self._running:
                    break

                client = await self._redis_manager.check_redis_connection()
                if not client:
                    logger.warning("⚠️ Redis backup: connection unavailable, skipping cycle")
                    continue

                # Never alongside the Redis cleanup: both walk the whole keyspace
                async with maintenance.exclusive("Redis backup"):
                    t0 = time.perf_counter()
                    if not await self._reconcile(client, "backup cycle"):
                        continue
                    kind = await self._backup_once(client)
                logger.success(
                    "✅ Backup cycle ({}) complete in {:.2f}s — rescheduling in {}s",
                    kind, time.perf_counter() - t0, self._interval,
                )

            except asyncio.CancelledError:
                logger.info("🛑 Redis backup loop cancelled")
                break
            except Exception as e:
                logger.error("❌ Redis backup cycle failed: {}", e)

    async def _backup_window(self) -> float | None:
        """
        Start of the previous successful backup, to back up only what changed
        since - or None for a full backup: on the first run, after a restore or
        merge (which clears the last-full mark), and every full_backup_interval_hours.
        """
        full_every = AppConfig.redis_full_backup_interval_hours * 3600
        last = await get_meta(META_LAST_BACKUP)
        last_full = await get_meta(META_LAST_FULL)
        if full_every <= 0 or last is None or last_full is None:
            return None
        if time.time() - float(last_full) >= full_every:
            return None
        return float(last)

    async def _backup_once(self, client) -> str:
        """Cleanup + backup of counters and timeseries. Returns "full" or "incremental"."""
        since = await self._backup_window()
        dataset_id = await get_backup_dataset_id()
        started = time.time()
        async with _reconcile_lock:
            await check_dataset(client, dataset_id)
            await set_meta(META_BACKED_UP, dataset_id)
        await _run_with_retry("Cleanup counter backup",    MySQLCleanup.counters)
        await _run_with_retry("Cleanup timeseries backup", MySQLCleanup.timeseries, self._interval)
        ok_counters = await _run_with_retry("Backup counters", MySQLBackup.counters, client, since_utc=since,
                                            dataset_id=dataset_id)
        ok_ts = await _run_with_retry("Backup timeseries", MySQLBackup.timeseries, client, since_utc=since,
                                      dataset_id=dataset_id)
        # Only a complete backup moves the window forward; after a failure the
        # next cycle starts from the last good one again.
        if ok_counters and ok_ts:
            if since is None:
                await discard_unrestored(client, dataset_id)
            await set_meta(META_LAST_BACKUP, str(started))
            if since is None:
                await set_meta(META_LAST_FULL, str(started))
        return "full" if since is None else "incremental"

    @staticmethod
    async def _reconcile(client, context: str, attempts: int = _MAX_ATTEMPTS) -> bool:
        """
        Before writing a backup, make sure Redis has not restarted underneath
        us: backing up a freshly emptied Redis would overwrite good rows with
        partial data. Returns False (skip this backup) if that cannot be checked.
        """
        try:
            await reconcile_with_backup(client, context, attempts)
            return True
        except Exception as e:
            logger.error("❌ Redis backup ({}): could not check Redis against the backup ({}) "
                         "- skipping so existing backup rows are not overwritten", context, e)
            return False

    async def start(self) -> None:
        if self._running:
            logger.warning("⚠️ Redis backup service already running")
            return
        global _stopping
        _stopping = False
        self._task = asyncio.create_task(self._backup_loop())
        logger.info("🚀 Started Redis backup service")

    async def stop(self) -> None:
        if not self._running:
            logger.warning("⚠️ Redis backup service already stopped")
            return

        self._running = False

        # A cycle still running would fight the final backup over the same rows
        # (lock wait timeouts, minutes of downtime). Whatever it had left to
        # write is newer than the last complete backup, so the final one covers it.
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

        # The final backup takes over a restore running in the background, with a time limit
        global _stopping
        _stopping = True
        running = list(_background)
        for task in running:
            task.cancel()
        await asyncio.gather(*running, return_exceptions=True)

        # Final backup before shutdown. Deliberately not behind
        # maintenance.exclusive(): waiting out a cleanup pass here could
        # outlast the shutdown grace period and lose the backup entirely.
        try:
            client = await self._redis_manager.check_redis_connection()
            if not client:
                return
            # Includes finishing a restore, if there is time for it
            try:
                in_step = await asyncio.wait_for(
                    self._reconcile(client, "final backup", attempts=1), _SHUTDOWN_RESTORE_S)
            except asyncio.TimeoutError:
                in_step = False
            if in_step or not await self._save_unrestored(client):
                t0 = time.perf_counter()
                logger.info("🔚 Final Redis backup on shutdown...")
                kind = await self._backup_once(client)
                logger.success("✅ Final Redis backup ({}) complete in {:.2f}s", kind, time.perf_counter() - t0)
        except Exception as e:
            logger.error("❌ Final Redis backup failed: {}", e)


    @staticmethod
    async def _save_unrestored(client) -> bool:
        """
        The restore did not finish before the shutdown: save the counts only
        Redis has. False if it did finish after all, so a backup can follow.
        """
        async with _reconcile_lock:
            t0 = time.perf_counter()
            failed = 0
            while True:
                state = None
                try:
                    _, state = await _prepare(client, "shutdown")
                    if not state:
                        return False
                    if await behind_backup(state):
                        logger.warning("⚠️ Shutdown before Redis caught up with the backup after going back to an old "
                                       "snapshot: the backup is more complete, so it is left alone")
                        return True
                    last = await get_meta(META_LAST_BACKUP)
                    await save_unrestored(client, state, float(last) if last else None)
                    break
                except Exception as e:
                    # The restore's last command can reach Redis only now: again, from where it is
                    if isinstance(e, DatasetChanged) and await pending_restore(client) != state:
                        continue
                    failed += 1
                    if failed == _MAX_ATTEMPTS:
                        raise
                    logger.warning("⚠️ Saving the live counts failed (attempt {}/{}): {} - retrying", failed, _MAX_ATTEMPTS, e)
                    await asyncio.sleep(1)
            logger.warning("⚠️ Shutdown before the Redis restore was done: live counts saved to MySQL in {:.2f}s, "
                           "the restore continues at the next start", time.perf_counter() - t0)
            return True


_reconcile_lock = asyncio.Lock()
_background: set[asyncio.Task] = set()   # reconcile_now() calls under way
_stopping = False


async def reconcile_with_backup(client, context: str, attempts: int = _MAX_ATTEMPTS) -> str:
    """
    Bring Redis and the MySQL backup back in step, without ever overwriting
    live data. Decided by the dataset id stored in Redis (DATASET_KEY) against
    the one recorded with the backup:

      same id, unfinished restore
                         An earlier restore was interrupted (error, crash,
                         shutdown) -> continue it where it stopped.
      same id            Redis still holds the data the backup came from - an
                         app restart or crash, or a Redis restart that reloaded
                         its data -> leave Redis alone. Restoring here is what
                         rewound live counters and resurrected cleaned keys.
      other id           Redis holds a different dataset (an older RDB restored
                         by hand): it is what the operator chose, so adopt it -
                         merging would add the backup's counts on top of it.
      no id, empty Redis Redis lost everything -> restore the backup in full.
      no id, data        Redis lost its data and has refilled since (Redis
                         restarted under the running app) -> merge: missing
                         keys restored, live keys incremented. Only rows backed
                         up before this Redis started are used; newer rows were
                         taken from this same Redis and are already live.
                         First run of this version (nothing recorded yet): the
                         app before it may already have restored keys Redis
                         holds, so only missing keys are restored.

    Serialised: two concurrent calls could both find no id and merge the same
    backup twice. Retried on errors: a restart often takes MySQL down with Redis,
    and an attempt continues where the previous one stopped.

    Returns a short label for logs and tests.
    """
    delay = _INITIAL_RETRY_DELAY
    for attempt in range(1, attempts):
        try:
            async with _reconcile_lock:
                return await _reconcile_unlocked(client, context)
        except Exception as e:
            logger.warning("⚠️ Redis restore ({}) failed (attempt {}/{}): {} - retrying in {}s",
                           context, attempt, attempts, e, delay)
            await asyncio.sleep(delay)   # without the lock: a shutdown must not wait for this
            delay = min(delay * 2, _MAX_RETRY_DELAY)
    async with _reconcile_lock:
        return await _reconcile_unlocked(client, context)


async def _reconcile_unlocked(client, context: str) -> str:
    outcome, state = await _prepare(client, context)
    if state:
        await _restore(client, state)
    return outcome


async def _prepare(client, context: str) -> tuple[str, str | None]:
    """Decide what Redis needs and record it. Returns the label and the state of the restore to run, if any."""
    current = await redis_dataset_id(client)
    recorded = await get_backup_dataset_id()

    state = await pending_restore(client) if current else None
    if state and current != recorded and json.loads(state)["replaces"] == recorded:
        # This restore had begun, only its id never reached MySQL
        await set_backup_dataset_id(current)
        recorded = current

    if current and current == recorded:
        if state:
            logger.warning("Redis restore ({}): continuing the restore that was interrupted at {}", context, state)
            await set_meta(META_LAST_FULL, None)   # as below; set again if Redis went back to an old snapshot
            return "resumed", state
        logger.info("Redis restore ({}): Redis still holds the data the backup came from "
                    "(dataset {}) - nothing to restore", context, current[:8])
        return "skip:same-dataset", None

    if current:
        logger.warning("Redis restore ({}): Redis holds dataset {} but the backup is from {} "
                       "(an RDB restored by hand?) - adopting the Redis data, not merging",
                       context, current[:8], recorded[:8] if recorded else "none")
        await adopt_dataset(client, current)
        return "skip:adopted", None

    uptime = await redis_uptime_s(client)
    only_absent = False
    sample = await first_data_key(client)
    if not sample:
        uptime = None   # empty Redis: every backed-up row is missing
        logger.warning("Redis restore ({}): Redis holds no data - restoring the MySQL backup", context)
    elif recorded is None:
        only_absent = True
        logger.warning("Redis restore ({}): no backup provenance yet and Redis already holds data "
                       "(e.g. {}) - restoring only keys backed up before Redis started {}s ago "
                       "and missing now; live keys are left alone", context, sample, uptime)
    else:
        logger.warning("Redis restore ({}): Redis lost the data the backup came from (dataset {}) "
                       "and refilled since it started {}s ago - merging the MySQL backup into Redis",
                       context, recorded[:8], uptime)

    # The merge can touch keys of any age: the next backup must be a full one
    await set_meta(META_LAST_FULL, None)
    state = await begin_restore(client, older_than_s=uptime, only_absent=only_absent)
    return "recovered-missing" if only_absent else "restored", state


async def _restore(client, state: str) -> None:
    t0 = time.perf_counter()
    await run_restore(client, state)
    logger.success("✅ Redis restore complete in {:.2f}s", time.perf_counter() - t0)


async def reconcile_now(redis_manager: RedisManager, context: str) -> None:
    """Fire-and-forget reconcile (e.g. right after a Redis restart is noticed)."""
    if not AppConfig.redis_mysql_backups or _stopping:
        return
    task = asyncio.current_task()
    _background.add(task)
    try:
        client = await redis_manager.check_redis_connection()
        if client:
            await reconcile_with_backup(client, context)
    except Exception as e:
        logger.error("Redis restore ({}): reconciliation failed: {} - the next backup cycle retries", context, e)
    finally:
        _background.discard(task)


class RedisRestoreService:
    """
    One-shot MySQL → Redis reconciliation, called once at leader startup before
    services begin. Only active when REDIS_MYSQL_BACKUPS = true.

      MySQL unreachable      skip (warn)
      backup tables empty    skip (fresh start)
      otherwise              reconcile_with_backup(): restore only when Redis
                             actually lost its data
    """

    def __init__(self, redis_manager: RedisManager):
        self._redis_manager = redis_manager

    async def restore(self) -> None:
        if not AppConfig.redis_mysql_backups:
            logger.info("Redis restore: REDIS_MYSQL_BACKUPS disabled — skipping")
            return

        counts = await check_backup_counts()
        if counts is None:
            logger.warning("Redis restore: MySQL unreachable — skipping restore")
            return

        counter_rows, ts_rows = counts
        if counter_rows == 0 and ts_rows == 0:
            logger.info("Redis restore: backup tables empty — no restore needed (fresh start)")
            return

        client = await self._redis_manager.check_redis_connection()
        if not client:
            logger.error("Redis restore: Redis connection unavailable — skipping restore")
            return

        logger.info("Redis restore: backup holds {} counter rows, {} timeseries rows", counter_rows, ts_rows)
        try:
            # Nothing recorded yet: only keys missing now are restored, so before webhooks create them
            for attempt in range(1, _MAX_ATTEMPTS + 1):
                try:
                    state = await pending_restore(client)
                    first_run = await get_backup_dataset_id() is None or (state and json.loads(state)["only_absent"])
                    break
                except Exception:
                    if attempt == _MAX_ATTEMPTS:
                        raise
                    await asyncio.sleep(1)
            await reconcile_with_backup(client, "startup", attempts=_MAX_ATTEMPTS if first_run else 1)
        except Exception as e:
            # Startup (webhooks, the other workers) does not wait for the retries
            logger.error("Redis restore: reconciliation failed: {} - retrying in the background", e)
            self._retry = asyncio.create_task(reconcile_now(self._redis_manager, "startup retry"))
