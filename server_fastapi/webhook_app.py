import asyncio
import os
import config as AppConfig
from fastapi import FastAPI, Response, openapi
from fastapi.staticfiles import StaticFiles
from contextlib import asynccontextmanager
from server_fastapi.routes import data_api, s2biomes_api, webhook_router
from server_fastapi.routes import health as health_api
from server_fastapi.routes.webhook_router import cleanup_semaphore
from server_fastapi import global_state
from my_redis.connect_redis import RedisManager
from server_fastapi.utils import details, secure_api
from fastapi.openapi.docs import get_swagger_ui_html
from utils.logger import setup_logging, logger
from utils.koji_geofences import KojiGeofences
from utils.leader_election import LeaderElection
from utils.global_state_manager import GlobalStateManager
import sql.connect_db as ConnectDB
from sql.utils.create_partitions import ensure_daily_partitions, ensure_monthly_partitions
from sql.tasks.partition_ensurer import DailyPartitionEnsurer, MonthlyPartitionEnsurer
from sql.tasks.golbat_pokestops import GolbatSQLPokestops
from sql.tasks.cleaners.global_partition_cleaner import build_default_cleaner
from sql.tasks.pokemon_heatmap_flusher import PokemonIVBufferFlusher
from sql.tasks.pokemon_shiny_flusher import ShinyRateBufferFlusher
from sql.tasks.shiny_odds_collector import ShinyOddsCollector
from sql.tasks.invasion_stops_flusher import InvasionsBufferFlusher
from sql.tasks.weather_flusher import WeatherBufferFlusher
from sql.tasks.weather_golbat_sync import WeatherGolbatSync
from sql.tasks.geography_flusher import GeographyBufferFlusher
from sql.tasks.quest_stops_flusher import QuestsBufferFlusher
from sql.tasks.raid_gyms_flusher import RaidsBufferFlusher
from my_redis.utils.expire_timeseries import periodic_cleanup
from my_redis.utils.redis_backup_service import RedisBackupService, RedisRestoreService, reconcile_now
from my_redis.queries.buffer import flush_guard
from utils.runtime_health import HealthReporter
from tzlocal import get_localzone
from datetime import datetime, timedelta
from utils.supersivor import Service, start_services, stop_services

# Initialize logging for THIS worker process
# Each uvicorn worker is a separate process that imports this module,
# so each worker will configure logging with its own PID
setup_logging(
    AppConfig.log_level,
    {
        "to_file": AppConfig.log_file,
        "file_path": "logs/psyduckv2.log",
        "rotation": AppConfig.log_rotation,
        "retention": AppConfig.log_retention,
        "compression": "gz",
        "show_file": True,
        "show_function": True,
        "show_process": AppConfig.uvicorn_workers > 1,
    },
)

# Log that this worker process has started (module import = worker started)
logger.info(f"[W-{os.getpid()}] Worker process started (module imported)")

# Multi-worker support:
# - Leader election ensures only one worker runs background tasks (flushers, partition ensurers, cleanup)
# - Global state is shared via Redis (geofences, timezone, pokestops)
# - All workers handle webhooks and API requests

redis_manager = RedisManager()

def detect_and_store_local_timezone():
    """Detects and loads the local machine's timezone (e.g., 'Europe/Lisbon')."""
    local_tz = get_localzone()
    global_state.user_timezone = local_tz
    logger.success(f"✅ Local timezone detected and stored: {local_tz}")


async def retry_call(coro_func, *args, max_attempts=5, initial_delay=2, delay_increment=2, **kwargs):
    """
    Retry an async function call up to `max_attempts` times with an increasing delay.

    :param coro_func: The asynchronous function to call.
    :param args: Positional arguments for the function.
    :param kwargs: Keyword arguments for the function.
    :param max_attempts: Maximum number of attempts.
    :param initial_delay: Delay before the first retry (in seconds).
    :param delay_increment: How much to increase the delay after each failed attempt.
    :return: The result of the function if successful.
    :raises Exception: If all attempts fail.
    """
    attempt = 0
    delay = initial_delay
    while attempt < max_attempts:
        try:
            result = await coro_func(*args, **kwargs)
            if result:
                return result
            else:
                raise Exception("❌ No result returned from function.")
        except Exception as e:
            attempt += 1
            if attempt >= max_attempts:
                logger.error(f"❌ Maximum attempts reached for {coro_func.__name__}.")
                raise e
            logger.warning(f"⚠️ Attempt {attempt} for {coro_func.__name__} failed: {e}. Retrying in {delay} seconds...")
            await asyncio.sleep(delay)
            delay += delay_increment

@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    FastAPI lifespan context manager with multi-worker support.

    - All workers: Initialize Redis, sync global state from Redis
    - Leader only: Run background tasks (flushers, partition ensurers, cleanup, refreshers)
    """
    worker_id = f"W-{os.getpid()}"
    logger.info(f"[{worker_id}] Lifespan startup beginning...")


    # Common initialization for ALL workers


    # Detect and store the local timezone
    detect_and_store_local_timezone()

    # Initialize database pool for this worker process
    # Each worker needs its own pool since forked processes don't share the main process's pool
    logger.info(f"[{worker_id}] Initializing database connection pool...")
    await ConnectDB.init_db()

    # Initialize Redis connection
    logger.info(f"[{worker_id}] Initializing Redis connection...")
    redis_client = await redis_manager.init_redis()
    if not redis_client:
        logger.error(f"[{worker_id}] ❌ Failed to initialize Redis connection. Exiting application.")
        raise Exception("❌ Failed to initialize Redis connection, stopping application.")
    logger.info(f"[{worker_id}] Redis connection established")

    # Set up GlobalStateManager with Redis
    GlobalStateManager.set_redis_manager(redis_manager)


    # Leader election


    leader = LeaderElection(redis_manager)
    is_leader = await leader.try_acquire()

    # Track background tasks and services only populated for leader
    background_tasks: list[tuple[asyncio.Task, str]] = []
    services: list[Service] = []
    leader_started = False

    async def start_leader_duties(takeover: bool):
        """
        Everything only the leader runs. takeover=True when a follower inherits
        the role from a leader that died: other workers are already serving
        with the published geofences, so they are not cleared, and the current
        set is kept if Koji is unreachable.
        """
        nonlocal background_tasks, services, leader_started

        if not takeover:
            # Clear any stale geofences key from the previous run so followers are forced
            # to wait until we set fresh geofences after full setup (partitions + services)
            await GlobalStateManager.clear_geofences()

        # Initialize Koji geofences - always fetch fresh from Koji on startup
        # This ensures new areas added to Koji are immediately detected
        koji_instance = KojiGeofences(AppConfig.geofence_refresh_cache_seconds)
        try:
            geofences = await retry_call(koji_instance.get_fresh_geofences)
        except Exception:
            if not takeover:
                raise
            geofences = None
        if not geofences and takeover:
            geofences = await GlobalStateManager.get_geofences() or global_state.geofences
            logger.warning(f"[{worker_id}] [LEADER] Koji unavailable during takeover - keeping the current geofences")
        if not geofences:
            logger.error("⚠️ No geofences available at startup. Exiting application.")
            raise Exception("❌ No geofences available at startup, stopping application.")

        # Store timezone in Redis for other workers
        await GlobalStateManager.set_timezone(global_state.user_timezone)

        # Sync to legacy global_state for backward compatibility
        global_state.geofences = geofences

        # Restore Redis from MySQL backup before starting services leader only
        # Followers remain blocked on wait_for_state() until set_geofences() is called below
        await RedisRestoreService(redis_manager).restore()

        # Return batches stranded by a flush that died mid-way (crash, OOM kill,
        # restart) to their buffers before the flushers start.
        client = await redis_manager.check_redis_connection()
        if client:
            recovered = await flush_guard.recover_orphans(
                client, min_age_s=flush_guard.startup_orphan_age_s(AppConfig.uvicorn_workers),
                include_legacy=True,
            )
            if recovered:
                logger.warning(f"[{worker_id}] [LEADER] 🛟 Recovered {recovered} unflushed buffer batch(es) left by a previous run")

        # Start background refresh tasks leader only

        async def safe_refresh():
            await retry_call(koji_instance.refresh_geofences)

        async def safe_refresh_pokestops():
            await retry_call(GolbatSQLPokestops.run_refresh_loop, AppConfig.pokestop_refresh_interval_seconds)

        refresh_task = asyncio.create_task(safe_refresh())
        pokestop_refresh_task = asyncio.create_task(safe_refresh_pokestops())
        cleanup_timeseries_task = asyncio.create_task(periodic_cleanup())

        background_tasks = [
            (refresh_task, "geofence refresh"),
            (pokestop_refresh_task, "pokestop refresh"),
            (cleanup_timeseries_task, "periodic cleanup"),
        ]

        # Initialize buffer flushers leader only

        pokemon_buffer_flusher = PokemonIVBufferFlusher(flush_interval=AppConfig.pokemon_flush_interval)
        shiny_rate_buffer_flusher = ShinyRateBufferFlusher(flush_interval=AppConfig.shiny_flush_interval)
        quests_buffer_flusher = QuestsBufferFlusher(flush_interval=AppConfig.quest_flush_interval)
        raids_buffer_flusher = RaidsBufferFlusher(flush_interval=AppConfig.raid_flush_interval)
        invasions_buffer_flusher = InvasionsBufferFlusher(flush_interval=AppConfig.invasion_flush_interval)
        weather_buffer_flusher = WeatherBufferFlusher(flush_interval=AppConfig.weather_flush_interval)
        weather_golbat_sync = WeatherGolbatSync(AppConfig.weather_golbat_sync_minutes,
                                                AppConfig.weather_golbat_sync_max_age_hours)
        geography_buffer_flusher = GeographyBufferFlusher(flush_interval=AppConfig.geography_flush_interval)
        orphan_sweeper = flush_guard.OrphanSweeper(redis_manager)

        # Initialize partition ensurers leader only

        partition_pokemon_ensurer = DailyPartitionEnsurer(
            ensure_interval=86400, days_back=2, days_forward=30,
            table="pokemon_iv_daily_events", column="day_date",
        )
        partition_quests_items_ensurer = DailyPartitionEnsurer(
            ensure_interval=86400, days_back=2, days_forward=30,
            table="quests_item_daily_events", column="day_date",
        )
        partition_quests_pokemon_ensurer = DailyPartitionEnsurer(
            ensure_interval=86400, days_back=2, days_forward=30,
            table="quests_pokemon_daily_events", column="day_date",
        )
        partition_raids_ensurer = DailyPartitionEnsurer(
            ensure_interval=86400, days_back=2, days_forward=30,
            table="raids_daily_events", column="day_date",
        )
        partition_invasions_ensurer = DailyPartitionEnsurer(
            ensure_interval=86400, days_back=2, days_forward=30,
            table="invasions_daily_events", column="day_date",
        )
        partition_weather_ensurer = DailyPartitionEnsurer(
            ensure_interval=86400, days_back=2, days_forward=30,
            table="weather_daily_events", column="day_date",
        )
        partition_shiny_rates_ensurer = MonthlyPartitionEnsurer(
            ensure_interval=86400, months_back=2, months_forward=12,
            table="shiny_username_rates", column="month_year",
        )
        partition_shiny_odds_ensurer = MonthlyPartitionEnsurer(
            ensure_interval=86400, months_back=2, months_forward=12,
            table="shiny_odds_hourly", column="month_year",
        )
        shiny_odds_collector = ShinyOddsCollector()
        partition_cleaner = build_default_cleaner()

        # Initialize backup service leader only

        redis_backup_service = RedisBackupService(redis_manager, interval=AppConfig.redis_backup_interval)

        # Ensure partitions exist on first run leader only

        for tbl in (
            "pokemon_iv_daily_events",
            "quests_item_daily_events",
            "quests_pokemon_daily_events",
            "raids_daily_events",
            "invasions_daily_events",
            "weather_daily_events",
        ):
            await ensure_daily_partitions(tbl, "day_date", days_back=2, days_forward=30)

        await ensure_monthly_partitions(
            table="shiny_username_rates", column="month_year",
            months_back=2, months_forward=12,
        )
        await ensure_monthly_partitions(
            table="shiny_odds_hourly", column="month_year",
            months_back=2, months_forward=12,
        )

        # Register all services leader only

        services = [
            # Pokemon IV daily
            Service("partitions:pokemon_iv_daily", AppConfig.store_sql_pokemon_aggregation,
                    partition_pokemon_ensurer.start, partition_pokemon_ensurer.stop),
            Service("flusher:pokemon_iv_daily", AppConfig.store_sql_pokemon_aggregation,
                    pokemon_buffer_flusher.start, pokemon_buffer_flusher.stop),
            # Shiny
            Service("partitions:shiny_rates_month", AppConfig.store_sql_pokemon_shiny,
                    partition_shiny_rates_ensurer.start, partition_shiny_rates_ensurer.stop),
            Service("flusher:shiny_rates", AppConfig.store_sql_pokemon_shiny,
                    shiny_rate_buffer_flusher.start, shiny_rate_buffer_flusher.stop),
            Service("partitions:shiny_odds_month", AppConfig.store_sql_shiny_odds,
                    partition_shiny_odds_ensurer.start, partition_shiny_odds_ensurer.stop),
            Service("collector:shiny_odds", AppConfig.store_sql_shiny_odds,
                    shiny_odds_collector.start, shiny_odds_collector.stop),
            # Quests
            Service("partitions:quests_item_daily", AppConfig.store_sql_quest_aggregation,
                    partition_quests_items_ensurer.start, partition_quests_items_ensurer.stop),
            Service("partitions:quests_poke_daily", AppConfig.store_sql_quest_aggregation,
                    partition_quests_pokemon_ensurer.start, partition_quests_pokemon_ensurer.stop),
            Service("flusher:quests_daily", AppConfig.store_sql_quest_aggregation,
                    quests_buffer_flusher.start, quests_buffer_flusher.stop),
            # Raids
            Service("partitions:raids_daily", AppConfig.store_sql_raid_aggregation,
                    partition_raids_ensurer.start, partition_raids_ensurer.stop),
            Service("flusher:raids_daily", AppConfig.store_sql_raid_aggregation,
                    raids_buffer_flusher.start, raids_buffer_flusher.stop),
            # Invasions
            Service("partitions:invasions_daily", AppConfig.store_sql_invasion_aggregation,
                    partition_invasions_ensurer.start, partition_invasions_ensurer.stop),
            Service("flusher:invasions_daily", AppConfig.store_sql_invasion_aggregation,
                    invasions_buffer_flusher.start, invasions_buffer_flusher.stop),
            # Weather (S2 cells)
            Service("partitions:weather_daily", AppConfig.store_sql_weather,
                    partition_weather_ensurer.start, partition_weather_ensurer.stop),
            Service("flusher:weather_daily", AppConfig.store_sql_weather,
                    weather_buffer_flusher.start, weather_buffer_flusher.stop),
            Service("weather:golbat_sync",
                    AppConfig.store_sql_weather and AppConfig.weather_golbat_sync_minutes > 0
                    and bool(AppConfig.golbat_db_name),
                    weather_golbat_sync.start, weather_golbat_sync.stop),
            # Game geography per S2 level-16 cell (cell_geography table)
            Service("flusher:cell_geography", AppConfig.store_sql_geography,
                    geography_buffer_flusher.start, geography_buffer_flusher.stop),
            # Batches stranded by failed flushes
            Service("buffers:orphan_sweeper", True, orphan_sweeper.start, orphan_sweeper.stop),
            # Partition Cleaner
            Service("partitions:cleaner", True, partition_cleaner.start, partition_cleaner.stop),
            # Redis → MySQL Backup
            Service("backup:redis_mysql", AppConfig.redis_mysql_backups,
                    redis_backup_service.start, redis_backup_service.stop),
        ]

        await start_services(services)
        leader_started = True

        # Redis restarted under us (the lock vanished with it): merge the
        # backup back in now instead of at the next backup cycle.
        leader.on_reacquired = lambda: reconcile_now(redis_manager, "Redis restart detected")

        # Now that all services and partitions are ready, publish geofences in Redis.
        # Followers are blocked on wait_for_state() until this key exists.
        await GlobalStateManager.set_geofences(geofences, expiry=AppConfig.geofence_expire_cache_seconds)
        logger.info(f"[{worker_id}] [LEADER] Geofences published — followers may now proceed")

    takeover_task: asyncio.Task | None = None

    if is_leader:
        # LEADER: Initialize state and start background tasks
        logger.info(f"[{worker_id}] [LEADER] This worker is the leader - starting background services")
        await start_leader_duties(takeover=False)

    else:

        # FOLLOWER Wait for leader to populate state, then sync

        logger.info(f"[{worker_id}] [FOLLOWER] This worker is a follower - waiting for leader state")

        # Wait for leader to populate global state in Redis. No state and no
        # live leader means the previous leader died holding the lock (it
        # expires within 30s): take over instead of exiting.
        state_available = await GlobalStateManager.wait_for_state(timeout=30.0)
        if not state_available:
            if await leader.try_acquire():
                logger.warning(f"[{worker_id}] [LEADER] No leader published state - taking over")
                await start_leader_duties(takeover=False)
            else:
                logger.error("❌ Timeout waiting for leader to populate state. Exiting.")
                raise Exception("❌ Timeout waiting for leader state, stopping application.")

        if not leader.is_leader:
            async def _on_takeover():
                try:
                    await start_leader_duties(takeover=True)
                except Exception as e:
                    logger.opt(exception=True).error(f"[{worker_id}] [LEADER] Takeover failed to start leader services: {e}")

            takeover_task = asyncio.create_task(leader.watch_for_takeover(_on_takeover))


    # Sync global state from Redis to local all workers


    await GlobalStateManager.sync_to_legacy_global_state()
    logger.info(f"[{worker_id}] Global state synced from Redis")

    health = HealthReporter(AppConfig.health_log_interval_seconds)
    await health.start()

    # YIELD. Application runs

    logger.success(f"[{worker_id}] ✅ Worker ready and accepting requests")
    yield
    logger.info(f"[{worker_id}] Received shutdown signal...")

    # Shutdown

    logger.info(f"[{worker_id}] 👋 Shutting down Webhook Receiver application.")
    await health.stop()

    if takeover_task:
        takeover_task.cancel()
        try:
            await takeover_task
        except asyncio.CancelledError:
            pass

    if leader_started:
        # Stop services leader only
        await stop_services(services)

        # Cancel background tasks leader only
        for task, name in background_tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                logger.info(f"[{worker_id}] 🛑 {name} task cancelled.")

    # Release leadership (no-op unless this worker holds it)
    await leader.release()

    # Clean up semaphore to prevent "leaked semaphore" warnings
    cleanup_semaphore()
    # Close Redis pools all workers
    await redis_manager.close_redis()
    # Close DB connection all workers
    await ConnectDB.close_db()

# Custom Swagger UI HTML template
def custom_swagger_ui_html(*args, **kwargs) -> Response:
    # Get the default HTMLResponse from FastAPI
    default_response = get_swagger_ui_html(*args, **kwargs)
    # Convert the response body (bytes) to a string.
    html_str = default_response.body.decode("utf-8")
    # Add your custom CSS and custom button
    custom_css = (
        '<style>'
        '.my-custom-button { '
        '   color: #fff; '
        '   background-color: #007BFF; '
        '   padding: 10px 20px; '
        '   border-radius: 5px; '
        '   text-decoration: none; '
        '}'
        '</style>'
    )
    #custom_button = '<a href="https://example.com/docs" target="_blank" class="my-custom-button">Custom Docs</a>'
    # Insert the custom CSS and button before the closing </head>
    favicon_link = '<link rel="icon" href="/static/psyduck.ico" type="image/x-icon">'
    html_str = html_str.replace('</head>', f'{favicon_link}{custom_css}</head>')
    #html_str = html_str.replace('</head>', f'{favicon_link}{custom_css}{custom_button}</head>')
    # Return a new Response with the modified HTML
    return Response(content=html_str, media_type="text/html")

# Customise FastAPI instance.
app = FastAPI(
    title=details.TITLE,
    description=details.DESCRIPTION,
    version=details.VERSION,
    openapi_tags=details.TAGS_METADATA,
    docs_url=None,   # Swagger UI available at /docs
    redoc_url=None,    # Disable ReDoc UI
    lifespan=lifespan,
)

app.add_middleware(secure_api.AllowedPathsMiddleware)
@app.get("/docs", include_in_schema=False)
async def custom_swagger_ui():
    return custom_swagger_ui_html(
        openapi_url=app.openapi_url,
        title=f"{app.title} - UI"
    )
# Mount static folder to serve favicon and other assets
app.mount("/static", StaticFiles(directory="server_fastapi/static"), name="static")
# Include the webhook router
app.include_router(webhook_router.router)
# Include the Data retriving router
app.include_router(data_api.router)
# Raw spawn / weather rows for S2Biomes
app.include_router(s2biomes_api.router)
# Liveness / dependency health
app.include_router(health_api.router)
