import asyncio
import json
from redis.exceptions import ConnectionError as RedisConnectionError, TimeoutError as RedisTimeoutError
import config as AppConfig
from my_redis.queries.buffer import raids_bulk_buffer
from my_redis.queries.updates.pokemons import (
    pokemon_timeseries,
    pokemon_counterseries,
    pokemon_hourly_counterseries,
    pokemon_daily_counterseries,
    pokemon_tth_counterseries,
    pokemon_tth_timeseries,
    pokemon_tth_hourly_counterseries,
    pokemon_tth_daily_counterseries,
    pokemon_weather_iv_counterseries,
    pokemon_active
)
from my_redis.queries.updates.raids.raid_events import stage_raid
from my_redis.queries.updates.invasions import invasion_events
from my_redis.queries.updates.quests import (
    quests_timeseries,
    quests_counterseries,
    quests_hourly_counterseries,
    quests_daily_counterseries
)
from my_redis.connect_redis import RedisManager
from my_redis.queries.buffer.pokemon_bulk_buffer import PokemonIVRedisBuffer, ShinyRateRedisBuffer
from my_redis.queries.buffer.quests_bulk_buffer import QuestsRedisBuffer
from my_redis.queries.buffer.raids_bulk_buffer import RaidsRedisBuffer
from my_redis.queries.buffer.invasions_bulk_buffer import InvasionsRedisBuffer
from my_redis.queries.buffer.weather_bulk_buffer import WeatherRedisBuffer
from my_redis.queries.buffer.geography_bulk_buffer import GeographyRedisBuffer
from my_redis.queries.updates.max_battles.max_battle_counterseries import stage_max_battle_counters
from my_redis.queries.updates.tappables.tappable_counterseries import stage_tappable_counters
from utils.logger import logger

redis_manager = RedisManager()
pokemon_buffer = PokemonIVRedisBuffer()
shiny_buffer = ShinyRateRedisBuffer()
quests_buffer = QuestsRedisBuffer()
raids_buffer = RaidsRedisBuffer()
invasions_buffer = InvasionsRedisBuffer()
weather_buffer = WeatherRedisBuffer()
geography_buffer = GeographyRedisBuffer()

# The per-event summary (ten json.dumps per Pokémon) is only ever logged at
# DEBUG, so it is only built at DEBUG.
_DEBUG = str(AppConfig.log_level).upper() == "DEBUG"
_DISABLED = {"status": "DISABLED"}


def _summary(header: str, updates: dict) -> str:
    lines = [header, "Updates:"]
    lines += [f"  - {name}: {json.dumps(value, indent=2)}" for name, value in updates.items()]
    return "\n".join(lines) + "\n"


# Kept short: the request (and its in-flight events) is held while it waits.
_RETRY_DELAYS_S = (0.25, 0.5)


async def _execute(pipe):
    # execute() empties the pipeline even when it fails, so a retry must queue the
    # commands again. Only connection errors and timeouts are retried; the failed
    # attempt may still have reached Redis, so increments not behind a count_once
    # marker can be applied twice.
    stack = list(pipe.command_stack)
    for delay in (*_RETRY_DELAYS_S, None):
        try:
            results = await pipe.execute()
            break
        except (RedisConnectionError, RedisTimeoutError) as e:
            if delay is None:
                raise
            logger.warning(f"⚠️ Redis pipeline failed ({e}); re-sending {len(stack)} commands in {delay}s")
            await asyncio.sleep(delay)
            pipe.command_stack = list(stack)
    for res in results or ():
        if isinstance(res, Exception):
            raise res
    return results


async def process_pokemon_data(filtered_data):
    """
    Process one filtered Pokémon event: timeseries, counters, live set and the
    SQL buffers, all queued on one pipeline - a single Redis round trip.
    """
    if not filtered_data:
        logger.error("❌ No data provided to process_pokemon_data.")
        return None

    # Use fast retry for webhook processing to avoid data loss
    client = await redis_manager.get_connection_with_retry(max_attempts=3, delay=0.3)
    if not client:
        logger.error("❌ Redis is not connected after retries. Cannot process Pokémon data.")
        return None

    updates = {}
    async with client.pipeline(transaction=False) as pipe:
        updates["Timeseries Total"] = (await pokemon_timeseries.add_pokemon_timeseries_event(filtered_data, pipe)
                                       if AppConfig.store_pokemon_timeseries else _DISABLED)
        updates["Counter Weekly Total"] = await pokemon_counterseries.update_total_pokemon_counter(filtered_data, pipe)
        updates["Counter Hourly Total"] = await pokemon_hourly_counterseries.update_pokemon_hourly_counter(filtered_data, pipe)
        updates["Counter Daily Total"] = await pokemon_daily_counterseries.update_daily_pokemon_counter(filtered_data, pipe)
        updates["TTH Timeseries"] = (await pokemon_tth_timeseries.add_tth_timeseries_pokemon_event(filtered_data, pipe)
                                     if AppConfig.store_pokemon_tth_timeseries else _DISABLED)
        updates["TTH Weekly Counter"] = await pokemon_tth_counterseries.update_tth_pokemon_counter(filtered_data, pipe)
        updates["TTH Hourly Counter"] = await pokemon_tth_hourly_counterseries.update_tth_pokemon_hourly_counter(filtered_data, pipe)
        updates["TTH Daily Counter"] = await pokemon_tth_daily_counterseries.update_tth_pokemon_daily_counter(filtered_data, pipe)
        updates["Counter Weather"] = await pokemon_weather_iv_counterseries.update_pokemon_weather_iv(filtered_data, pipe)
        # Live set: sorted set scored by disappear_time
        updates["Active Live Set"] = (await pokemon_active.add_pokemon_active_event(filtered_data, pipe)
                                      if AppConfig.store_active_pokemon else _DISABLED)
        # SQL buffers ride on the same pipeline (no round trip of their own)
        if AppConfig.store_sql_pokemon_aggregation:
            updates["IV Buffer"] = pokemon_buffer.stage(pipe, filtered_data)
        if AppConfig.store_sql_pokemon_shiny:
            updates["Shiny Buffer"] = shiny_buffer.stage(pipe, filtered_data)
        if AppConfig.store_sql_geography and filtered_data.get("geography"):
            updates["Geography Buffer"] = geography_buffer.stage(pipe, filtered_data)

        await _execute(pipe)

    if not _DEBUG:
        return "OK"
    structured_result = _summary(
        f"Pokémon ID: {filtered_data['pokemon_id']}\nForm: {filtered_data['form']}\nArea: {filtered_data['area_name']}",
        updates,
    )
    logger.debug(f"✅ Processed Pokémon {filtered_data['pokemon_id']} in area {filtered_data['area_name']} - Updates: {structured_result}")
    return structured_result


async def process_raid_data(filtered_data):
    """
    Process one filtered Raid event: timeseries, counters and the SQL buffer on
    one pipeline - a single Redis round trip.
    """
    if not filtered_data:
        logger.error("❌ No data provided to process_raid_data.")
        return None

    # Use fast retry for webhook processing to avoid data loss
    client = await redis_manager.get_connection_with_retry(max_attempts=3, delay=0.3)
    if not client:
        logger.error("❌ Redis is not connected after retries. Cannot process Raid data.")
        return None

    try:
        updates = {}
        async with client.pipeline(transaction=False) as pipe:
            updates["Raid Counters + Timeseries"] = stage_raid(filtered_data, pipe)
            if AppConfig.store_sql_raid_aggregation:
                updates["Raid Buffer"] = raids_buffer.stage(pipe, filtered_data)
            await _execute(pipe)

        if not _DEBUG:
            return "OK"
        structured_result = _summary(
            f"Raid Pokémon ID: {filtered_data['raid_pokemon']}\nRaid Level: {filtered_data['raid_level']}\n"
            f"Raid Form: {filtered_data['raid_form']}\nArea: {filtered_data['area_name']}",
            updates,
        )
        logger.debug(f"✅ Processed Raid {filtered_data['raid_pokemon']} in area {filtered_data['area_name']} - Updates: {structured_result}")
        return structured_result

    except Exception as e:
        logger.error(f"❌ Error processing Raid event data in parser_data: {e}")
        return None


async def process_quest_data(filtered_data):
    """
    Process one filtered Quest event: timeseries, counters and the SQL buffer on
    one pipeline - a single Redis round trip.
    """
    if not filtered_data:
        logger.error("❌ No data provided to process_quest_data.")
        return None

    # Use fast retry for webhook processing to avoid data loss
    client = await redis_manager.get_connection_with_retry(max_attempts=3, delay=0.3)
    if not client:
        logger.error("❌ Redis is not connected after retries. Cannot process Quest data.")
        return None

    try:
        updates = {}
        async with client.pipeline(transaction=False) as pipe:
            updates["Quest Timeseries Total"] = (await quests_timeseries.add_timeseries_quest_event(filtered_data, pipe)
                                                 if AppConfig.store_quests_timeseries else _DISABLED)
            updates["Quest Weekly Counter Total"] = await quests_counterseries.update_quest_counter(filtered_data, pipe)
            updates["Quest Hourly Counter Total"] = await quests_hourly_counterseries.update_quest_hourly_counter(filtered_data, pipe)
            updates["Quest Daily Counter Total"] = await quests_daily_counterseries.update_quest_daily_counter(filtered_data, pipe)
            if AppConfig.store_sql_quest_aggregation:
                updates["Quest Buffer"] = quests_buffer.stage(pipe, filtered_data)
            await _execute(pipe)

        if not _DEBUG:
            return "OK"
        with_ar = filtered_data.get("ar_type") is not None
        mode = "AR" if with_ar else "Normal"
        reward_type = filtered_data.get("reward_ar_type" if with_ar else "reward_normal_type")
        structured_result = _summary(
            f"Quest Type: {mode}\nQuest Reward Type: {reward_type}\nArea: {filtered_data['area_name']}",
            updates,
        )
        logger.debug(f"✅ Processed Quest {mode} in area {filtered_data['area_name']} - Updates: {structured_result}")
        return structured_result

    except Exception as e:
        logger.error(f"❌ Error processing Quest event data in parser_data: {e}")
        return None


async def process_invasion_data(filtered_data):
    """
    Process one filtered Invasion event: timeseries, counters and the SQL
    buffer on one pipeline - a single Redis round trip.
    """
    if not filtered_data:
        logger.error("❌ No data provided to process_invasion_data.")
        return None

    # Use fast retry for webhook processing to avoid data loss
    client = await redis_manager.get_connection_with_retry(max_attempts=3, delay=0.3)
    if not client:
        logger.error("❌ Redis is not connected after retries. Cannot process Invasion data.")
        return None

    try:
        updates = {}
        async with client.pipeline(transaction=False) as pipe:
            counted_at = invasion_events.stage_invasion(filtered_data, pipe)
            if AppConfig.store_sql_invasion_aggregation:
                updates["Invasion Buffer"] = invasions_buffer.stage(pipe, filtered_data)
            counted = (await _execute(pipe))[counted_at]
        # Counted before under other values (confirmed, or a decoy revealed): move that count
        if isinstance(counted, (str, bytes)):
            counted = await invasion_events.move(client, filtered_data, counted)
            updates["Invasion Counters + Timeseries"] = "MOVED" if counted else "SKIPPED"
        else:
            updates["Invasion Counters + Timeseries"] = "COUNTED" if counted else "SKIPPED"

        if not _DEBUG:
            return "OK"
        structured_result = _summary(
            f"Invasion Type ID: {filtered_data['invasion_type']}\nInvasion Grunt Type: {filtered_data['invasion_grunt_type']}\n"
            f"Invasion Confirmed: {filtered_data['invasion_confirmed']}\nArea: {filtered_data['area_name']}",
            updates,
        )
        logger.debug(f"✅ Processed Invasion {filtered_data['invasion_type']} in area {filtered_data['area_name']} - Updates: {structured_result}")
        return structured_result

    except Exception as e:
        logger.error(f"❌ Error processing Invasion event data in parser_data: {e}")
        return None


async def process_weather_data(filtered_data):
    """
    Process one weather change (S2 cell): SQL buffer only - weather has no
    Redis counters or timeseries.
    """
    if not filtered_data:
        logger.error("❌ No data provided to process_weather_data.")
        return None
    if not AppConfig.store_sql_weather:
        return "DISABLED"

    client = await redis_manager.get_connection_with_retry(max_attempts=3, delay=0.3)
    if not client:
        logger.error("❌ Redis is not connected after retries. Cannot process Weather data.")
        return None

    try:
        async with client.pipeline(transaction=False) as pipe:
            staged = weather_buffer.stage(pipe, filtered_data)
            await _execute(pipe)
        return "OK" if staged else None

    except Exception as e:
        logger.error(f"❌ Error processing Weather event data in parser_data: {e}")
        return None


async def _stage_and_run(label: str, stage, filtered_data):
    """Max battles and tappables: Redis counters only, one pipeline per event."""
    client = await redis_manager.get_connection_with_retry(max_attempts=3, delay=0.3)
    if not client:
        logger.error(f"❌ Redis is not connected after retries. Cannot process {label} data.")
        return None
    try:
        async with client.pipeline(transaction=False) as pipe:
            result = stage(filtered_data, pipe)
            await _execute(pipe)
        return "OK" if not _DEBUG else f"{label} in {filtered_data['area_name']}: {result}"
    except Exception as e:
        logger.error(f"❌ Error processing {label} event data in parser_data: {e}")
        return None


async def process_max_battle_data(filtered_data):
    """Count each battle of a max-battle station once (Redis daily + weekly counters)."""
    if not filtered_data:
        return None
    if not AppConfig.store_max_battles:
        return "DISABLED"
    return await _stage_and_run("Max Battle", stage_max_battle_counters, filtered_data)


async def process_tappable_data(filtered_data):
    """Count each tappable once (Redis hourly, daily + weekly counters)."""
    if not filtered_data:
        return None
    if not AppConfig.store_tappables:
        return "DISABLED"
    return await _stage_and_run("Tappable", stage_tappable_counters, filtered_data)
