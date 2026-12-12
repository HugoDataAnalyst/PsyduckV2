import time
from datetime import datetime, timedelta

import config as AppConfig
from my_redis.queries.updates import count_once

# Golbat keeps sending a raid while it is up: kept past its end so a late re-send
# still finds the marker.
MARKER_GRACE_S = 3600


def stage_raid(data: dict, pipe) -> dict:
    """
    Count a raid once, whatever Golbat re-sends (RSVP changes, RSVP clear at
    battle start): counters and timeseries behind one count_once marker.

    Keys:   counter:raid_total:{area}:{monday YYYYMMDD}
            counter:raid_hourly:{area}:{YYYYMMDDHH}
            counter:raid_daily:{area}:{YYYYMMDD}
            ts:raids_total:{total|costume|exclusive|ex_raid_eligible}:{area}:{pokemon}:{level}:{form}
    Field:  {pokemon}:{level}:{form}:{costume}:{is_exclusive}:{ex_eligible}:total (counters),
            the raid start minute (timeseries)
    Marker: seen:raid:{gym}:{spawn}, kept until the raid ends (+ grace).

    Bucketed by the (area-local) raid start.
    """
    area = data["area_name"]
    pokemon = data["raid_pokemon"]
    level = data["raid_level"]
    form = data["raid_form"]
    costume = data["raid_costume"]
    is_exclusive = data["raid_is_exclusive"]
    ex_eligible = data["raid_ex_raid_eligible"]

    start = datetime.fromtimestamp(data["raid_start"])
    monday = (start - timedelta(days=start.weekday())).strftime("%Y%m%d")
    field = f"{pokemon}:{level}:{form}:{costume}:{is_exclusive}:{ex_eligible}:total"
    increments = [
        (f"counter:raid_total:{area}:{monday}", field, 1),
        (f"counter:raid_hourly:{area}:{start.strftime('%Y%m%d%H')}", field, 1),
        (f"counter:raid_daily:{area}:{start.strftime('%Y%m%d')}", field, 1),
    ]
    if AppConfig.store_raids_timeseries:
        bucket = str((data["raid_start"] // 60) * 60)
        increments.append((f"ts:raids_total:total:{area}:{pokemon}:{level}:{form}", bucket, 1))
        if costume and str(costume) != "0":
            increments.append((f"ts:raids_total:costume:{area}:{pokemon}:{level}:{form}", bucket, 1))
        if is_exclusive == 1:
            increments.append((f"ts:raids_total:exclusive:{area}:{pokemon}:{level}:{form}", bucket, 1))
        if ex_eligible == 1:
            increments.append((f"ts:raids_total:ex_raid_eligible:{area}:{pokemon}:{level}:{form}", bucket, 1))

    count_once.stage(
        pipe,
        f"seen:raid:{data['raid_gym_id']}:{data['raid_spawn_utc']}",
        data["raid_end_utc"] - time.time() + MARKER_GRACE_S,
        increments,
    )
    return {"raid": len(increments)}
