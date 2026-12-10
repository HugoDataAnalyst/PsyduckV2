"""
Count an invasion once, and keep that one count on its latest known values.

Golbat re-sends an invasion when its expiration, character, confirmed flag or
lineup changes. Expiration/lineup re-sends must not count again; a confirmation
(confirmed 0 -> 1, sometimes with a new character: a decoy grunt revealed) must
move the count to the confirmed field instead of adding a second one.

The marker seen:invasion:{incident id} holds what the invasion is counted
under: the confirmed flag, then one "key\\tfield" line per incremented field.

  stage()  (on the webhook pipeline, declared keys only)
    no marker          -> increment everything, set the marker        -> 1
    same as marker     -> nothing (expiration / lineup re-send)       -> 0
    marker confirmed,
    event unconfirmed  -> nothing (never undo a confirmation)         -> 0
    different          -> nothing yet, return the marker              -> str

  move()   (only for a returned marker: once per confirmation at most)
    decrement the marker's fields, increment the new ones, replace the
    marker - only if the marker is still the one returned (compare-and-set).

Two calls because Lua scripts may only touch the keys they declare, and the
old keys (the timeseries key carries grunt + confirmed) are only known from
the marker.
"""
from __future__ import annotations

import time
from datetime import datetime, timedelta

import config as AppConfig

MIN_TTL_S = 60
# Kept past the expiration so a late re-send still finds the marker.
MARKER_GRACE_S = 3600

_STAGE = """
local cur = redis.call('GET', KEYS[1])
if not cur then
  redis.call('SET', KEYS[1], ARGV[2], 'EX', ARGV[1])
  for i = 2, #KEYS do
    redis.call('HINCRBY', KEYS[i], ARGV[i + 2], 1)
  end
  return 1
end
if cur == ARGV[2] then return 0 end
if string.sub(cur, 1, 1) == '1' and ARGV[3] == '0' then return 0 end
return cur
"""

_MOVE = """
if redis.call('GET', KEYS[1]) ~= ARGV[2] then return 0 end
local n_old = tonumber(ARGV[4])
for i = 1, n_old do
  local key, field = KEYS[i + 1], ARGV[i + 4]
  if redis.call('HEXISTS', key, field) == 1 and redis.call('HINCRBY', key, field, -1) <= 0 then
    redis.call('HDEL', key, field)
  end
end
for i = n_old + 2, #KEYS do
  redis.call('HINCRBY', KEYS[i], ARGV[i + 3], 1)
end
redis.call('SET', KEYS[1], ARGV[3], 'EX', ARGV[1])
return 1
"""


def _fields(data: dict) -> list[tuple[str, str]]:
    area = data["area_name"]
    display_type = data["invasion_type"]
    character = data["invasion_character"]
    grunt = data["invasion_grunt_type"]
    confirmed = int(bool(data["invasion_confirmed"]))

    seen = datetime.fromtimestamp(data["invasion_first_seen"])
    monday = (seen - timedelta(days=seen.weekday())).strftime("%Y%m%d")
    field = f"{display_type}:{character}:{grunt}:{confirmed}:total"
    fields = [
        (f"counter:invasion:{area}:{monday}", field),
        (f"counter:invasion_hourly:{area}:{seen.strftime('%Y%m%d%H')}", field),
        (f"counter:invasion_daily:{area}:{seen.strftime('%Y%m%d')}", field),
    ]
    if AppConfig.store_invasions_timeseries:
        bucket = str((data["invasion_first_seen"] // 60) * 60)
        fields.append((f"ts:invasion:total:{area}:{display_type}:{grunt}:{confirmed}", bucket))
    return fields


def _state(confirmed: int, fields: list[tuple[str, str]]) -> str:
    return "\n".join([str(confirmed)] + [f"{key}\t{field}" for key, field in fields])


def _ttl(data: dict) -> int:
    return max(MIN_TTL_S, int(data["invasion_expire_utc"] - time.time() + MARKER_GRACE_S))


def _marker(data: dict) -> str:
    return f"seen:invasion:{data['invasion_id']}"


def stage_invasion(data: dict, pipe) -> int:
    """Queue the count-once call; returns its index in the pipeline's results."""
    confirmed = int(bool(data["invasion_confirmed"]))
    fields = _fields(data)
    pipe.eval(
        _STAGE, 1 + len(fields), _marker(data), *[key for key, _ in fields],
        _ttl(data), _state(confirmed, fields), confirmed, *[field for _, field in fields],
    )
    return len(pipe.command_stack) - 1


async def move(client, data: dict, marker_value: str | bytes) -> int:
    """Move the invasion's count from what `marker_value` recorded to the event's values."""
    if isinstance(marker_value, bytes):
        marker_value = marker_value.decode()
    old = [tuple(line.split("\t", 1)) for line in marker_value.split("\n")[1:]]
    confirmed = int(bool(data["invasion_confirmed"]))
    new = _fields(data)
    return await client.eval(
        _MOVE, 1 + len(old) + len(new), _marker(data), *[key for key, _ in old], *[key for key, _ in new],
        _ttl(data), marker_value, _state(confirmed, new), len(old),
        *[field for _, field in old], *[field for _, field in new],
    )
