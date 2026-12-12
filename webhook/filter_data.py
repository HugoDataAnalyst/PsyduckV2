import config as AppConfig
from server_fastapi import global_state
from utils.logger import logger
from utils.safe_values import normalize_encounter_id, _safe_int
from shapely import STRtree
from shapely.geometry import Point, Polygon
from zoneinfo import ZoneInfo
from datetime import datetime
import pytz
import math
import re
import time

# Spatial index over the current geofence list, rebuilt only when the list
# changes (GlobalStateManager hands out the same list object until it refreshes).
# Before, every event built a shapely Polygon for each geofence in turn - all of
# them for a point outside every area.
_geofence_index: dict = {"source": None, "tree": None, "polygons": []}


def _geofence_tree(geofences: list) -> STRtree:
    if _geofence_index["source"] is not geofences:
        polygons = [Polygon(g["coordinates"][0]) for g in geofences]
        _geofence_index.update(source=geofences, tree=STRtree(polygons), polygons=polygons)
    return _geofence_index["tree"]


_MACHINE_OFFSET_TTL = 60  # seconds; a DST change shows up within a minute
_machine_offset_cache: dict = {}

class WebhookFilter:
    """Filters incoming webhook data based on type and geofence location."""

    def __init__(self, allowed_types, geofences):
        """
        Initialize webhook filter with specific types and latest geofences.

        :param allowed_types: Set of allowed webhook types (e.g., {"pokemon", "raid"}).
        :param geofences: Cached geofences from FastAPI startup.
        """
        self.allowed_types = allowed_types
        self.geofences = geofences  # ✅ Inject geofences dynamically
        self.user_timezone = global_state.user_timezone

    # Golbat seen_type values whose stats were actually observed in an encounter.
    # Everything else (wild, lure_wild, nearby_stop, nearby_cell) is rejected:
    # nearby_* carry approximate coordinates, and with Golbat's derive_iv on a
    # wild/lure_wild spawn can arrive with derived (not observed) IVs.
    # Full list of Golbat seen_type values - uncomment to accept one.
    ENCOUNTERED_SEEN_TYPES = frozenset({
        "encounter",                  # Encountered - exact current IVs
        "lure_encounter",             # Encountered at a lure
        "tappable_encounter",         # Encountered from a tappable
        "tappable_lure_encounter",    # Encountered from a lured tappable
        # "wild",                     # Seen in the wild - accurate location, no IVs (derived IVs if derive_iv is on)
        # "lure_wild",                # Seen at a lure - no IVs (derived IVs if derive_iv is on)
        # "nearby_stop",              # Seen near a Pokéstop - location is the Pokéstop's, not the Pokémon's
        # "nearby_cell",              # Seen in an S2 cell - no accurate location
    })

    # Helper functions
    HEX_RE = re.compile(r"^[0-9a-fA-F]+$")

    @staticmethod
    def _valid_spawnpoint_id(v) -> bool:
        if v is None:
            return False
        s = str(v).strip()
        if not s:
            return False
        # accept hex only; optionally constrain length
        return bool(WebhookFilter.HEX_RE.fullmatch(s)) and (8 <= len(s) <= 32)

    GEOGRAPHY_FIELDS = ("landform", "moisture", "landcover", "temperature", "park_status", "settlement")

    @staticmethod
    def _parse_geography(raw) -> dict | None:
        """Golbat's per-encounter game geography -> small ints (None when absent or out of 0-255), features as a
        bitmask with bit (1 << v) per VistaFeature v. None when the message carries no geography."""
        if not isinstance(raw, dict):
            return None
        geo = {}
        for name in WebhookFilter.GEOGRAPHY_FIELDS:
            v = _safe_int(raw.get(name), None)
            geo[name] = v if v is not None and 0 <= v <= 255 else None
        features = raw.get("features")
        mask = 0
        for f in features if isinstance(features, list) else ():
            v = _safe_int(f, None)
            if v is not None and 0 <= v <= 7:
                mask |= 1 << v
        geo["features"] = mask if isinstance(features, list) else None
        return geo

    @staticmethod
    def _valid_coords(lat, lon) -> bool:
        try:
            lat = float(lat); lon = float(lon)
            return (
                math.isfinite(lat) and math.isfinite(lon) and
                (-90.0 <= lat <= 90.0) and (-180.0 <= lon <= 180.0)
            )
        except Exception:
            return False

    @staticmethod
    def get_machine_offset(user_timezone) -> int:
        """Get the machine's current UTC offset in hours (cached for a minute - it is asked per event)."""
        cache_key = str(user_timezone)
        cached = _machine_offset_cache.get(cache_key)
        now_mono = time.monotonic()
        if cached and now_mono < cached[0]:
            return cached[1]
        offset = WebhookFilter._compute_machine_offset(user_timezone)
        _machine_offset_cache[cache_key] = (now_mono + _MACHINE_OFFSET_TTL, offset)
        return offset

    @staticmethod
    def _compute_machine_offset(user_timezone) -> int:
        try:
            if isinstance(user_timezone, str):
                try:
                    tz = pytz.timezone(user_timezone)
                except (pytz.UnknownTimeZoneError, AttributeError):
                    tz = ZoneInfo(user_timezone)
            else:
                tz = user_timezone

            now = datetime.now(tz)
            return int(now.utcoffset().total_seconds() // 3600)
        except Exception as e:
            logger.error(f"❌ Error getting timezone offset: {e}")
            return 0  # Fallback to UTC

    @staticmethod
    def correct_and_convert_timestamp(
        received_ts: int,
        machine_offset: int,
        area_offset: int,
        geofence_name: str
    ) -> tuple[int, int]:
        """
        Correct the received timestamp and convert to both true UTC and local display time.

        Args:
            received_ts: Timestamp received from webhook (seconds)
            machine_offset: Sender machine's UTC offset (hours)
            area_offset: Pokémon area's UTC offset (hours)
            geofence_name: For logging purposes

        Returns:
            tuple: (true_utc, display_time) both in seconds
        """
        # Step 1: Convert received timestamp to true UTC
        true_utc = received_ts - (machine_offset * 3600)

        # Step 2: Calculate local display time
        display_time = true_utc + (area_offset * 3600)

        logger.debug(
            f"🕒 Time Correction | Area: {geofence_name} (UTC+{area_offset}) | "
            f"📥 Received: {received_ts} ({datetime.fromtimestamp(received_ts).strftime('%H:%M')}) | "
            f"🖥️ Machine UTC 🕒 Offset: {machine_offset} | "
            f"💯 True UTC: {true_utc} ({datetime.fromtimestamp(true_utc).strftime('%H:%M')} UTC) | "
            f"🏙️ Local Time: {display_time} ({datetime.fromtimestamp(display_time).strftime('%H:%M')})"
        )

        return true_utc, display_time

    @staticmethod
    def quest_filter_criteria(message: dict) -> bool:
        """
        Returns True if the message passes basic quest criteria:
        - Contains mandatory fields: "type", "with_ar", "latitude", and "longitude"
        - Contains at least one reward with a valid structure.
        """
        basic_checks = all(key in message for key in ["type", "with_ar", "latitude", "longitude"])
        logger.debug(f"▶️ Quest filter basic checks: {basic_checks} for message: {message.get('type')}")

        rewards = message.get("rewards", [])
        rewards_check = False
        if isinstance(rewards, list) and rewards:
            logger.debug(f"🔍 Found {len(rewards)} rewards in message.")
            for reward in rewards:
                if "type" in reward and "info" in reward:
                    info = reward["info"]
                    # Each reward info must have either (pokemon_id) or (item_id and amount) or (amount)
                    if ("pokemon_id" in info) or (("item_id" in info) and ("amount" in info)) or ("amount" in info):
                        rewards_check = True
                        logger.debug(f"☑️ Reward passed criteria: {reward}")
                    else:
                        logger.warning(f"⚠️ Reward failed criteria (missing required info): {reward}")
                        rewards_check = False
                        break
                else:
                    logger.warning(f"⚠️ Reward missing 'type' or 'info': {reward}")
                    rewards_check = False
                    break
        else:
            logger.debug("❌ No rewards found in message or rewards is not a list.")
        result = basic_checks and rewards_check
        logger.debug(f"✅ Quest filter criteria result: {result}")
        return result

    @staticmethod
    def extract_quest_rewards(quest_rewards: list) -> list:
        """
        Extracts raw reward details from a list of quest rewards.
        Returns a list of reward dictionaries.
        """
        extracted = []
        logger.debug(f"▶️ Extracting rewards from list with {len(quest_rewards)} items.")
        for reward in quest_rewards:
            info = reward.get("info", {})
            reward_data = {
                "reward_type": reward.get("type"),  # Always extract reward type
                "pokemon_id": info.get("pokemon_id"),
                "form_id": info.get("form_id"),
                "item_id": info.get("item_id"),
                "amount": info.get("amount")
            }
            logger.debug(f"☑️ Extracted reward: {reward_data}")
            extracted.append(reward_data)
        logger.debug(f"✅ Extracted {len(extracted)} rewards.")
        return extracted

    @staticmethod
    def process_first_reward(rewards: list, with_ar: bool) -> dict:
        """
        Processes only the first reward in the list and formats the keys.
        Returns a dictionary with processed reward fields.
        """
        processed = {}
        if rewards:
            reward = rewards[0]
            reward_prefix = "reward_ar_" if with_ar else "reward_normal_"
            logger.debug(f"▶️ Processing first reward with prefix '{reward_prefix}': {reward}")
            if reward.get("pokemon_id") is not None:
                processed[f"{reward_prefix}poke_id"] = reward.get("pokemon_id")
                processed[f"{reward_prefix}poke_form"] = reward.get("form_id")
                logger.debug(f"☑️ Set {reward_prefix}poke_id and {reward_prefix}poke_form.")
            if reward.get("item_id") is not None:
                processed[f"{reward_prefix}item_id"] = reward.get("item_id")
                processed[f"{reward_prefix}item_amount"] = reward.get("amount")
                logger.debug(f"☑️ Set {reward_prefix}item_id and {reward_prefix}item_amount.")
            elif reward.get("amount") is not None and reward.get("pokemon_id") is None and reward.get("item_id") is None:
                processed[f"{reward_prefix}item_amount"] = reward.get("amount")
                logger.debug(f"☑️ Set {reward_prefix}item_amount from amount field.")
            # Set the reward type field
            if with_ar:
                processed["reward_ar_type"] = reward.get("reward_type")
                logger.debug(f"☑️ Set reward_ar_type: {processed['reward_ar_type']}.")
            else:
                processed['reward_normal_type'] = reward.get('reward_type')
                logger.debug(f"☑️ Set reward_normal_type: {processed['reward_normal_type']}.")
        else:
            logger.debug("❌ No rewards to process in process_first_reward.")
        return processed

    @staticmethod
    async def calculate_despawn_time(disappear_time, first_seen):
        """Calculate the despawn time for a Pokémon based on its disappear time and first seen time."""
        if disappear_time is None or first_seen is None:
            return None

        time_diff = disappear_time - first_seen
        total_seconds = time_diff // 1
        logger.debug(f"▶️ Despawn timer: {total_seconds}s")
        return total_seconds

    @staticmethod
    def calculate_iv(attack, defense, stamina):
        """Calculate Pokémon IV percentage and round to 2 decimal places."""
        iv = round(((attack + defense + stamina) / 45) * 100, 2)
        return iv

    @staticmethod
    def extract_pvp_ranks(pvp_data):
        """Extract top 1 PVP rankings for Great, Little, and Ultra leagues."""
        ranks = {f'pvp_{category}_rank': None for category in ['great', 'little', 'ultra']}

        if pvp_data:
            for category in ['great', 'little', 'ultra']:
                category_data = pvp_data.get(category, [])
                top_ranks = sorted([entry.get('rank') for entry in category_data if entry.get('rank') is not None])
                # Store only if in Top 1
                ranks[f'pvp_{category}_rank'] = [rank for rank in top_ranks if rank == 1] or None

        return ranks

    async def is_inside_geofence(self, latitude, longitude):
        """Check if given coordinates are inside the latest cached geofences
            Returns a tuple (inside: bool, geofence_id: int or None)
        """
        try:
            if not self.geofences:
                logger.warning("⚠️ No geofences available. Accepting all data by default.")
                return True, None, None, None  # ✅ Accept data if no geofences exist

            point = Point(longitude, latitude)  # ✅ Create a point with (lon, lat)

            # Indices of every geofence containing the point; the lowest one is
            # the first match in list order, as the old linear scan returned.
            hits = _geofence_tree(self.geofences).query(point, predicate="within")
            if len(hits):
                geofence = self.geofences[int(hits.min())]
                logger.debug(f"✅ Data is inside geofence: {geofence['name']} (ID: {geofence['id']}), offset: {geofence['offset']}")
                return True, geofence["id"], geofence["name"], geofence["offset"]  # ✅ Return True + Geofence Name

            logger.debug("❌ Data is outside geofenced areas. Ignoring.")
            return False, None, None, None  # ❌ Reject if outside geofences

        except Exception as e:
            logger.error(f"❌ Error checking geofence: {e}")
            return False, None, None, None  # ❌ Reject data if an error occurs

    async def filter_webhook_data(self, data):
        """Filter webhook data based on type and geofence validation."""
        #try:
        data_type = data.get("type")
        if data_type not in self.allowed_types:
            logger.debug(f"❌ Ignoring webhook type: {data_type}")
            return None

        message = data.get("message", {})
        latitude, longitude = message.get("latitude"), message.get("longitude")

        if latitude is None or longitude is None:
            logger.debug("⚠️ Webhook data missing coordinates. Ignoring.")
            return None

        # Cheapest rejection first: about half of all Pokémon messages are
        # non-encounter sightings, dropped regardless of where they are.
        if data_type == "pokemon" and message.get("seen_type") not in self.ENCOUNTERED_SEEN_TYPES:
            logger.debug(
                f"⚠️ Skipping Pokémon {message.get('pokemon_id')}: seen_type={message.get('seen_type')!r} is not an encounter "
                f"(encounter_id={message.get('encounter_id')})"
            )
            return None

        # Weather cells are areas, not points: matched by their polygon instead
        if data_type == "weather":
            return await self.handle_weather_data(message)

        inside_geofence, geofence_id, geofence_name, offset = await self.is_inside_geofence(latitude, longitude)
        if not inside_geofence:
            return None  # ❌ Reject if outside geofence

        # ✅ Handle each webhook type separately
        if data_type == "pokemon":
            pokemon_data = await self.handle_pokemon_data(message, geofence_id, geofence_name, offset)
            if pokemon_data:
                return pokemon_data
        elif data_type == "quest":
            quest_data = await self.handle_quest_data(message, geofence_id, geofence_name, offset)
            if quest_data:
                return quest_data
        elif data_type == "raid":
            raid_data = await self.handle_raid_data(message, geofence_id, geofence_name, offset)
            if raid_data:
                return raid_data
        elif data_type == "invasion":
            invasion_data = await self.handle_invasion_data(message, geofence_id, geofence_name, offset)
            if invasion_data:
                return invasion_data
        elif data_type == "max_battle":
            max_battle_data = await self.handle_max_battle_data(message, geofence_id, geofence_name, offset)
            if max_battle_data:
                return max_battle_data
        elif data_type == "tappable":
            tappable_data = await self.handle_tappable_data(message, geofence_id, geofence_name, offset)
            if tappable_data:
                return tappable_data
        else:
            logger.debug(f"⚠️ Unhandled webhook type: {data_type}")
            return None  # ❌ Ignore unknown types

        #except Exception as e:
        #    logger.error(f"❌ Error filtering webhook data: {e}")
        #    return None

    ## ✅ Type-Specific Handling Functions

    async def handle_pokemon_data(self, message, geofence_id, geofence_name, offset: int):
        """Process and filter Pokémon webhook data."""
        # ✅ Only accept Pokémon whose stats were observed in an encounter
        seen_type = message.get("seen_type")
        if seen_type not in self.ENCOUNTERED_SEEN_TYPES:
            logger.debug(
                f"⚠️ Skipping Pokémon {message.get('pokemon_id')}: seen_type={seen_type!r} is not an encounter "
                f"(encounter_id={message.get('encounter_id')})"
            )
            return None

        required_fields = [
            "pokemon_id",
            "latitude",
            "longitude",
            "individual_attack",
            "individual_defense",
            "individual_stamina",
            "disappear_time",
            "first_seen",
            "spawnpoint_id",
            "disappear_time_verified"
        ]

        # ✅ Check if all required fields are present
        missing = [field for field in required_fields if message.get(field) is None]
        if missing:
            logger.debug(f"⚠️ Skipping Pokémon data due to missing fields {missing}: {message}")
            return None

        spid = message.get("spawnpoint_id")
        if not self._valid_spawnpoint_id(spid):
            logger.debug(f"⚠️ Skipping Pokémon: invalid spawnpoint_id={spid!r}")
            return None

        if not self._valid_coords(message["latitude"], message["longitude"]):
            logger.debug(f"⚠️ Skipping Pokémon: invalid coords lat={message['latitude']}, lon={message['longitude']}")
            return None

        # ✅ Calculate IV percentage
        iv_percentage = self.calculate_iv(
            message["individual_attack"],
            message["individual_defense"],
            message["individual_stamina"]
        )

        # ✅ Extract PVP Ranks
        pvp_ranks = self.extract_pvp_ranks(message.get("pvp", {}))

        # ✅ Adjust first_seen timestamp to local time
        machine_offset = self.get_machine_offset(self.user_timezone)
        local_utc_first_seen = int(message["first_seen"])
        true_utc, local_area_utc = self.correct_and_convert_timestamp(
            local_utc_first_seen,
            machine_offset,
            offset,
            geofence_name
        )
        # ✅ Calculate despawn timer
        despawn_timer = await self.calculate_despawn_time(message["disappear_time"], local_utc_first_seen)

        # ✅ Extract Pokémon Data
        pokemon_data = {
            "pokemon_id": message["pokemon_id"],
            "form": message["form"],
            "latitude": message["latitude"],
            "longitude": message["longitude"],
            **pvp_ranks,
            "iv": iv_percentage,
            "cp": message["cp"],
            "level": message["pokemon_level"],
            "gender": message["gender"],
            "shiny": message["shiny"],
            "size": message["size"],
            "username": message["username"],
            "first_seen": local_area_utc,
            "despawn_timer": despawn_timer,
            "weather": message["weather"],
            "spawnpoint": message["spawnpoint_id"],
            "area_id": geofence_id,
            "area_name": geofence_name,
            "disappear_time_verified": message["disappear_time_verified"],
            # ✅ Raw Golbat epoch - NOT shifted into local_area_utc like "first_seen",
            # so it can be compared directly against time.time() for live tracking.
            "disappear_time": int(message["disappear_time"]),
            # ✅ Unique per encounter, used to de-duplicate re-sent webhooks.
            # Canonical unsigned int64 string (None when absent/unusable):
            # ~half of all encounter_ids sit above 2^63, so a signed
            # interpretation anywhere upstream would flip them negative.
            "encounter_id": normalize_encounter_id(message.get("encounter_id")),
            # Game geography of the spawnpoint's S2 level-16 cell (encounters only; None when Golbat sends
            # none or store_sql_geography is off)
            "geography": self._parse_geography(message.get("geography")) if AppConfig.store_sql_geography else None,
        }

        logger.debug(f"✅ Pokémon {pokemon_data['pokemon_id']} (Form {pokemon_data['form']}) in {geofence_id} - IV: {pokemon_data['iv']}% - Despawns in {despawn_timer} sec with True UTC: {true_utc} and local time: {local_area_utc}")
        return pokemon_data  # ✅ Return structured Pokémon data


    async def handle_quest_data(self, message, geofence_id, geofence_name, offset):
        """
        Process Quest webhook data.
        Returns a dictionary with processed quest data, or None if criteria are not met.
        """
        # Check mandatory fields for quests.
        if not self.quest_filter_criteria(message):
            logger.debug(f"⚠️ Skipping Quest data due to failing criteria: {message}")
            return None

        # ✅ Adjust first_seen timestamp to local time
        machine_offset = self.get_machine_offset(self.user_timezone)
        local_utc_first_seen = int(message["updated"])
        true_utc, local_area_utc = self.correct_and_convert_timestamp(
            local_utc_first_seen,
            machine_offset,
            offset,
            geofence_name
        )

        # Build initial quest data structure.
        quest_data = {
            "pokestop_id": message['pokestop_id'],
            "pokestop_name": message['pokestop_name'],
            "latitude": message["latitude"],
            "longitude": message["longitude"],
            "area_name": geofence_name,
            "area_id": geofence_id,
            # Initialize reward fields to None.
            "ar_type": None,
            "normal_type": None,
            "reward_ar_type": None,
            "reward_normal_type": None,
            "reward_ar_item_id": None,
            "reward_ar_item_amount": None,
            "reward_normal_item_id": None,
            "reward_normal_item_amount": None,
            "reward_ar_poke_id": None,
            "reward_ar_poke_form": None,
            "reward_normal_poke_id": None,
            "reward_normal_poke_form": None,
            "first_seen": local_area_utc
        }
        # Set quest type based on 'with_ar'
        quest_type_field = 'ar_type' if message.get('with_ar') else 'normal_type'
        quest_data[quest_type_field] = message.get('type')

        # Extract rewards and process only the first reward.
        rewards_extracted = self.extract_quest_rewards(message.get('rewards', []))
        processed_reward = self.process_first_reward(rewards_extracted, message.get('with_ar', False))
        quest_data.update(processed_reward)

        logger.debug(f"✅ Processed quest data: {quest_data}")
        return quest_data


    async def handle_raid_data(self, message, geofence_id, geofence_name, offset):
        """Process Raid webhook data."""
        required_raid_fields = [
            "gym_id",
            "ex_raid_eligible",
            "is_exclusive",
            "level",
            "pokemon_id",
            "form",
            "costume",
            "latitude",
            "longitude"
            ]

        #✅ Check if all required fields are present
        missing = [field for field in required_raid_fields if message.get(field) is None]
        if missing:
            logger.debug(f"⚠️ Skipping Raid data due to missing fields {missing}: {message}")
            return None

        required_always = ["gym_id", "level", "latitude", "longitude", "spawn", "start", "end"]

        missing = [k for k in required_always if (k not in message or message[k] is None or (isinstance(message[k], str) and message[k].strip() == ""))]
        if missing:
            logger.debug(f"⚠️ Skipping Raid: missing required fields {missing}. Payload: {message}")
            return None

        #✅ Extra check: ensure 'pokemon_id' is not None or 0
        pokemon_id_val = message.get("pokemon_id")
        if not pokemon_id_val or int(pokemon_id_val) == 0:
            logger.debug(f"⚠️ Skipping Raid data due to invalid 'pokemon_id': {pokemon_id_val}")
            return None

        # ✅ Adjust first_seen timestamp to local time
        machine_offset = self.get_machine_offset(self.user_timezone)
        local_utc_first_seen = int(message["spawn"])
        local_utc_first_start = int(message["start"])
        local_utc_end = int(message["end"])
        true_utc, local_area_utc = self.correct_and_convert_timestamp(
            local_utc_first_seen,
            machine_offset,
            offset,
            geofence_name
        )
        true_utc_start, local_area_start_utc = self.correct_and_convert_timestamp(
            local_utc_first_start,
            machine_offset,
            offset,
            geofence_name
        )
        true_utc_end, local_area_end = self.correct_and_convert_timestamp(
            local_utc_end,
            machine_offset,
            offset,
            geofence_name
        )

        # ✅ Extract Raid Data
        raid_data = {
            "raid_pokemon": message["pokemon_id"],
            "raid_level": message["level"],
            "raid_form": message["form"],
            "raid_costume": message["costume"],
            "raid_latitude": message["latitude"],
            "raid_longitude": message["longitude"],
            "raid_is_exclusive": message["is_exclusive"],
            "raid_ex_raid_eligible": message["ex_raid_eligible"],
            "raid_gym_id": message["gym_id"],
            "raid_gym_name": message["gym_name"],
            "raid_team_id": message["team_id"],
            "area_id": geofence_id,
            "area_name": geofence_name,
            "raid_spawn_utc": true_utc,
            "raid_end_utc": true_utc_end,
            "raid_first_seen": local_area_utc,
            "raid_start": local_area_start_utc,
            "raid_end": local_area_end,
        }

        logger.debug(f"✅ Raid {raid_data['raid_level']} - Boss {raid_data['raid_pokemon']} in Area: {raid_data['area_name']} with Spawn timer: {raid_data['raid_first_seen']}")
        return raid_data

    async def handle_invasion_data(self, message, geofence_id, geofence_name, offset):
        """Process Invasion (Rocket) webhook data."""
        required_invasion_fields = [
            "display_type",
            "character",
            "confirmed",
            "pokestop_id",
            "start",
            "latitude",
            "longitude"
        ]
        # ✅ Check if all required fields are present
        missing = [field for field in required_invasion_fields if message.get(field) is None]
        if missing:
            logger.debug(f"⚠️ Skipping Invasion data due to missing fields {missing}: {message}")
            return None

        required_always = ["pokestop_id", "start", "latitude", "longitude"]

        missing = [k for k in required_always if (k not in message or message[k] is None or (isinstance(message[k], str) and message[k].strip() == ""))]
        if missing:
            logger.warning(f"⚠️ Skipping Invasion: missing required fields {missing}. Payload: {message}")
            return None

        # ✅ Adjust first_seen timestamp to local time
        machine_offset = self.get_machine_offset(self.user_timezone)
        local_utc_first_seen = int(message["start"])
        true_utc, local_area_utc = self.correct_and_convert_timestamp(
            local_utc_first_seen,
            machine_offset,
            offset,
            geofence_name
        )

        expire = message.get("incident_expire_timestamp") or message.get("expiration")
        expire_utc = (int(expire) - machine_offset * 3600) if expire else true_utc + 3600

        # ✅ Extract Invasion Data
        invasion_data = {
            "invasion_id": message.get("id") or f"{message['pokestop_id']}:{message['start']}",
            "invasion_expire_utc": expire_utc,
            "invasion_type": message["display_type"],
            "invasion_character": message["character"],
            "invasion_grunt_type": message["grunt_type"],
            "invasion_confirmed": message["confirmed"],
            "invasion_pokestop_id": message["pokestop_id"],
            "invasion_pokestop_name": message["pokestop_name"],
            "invasion_latitude": message["latitude"],
            "invasion_longitude": message["longitude"],
            "invasion_first_seen": local_area_utc,
            "area_id": geofence_id,
            "area_name": geofence_name,
        }

        logger.debug(f"✅ Invasion Type: {invasion_data['invasion_type']}, Character: {invasion_data['invasion_character']} in Area {invasion_data['area_name']}. First seen at: {invasion_data['invasion_first_seen']}")
        return invasion_data

    def _areas_overlapping(self, shape) -> list[dict]:
        """Geofences sharing a positive area with `shape` (touching an edge only does not count)."""
        if not self.geofences:
            return []
        hits = sorted(int(i) for i in _geofence_tree(self.geofences).query(shape, predicate="intersects"))
        polygons = _geofence_index["polygons"]
        return [self.geofences[i] for i in hits if not shape.touches(polygons[i])]

    async def handle_weather_data(self, message):
        """
        Process a Golbat weather webhook: one S2 level-10 cell whose condition
        (or warning) just changed. The cell counts for every area it overlaps,
        even slightly - a Pokémon at the edge of an area is boosted by whichever
        cell it stands in - so it yields one row per overlapping area.
        """
        required_weather_fields = ["s2_cell_id", "gameplay_condition", "updated", "latitude", "longitude"]
        missing = [field for field in required_weather_fields if message.get(field) is None]
        if missing:
            logger.debug(f"⚠️ Skipping Weather data due to missing fields {missing}: {message}")
            return None

        # Golbat's polygon is the cell's 4 corners as [lat, lon]
        corners = message.get("polygon")
        if corners and len(corners) >= 3:
            shape = Polygon([(float(lon), float(lat)) for lat, lon in corners])
        else:
            shape = Point(float(message["longitude"]), float(message["latitude"]))
        areas = self._areas_overlapping(shape)
        if not areas:
            logger.debug(f"❌ Weather cell {message['s2_cell_id']} overlaps no geofence. Ignoring.")
            return None

        weather_data = {
            "weather_s2_cell_id": message["s2_cell_id"],
            "weather_gameplay_condition": message["gameplay_condition"],
            "weather_warn_weather": message.get("warn_weather"),
            "weather_severity": message.get("severity"),
            "weather_wind_direction": message.get("wind_direction"),
            "weather_cloud_level": message.get("cloud_level"),
            "weather_rain_level": message.get("rain_level"),
            "weather_wind_level": message.get("wind_level"),
            "weather_snow_level": message.get("snow_level"),
            "weather_fog_level": message.get("fog_level"),
            "weather_special_effect_level": message.get("special_effect_level"),
            "weather_latitude": message["latitude"],
            "weather_longitude": message["longitude"],
            # one entry per overlapping area, each with the update time in that
            # area's local time like every other event table
            "areas": [{"area_id": g["id"], "area_name": g["name"],
                       "updated": self._local_time(message["updated"], g.get("offset", 0), g["name"])}
                      for g in areas],
        }

        logger.debug(f"✅ Weather cell {weather_data['weather_s2_cell_id']} -> condition "
                     f"{weather_data['weather_gameplay_condition']} in {[g['name'] for g in areas]}")
        return weather_data

    def _local_time(self, ts: int, offset: int, geofence_name: str) -> int:
        """Webhook epoch -> area-local epoch, the frame every counter key uses."""
        machine_offset = self.get_machine_offset(self.user_timezone)
        _, local_area_utc = self.correct_and_convert_timestamp(int(ts), machine_offset, offset, geofence_name)
        return local_area_utc

    async def handle_max_battle_data(self, message, geofence_id, geofence_name, offset):
        """
        Process a Golbat max_battle (station) webhook. Every battle in its
        `battles` list is kept (a station can hold more than one); older
        Golbat payloads without the list fall back to the top-level battle.
        """
        station_id = message.get("id")
        if not station_id:
            logger.debug(f"⚠️ Skipping Max Battle without station id: {message}")
            return None

        raw_battles = message.get("battles") or ([message] if message.get("battle_level") is not None else [])
        battles = []
        for b in raw_battles:
            if b.get("battle_level") is None or b.get("battle_start") is None or b.get("battle_end") is None:
                continue
            if b.get("battle_pokemon_id") is None:
                logger.debug(f"⚠️ Skipping Max Battle at {station_id}: boss not known yet")
                continue
            battles.append({
                # Golbat's unique battle id; level+start identify a battle without it
                "seed": b.get("bread_battle_seed") or f"{b['battle_level']}-{b['battle_start']}",
                "level": int(b["battle_level"]),
                "pokemon_id": int(b["battle_pokemon_id"]),
                "form": int(b.get("battle_pokemon_form") or 0),
                "costume": int(b.get("battle_pokemon_costume") or 0),
                "bread_mode": int(b.get("battle_pokemon_bread_mode") or 0),
                "start_local": self._local_time(b["battle_start"], offset, geofence_name),
                "end_utc": int(b["battle_end"]),
            })
        if not battles:
            return None

        logger.debug(f"✅ Max Battle station {station_id}: {len(battles)} battle(s) in Area {geofence_name}")
        return {"station_id": station_id, "battles": battles, "area_id": geofence_id, "area_name": geofence_name}

    async def handle_tappable_data(self, message, geofence_id, geofence_name, offset):
        """Process a Golbat tappable webhook (sent once its reward is known)."""
        encounter_id = message.get("encounter_id")
        reward_type = message.get("reward_type")
        if not encounter_id or not reward_type or message.get("updated") is None:
            logger.debug(f"⚠️ Skipping Tappable without encounter_id/reward_type/updated: {message}")
            return None

        tappable_type = str(message.get("type") or "UNKNOWN").removeprefix("TAPPABLE_TYPE_")
        reward_id = message.get("item_id") or message.get("reward_pokemon_id") or 0
        tappable_data = {
            "encounter_id": str(encounter_id),
            "type": tappable_type,
            "reward_type": str(reward_type),
            "reward_id": int(reward_id),
            "count": int(message.get("count") or 1),
            "seen_local": self._local_time(message["updated"], offset, geofence_name),
            "disappear_utc": int(message.get("disappear_time") or 0),
            "area_id": geofence_id,
            "area_name": geofence_name,
        }
        logger.debug(f"✅ Tappable {tappable_type} {reward_type}:{reward_id} x{tappable_data['count']} in Area {geofence_name}")
        return tappable_data
