"""
Shiny odds from shiny_odds_hourly (encounters/shinies per timezone, species and local hour).

The game only uses a few fixed odds, so the measured rate is matched to the
likeliest one instead of being reported as an average that mixes events in:

  * usual odds: the step that explains most days of the species, over all
    timezones and everything stored, whatever months were asked for (each
    day's say is capped, so event days cannot drag it)
  * events: per timezone, stretches of local hours at other odds. Only days
    that do not fit the usual odds are read hour by hour

Whole-month rows (sql/utils/migrate_shiny_rates.py) only add to the totals: a
month mixes events and normal days, so it says nothing about the odds.
"""
from __future__ import annotations

import asyncio
import math
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from server_fastapi import global_state
from sql.connect_db import fetch_all, fetch_val
from sql.utils.sql_parsers import _build_in_clause, _csv_to_int_list, _csv_to_str_list, _iter_months_inclusive

# One in N. Powers of two, plus Community Day's 1/25 and the 1/20 of some legendaries
STEPS = tuple(sorted([2 ** k for k in range(2, 14)] + [20, 25]))
# Fewer shinies than this and no odds are given, only the raw numbers
MIN_SHINIES = 10
# "high" confidence needs this many shinies, and this much log-likelihood over the next best step
SURE_SHINIES = 30
SURE_MARGIN = 2.0
# Species seen on fewer days than this are read hour by hour: an event could be most of what there is
FEW_DAYS = 14
# Log-likelihood a day must gain over the usual odds to be read hour by hour
DAY_EVIDENCE = 12.0
# Log-likelihood each change of odds costs, so an event (in + out) needs 12
CHANGE_COST = 6.0
# Measured rates drift a few percent from the real odds however many encounters
# there are (accounts that miss shinies, the scanner's lag), so big counts are
# trusted less than pure chance would allow
DRIFT = 0.05
# Hours that may hold a mix of both odds before an event starts
MIXED_HOURS = 2
# Most a single day (or hour of a day read by hour) can say against a step when choosing the usual odds
VOTE_CAP = 5.0
# Minute of the hour the cached usual odds expire (the collector runs at :05)
USUAL_REFRESH_MINUTE = 6
# Species per hourly query
HOURS_CHUNK = 25


def _loglik(total: int, shiny: int, one_in: float) -> float:
    """Poisson log-likelihood of `shiny` in `total` encounters without the constant term, scaled down for DRIFT."""
    return (-shiny * math.log(one_in) - total / one_in) / (1 + DRIFT ** 2 * shiny)


def _measured_loglik(total: int, shiny: int) -> float:
    return _loglik(total, shiny, total / shiny) if shiny else 0.0


def _votes(fits: Dict[int, float]) -> Dict[int, float]:
    best = max(fits.values())
    return {s: max(fit - best, -VOTE_CAP) for s, fit in fits.items()}


def _day_votes(counts: List[tuple[int, int]]) -> Dict[int, float]:
    """One day's say on each step, from its (total, shiny): the whole day at once, or its hours."""
    fits = dict.fromkeys(STEPS, 0.0)
    for total, shiny in counts:
        for s, vote in _votes({s: _loglik(total, shiny, s) for s in STEPS}).items():
            fits[s] += vote
    return _votes(fits)


def usual_step(days: List[List[tuple[int, int]]]) -> int:
    """The step explaining most days."""
    scores = dict.fromkeys(STEPS, 0.0)
    for counts in days:
        for s, vote in _day_votes(counts).items():
            scores[s] += vote
    return max(STEPS, key=scores.__getitem__)


def confidence(total: int, shiny: int, step: int) -> Optional[str]:
    """How sure `step` is given the counts behind it; None = too few shinies to name any odds."""
    if shiny < MIN_SHINIES:
        return None
    margin = _loglik(total, shiny, step) - max(_loglik(total, shiny, s) for s in STEPS if s != step)
    return "high" if shiny >= SURE_SHINIES and margin >= SURE_MARGIN else "low"


def needs_hours(total: int, shiny: int, usual: int) -> bool:
    """True when a day's counts do not fit the usual odds."""
    return _measured_loglik(total, shiny) - _loglik(total, shiny, usual) > DAY_EVIDENCE


def find_events(hours: List[tuple[datetime, int, int]], usual: int) -> List[Dict[str, Any]]:
    """
    Stretches at other odds in consecutive days of (local hour, total, shiny),
    sorted by hour: the likeliest sequence of steps (Viterbi), each change
    costing CHANGE_COST. Events only ever make shinies likelier: hours with
    too few of them are missing data, not odds.
    """
    allowed = [s for s in STEPS if s <= usual]
    cost = {s: 0.0 if s == usual else CHANGE_COST for s in allowed}
    came_from: List[Dict[int, int]] = []
    for _, total, shiny in hours:
        cheapest = min(allowed, key=cost.__getitem__)
        step_from, step_cost = {}, {}
        for s in allowed:
            stay = cost[s] <= cost[cheapest] + CHANGE_COST
            step_from[s] = s if stay else cheapest
            step_cost[s] = (cost[s] if stay else cost[cheapest] + CHANGE_COST) - _loglik(total, shiny, s)
        came_from.append(step_from)
        cost = step_cost
    step = min(allowed, key=lambda s: cost[s] + (0.0 if s == usual else CHANGE_COST))
    steps = []
    for step_from in reversed(came_from):
        steps.append(step)
        step = step_from[step]
    steps.reverse()

    runs: List[Dict[str, Any]] = []
    for (hour, total, shiny), s in zip(hours, steps):
        if not runs or runs[-1]["step"] != s:
            runs.append({"step": s, "start": hour, "total": 0, "shiny": 0, "hours": 0,
                         "first_hour": (total, shiny)})
        runs[-1]["end"] = hour + timedelta(hours=1)
        runs[-1]["total"] += total
        runs[-1]["shiny"] += shiny
        runs[-1]["hours"] += 1

    events = []
    for i, run in enumerate(runs):
        if run["step"] == usual:
            continue
        # Hours go by when a Pokémon spawned, the odds by when it was
        # encountered: right before an event they hold a mix of both odds.
        run["mixed"] = (run["hours"] <= MIXED_HOURS and i + 1 < len(runs)
                        and runs[i + 1]["step"] < run["step"])
        events.append(run)
    return events


def _event_confidence(event: Dict[str, Any]) -> Optional[str]:
    sure = confidence(event["total"], event["shiny"], event["step"])
    if sure == "high" and event["hours"] > 1:
        # With few encounters the mixed hour can end up inside the event: not
        # sure if the rest of it fits other odds better
        total, shiny = event["total"] - event["first_hour"][0], event["shiny"] - event["first_hour"][1]
        if max(STEPS, key=lambda s: _loglik(total, shiny, s)) != event["step"]:
            return "low"
    return sure


def _pct(total: int, shiny: int) -> float:
    return round(100.0 * shiny / total, 4) if total else 0.0


def _consecutive_days(days: List[date]) -> List[List[date]]:
    runs: List[List[date]] = []
    for d in sorted(days):
        if runs and d - runs[-1][-1] == timedelta(days=1):
            runs[-1].append(d)
        else:
            runs.append([d])
    return runs


def odd_days(days: Dict[tuple, tuple[int, int]], usual: int) -> Dict[str, List[date]]:
    """days: (timezone, day) -> (total, shiny). The days per timezone that must be read hour by hour."""
    odd = defaultdict(list)
    for (tz, day), (total, shiny) in days.items():
        if needs_hours(total, shiny, usual):
            odd[tz].append(day)
    return odd


def events_of(species: tuple, days: Dict[tuple, tuple[int, int]], usual: int, hourly) -> List[Dict[str, Any]]:
    """Events (and the mixed hours before them) in a species' days, with their timezone."""
    found = []
    for tz, dates in odd_days(days, usual).items():
        for run_days in _consecutive_days(dates):
            hours = sorted(h for d in run_days for h in hourly[(*species, tz, d)])
            found += [{**event, "timezone": tz} for event in find_events(hours, usual)]
    return found


def build_rows(daily, usual, hourly, monthly, tz_name: Optional[str]) -> List[Dict[str, Any]]:
    """
    daily: (pokemon_id, form) -> (timezone, day) -> (total, shiny).
    usual: (pokemon_id, form) -> (step, confidence).
    hourly: (pokemon_id, form, timezone, day) -> [(local hour, total, shiny)].
    monthly: (pokemon_id, form) -> [(timezone, total, shiny)], totals without hours.
    tz_name: only count and list events of this timezone (None = all).
    """
    rows = []
    for species in sorted(daily.keys() | monthly.keys()):
        days = {k: c for k, c in daily.get(species, {}).items() if tz_name in (None, k[0])}
        counted = list(days.values()) + [(t, s) for tz, t, s in monthly.get(species, []) if tz_name in (None, tz)]
        if not counted:
            continue
        step, sure = usual.get(species, (None, None))
        events = []
        for event in events_of(species, days, step, hourly) if days else []:
            if event["mixed"]:
                continue
            event_sure = _event_confidence(event)
            events.append({
                "timezone": event["timezone"],
                "start": event["start"].strftime("%Y-%m-%d %H:%M"),
                "end": event["end"].strftime("%Y-%m-%d %H:%M"),
                "odds_one_in": event["step"] if event_sure else None,
                "odds_confidence": event_sure,
                "shiny_pct": _pct(event["total"], event["shiny"]),
                "encounters": event["total"],
                "shinies": event["shiny"],
            })
        total, shiny = sum(t for t, _ in counted), sum(s for _, s in counted)
        rows.append({
            "pokemon_id": species[0],
            "form": species[1],
            "shiny_pct_macro": None,
            "shiny_pct_pooled": _pct(total, shiny),
            "users_contributing": None,
            "total_encounters": total,
            "total_shinies": shiny,
            "odds_one_in": step if sure else None,
            "odds_confidence": sure,
            "events": sorted(events, key=lambda e: (e["start"], e["timezone"])),
        })
    return rows


def _where(months: List[int], pid_list, form_list) -> tuple[str, List[Any]]:
    where, params = _build_in_clause("month_year", months)
    for column, values in (("pokemon_id", pid_list), ("form", form_list)):
        clause, clause_params = _build_in_clause(column, values)
        if clause:
            where += f" AND {clause}"
            params += clause_params
    return where, params


async def _fetch_daily(where: str, params: List[Any]):
    """Counts per day, and the whole-month ones apart (shapes as in build_rows)."""
    daily: Dict[tuple, Dict[tuple, tuple[int, int]]] = defaultdict(dict)
    monthly: Dict[tuple, List[tuple[str, int, int]]] = defaultdict(list)
    for r in await fetch_all(
        f"""
        SELECT pokemon_id, form, timezone, whole_month, DATE(local_hour) AS day, SUM(total) AS total, SUM(shiny) AS shiny
        FROM shiny_odds_hourly
        WHERE {where}
        GROUP BY pokemon_id, form, timezone, whole_month, DATE(local_hour)
        """,
        params,
    ):
        species, total, shiny = (r["pokemon_id"], r["form"]), int(r["total"]), int(r["shiny"])
        if r["whole_month"]:
            monthly[species].append((r["timezone"], total, shiny))
        else:
            daily[species][(r["timezone"], r["day"])] = (total, shiny)
    return daily, monthly


async def _fetch_hours(where: str, params: List[Any], wanted: Dict[tuple, set], hourly) -> None:
    """Add the hours of the wanted days (species -> days) to hourly."""
    species = sorted(s for s, days in wanted.items() if days)
    for i in range(0, len(species), HOURS_CHUNK):
        chunk = species[i:i + HOURS_CHUNK]
        pid_sql, pid_params = _build_in_clause("pokemon_id", sorted({pid for pid, _ in chunk}))
        day_sql, day_params = _build_in_clause("DATE(local_hour)", sorted(set().union(*(wanted[s] for s in chunk))))
        for r in await fetch_all(
            f"""
            SELECT pokemon_id, form, timezone, local_hour, total, shiny
            FROM shiny_odds_hourly
            WHERE {where} AND whole_month = 0 AND {pid_sql} AND {day_sql}
            """,
            params + pid_params + day_params,
        ):
            key, day = (r["pokemon_id"], r["form"]), r["local_hour"].date()
            if day in wanted.get(key, ()):
                hourly[(*key, r["timezone"], day)].append((r["local_hour"], r["total"], r["shiny"]))


def _days_to_read(daily, steps: Dict[tuple, int]) -> Dict[tuple, set]:
    wanted = {}
    for species, days in daily.items():
        dates = {day for _, day in days}
        wanted[species] = dates if len(dates) < FEW_DAYS else {
            d for odd in odd_days(days, steps[species]).values() for d in odd}
    return wanted


def _choose_steps(daily, hourly) -> Dict[tuple, int]:
    return {
        species: usual_step([
            [(t, s) for _, t, s in hourly[(*species, *key)]] if (*species, *key) in hourly else [count]
            for key, count in days.items()])
        for species, days in daily.items()
    }


def _usual_with_confidence(daily, steps, hourly) -> Dict[tuple, tuple[int, Optional[str]]]:
    usual = {}
    for species, days in daily.items():
        events = events_of(species, days, steps[species], hourly)
        total = sum(t for t, _ in days.values()) - sum(e["total"] for e in events)
        shiny = sum(s for _, s in days.values()) - sum(e["shiny"] for e in events)
        usual[species] = (steps[species], confidence(total, shiny, steps[species]))
    return usual


# (pokemon_id filter, form filter) -> usual odds, until the collector's next run
_usual_cache: Dict[tuple, Dict[tuple, tuple[int, Optional[str]]]] = {}
_usual_cache_run = 0


async def _usual_odds(pid_list, form_list) -> Dict[tuple, tuple[int, Optional[str]]]:
    """Usual step and confidence per species, from every stored hour."""
    global _usual_cache_run
    run = int((time.time() - USUAL_REFRESH_MINUTE * 60) // 3600)
    if run != _usual_cache_run:
        _usual_cache.clear()
        _usual_cache_run = run
    key = (tuple(pid_list or ()), tuple(form_list or ()))
    if key in _usual_cache:
        return _usual_cache[key]

    oldest = await fetch_val("SELECT MIN(month_year) FROM shiny_odds_hourly")
    if oldest is None:
        return {}
    # Local time runs up to 14 hours ahead of UTC, so the last month can be next month's
    last = (datetime.now(timezone.utc) + timedelta(hours=14)).date()
    months = [m for m, _, _ in _iter_months_inclusive(datetime.strptime(str(oldest), "%y%m").date(), last)]
    where, params = _where(months, pid_list, form_list)
    daily, _ = await _fetch_daily(where, params)

    # Off the event loop: with every species this is 100k+ days
    hourly: Dict[tuple, List[tuple[datetime, int, int]]] = defaultdict(list)
    read: Dict[tuple, set] = defaultdict(set)
    steps = await asyncio.to_thread(_choose_steps, daily, hourly)
    while True:
        wanted = await asyncio.to_thread(_days_to_read, daily, steps)
        new = {species: days - read[species] for species, days in wanted.items() if days - read[species]}
        if not new:
            break
        await _fetch_hours(where, params, new, hourly)
        for species, days in new.items():
            read[species] |= days
        steps = await asyncio.to_thread(_choose_steps, daily, hourly)
    _usual_cache[key] = usual = await asyncio.to_thread(_usual_with_confidence, daily, steps, hourly)
    return usual


def _area_timezone(area_name: str) -> str:
    wanted = area_name.strip().lower()
    for g in global_state.geofences or []:
        if g["name"].lower() == wanted:
            return g["timezone"]
    raise ValueError(f"Unknown area name: {area_name}")


async def fetch_shiny_odds_range(
    start_month_date: date,
    end_month_date: date,
    area_name: str,
    usernames_csv: Optional[str],
    pokemon_id: str,
    form: str,
    min_user_n: int = 0,
    limit: int = 0,
) -> Dict[str, Any]:
    """Same parameters and response shape as fetch_shiny_rates_range, without the per-account parts."""
    if _csv_to_str_list(usernames_csv or "all") or min_user_n:
        raise ValueError("username and min_user_n need shiny_rate_source 'usernames'; this server uses 'odds'")
    tz_name = None
    if (area_name or "").strip().lower() not in ("", "all", "global"):
        tz_name = _area_timezone(area_name)

    months = [m for m, _, _ in _iter_months_inclusive(start_month_date, end_month_date)]
    pid_list = _csv_to_int_list(pokemon_id)
    form_list = _csv_to_str_list(form)
    usual = await _usual_odds(pid_list, form_list)
    where, params = _where(months, pid_list, form_list)
    daily, monthly = await _fetch_daily(where, params)
    # A species first stored since the usual odds were cached has none yet: it waits for the next refresh
    daily_known = {species: days for species, days in daily.items() if species in usual}
    wanted = await asyncio.to_thread(
        lambda: {species: {d for odd in odd_days(days, usual[species][0]).values() for d in odd}
                 for species, days in daily_known.items()})
    hourly: Dict[tuple, List[tuple[datetime, int, int]]] = defaultdict(list)
    await _fetch_hours(where, params, wanted, hourly)

    rows = await asyncio.to_thread(build_rows, daily_known, usual, hourly, monthly, tz_name)
    if limit > 0:
        rows = rows[:limit]
    return {
        "start_month": months[0],
        "end_month": months[-1],
        "area": area_name,
        "source": "odds",
        "timezone": tz_name or "all",
        "filters": {
            "usernames": None,
            "pokemon_id": pid_list,
            "form": form_list,
            "min_user_n": 0,
        },
        "rows": len(rows),
        "data": rows,
    }
