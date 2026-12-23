"""
Shiny odds from shiny_odds_hourly (encounters/shinies per timezone, species and local hour).

The game only uses a few fixed odds, so the measured rate is matched to the
likeliest one instead of being reported as an average that mixes events in:

  * usual odds: the step that explains most days of the species, over all
    timezones (each day's say is capped, so event days cannot drag it)
  * events: per timezone, stretches of local hours at other odds. Only days
    that do not fit the usual odds are read hour by hour

Whole-month rows (sql/utils/migrate_shiny_rates.py) only add to the totals: a
month mixes events and normal days, so it says nothing about the odds.
"""
from __future__ import annotations

import asyncio
import math
from collections import defaultdict
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

from server_fastapi import global_state
from sql.connect_db import fetch_all
from sql.utils.sql_parsers import _build_in_clause, _csv_to_int_list, _csv_to_str_list, _iter_months_inclusive

# One in N. Powers of two, plus Community Day's 1/25
STEPS = tuple(sorted([2 ** k for k in range(2, 14)] + [25]))
# Fewer shinies than this and no odds are given, only the raw numbers
MIN_SHINIES = 30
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
# Most a single day can say against a step when choosing the usual odds
DAY_VOTE_CAP = 5.0


def _loglik(total: int, shiny: int, one_in: float) -> float:
    """Poisson log-likelihood of `shiny` in `total` encounters without the constant term, scaled down for DRIFT."""
    return (-shiny * math.log(one_in) - total / one_in) / (1 + DRIFT ** 2 * shiny)


def _measured_loglik(total: int, shiny: int) -> float:
    return _loglik(total, shiny, total / shiny) if shiny else 0.0


def usual_step(days: List[tuple[int, int]]) -> int:
    """The step explaining most days, given (total, shiny) per day."""
    scores = dict.fromkeys(STEPS, 0.0)
    for total, shiny in days:
        fits = {s: _loglik(total, shiny, s) for s in STEPS}
        best = max(fits.values())
        for s, fit in fits.items():
            scores[s] += max(fit - best, -DAY_VOTE_CAP)
    return max(STEPS, key=scores.__getitem__)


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
            runs.append({"step": s, "start": hour, "total": 0, "shiny": 0, "hours": 0})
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


def odd_days(daily: Dict[tuple, Dict[tuple, tuple[int, int]]]) -> tuple[Dict[tuple, int], Dict[tuple, Dict[str, List[date]]]]:
    """
    daily: (pokemon_id, form) -> (timezone, day) -> (total, shiny).
    Returns the usual step per species, and the days per species and timezone
    that must be read hour by hour.
    """
    usual, odd = {}, {}
    for species, days in daily.items():
        usual[species] = usual_step(list(days.values()))
        per_tz = defaultdict(list)
        for (tz, day), (total, shiny) in days.items():
            if needs_hours(total, shiny, usual[species]):
                per_tz[tz].append(day)
        if per_tz:
            odd[species] = dict(per_tz)
    return usual, odd


def build_rows(daily, usual, odd, hourly, monthly, timezone: Optional[str]) -> List[Dict[str, Any]]:
    """
    hourly: (pokemon_id, form, timezone, day) -> [(local hour, total, shiny)].
    monthly: (pokemon_id, form) -> [(timezone, total, shiny)], totals without hours.
    timezone: only count and list events of this one (None = all).
    """
    rows = []
    for species in sorted(daily.keys() | monthly.keys()):
        pokemon_id, form = species
        days_of = daily.get(species, {})
        usual_shiny = sum(s for _, s in days_of.values())
        events = []
        for tz, odd_dates in odd.get(species, {}).items():
            for run_days in _consecutive_days(odd_dates):
                hours = sorted(h for d in run_days for h in hourly[(pokemon_id, form, tz, d)])
                for event in find_events(hours, usual[species]):
                    usual_shiny -= event["shiny"]
                    if not event["mixed"] and timezone in (None, tz):
                        events.append({
                            "timezone": tz,
                            "start": event["start"].strftime("%Y-%m-%d %H:%M"),
                            "end": event["end"].strftime("%Y-%m-%d %H:%M"),
                            "odds_one_in": event["step"] if event["shiny"] >= MIN_SHINIES else None,
                            "shiny_pct": _pct(event["total"], event["shiny"]),
                            "encounters": event["total"],
                            "shinies": event["shiny"],
                        })
        counted = [c for (tz, _), c in days_of.items() if timezone in (None, tz)]
        counted += [(t, s) for tz, t, s in monthly.get(species, []) if timezone in (None, tz)]
        if not counted:
            continue
        total, shiny = sum(t for t, _ in counted), sum(s for _, s in counted)
        rows.append({
            "pokemon_id": pokemon_id,
            "form": form,
            "shiny_pct_macro": None,
            "shiny_pct_pooled": _pct(total, shiny),
            "users_contributing": None,
            "total_encounters": total,
            "total_shinies": shiny,
            "odds_one_in": usual[species] if usual_shiny >= MIN_SHINIES else None,
            "events": sorted(events, key=lambda e: (e["start"], e["timezone"])),
        })
    return rows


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
    timezone = None
    if (area_name or "").strip().lower() not in ("", "all", "global"):
        timezone = _area_timezone(area_name)

    months = [m for m, _, _ in _iter_months_inclusive(start_month_date, end_month_date)]
    pid_list = _csv_to_int_list(pokemon_id)
    form_list = _csv_to_str_list(form)
    where, params = _build_in_clause("month_year", months)
    for column, values in (("pokemon_id", pid_list), ("form", form_list)):
        clause, clause_params = _build_in_clause(column, values)
        if clause:
            where += f" AND {clause}"
            params += clause_params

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

    # Off the event loop: with every species this is ~100k days
    usual, odd = await asyncio.to_thread(odd_days, daily)

    hourly: Dict[tuple, List[tuple[datetime, int, int]]] = defaultdict(list)
    if odd:
        pid_sql, pid_params = _build_in_clause("pokemon_id", sorted({pid for pid, _ in odd}))
        day_sql, day_params = _build_in_clause(
            "DATE(local_hour)", sorted({d for per_tz in odd.values() for days in per_tz.values() for d in days}))
        for r in await fetch_all(
            f"""
            SELECT pokemon_id, form, timezone, local_hour, total, shiny
            FROM shiny_odds_hourly
            WHERE {where} AND whole_month = 0 AND {pid_sql} AND {day_sql}
            """,
            params + pid_params + day_params,
        ):
            hourly[(r["pokemon_id"], r["form"], r["timezone"], r["local_hour"].date())].append(
                (r["local_hour"], r["total"], r["shiny"]))

    rows = await asyncio.to_thread(build_rows, daily, usual, odd, hourly, monthly, timezone)
    if limit > 0:
        rows = rows[:limit]
    return {
        "start_month": months[0],
        "end_month": months[-1],
        "area": area_name,
        "source": "odds",
        "timezone": timezone or "all",
        "filters": {
            "usernames": None,
            "pokemon_id": pid_list,
            "form": form_list,
            "min_user_n": 0,
        },
        "rows": len(rows),
        "data": rows,
    }
