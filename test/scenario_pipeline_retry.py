"""
Scenario: a webhook pipeline that fails on Redis is re-sent, not lost.

redis-py's Pipeline.execute() empties the pipeline even when it fails, so the
old retry(pipe.execute) re-sent an empty pipeline and "succeeded": the batch was
dropped. Pausing or stopping the Redis container cannot land a failure inside
the 0.75 s retry window reliably, so the failures are injected into redis-py's
pipeline send (Pipeline._execute_pipeline) inside the app container, running
webhook.parser_data._execute against the stack's real Redis.

redis-py re-sends a timed-out execute once itself (retry_on_timeout); a
connection error fails the _execute attempt straight away.

  ok                no failure                          -> applied once, 1 send
  transient         2 sends fail before reaching Redis  -> applied once, 3 sends (2 retries)
  persistent        every send fails                    -> raises after 3 sends, < 1.5 s
  wrong type        WRONGTYPE (not a connection error)  -> raises at once, 1 send
  reply lost        2 sends reach Redis, replies time out (redis-py's re-send, then 1 retry):
    count_once      -> applied once (the marker blocks the re-sends)
    plain HINCRBY   -> applied 3 times (reported, not checked: the known cost)

  python test/scenario_pipeline_retry.py
"""
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import harness as h  # noqa: E402

INNER = r'''
import asyncio, json, time
from redis.asyncio.client import Pipeline
from my_redis.queries.updates import count_once
from webhook import parser_data

original = Pipeline._execute_pipeline
plan = {"mode": "before_send", "left": 0, "sends": 0}

async def faulty(self, conn, commands, raise_on_error):
    from redis.exceptions import ConnectionError, TimeoutError
    plan["sends"] += 1
    if plan["left"] > 0:
        plan["left"] -= 1
        if plan["mode"] == "reply_lost":
            await original(self, conn, commands, raise_on_error)
            raise TimeoutError("injected: reply lost")
        raise ConnectionError("injected: before send")
    return await original(self, conn, commands, raise_on_error)

Pipeline._execute_pipeline = faulty

async def case(client, name, fail, mode="before_send", marker=False, wrong_type=False):
    key, seen = f"test:retry:{name}", f"test:retry:{name}:seen"
    await client.delete(key, seen)
    if wrong_type:
        await client.set(key, "x")
    plan.update(mode=mode, left=fail, sends=0)
    error, t0 = None, time.monotonic()
    try:
        async with client.pipeline(transaction=False) as pipe:
            if marker:
                count_once.stage(pipe, seen, 60, [(key, "n", 1)])
            else:
                pipe.hincrby(key, "n", 1)
            await parser_data._execute(pipe)
    except Exception as e:
        error = type(e).__name__
    applied = None if wrong_type else int(await client.hget(key, "n") or 0)
    await client.delete(key, seen)
    return {"applied": applied, "sends": plan["sends"], "error": error,
            "seconds": round(time.monotonic() - t0, 2)}

async def main():
    assert await parser_data.redis_manager.init_redis()
    client = parser_data.redis_manager.redis_client
    out = {
        "ok": await case(client, "ok", 0),
        "transient": await case(client, "transient", 2),
        "persistent": await case(client, "persistent", 99),
        "wrong_type": await case(client, "wrong_type", 0, wrong_type=True),
        "reply_lost_count_once": await case(client, "lost_once", 2, "reply_lost", marker=True),
        "reply_lost_plain": await case(client, "lost_plain", 2, "reply_lost"),
    }
    print("RESULT_JSON " + json.dumps(out))

asyncio.run(main())
'''


def main() -> int:
    h.up(build=True)
    proc = subprocess.run(["docker", "exec", "-i", h.APP_CONTAINER, "python", "-"], input=INNER,
                          capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=120)
    line = next((x for x in proc.stdout.splitlines() if x.startswith("RESULT_JSON ")), None)
    if line is None:
        print(proc.stdout[-3000:], proc.stderr[-3000:])
        h.down()
        print("RESULT: FAIL (no result)")
        return 1
    res = json.loads(line.split(" ", 1)[1])

    failures = []

    def check(label, got, want):
        ok = got == want
        print(("PASS" if ok else "FAIL"), label, got, "" if ok else f"(want {want})")
        if not ok:
            failures.append(label)

    pick = lambda r, *ks: {k: r[k] for k in ks}  # noqa: E731
    check("ok", pick(res["ok"], "applied", "sends", "error"), {"applied": 1, "sends": 1, "error": None})
    check("transient", pick(res["transient"], "applied", "sends", "error"),
          {"applied": 1, "sends": 3, "error": None})
    check("persistent", pick(res["persistent"], "applied", "sends", "error"),
          {"applied": 0, "sends": 3, "error": "ConnectionError"})
    check("persistent gives up in < 1.5s", res["persistent"]["seconds"] < 1.5, True)
    check("wrong type", pick(res["wrong_type"], "sends", "error"), {"sends": 1, "error": "ResponseError"})
    check("reply lost, count_once", pick(res["reply_lost_count_once"], "applied", "error"),
          {"applied": 1, "error": None})
    print("INFO reply lost, plain HINCRBY applied", res["reply_lost_plain"]["applied"], "times")
    print("INFO timings", {k: v["seconds"] for k, v in res.items()})

    os.makedirs(h.RESULTS_DIR, exist_ok=True)
    with open(os.path.join(h.RESULTS_DIR, "pipeline_retry.json"), "w") as fh:
        json.dump({"results": res, "failures": failures}, fh, indent=2)

    h.down()
    print("RESULT:", "PASS" if not failures else f"FAIL {failures}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
