"""Read the dashboard data from Redis (the layout written by sinks/redis_writer.py).

Kept separate from the UI so the queries are easy to read and test:
every function takes a Redis client and returns plain Python / pandas data.
"""
import json
import time
from datetime import datetime

import pandas as pd
import redis

RULES = ["velocity", "country_mismatch", "card_testing"]
LOCAL_TZ = datetime.now().astimezone().tzinfo        # your computer's time zone


def connect(host: str, port: int) -> redis.Redis:
    return redis.Redis(host=host, port=port, decode_responses=True, socket_timeout=3)


def to_local(ms) -> pd.Series | pd.Timestamp:
    """Epoch milliseconds (one value or a column) -> local, readable timestamps."""
    ts = pd.to_datetime(ms, unit="ms", utc=True)
    return ts.dt.tz_convert(LOCAL_TZ) if isinstance(ts, pd.Series) else ts.tz_convert(LOCAL_TZ)


def recent_minutes(r: redis.Redis, n: int) -> list[int]:
    """The n newest minutes that have data, newest first (from the `minutes` index)."""
    return [int(m) for m in r.zrevrange("minutes", 0, n - 1)]


def last_complete_minute(minutes: list[int], now_ms: int | None = None) -> int | None:
    """Newest minute that has ended (plus ~15 s for the watermark and mini-batch delay).
    The current minute is still filling up, so its numbers would look too low."""
    now_ms = now_ms or int(time.time() * 1000)
    for m in minutes:                      # newest first
        if m + 60_000 + 15_000 <= now_ms:
            return m
    return None


def airports_for_minute(r: redis.Redis, minute_ms: int) -> pd.DataFrame:
    """Bookings and revenue per airport for one minute, busiest first."""
    ranked = r.zrevrange(f"top:{minute_ms}", 0, -1, withscores=True)     # [(airport, bookings), ...]
    pipe = r.pipeline()
    for airport, _ in ranked:
        pipe.hget(f"metrics:{minute_ms}:{airport}", "revenue_usd")
    revenues = pipe.execute()
    return pd.DataFrame(
        [{"airport": a, "bookings": int(b), "revenue_usd": float(rev or 0)} for (a, b), rev in zip(ranked, revenues)],
        columns=["airport", "bookings", "revenue_usd"],
    )


def minute_series(r: redis.Redis, n: int) -> pd.DataFrame:
    """Total bookings and revenue per minute for the last n minutes, oldest first."""
    rows = []
    for m in sorted(recent_minutes(r, n)):
        per_airport = airports_for_minute(r, m)
        rows.append({"minute": to_local(m), "bookings": int(per_airport["bookings"].sum()),
                     "revenue_usd": round(float(per_airport["revenue_usd"].sum()), 2)})
    return pd.DataFrame(rows, columns=["minute", "bookings", "revenue_usd"])


def alert_counts(r: redis.Redis, since_ms: int) -> dict[str, int]:
    """Number of alerts per rule whose triggering booking happened after since_ms."""
    return {rule: r.zcount(f"alerts:rule:{rule}", since_ms, "+inf") for rule in RULES}


def recent_alerts(r: redis.Redis, n: int) -> pd.DataFrame:
    """The n newest alerts (by event time), with detection latency in seconds."""
    ids = r.zrevrange("alerts:timeline", 0, n - 1)
    pipe = r.pipeline()
    for alert_id in ids:
        pipe.get(f"alert:{alert_id}")
    alerts = [json.loads(raw) for raw in pipe.execute() if raw]
    columns = ["time", "rule", "card_id", "amount_usd", "details", "latency_s"]
    if not alerts:
        return pd.DataFrame(columns=columns)
    df = pd.DataFrame(alerts)
    df["time"] = to_local(df["event_time_ms"]).dt.strftime("%H:%M:%S")
    # event_time and detected_at are both written by Flink in the same (local) time zone
    df["latency_s"] = (pd.to_datetime(df["detected_at"]) - pd.to_datetime(df["event_time"])).dt.total_seconds()
    return df[columns]


def newest_alert_age_s(r: redis.Redis) -> float | None:
    newest = r.zrevrange("alerts:timeline", 0, 0, withscores=True)
    return (time.time() * 1000 - newest[0][1]) / 1000 if newest else None
