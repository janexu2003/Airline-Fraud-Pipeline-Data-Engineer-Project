"""Print what's in Redis: the latest per-minute airport metrics and fraud alerts
(exactly what the dashboard in Step 5 will read).

    python scripts/redis_peek.py            # last 3 minutes, top 5 airports each, last 5 alerts
    python scripts/redis_peek.py --minutes 5 --top 3 --alerts 10
"""
import argparse
import json

import redis


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--host", default="localhost")
    p.add_argument("--port", type=int, default=6379)
    p.add_argument("--minutes", type=int, default=3)
    p.add_argument("--top", type=int, default=5)
    p.add_argument("--alerts", type=int, default=5, help="how many recent fraud alerts to show")
    args = p.parse_args()

    r = redis.Redis(host=args.host, port=args.port, decode_responses=True)
    minutes = r.zrevrange("minutes", 0, args.minutes - 1)        # newest minutes first
    if not minutes:
        print("No metrics in Redis yet. Is the Flink job running, and is redis_writer.py running?")

    for minute_ms in minutes:
        top = r.zrevrange(f"top:{minute_ms}", 0, args.top - 1, withscores=True)
        if not top:                       # every airport of this minute was deleted / expired
            continue
        label = r.hget(f"metrics:{minute_ms}:{top[0][0]}", "minute_label")
        total = sum(int(r.hget(f"metrics:{minute_ms}:{a}", "bookings") or 0)
                    for a in r.zrange(f"top:{minute_ms}", 0, -1))
        print(f"\n{label}  (all airports: {total} bookings)")
        for airport, bookings in top:
            revenue = r.hget(f"metrics:{minute_ms}:{airport}", "revenue_usd")
            print(f"  {airport}  {int(bookings):>4} bookings   ${float(revenue):>10,.2f}")
    print("\nNote: the newest minute is still in progress, so its numbers keep growing.")

    rules = ["velocity", "country_mismatch", "card_testing"]
    counts = {rule: r.zcard(f"alerts:rule:{rule}") for rule in rules}
    print("\nFraud alerts (last 24 h): " + ", ".join(f"{k}={v}" for k, v in counts.items()))
    for alert_id in r.zrevrange("alerts:timeline", 0, args.alerts - 1):
        raw = r.get(f"alert:{alert_id}")
        if raw:
            a = json.loads(raw)
            print(f"  {a['event_time']}  {a['rule']:<17} {a['card_id']}  {a['details']}")


if __name__ == "__main__":
    main()
