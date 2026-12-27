"""Redis writer: copies Flink's results from Kafka into Redis, for the live dashboard.

Reads two topics:
  airport-metrics-1m  (Step 3, upsert)  per-minute bookings + revenue per airport
  fraud-alerts        (Step 4, append)  one message per fraud alert

Redis layout:
  metrics:{minute_ms}:{origin}  HASH        bookings, revenue_usd, minute_label      (expires: --ttl-hours)
  top:{minute_ms}               SORTED SET  member = airport, score = bookings       (expires: --ttl-hours)
  minutes                       SORTED SET  member = score = minute_ms               (index of minutes)
  alert:{alert_id}              STRING      the alert as JSON                         (expires: 24 h)
  alerts:timeline               SORTED SET  member = alert_id, score = event time     (all rules)
  alerts:rule:{rule}            SORTED SET  member = alert_id, score = event time     (count = ZCARD)

Why this is safe to replay: every message carries the ABSOLUTE latest value for its
key (e.g. "SFO at 20:47 = 14 bookings"), and we SET it, never INCREMENT. Processing the
same message twice gives the same result (idempotent writes). So we can commit Kafka
offsets AFTER writing to Redis (at-least-once) without ever double counting.
Alerts work the same way: they are stored by alert_id (SET, ZADD), and alert counts are
the SIZE of a set (ZCARD), never a counter we increment. A re-read alert changes nothing.

Run from the project root (Kafka and Redis must be running):
    python sinks/redis_writer.py
"""
import argparse
import json
import signal
import sys
import time

import redis
from confluent_kafka import Consumer, KafkaError


def parse_args():
    p = argparse.ArgumentParser(description="Kafka airport-metrics-1m -> Redis")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="airport-metrics-1m")
    p.add_argument("--alerts-topic", default="fraud-alerts")
    p.add_argument("--group", default="redis-writer")
    p.add_argument("--redis-host", default="localhost")
    p.add_argument("--redis-port", type=int, default=6379)
    p.add_argument("--ttl-hours", type=float, default=3)
    return p.parse_args()


def apply_message(r: redis.Redis, key: dict, value: dict | None, ttl_s: int) -> str:
    """Write one upsert message to Redis. Returns 'upsert' or 'delete'."""
    minute_ms, origin = int(key["minute_ms"]), key["origin"]
    hash_key, top_key = f"metrics:{minute_ms}:{origin}", f"top:{minute_ms}"
    pipe = r.pipeline()                       # send all commands in one round trip
    if value is None:                         # tombstone: Flink deleted this row
        pipe.delete(hash_key)
        pipe.zrem(top_key, origin)
        pipe.execute()
        return "delete"
    pipe.hset(hash_key, mapping={
        "bookings": value["bookings"],
        "revenue_usd": value["revenue_usd"],
        "minute_label": value["minute_label"],
    })
    pipe.expire(hash_key, ttl_s)
    pipe.zadd(top_key, {origin: value["bookings"]})      # ZADD = set score (not increment)
    pipe.expire(top_key, ttl_s)
    pipe.zadd("minutes", {str(minute_ms): minute_ms})
    pipe.zremrangebyscore("minutes", "-inf", (time.time() - ttl_s) * 1000)   # drop old minutes
    pipe.execute()
    return "upsert"


ALERT_TTL_S = 24 * 3600


def apply_alert(r: redis.Redis, alert: dict) -> None:
    """Store one fraud alert. Every command is idempotent, so replays are harmless."""
    alert_id, ts = alert["alert_id"], alert["event_time_ms"]
    cutoff = (time.time() - ALERT_TTL_S) * 1000
    pipe = r.pipeline()
    pipe.set(f"alert:{alert_id}", json.dumps(alert), ex=ALERT_TTL_S)
    pipe.zadd("alerts:timeline", {alert_id: ts})
    pipe.zadd(f"alerts:rule:{alert['rule']}", {alert_id: ts})
    pipe.zremrangebyscore("alerts:timeline", "-inf", cutoff)               # forget alerts > 24 h old
    pipe.zremrangebyscore(f"alerts:rule:{alert['rule']}", "-inf", cutoff)
    pipe.execute()


def main() -> None:
    args = parse_args()
    ttl_s = int(args.ttl_hours * 3600)
    r = redis.Redis(host=args.redis_host, port=args.redis_port, decode_responses=True)
    r.ping()

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap,
        "group.id": args.group,
        "auto.offset.reset": "earliest",      # first run: start from the beginning of the topic
        "enable.auto.commit": False,          # we commit ourselves, AFTER Redis was updated
    })
    consumer.subscribe([args.topic, args.alerts_topic])

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    print(f"Reading {args.topic} + {args.alerts_topic} from {args.bootstrap} -> Redis {args.redis_host}:{args.redis_port}. "
          f"Ctrl+C to stop.", file=sys.stderr)

    counts = {"upsert": 0, "delete": 0, "late_corrections": 0, "alerts": 0}
    last_report = time.time()
    while running:
        msgs = consumer.consume(num_messages=500, timeout=1.0)
        for msg in msgs:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"Kafka error: {msg.error()}", file=sys.stderr)
                continue
            if msg.topic() == args.alerts_topic:
                alert = json.loads(msg.value())
                apply_alert(r, alert)
                counts["alerts"] += 1
                print(f"  ALERT [{alert['rule']}] {alert['card_id']}: {alert['details']}", file=sys.stderr)
                continue
            key = json.loads(msg.key())
            value = json.loads(msg.value()) if msg.value() is not None else None
            counts[apply_message(r, key, value, ttl_s)] += 1

            # A minute that started more than 3 minutes ago is being updated: a late event
            # arrived and Flink corrected that minute's numbers.
            age_min = (time.time() * 1000 - int(key["minute_ms"])) / 60000
            if value is not None and age_min > 3:
                counts["late_corrections"] += 1
                print(f"  late correction: {value['minute_label']} {key['origin']} -> "
                      f"{value['bookings']} bookings ({age_min:.0f} min ago)", file=sys.stderr)
        if msgs:
            consumer.commit(asynchronous=False)   # offsets saved only after Redis has the data
        if time.time() - last_report >= 10:
            print(f"[redis-writer] " + ", ".join(f"{k}={v}" for k, v in counts.items()), file=sys.stderr)
            last_report = time.time()

    consumer.close()
    print("Stopped. " + ", ".join(f"{k}={v}" for k, v in counts.items()), file=sys.stderr)


if __name__ == "__main__":
    main()
