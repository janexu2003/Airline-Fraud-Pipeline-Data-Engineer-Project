"""
Create the project's Kafka topics (same as the kafka-init container in docker-compose.yml).

Used on AWS (Step 8), where MSK doesn't create topics automatically:
    python scripts/create_topics.py --bootstrap b-1.xxx.kafka.us-west-2.amazonaws.com:9092,... --replication 2

Safe to run again: topics that already exist are left alone.
"""
import argparse
import sys
import time

from confluent_kafka.admin import AdminClient, NewTopic

TOPICS = {
    # name                  extra topic config
    "bookings":           {},
    "fraud-alerts":       {},
    "bookings-clean":     {},
    "airport-metrics-1m": {"cleanup.policy": "compact"},   # upsert topic: keep the newest value per key
}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--partitions", type=int, default=3)
    p.add_argument("--replication", type=int, default=1, help="1 locally, 2 on the 2-broker MSK cluster")
    p.add_argument("--wait", type=int, default=600, help="seconds to keep retrying while the cluster is unreachable")
    args = p.parse_args()

    admin = AdminClient({"bootstrap.servers": args.bootstrap})

    deadline = time.time() + args.wait
    while True:                                   # MSK can take a moment to accept connections
        try:
            existing = set(admin.list_topics(timeout=10).topics)
            break
        except Exception as e:                    # noqa: BLE001 - any connection error: retry
            if time.time() > deadline:
                sys.exit(f"Kafka not reachable at {args.bootstrap}: {e}")
            print(f"waiting for Kafka ({e})", flush=True)
            time.sleep(10)

    new = [NewTopic(name, num_partitions=args.partitions, replication_factor=args.replication, config=cfg)
           for name, cfg in TOPICS.items() if name not in existing]
    for name in TOPICS:
        if name in existing:
            print(f"exists   {name}")
    if not new:
        return

    for name, future in admin.create_topics(new).items():
        try:
            future.result()
            print(f"created  {name}")
        except Exception as e:                    # noqa: BLE001
            if "TOPIC_ALREADY_EXISTS" in str(e):
                print(f"exists   {name}")
            else:
                sys.exit(f"could not create {name}: {e}")


if __name__ == "__main__":
    main()
