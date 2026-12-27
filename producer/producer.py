"""Booking event producer for the airline fraud pipeline.

Sends fictional flight-booking events to the Kafka topic `bookings`, keyed by card_id.
On top of normal traffic it injects the problems a streaming pipeline has to handle:

  * duplicates      - the same event (same booking_id) sent again a few seconds later
  * late events     - event_time 30 s to 10 min in the past
  * fraud scenarios - velocity, country mismatch, card testing (see fraud_patterns.py)

Every injected fraud case is appended to data/ground_truth/injected_fraud.jsonl so you can
measure later how many of them your Flink rules caught.

Examples (run from the project root):
    python producer/producer.py --dry-run --duration 20     # print events, no Kafka needed
    python producer/producer.py                             # send to localhost:9092 forever
    python producer/producer.py --rate 20 --duration 300    # 20 events/s for 5 minutes
"""
import argparse
import csv
import heapq
import itertools
import json
import random
import signal
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

from fraud_patterns import SCENARIOS, haversine_km

ROOT = Path(__file__).resolve().parent.parent
REFERENCE = ROOT / "data" / "reference"
GROUND_TRUTH = ROOT / "data" / "ground_truth" / "injected_fraud.jsonl"


# --------------------------------------------------------------------------- reference data
def load_reference():
    with (REFERENCE / "airports.csv").open() as f:
        airports = {row["iata"]: row for row in csv.DictReader(f)}
    for a in airports.values():
        a["lat"], a["lon"] = float(a["lat"]), float(a["lon"])
    passengers_file = REFERENCE / "passengers.csv"
    if not passengers_file.exists():
        sys.exit("passengers.csv not found. Run: python scripts/generate_reference_data.py")
    with passengers_file.open() as f:
        passengers = list(csv.DictReader(f))
    return airports, passengers


# --------------------------------------------------------------------------- sinks
class PrintSink:
    """--dry-run: print events instead of sending them."""

    def send(self, key: str, value: dict) -> None:
        print(f"key={key:<10} {json.dumps(value)}")

    def poll(self) -> None:
        pass

    def flush(self) -> None:
        pass


class KafkaSink:
    def __init__(self, bootstrap: str, topic: str, stats: Counter):
        from confluent_kafka import Producer  # imported here so --dry-run works without it

        self.topic = topic
        self.stats = stats
        self.producer = Producer({
            "bootstrap.servers": bootstrap,
            "client.id": "booking-producer",
            "acks": "all",                 # wait until the broker has stored the message
            "enable.idempotence": True,    # broker drops duplicates caused by *network retries*
            "linger.ms": 20,               # small batching delay -> fewer, larger requests
        })
        # Note: idempotence does NOT remove the duplicates we inject on purpose. Those are
        # separate send() calls, like an app that retries a whole request. Flink has to
        # deduplicate them (Step 3).

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.stats["delivery_errors"] += 1
            print(f"Delivery failed: {err}", file=sys.stderr)

    def send(self, key: str, value: dict) -> None:
        while True:
            try:
                self.producer.produce(self.topic, key=key, value=json.dumps(value),
                                      on_delivery=self._on_delivery)
                return
            except BufferError:            # local queue full: let it drain, then retry
                self.producer.poll(0.5)

    def poll(self) -> None:
        self.producer.poll(0)

    def flush(self) -> None:
        self.producer.flush(10)


# --------------------------------------------------------------------------- event building
class EventFactory:
    def __init__(self, airports, passengers, rng: random.Random):
        self.airports = airports
        self.passengers = passengers
        self.rng = rng
        self.countries = sorted({a["country"] for a in airports.values()})

    def random_passenger(self) -> dict:
        return self.rng.choice(self.passengers)

    def route_for(self, passenger: dict):
        origin = passenger["home_airport"] if self.rng.random() < 0.7 else self.rng.choice(list(self.airports))
        destination = self.rng.choice([code for code in self.airports if code != origin])
        return origin, destination

    def normal_amount(self, origin: str, destination: str) -> float:
        a, b = self.airports[origin], self.airports[destination]
        km = haversine_km(a["lat"], a["lon"], b["lat"], b["lon"])
        # ~$100 short hops up to ~$2,000 for the longest routes (keeps normal bookings below
        # the $2,000+ fraud amounts, so the country-mismatch rule has a clear threshold).
        return round((50 + 0.07 * km) * self.rng.uniform(0.8, 1.5), 2)

    def foreign_country(self, home: str) -> str:
        return self.rng.choice([c for c in self.countries if c != home])

    def build(self, passenger: dict, *, amount=None, ip_country=None, route=None,
              event_time_ms=None) -> dict:
        """Create one booking event. Missing fields get realistic random values."""
        origin, destination = route or self.route_for(passenger)
        if amount is None:
            amount = self.normal_amount(origin, destination)
        if ip_country is None:
            # Most people book from their home country; ~8% are legitimately abroad.
            home = passenger["home_country"]
            ip_country = home if self.rng.random() < 0.92 else self.foreign_country(home)
        if event_time_ms is None:
            event_time_ms = int(time.time() * 1000)
        return {
            "booking_id": f"b-{uuid.uuid4().hex[:16]}",
            "passenger_id": passenger["passenger_id"],
            "card_id": passenger["card_id"],
            "origin": origin,
            "destination": destination,
            "amount_usd": round(float(amount), 2),
            "ip_country": ip_country,
            "event_time": datetime.fromtimestamp(event_time_ms / 1000, tz=timezone.utc)
                                  .isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "event_time_ms": event_time_ms,
        }


# --------------------------------------------------------------------------- main loop
def parse_args():
    p = argparse.ArgumentParser(description="Airline booking event producer")
    p.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers")
    p.add_argument("--topic", default="bookings")
    p.add_argument("--rate", type=float, default=5.0, help="normal bookings per second")
    p.add_argument("--duration", type=float, default=0, help="seconds to run (0 = forever)")
    p.add_argument("--dup-rate", type=float, default=0.05, help="share of events sent twice")
    p.add_argument("--late-rate", type=float, default=0.03, help="share of normal events that arrive late")
    p.add_argument("--fraud-every", type=float, default=120,
                   help="average seconds between cases of EACH fraud scenario (0 = no fraud)")
    p.add_argument("--seed", type=int, default=None, help="random seed for repeatable runs")
    p.add_argument("--dry-run", action="store_true", help="print events instead of sending to Kafka")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    rng = random.Random(args.seed)
    airports, passengers = load_reference()
    factory = EventFactory(airports, passengers, rng)
    stats = Counter()
    sink = PrintSink() if args.dry_run else KafkaSink(args.bootstrap, args.topic, stats)

    GROUND_TRUTH.parent.mkdir(parents=True, exist_ok=True)
    truth_file = GROUND_TRUTH.open("a")

    # Scheduled sends: (send_at, tie_breaker, kind, payload)
    #   kind "spec"  -> payload is (passenger, overrides); the event is built when it is sent
    #   kind "event" -> payload is a finished event (used for duplicates: identical re-send)
    queue = []
    counter = itertools.count()

    def schedule(send_at, kind, payload):
        heapq.heappush(queue, (send_at, next(counter), kind, payload))

    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    start = last_report = time.time()
    tick = 0.1
    print(f"Producing to {'stdout (dry run)' if args.dry_run else args.bootstrap + ' / ' + args.topic}"
          f" | rate={args.rate}/s dup={args.dup_rate} late={args.late_rate}"
          f" fraud_every={args.fraud_every}s. Ctrl+C to stop.", file=sys.stderr)

    while running:
        now = time.time()
        if args.duration and now - start >= args.duration:
            break

        # 1) normal traffic for this tick (Poisson-like)
        expected = args.rate * tick
        n = int(expected) + (1 if rng.random() < expected - int(expected) else 0)
        for _ in range(n):
            passenger = factory.random_passenger()
            overrides = {}
            if rng.random() < args.late_rate:
                overrides["event_time_ms"] = int((now - rng.uniform(30, 600)) * 1000)
                stats["late"] += 1
            schedule(now, "spec", (passenger, overrides))

        # 2) maybe start fraud scenarios
        if args.fraud_every > 0:
            for name, scenario in SCENARIOS.items():
                if rng.random() < tick / args.fraud_every:
                    case_id, steps = scenario(factory, rng)
                    for offset_s, passenger, overrides in steps:
                        overrides["_case"] = (name, case_id)
                        schedule(now + offset_s, "spec", (passenger, overrides))
                    stats[f"fraud_case_{name}"] += 1

        # 3) send everything that is due
        while queue and queue[0][0] <= now:
            _, _, kind, payload = heapq.heappop(queue)
            if kind == "event":
                event = payload
                stats["duplicates"] += 1
            else:
                passenger, overrides = payload
                case = overrides.pop("_case", None)
                event = factory.build(passenger, **overrides)
                if case:
                    truth_file.write(json.dumps({
                        "scenario": case[0], "case_id": case[1], "booking_id": event["booking_id"],
                        "card_id": event["card_id"], "event_time": event["event_time"],
                        "event_time_ms": event["event_time_ms"],
                        "amount_usd": event["amount_usd"], "ip_country": event["ip_country"],
                    }) + "\n")
                    truth_file.flush()
                    stats["fraud_events"] += 1
                if rng.random() < args.dup_rate:
                    schedule(now + rng.uniform(0.5, 5), "event", dict(event))
            sink.send(event["card_id"], event)
            stats["sent"] += 1

        sink.poll()
        if now - last_report >= 10:
            print(f"[{int(now - start):>5}s] " + ", ".join(f"{k}={v}" for k, v in sorted(stats.items())),
                  file=sys.stderr)
            last_report = now
        time.sleep(tick)

    sink.flush()
    truth_file.close()
    print("Stopped. Totals: " + ", ".join(f"{k}={v}" for k, v in sorted(stats.items())), file=sys.stderr)


if __name__ == "__main__":
    main()
