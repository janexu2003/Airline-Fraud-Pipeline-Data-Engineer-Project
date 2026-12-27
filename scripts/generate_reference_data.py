"""Generate the reference data (fictional passengers, deterministic seed).

Each passenger has a home country, a home airport in that country and one payment card.
Writes:
  data/reference/passengers.csv     read by the Python producer (and easy to open in a spreadsheet)
  data/reference/passengers.jsonl   the same rows as JSON lines, read by Flink (Step 4)
  data/reference/airports.jsonl     airports.csv as JSON lines, read by Flink (Step 4)
Flink's CSV format cannot skip a header row, so Flink reads the .jsonl copies.

Run from the project root:
    python scripts/generate_reference_data.py --count 5000
"""
import argparse
import csv
import json
import random
from collections import defaultdict
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
AIRPORTS = ROOT / "data" / "reference" / "airports.csv"
OUT = ROOT / "data" / "reference" / "passengers.csv"
OUT_JSONL = ROOT / "data" / "reference" / "passengers.jsonl"
AIRPORTS_JSONL = ROOT / "data" / "reference" / "airports.jsonl"

FIRST = ["Alex", "Sam", "Jordan", "Taylor", "Casey", "Riley", "Morgan", "Jamie", "Avery", "Quinn",
         "Lin", "Wei", "Yuki", "Hana", "Luca", "Sofia", "Mateo", "Ana", "Noah", "Emma"]
LAST = ["Smith", "Chen", "Garcia", "Kim", "Martin", "Silva", "Mueller", "Tanaka", "Dubois", "Patel",
        "Nguyen", "Lopez", "Brown", "Wang", "Rossi", "Kowalski", "Ali", "Santos", "Novak", "Lee"]

# Rough share of passengers per home country (US-heavy, like many airline datasets).
COUNTRY_WEIGHTS = {"US": 40, "CA": 6, "MX": 5, "BR": 5, "GB": 8, "FR": 6, "DE": 6,
                   "AE": 3, "SG": 4, "JP": 7, "CN": 7, "AU": 3}


def main() -> None:
    parser = argparse.ArgumentParser()
    # 5000 passengers: at 5 bookings/s a normal card gets ~0.1 bookings per 2 minutes, so the
    # velocity rule (5+ bookings in 2 minutes) practically never fires on honest customers.
    parser.add_argument("--count", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    airports_by_country = defaultdict(list)
    with AIRPORTS.open() as f, AIRPORTS_JSONL.open("w") as out:
        for row in csv.DictReader(f):
            airports_by_country[row["country"]].append(row["iata"])
            out.write(json.dumps({**row, "lat": float(row["lat"]), "lon": float(row["lon"])}) + "\n")

    countries = list(COUNTRY_WEIGHTS)
    weights = list(COUNTRY_WEIGHTS.values())

    columns = ["passenger_id", "name", "home_country", "home_airport", "card_id", "signup_date"]
    with OUT.open("w", newline="") as f, OUT_JSONL.open("w") as fj:
        writer = csv.writer(f)
        writer.writerow(columns)
        for i in range(1, args.count + 1):
            country = rng.choices(countries, weights)[0]
            signup = date(2020, 1, 1) + timedelta(days=rng.randint(0, 6 * 365))
            row = [
                f"p-{i:05d}",
                f"{rng.choice(FIRST)} {rng.choice(LAST)}",
                country,
                rng.choice(airports_by_country[country]),
                f"card-{i:05d}",
                signup.isoformat(),
            ]
            writer.writerow(row)
            fj.write(json.dumps(dict(zip(columns, row))) + "\n")
    print(f"Wrote {args.count} passengers to {OUT} and {OUT_JSONL}; airports to {AIRPORTS_JSONL}")


if __name__ == "__main__":
    main()
