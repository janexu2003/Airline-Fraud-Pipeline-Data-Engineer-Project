"""Simulate the loyalty-program partner: build the daily member snapshot and upload it to S3.

The loyalty program ("SkyMiles"-style frequent-flyer program) is run by a separate system.
Once a day it exports a snapshot of all members as a JSON-lines file and drops it into our
landing folder. Uploading the file is all the partner does; AWS takes it from there:

    S3 landing/ -> S3 event -> SQS -> Glue Crawler (event mode) -> afp_landing.passengers

Each daily file is a full snapshot. Day to day it changes realistically:
  * ~0.3% of members move to another country (home_country changes)
  * points balances grow; some members get upgraded to a higher tier
  * --new-column simulates the partner adding a column (schema evolution for the crawler)

Run from the project root (needs `pip install boto3` and the .env from Step 6):
    python scripts/upload_partner_file.py                        # today's file (UTC date)
    python scripts/upload_partner_file.py --date 2026-12-19      # a specific day
    python scripts/upload_partner_file.py --new-column           # partner adds phone_verified
    python scripts/upload_partner_file.py --dry-run              # only write the local file
"""
import argparse
import csv
import hashlib
import json
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PASSENGERS = ROOT / "data" / "reference" / "passengers.csv"
LOCAL_OUT = ROOT / "data" / "landing"
PROGRAM_START = date(2026, 12, 1)          # history is simulated day by day from here
TIERS = ["BASIC", "SILVER", "GOLD", "PLATINUM"]


def stable_fraction(*parts) -> float:
    """A repeatable pseudo-random number in [0, 1) for the given inputs."""
    h = hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()
    return int(h[:12], 16) / 16 ** 12


def read_env() -> dict:
    env = {}
    env_file = ROOT / ".env"
    if env_file.exists():
        for line in env_file.read_text().splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    return env


def build_snapshot(day: date, new_column: bool) -> list[dict]:
    """Member profiles as of `day`, simulated deterministically from PROGRAM_START."""
    with PASSENGERS.open() as f:
        passengers = list(csv.DictReader(f))
    countries = sorted({p["home_country"] for p in passengers})

    # 70% of passengers are loyalty members (deterministic per passenger)
    members = {}
    for p in passengers:
        if stable_fraction("member", p["passenger_id"]) < 0.70:
            tier_roll = stable_fraction("tier", p["passenger_id"])
            tier = 0 if tier_roll < 0.60 else 1 if tier_roll < 0.85 else 2 if tier_roll < 0.97 else 3
            members[p["passenger_id"]] = {
                "passenger_id": p["passenger_id"],
                "card_id": p["card_id"],
                "home_country": p["home_country"],
                "tier_index": tier,
                "points_balance": int(stable_fraction("points", p["passenger_id"]) * 200_000),
                "email_verified": stable_fraction("email", p["passenger_id"]) < 0.9,
                "profile_updated_at": p["signup_date"],
            }

    # Apply each day's changes in order, so every snapshot is consistent with the previous one
    d = PROGRAM_START
    while d <= day:
        rng = random.Random(f"day-{d.isoformat()}")
        for pid, m in members.items():
            m["points_balance"] += rng.randint(0, 400) if rng.random() < 0.2 else 0
            if rng.random() < 0.003:                                  # moved abroad
                m["home_country"] = rng.choice([c for c in countries if c != m["home_country"]])
                m["profile_updated_at"] = d.isoformat()
            if m["tier_index"] < 3 and rng.random() < 0.001:          # tier upgrade
                m["tier_index"] += 1
                m["profile_updated_at"] = d.isoformat()
        d += timedelta(days=1)

    rows = []
    for m in members.values():
        row = {
            "passenger_id": m["passenger_id"],
            "card_id": m["card_id"],
            "loyalty_tier": TIERS[m["tier_index"]],
            "points_balance": m["points_balance"],
            "home_country": m["home_country"],
            "email_verified": m["email_verified"],
            "profile_updated_at": m["profile_updated_at"],
            "snapshot_date": day.isoformat(),
        }
        if new_column:
            row["phone_verified"] = stable_fraction("phone", m["passenger_id"]) < 0.8
        rows.append(row)
    return rows


def main() -> None:
    p = argparse.ArgumentParser(description="Upload the loyalty partner's daily member file")
    p.add_argument("--date", help="snapshot date YYYY-MM-DD (default: today in UTC)")
    p.add_argument("--new-column", action="store_true", help="partner adds a phone_verified column")
    p.add_argument("--dry-run", action="store_true", help="write the local file only, no upload")
    args = p.parse_args()

    day = date.fromisoformat(args.date) if args.date else datetime.now(timezone.utc).date()
    if day < PROGRAM_START:
        raise SystemExit(f"--date must be on or after {PROGRAM_START}")

    rows = build_snapshot(day, args.new_column)
    previous = {r["passenger_id"]: r for r in build_snapshot(day - timedelta(days=1), False)} \
        if day > PROGRAM_START else {}
    moved = sum(1 for r in rows if r["passenger_id"] in previous
                and previous[r["passenger_id"]]["home_country"] != r["home_country"])

    file_name = f"passengers_{day.strftime('%Y%m%d')}.json"
    LOCAL_OUT.mkdir(parents=True, exist_ok=True)
    local_file = LOCAL_OUT / file_name
    local_file.write_text("".join(json.dumps(r) + "\n" for r in rows))

    tiers = {t: sum(1 for r in rows if r["loyalty_tier"] == t) for t in TIERS}
    print(f"Snapshot {day}: {len(rows)} members, tiers {tiers}, {moved} moved country since yesterday"
          f"{', with new column phone_verified' if args.new_column else ''}")
    print(f"Local copy: {local_file.relative_to(ROOT)}")

    if args.dry_run:
        return
    env = read_env()
    bucket = env.get("LAKE_BUCKET")
    if not bucket:
        raise SystemExit("LAKE_BUCKET not found in .env. Run scripts/write_env.sh (Step 6) first.")

    import boto3   # only needed for the upload

    key = f"landing/passengers/dt={day.isoformat()}/{file_name}"
    boto3.client("s3", region_name=env.get("AWS_REGION", "us-west-2")).upload_file(str(local_file), bucket, key)
    print(f"Uploaded to s3://{bucket}/{key}")
    print("S3 has now sent an event to the SQS queue. The crawler picks it up at its next run (hourly at :15 UTC),")
    print("or start it now:  aws glue start-crawler --name afp-landing-passengers")


if __name__ == "__main__":
    main()
