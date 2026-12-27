"""Score the fraud rules: compare alerts in `fraud-alerts` with the fraud the producer injected.

  recall    = injected fraud cases that got at least one alert / all injected cases
  precision = alerts that belong to an injected case / all alerts

Only cases and alerts from the last --minutes are scored (the ground-truth file keeps
growing across runs). Cases younger than --settle-seconds are skipped: they may still
be in progress (velocity and card-testing cases take up to ~3 minutes to complete).

Run from the project root while (or after) the Step 4 job runs:
    python scripts/evaluate_alerts.py                 # last 30 minutes
    python scripts/evaluate_alerts.py --minutes 60
"""
import argparse
import json
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
GROUND_TRUTH = ROOT / "data" / "ground_truth" / "injected_fraud.jsonl"
RULES = ["velocity", "country_mismatch", "card_testing"]


def read_alerts_from_kafka(bootstrap: str, topic: str) -> list[dict]:
    """Read the whole topic once (new consumer group each time, from the beginning)."""
    from confluent_kafka import Consumer

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": f"evaluate-{int(time.time())}",   # fresh group -> starts at the beginning
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([topic])
    alerts, idle_since = [], time.time()
    while time.time() - idle_since < 5:                 # stop after 5 s without new messages
        msgs = consumer.consume(num_messages=1000, timeout=1.0)
        for m in msgs:
            if m.error() is None and m.value():
                alerts.append(json.loads(m.value()))
        if msgs:
            idle_since = time.time()
    consumer.close()
    return alerts


def iso_to_ms(value: str) -> int:
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


def read_jsonl(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.open() if line.strip()] if path.exists() else []


def evaluate(alerts: list[dict], truth: list[dict], start_ms: int, end_ms: int) -> dict:
    """Per-rule recall and precision.

    An injected case spans [first booking, last booking] on one card. An alert MATCHES a
    case if it is on the same card and its triggering booking falls inside that span
    (+/- 1 s). Recall uses alerts of the case's own rule; precision accepts a match with
    ANY injected case (fraud caught by another rule is still real fraud)."""
    spans = defaultdict(lambda: {"card_id": None, "first_ms": None, "last_ms": None})
    for t in truth:
        c = spans[(t["scenario"], t["case_id"])]
        ms = t.get("event_time_ms") or iso_to_ms(t["event_time"])
        c["card_id"] = t["card_id"]
        c["first_ms"] = ms if c["first_ms"] is None else min(c["first_ms"], ms)
        c["last_ms"] = ms if c["last_ms"] is None else max(c["last_ms"], ms)

    def matches(alert, case):
        return (alert["card_id"] == case["card_id"]
                and case["first_ms"] - 1000 <= alert["event_time_ms"] <= case["last_ms"] + 1000)

    result = {}
    for rule in RULES:
        rule_cases = {k: c for k, c in spans.items() if k[0] == rule and start_ms <= c["first_ms"] <= end_ms}
        rule_alerts = [a for a in alerts if a["rule"] == rule and start_ms <= a["event_time_ms"] <= end_ms]
        caught = {k for k, c in rule_cases.items() if any(matches(a, c) for a in rule_alerts)}
        true_alerts, false_alerts, other_rule = [], [], 0
        for a in rule_alerts:
            hit = [k for k, c in spans.items() if matches(a, c)]
            if hit:
                true_alerts.append(a)
                other_rule += all(k[0] != rule for k in hit)
            else:
                false_alerts.append(a)
        result[rule] = {
            "cases": len(rule_cases), "caught": len(caught),
            "alerts": len(rule_alerts), "true_alerts": len(true_alerts), "other_rule": other_rule,
            "false_alerts": false_alerts, "missed": [k[1] for k in rule_cases if k not in caught],
        }
    return result


def print_report(result: dict) -> None:
    print(f"\n{'rule':<18}{'cases':>7}{'caught':>8}{'recall':>9}{'alerts':>8}{'precision':>11}  note")
    for rule, r in result.items():
        recall = f"{r['caught'] / r['cases']:.0%}" if r["cases"] else "-"
        precision = f"{r['true_alerts'] / r['alerts']:.0%}" if r["alerts"] else "-"
        note = f"{r['other_rule']} alert(s) caught fraud injected for another rule" if r["other_rule"] else ""
        print(f"{rule:<18}{r['cases']:>7}{r['caught']:>8}{recall:>9}{r['alerts']:>8}{precision:>11}  {note}")
    for rule, r in result.items():
        if r["missed"]:
            print(f"\n{rule}: missed case ids {r['missed'][:5]}{' ...' if len(r['missed']) > 5 else ''}"
                  f"  (grep them in {GROUND_TRUTH.relative_to(ROOT)})")
        for a in r["false_alerts"][:3]:
            print(f"{rule}: alert not matching an injected case -> {a['card_id']} {a['details']}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="fraud-alerts")
    p.add_argument("--minutes", type=float, default=30, help="score the last N minutes")
    p.add_argument("--settle-seconds", type=float, default=240, help="skip cases younger than this")
    p.add_argument("--alerts-file", type=Path, help="read alerts from a JSON-lines file instead of Kafka")
    p.add_argument("--truth-file", type=Path, default=GROUND_TRUTH)
    p.add_argument("--now-ms", type=int, help="pretend 'now' is this epoch ms (for testing)")
    args = p.parse_args()

    alerts = read_jsonl(args.alerts_file) if args.alerts_file else read_alerts_from_kafka(args.bootstrap, args.topic)
    truth = read_jsonl(args.truth_file)
    now_ms = args.now_ms or int(time.time() * 1000)
    start_ms = now_ms - int(args.minutes * 60_000)
    end_ms = now_ms - int(args.settle_seconds * 1000)
    print(f"{len(alerts)} alerts read, {len(truth)} injected fraud bookings in the ground-truth file")
    print_report(evaluate(alerts, truth, start_ms, end_ms))


if __name__ == "__main__":
    main()
