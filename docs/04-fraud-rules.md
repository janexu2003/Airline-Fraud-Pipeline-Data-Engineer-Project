# Step 4 — Enrichment and fraud rules

**Goal:** a Flink job that enriches every booking with passenger and airport data and runs
three fraud rules, writing alerts to the `fraud-alerts` topic and from there to Redis. Then
you **measure** how well the rules work against the fraud the producer injected.

Time: about 2–3 hours.

```
bookings-clean ──► enrich: + passengers.home_country, + airports.country ──┬─ Rule 1 velocity          (OVER window)
  (Step 3)            (event-time temporal join)                           ├─ Rule 2 country mismatch  (filter)
                                                                           └─ Rule 3 card testing      (MATCH_RECOGNIZE)
                                                                                    │
                                                         fraud-alerts (Kafka) ◄─────┘
                                                                │
                                                    redis_writer.py ──► Redis ──► redis_peek.py / dashboard (Step 5)
                                                                │
                                        evaluate_alerts.py: recall + precision vs. data/ground_truth/
```

---

## The three rules

| Rule | Fires when | Flink SQL technique |
|---|---|---|
| **Velocity** | 5 or more bookings on one card within 2 minutes | `COUNT(*) OVER (PARTITION BY card_id ORDER BY event_ts RANGE ... 2 MINUTE PRECEDING)`: a running count per card over the last 2 minutes |
| **Country mismatch** | Booked from a country that isn't the passenger's home country, **and** more than $2,000 | A filter, but `home_country` only exists after the **enrichment join** |
| **Card testing** | A charge under $10, followed within 5 minutes by one over $1,000 on the same card | `MATCH_RECOGNIZE`: **pattern matching** over each card's sequence of events (complex event processing) |

## Concepts (only what matters)

- **Enrichment with a temporal join.** `JOIN passengers FOR SYSTEM_TIME AS OF b.event_ts` means:
  join each booking with the passenger record **as it was when the booking happened**. For that,
  the reference tables are **versioned** (primary key + time column, see `00_init.sql`).
  A plain `JOIN` would also add the columns, but its result loses the event-time attribute,
  so the velocity and card-testing rules couldn't run on it.
- **Why rules read `bookings-clean`.** Duplicates are already removed (Step 3). Otherwise one
  re-sent message could push a card to 5 bookings and raise a false velocity alert.
- **Why 5,000 passengers now.** At 5 bookings/s with 500 cards, an honest card gets about 1
  booking per 2 minutes, so 5 in 2 minutes happens by chance. With 5,000 cards it practically
  never does. Base rates decide how noisy a rule is.
- **Alert latency.** All three rules wait for the watermark (about 10 s), so alerts appear
  roughly 10 seconds after the triggering booking.

---

## 0. What changed

```
data/reference/passengers.csv/.jsonl   5,000 passengers (was 500); .jsonl copies are what Flink reads
data/reference/airports.jsonl
docker-compose.yml                     Flink: reference data mounted; TaskManager 8 slots (was 4)
flink/sql/00_init.sql                  + passengers and airports versioned tables
flink/sql/06_job_fraud_rules.sql       the Step 4 job
sinks/redis_writer.py                  now also stores fraud alerts
scripts/redis_peek.py                  now also shows alerts
scripts/evaluate_alerts.py             recall / precision against the injected fraud
producer/                              ground-truth log now includes event_time_ms
```

## 1. Restart Flink with the new settings

Stop the producer (Ctrl+C) and `redis_writer.py` (Ctrl+C). Then:

```bash
cd ~/Desktop/project/airline-fraud-pipeline
docker compose up -d
docker compose ps
```

The jobmanager and taskmanager are **recreated** because their configuration changed. That
also stops the Step 3 job. Local checkpoints aren't kept, so you'll resubmit it in step 3 below.
Kafka, Redis and your topics are untouched.

Check the Flink UI (**http://localhost:8082**): **12** task slots.

## 2. Restart the producer

It must reload the new passenger list (IDs now look like `p-00042`):

```bash
python producer/producer.py
```

Older bookings still in `bookings-clean` use the old 4-digit IDs. They find no passenger in
the join and are simply skipped. A booking without a matching passenger doesn't produce an
alert (it's an inner join).

## 3. Submit both jobs

```bash
# Step 3 job again (dedup + metrics)
docker compose exec jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql -f /opt/flink/sql/05_job_dedup_and_metrics.sql

# Step 4 job (fraud rules)
docker compose exec jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql -f /opt/flink/sql/06_job_fraud_rules.sql
```

Running Jobs should show **step3-dedup-and-metrics** and **step4-fraud-rules**. Open the
Step 4 job graph: the two reference-table sources finish quickly (they're files), the Kafka
source keeps running, and one join feeds three rule branches that end in one sink.

## 4. Watch alerts arrive

**Kafka UI** (http://localhost:8080) → Topics → `fraud-alerts` → Messages. After a minute or two:

```json
{"alert_id":"card_testing-b-...","rule":"card_testing","card_id":"card-03927","booking_id":"b-...",
 "amount_usd":2650.4,"details":"test charge $4.28 then $2650.40 97 s later",
 "event_time":"2026-12-19 23:41:07","detected_at":"2026-12-19 23:41:18"}
```

`detected_at` minus `event_time` is the detection latency: about 10 seconds.

**Redis writer** (restart it, the new version reads alerts too):

```bash
python sinks/redis_writer.py
```
```
  ALERT [velocity] card-01756: 5 bookings on this card within 2 minutes
  ALERT [country_mismatch] card-00746: booked from AE, home country DE, $5621.99 (FRA -> JFK)
```

**Redis:**

```bash
python scripts/redis_peek.py
```

It prints the airport metrics as before, plus alert counts per rule and the latest alerts.
In RedisInsight, the new keys are `alert:*`, `alerts:timeline` and `alerts:rule:*`.

## 5. Measure the rules

Let everything run for **at least 10 minutes**. By default the producer injects about 1 case
per rule every 2 minutes. To get more cases faster, restart the producer with `--fraud-every 30`. Then:

```bash
python scripts/evaluate_alerts.py --minutes 15
```
```
rule                cases  caught   recall  alerts  precision  note
velocity                6       6     100%       6       100%
country_mismatch        5       5     100%       6       100%  1 alert(s) caught fraud injected for another rule
card_testing            7       7     100%       7       100%
```

- **Recall:** of the fraud cases injected, how many got an alert. Misses = fraud that got through.
- **Precision:** of the alerts raised, how many were real fraud. False alerts = annoyed honest customers.

In a 30-minute simulation the rules reached 100% on both. In your live run you may see the
occasional false country-mismatch alert: an honest traveler abroad booking a long, expensive
flight. That's realistic, and a good thing to discuss in an interview.

The scorer skips cases younger than 4 minutes, since they may still be in progress, and only
scores the last `--minutes`.

## 6. Experiments: the precision / recall trade-off

Edit `06_job_fraud_rules.sql`, cancel the Step 4 job in the Flink UI, resubmit it, wait 10
minutes, and evaluate again. The job reads `bookings-clean` from the beginning, so a resubmitted
job re-checks older bookings too.

1. **Looser velocity rule:** `WHERE cnt_2m = 3`. Recall stays at 100%, but precision should drop as honest cards occasionally hit 3.
2. **Looser country rule:** `amount_usd > 500`. Many honest travelers abroad get flagged: precision falls.
3. **Stricter card-testing pattern:** change back to `PATTERN (SMALL BIG)`. When an ordinary booking falls between the test charge and the big one, the match fails: recall drops.

Every rule threshold is a trade-off between missed fraud and false alarms. Measuring both,
instead of guessing, is the professional way to tune it.

---

## Check your understanding

1. Why does the enrichment use `FOR SYSTEM_TIME AS OF b.event_ts` instead of a plain `JOIN`?
2. Why does the velocity rule alert on `cnt_2m = 5` and not `cnt_2m >= 5`?
3. What does `OTHER*?` add to the card-testing pattern, and what would break without it?
4. A fraudster's test charge arrives 6 minutes late because of a network problem. What happens in Rule 3, and how could the batch layer help?

<details>
<summary>Answers</summary>

1. The temporal join picks the passenger row valid at the booking's event time and keeps `event_ts` as a time attribute, so the OVER window and MATCH_RECOGNIZE can still run on the result. A regular join turns event time into a plain timestamp, and it must also keep all bookings in state forever, because a matching passenger row could still arrive.
2. `>= 5` would raise an alert for the 5th, 6th, 7th... booking of the same burst. `= 5` fires once, when the card crosses the threshold.
3. It allows any number of other bookings between the test charge and the big booking. The `?` makes it reluctant: the first big booking completes the match. Without it, a single ordinary booking in between breaks the pattern and the case is missed.
4. It's behind the watermark, so MATCH_RECOGNIZE drops it as late, and the pattern isn't found (a miss). The batch layer (Steps 6–7) has all events, including late ones, in S3. Running the same rule there catches what the real-time layer missed.

</details>

## Troubleshooting

| Problem | Fix |
|---|---|
| Job stuck in CREATED / `NoResourceAvailableException` | Check the UI shows 8 slots (step 1). Cancel leftover jobs. |
| `FileNotFoundException` for `/opt/flink/data/reference/...` | Flink containers weren't recreated: `docker compose up -d --force-recreate jobmanager taskmanager`, then resubmit the jobs. |
| No alerts after 5 minutes | Is the producer restarted (step 2) and running? Is the Step 3 job running? Rules read `bookings-clean`, which only Step 3 fills. |
| `evaluate_alerts.py` shows 0 cases | Wait longer (cases need 4 minutes to settle) or raise `--minutes`. |
| Recall well below 100% | Check that only one producer is running, and that the Step 3 job was resubmitted after the Flink restart. |

**Next:** Step 5 builds a live dashboard (Streamlit) on top of Redis: airport metrics updating every few seconds and a fraud-alert feed.
