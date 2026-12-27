# Step 3 — Deduplication and live metrics in Redis

**Goal:** a Flink job that removes duplicate bookings and keeps a live
"bookings and revenue per airport per minute" table, served from Redis.

Time: about 2 hours.

```
                                     ┌──► bookings-clean      (Kafka)   each booking once (used in Step 4)
bookings ──► Flink: deduplicate ─────┤
                                     └──► airport-metrics-1m  (Kafka, upsert) ──► redis_writer.py ──► Redis
                                                                                                        │
                                                                                 scripts/redis_peek.py ◄┘  (Step 5: dashboard)
```

---

## Concepts (the ones that matter)

| Concept | In this step |
|---|---|
| **Deduplication** | `ROW_NUMBER() OVER (PARTITION BY booking_id ORDER BY proc_ts) ... WHERE rn = 1` keeps the first copy of each booking. Flink remembers every `booking_id` it has seen; that memory is **state**. |
| **State TTL** | `table.exec.state.ttl = 1 h`: forget state that hasn't been touched for an hour. Without it, the dedup state grows forever and the job eventually runs out of memory. Duplicates arrive within seconds and late events within 10 minutes, so 1 hour is safe. |
| **Append vs. updating results** | Dedup "keep first" only ever **adds** rows, so it can go to a normal Kafka topic. A `GROUP BY` count **changes** its earlier results (14 → 15 bookings), so its output is a stream of **updates**. |
| **Upsert topic** | `upsert-kafka` writes each update as a message whose **key** is the primary key `(minute_ms, origin)`. Newest message per key = current value. The topic uses **log compaction**, so Kafka eventually keeps only the newest message per key. |
| **Late events, revisited** | This is an updating aggregation, **not a window**. Nothing ever "closes", so a 5-minute-late booking just updates its minute. That's method 2 from our late-data discussion. The cost is state, which the TTL limits. |
| **Idempotent writes** | The Redis writer **sets** values (`HSET`, `ZADD`) instead of incrementing them. Replaying a message gives the same result, so it can safely re-read after a crash (at-least-once delivery, exactly-once *effect*). |

---

## 0. What changed in the project

```
docker-compose.yml                    + redis, redisinsight services; + 2 topics in kafka-init
flink/sql/00_init.sql                 + bookings_clean source table (your notes are kept)
flink/sql/05_job_dedup_and_metrics.sql   the Step 3 Flink job
sinks/redis_writer.py                 Kafka upsert topic -> Redis
sinks/requirements.txt
scripts/redis_peek.py                 print what's in Redis
```

## 1. Start Redis and create the new topics

```bash
cd ~/Desktop/project/airline-fraud-pipeline
docker compose up -d                                  # starts redis + redisinsight
docker compose up -d --force-recreate kafka-init      # re-runs topic creation
docker compose logs kafka-init
```

The topic list should now include `bookings-clean` and `airport-metrics-1m`.
Existing topics are untouched (`--if-not-exists`).

Install the writer's dependencies (in the `fraud` env):

```bash
pip install -r sinks/requirements.txt
```

## 2. Free up Flink slots

The new job needs 3 of the 4 slots. In the Flink UI (**http://localhost:8082** → Running Jobs),
**cancel** any jobs left over from Step 2. Stop running queries in the SQL client with Ctrl+C.

## 3. Start the producer

In its own terminal:

```bash
python producer/producer.py
```

## 4. Submit the Step 3 job

```bash
docker compose exec jobmanager ./bin/sql-client.sh \
  -i /opt/flink/sql/00_init.sql -f /opt/flink/sql/05_job_dedup_and_metrics.sql
```

In the Flink UI, open **step3-dedup-and-metrics**. The graph shows one source feeding a
dedup operator, which feeds **two** sinks. Both INSERTs share one job (a *statement set*),
so Kafka is read once and the dedup state exists once.

## 5. Check that duplicates are gone

Open the SQL client:

```bash
docker compose exec jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql
```

Run both queries, one at a time (Ctrl+C between them), and wait about 30 seconds each:

```sql
-- Raw topic: duplicates appear (about 5% of bookings)
SELECT booking_id, COUNT(*) AS copies FROM bookings GROUP BY booking_id HAVING COUNT(*) > 1;

-- Clean topic: should stay EMPTY
SELECT booking_id, COUNT(*) AS copies FROM bookings_clean GROUP BY booking_id HAVING COUNT(*) > 1;
```

## 6. Look at the upsert topic

Kafka UI (**http://localhost:8080**) → Topics → `airport-metrics-1m` → Messages.
- **Key:** `{"minute_ms":1797742020000,"origin":"SFO"}`
- **Value:** `{"minute_ms":...,"origin":"SFO","minute_label":"2026-12-19 20:47","bookings":14,"revenue_usd":9120.5}`

Search for one key: you'll find several messages with growing `bookings` numbers. Each is an
update. The newest one is the truth. Mini-batch (in the job file) groups updates into one
every ~2 seconds; in testing, turning it off produced 1,080 extra update messages for 600 bookings.

## 7. Run the Redis writer

In another terminal:

```bash
python sinks/redis_writer.py
```

Every 10 seconds it prints counts. Every few minutes you'll also see lines like:

```
  late correction: 2026-12-19 20:41 LHR -> 9 bookings (6 min ago)
```

That's a late booking arriving. Flink updated a minute from 6 minutes ago, and Redis now
has the corrected number. In Step 2's tumbling window, this booking was dropped.

## 8. See the data in Redis

**Script:**
```bash
python scripts/redis_peek.py
```
```
2026-12-19 20:48  (all airports: 287 bookings)
  LAX    31 bookings   $  19,402.11
  JFK    28 bookings   $  17,880.40
  ...
```

**redis-cli:**
```bash
docker exec -it redis redis-cli
ZREVRANGE minutes 0 2                         # the 3 newest minutes (minute_ms values)
ZREVRANGE top:<minute_ms> 0 4 WITHSCORES      # top 5 airports for one minute
HGETALL metrics:<minute_ms>:SFO               # bookings + revenue for SFO in that minute
TTL metrics:<minute_ms>:SFO                   # seconds until it expires (3 h)
```

**RedisInsight**, a web UI like Kafka UI: **http://localhost:5540** → *Add Redis database* →
host `redis`, port `6379`.

## 9. Experiments

1. **Replay safety.** Stop `redis_writer.py`, rewind its consumer group to the beginning, and run it again:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 \
     --group redis-writer --topic airport-metrics-1m --reset-offsets --to-earliest --execute
   python sinks/redis_writer.py
   ```
   It re-processes everything, yet `redis_peek.py` shows the **same** numbers. That's idempotent writes. Now think about what would happen if the writer used `HINCRBY` (increment) instead.
2. **Consumer lag.** Stop the writer for a minute, then check its lag:
   ```bash
   docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --group redis-writer
   ```
   Start it again and watch it catch up.
3. **State in the UI.** In the Flink UI → job → Checkpoints, the checkpointed state size grows at first, then levels off. That's the TTL at work.

---

## Check your understanding

1. Why can the dedup output go to a normal Kafka topic, but the per-minute counts need `upsert-kafka`?
2. What would happen without `table.exec.state.ttl`?
3. In Step 2 a 5-minute-late booking was dropped. Why is it counted here? What's the price?
4. Why does the Redis writer commit Kafka offsets **after** writing to Redis, and why is that safe?

<details>
<summary>Answers</summary>

1. "Keep first" dedup only inserts rows and never changes one it already emitted, so the output is append-only. A count changes earlier results (14 → 15), so it needs a sink that understands updates by key.
2. Flink would remember every `booking_id` and every (minute, airport) counter forever. State grows without limit: checkpoints get slower and the job eventually runs out of memory.
3. An updating aggregation never closes a minute, so any late event updates it. The price is keeping state for old minutes (bounded by the TTL) and sending update messages downstream. Events later than the TTL would start a fresh, wrong count.
4. If it committed first and then crashed before writing, those updates would be lost (at-most-once). Committing after means a crash can cause re-processing, but the writes are idempotent (`SET`, not increment), so re-processing gives the same result.

</details>

## Troubleshooting

| Problem | Fix |
|---|---|
| `Topic airport-metrics-1m not present` | Re-run step 1: `docker compose up -d --force-recreate kafka-init`. |
| Job stuck in CREATED / `NoResourceAvailableException` | Cancel old jobs in the Flink UI (step 2). |
| `redis_writer.py`: `Connection refused` to 6379 | `docker compose ps` should show `redis` healthy. Run `docker compose up -d redis`. |
| `redis_peek.py`: "No metrics in Redis yet" | Is the Flink job running? Is `redis_writer.py` running? Is the producer running? |
| Port 6379 or 5540 already in use | Change the left side of the port mapping in `docker-compose.yml`, e.g. `"6380:6379"`, then pass `--redis-port 6380` to the scripts. |

**Next:** Step 4 reads `bookings-clean`, enriches each booking with passenger and airport data, and runs the three fraud rules (velocity, country mismatch, and card testing with `MATCH_RECOGNIZE`), writing alerts to `fraud-alerts`.
