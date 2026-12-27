# Step 2 — Flink SQL: event time, watermarks and windows

**Goal:** run a Flink cluster next to Kafka, query the `bookings` stream with SQL, and
compute **bookings per airport per minute**. Along the way you'll see exactly how late
events behave.

Time: about 2–3 hours.

---

## Concepts

| Term | Meaning |
|---|---|
| **JobManager** | Flink's coordinator: plans jobs, schedules tasks, handles checkpoints, serves the Web UI (port 8081). |
| **TaskManager** | Worker that runs the operators. Its **slots** are units of parallel work (4 here). |
| **Parallelism** | How many parallel copies of each operator run. Set to 3, so each copy reads one of the 3 Kafka partitions. |
| **Dynamic table** | Flink SQL treats a stream as a table that grows forever. A query on it never "finishes"; it keeps producing results. |
| **Event time** | When the booking happened (`event_ts`, from the event itself). |
| **Processing time** | When Flink handles the row (`proc_ts`, the wall clock). |
| **Watermark** | Flink's estimate of "event time so far". Ours is `max(event_ts) − 10 s`: *"I've probably seen everything up to 10 seconds ago."* |
| **Late event** | An event whose `event_ts` is already behind the watermark when it arrives. Event-time windows **drop** it by default. |
| **Checkpoint** | A periodic snapshot of the job's state and Kafka offsets (every 10 s here), so a failed job can resume without losing or double-counting data. |

Why event time instead of processing time? Results should depend on **when things
happened**, not on when the pipeline happened to process them. With event time, replaying
yesterday's data gives the same answer as processing it live.

---

## 0. What changed in the project

```
flink/
├── Dockerfile                  # Flink 1.20 + Kafka SQL connector jar
└── sql/
    ├── 00_init.sql             # Kafka source table `bookings` (loaded at client start)
    ├── 01_explore.sql          # Q1–Q3: look at the stream
    ├── 02_event_time.sql       # Q4–Q6: lateness and watermarks
    ├── 03_windows.sql          # Q7–Q10: tumbling, processing-time, hopping, top-N
    └── 04_job_airport_counts.sql  # a long-running job with a print sink
```

`docker-compose.yml` gained two services: `jobmanager` and `taskmanager`.

Read `flink/sql/00_init.sql` first. Every line is commented, and it explains the watermark,
the metadata columns (`kafka_partition`, `kafka_offset`, `kafka_ts`) and the computed
`event_ts`.

## 1. Build and start Flink

```bash
cd ~/Desktop/project/airline-fraud-pipeline
docker compose up -d --build
docker compose ps
```

The first build downloads the Flink image and the connector jar (a few minutes). When it's
done, `jobmanager` and `taskmanager` should be running.

Open the **Flink Web UI: http://localhost:8082**. The overview should show **1 TaskManager**
and **4 available task slots**.

## 2. Start producing events

In its own terminal (with the `fraud` conda env active):

```bash
python producer/producer.py
```

Keep it running for the whole step. Event-time windows only move forward while new events arrive.

## 3. Open the Flink SQL client

```bash
docker compose exec jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql
```

You get a `Flink SQL>` prompt with the `bookings` table already defined. Check it:

```sql
SHOW TABLES;
DESCRIBE bookings;
```

**How to run the queries:** copy one query at a time from the `.sql` files and paste it at
the prompt. Results stream into the terminal. Press **Ctrl+C** to stop a running query, and
type `QUIT;` to leave the client.

## 4. Explore the stream (`01_explore.sql`)

- **Q1:** raw events with `kafka_partition` and `kafka_offset`. Pick a `card_id` and watch: it always shows up in the same partition.
- **Q2:** the same, but from the beginning of the topic, using a query hint: `/*+ OPTIONS('scan.startup.mode' = 'earliest-offset') */`.
- **Q3:** a filter (`amount_usd > 1500`). It's ordinary SQL, but it never ends.

While Q1 runs, look at the Flink UI → **Running Jobs**. Your query is a real Flink job. Click
it to see the job graph (source → calc → sink) and the records flowing through.

## 5. Event time, watermarks and late events (`02_event_time.sql`)

- **Q4:** events whose `arrival_delay_s` (send time minus event time) is over 5 s. These are the producer's injected late events (30–600 s). About 3% of traffic, so roughly one every 7 seconds.
- **Q5:** every event next to the **current watermark**. The watermark trails the newest `event_ts` by about 10 s, and it moves forward as events arrive.
- **Q6:** only events that arrive **behind** the watermark (late events). A window drops one only if its window has **already fired** (watermark ≥ `window_end`). A slightly late event whose minute is still open is still counted.

## 6. Windows (`03_windows.sql`)

- **Q7: tumbling 1-minute window on event time.** Bookings and revenue per origin airport.
  Rows for a minute appear about **10 s after the minute ends**, when the watermark passes `window_end`.
  Each row appears once and is final (`+I` = insert).
- **Q8: the same on processing time.** Late events are counted in the minute they *arrived*.
  The numbers differ slightly from Q7, and they would change again if you replayed the topic.
- **Q9: hopping window.** "Last 5 minutes, updated every minute." Each event is counted in 5 overlapping windows.
- **Q10: window Top-N.** The 3 busiest airports per minute.

What the test run showed: from 600 events with 12 late ones, Q6 listed exactly those 12,
and the Q7 windows added up to **588 bookings**. Late events are silently dropped.

## 7. Run a real background job (`04_job_airport_counts.sql`)

Interactive queries stop when you close the client. Production pipelines are **jobs** that
run on their own. Exit the SQL client (`QUIT;`), then submit the job file:

```bash
docker compose exec jobmanager ./bin/sql-client.sh \
  -i /opt/flink/sql/00_init.sql -f /opt/flink/sql/04_job_airport_counts.sql
```

The client prints a **Job ID** and exits, but the job keeps running. Watch its output:

```bash
docker compose logs -f taskmanager | grep airport-1m
```

Every minute you'll see lines like `airport-1m:2> +I[2026-12-17T22:01, 2026-12-17T22:02, SFO, 14, 9120.55]`.

In the Flink UI, open the job:
- **Checkpoints** tab: a successful checkpoint every 10 s.
- **Watermarks** tab, on the window operator: the current watermark per parallel task.
- **Back Pressure**: should be "OK". The job easily keeps up with 5 events/s.

Stop the job with **Cancel Job** (top right of the job page) when you're done.

## 8. Experiments

1. **Stop the producer** while Q7 or the job is running. The last minute's window never appears. Why? (Hint: what moves the watermark?)
2. **Change the watermark delay** to `INTERVAL '2' MINUTE` in `00_init.sql`, restart the SQL client and rerun Q6 and Q7. Fewer events are late, but every window now appears about 2 minutes later. This is the core **latency vs. completeness** trade-off.
3. **Make more events late:** restart the producer with `--late-rate 0.3` and watch Q6.
4. **Duplicates:** in Q7 the counts include the ~5% duplicate messages. Find a duplicate with
   ```sql
   SELECT booking_id, COUNT(*) AS copies FROM bookings GROUP BY booking_id HAVING COUNT(*) > 1;
   ```
   (This is a non-windowed aggregation, so its results update over time: `-U` / `+U` rows.) Step 3 removes duplicates.

---

## Check your understanding

1. Why do Q7's results appear about 10 seconds after each minute ends, not immediately?
2. A booking with `event_ts` = 22:00:30 arrives when the watermark is 22:02:00. What happens to it in Q7? In Q8?
3. What's the trade-off when you increase the watermark delay?
4. Why can a stopped producer prevent the last window from ever closing? What setting helps when one Kafka partition receives no data for a while?
5. Why is the job's parallelism 3, and what would a parallelism of 6 achieve with this topic?
6. What do checkpoints protect against?

<details>
<summary>Answers</summary>

1. An event-time window only fires when the watermark passes `window_end`. The watermark is `max(event_ts) − 10 s`, so it reaches 22:01:00 only once an event with `event_ts` ≥ 22:01:10 has been seen.
2. Q7: dropped. Its window (22:00–22:01) already fired when the watermark passed 22:01:00. Q8: counted in the processing-time minute when it arrived.
3. A longer delay means fewer dropped late events (more complete), but every result is emitted later (more latency) and more window state is kept in memory.
4. Watermarks advance only when new events arrive. No events means no watermark progress, so the last window never closes. For partitions that go quiet, set `'table.exec.source.idle-timeout'` (for example `'30 s'`) so Flink ignores idle partitions when computing the watermark.
5. One source task per Kafka partition (3 partitions → 3 tasks). With 6, three source tasks would sit idle. You'd need more partitions to gain read parallelism (later operators could still use 6).
6. Failures. On restart, Flink restores the window state and Kafka offsets from the last checkpoint, so it neither loses events nor counts them twice inside Flink.

</details>

## Troubleshooting

| Problem | Fix |
|---|---|
| Build fails downloading the jar | Check your internet connection and rerun `docker compose build jobmanager`. |
| `Could not find any factory for identifier 'kafka'` | The image was built without the jar. Run `docker compose build --no-cache jobmanager taskmanager`, then `docker compose up -d`. |
| Query shows nothing | Is the producer running? Tables start at the **latest** offset, so only new events appear (or use Q2's hint). |
| Q7 shows nothing for over a minute | Normal for the first ~70 s: the first window must end and the watermark must pass it. |
| `NoResourceAvailableException` / query stuck in "CREATED" | All slots are busy. Cancel old jobs in the Flink UI (Running Jobs → Cancel). |
| Mac gets slow | Flink uses about 3 GB. Stop it when you're not using it: `docker compose stop jobmanager taskmanager`. |

**Next:** Step 3 adds **Redis**. It replaces the print sink with live counters a dashboard can read, and removes duplicate bookings with a stateful deduplication query.
