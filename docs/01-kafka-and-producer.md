# Step 1 — Kafka and the booking producer

**Goal:** run Kafka on your Mac, stream fake booking events into it, and read them back.
By the end you should be able to explain topics, partitions, keys, offsets and consumer groups.

Time: about 1–2 hours.

---

## Concepts in 2 minutes

| Term | Meaning in this project |
|---|---|
| **Broker** | The Kafka server (one container here; Amazon MSK runs several for you later). |
| **Topic** | A named stream of messages: `bookings`. |
| **Partition** | A topic is split into partitions (3 here). Each is an ordered, append-only log. Partitions are how Kafka scales: different consumers read different partitions in parallel. |
| **Key** | Decides the partition. We use `card_id`, so **all bookings for one card go to the same partition, in order**. That matters in Step 4: per-card fraud rules need per-card ordering. |
| **Offset** | A message's position inside its partition (0, 1, 2, ...). Consumers remember the last offset they processed. |
| **Producer** | Writes messages: `producer/producer.py`. |
| **Consumer / consumer group** | Reads messages. Consumers in the same group **share** the partitions; different groups each get **all** messages. Flink will be a consumer group in Step 2. |

---

## 0. Prerequisites

- **Docker Desktop** for Mac, running (whale icon in the menu bar).
- **Python 3.12** environment. With conda:
  ```bash
  conda create -n fraud python=3.12 -y
  conda activate fraud
  ```

## 1. Start Kafka

From the project folder:

```bash
cd ~/Desktop/project/airline-fraud-pipeline
docker compose up -d
docker compose ps
```

You should see `kafka` and `kafka-ui` running (healthy), and `kafka-init` exited. Check that the topics were created:

```bash
docker compose logs kafka-init
```

Expected output ends with:

```
Topics:
bookings
fraud-alerts
```

## 2. Open the Kafka UI

Go to **http://localhost:8080** → cluster `local` → **Topics** → `bookings`.
It has 3 partitions and 0 messages so far. Keep this tab open.

## 3. Install the producer's dependency

```bash
pip install -r producer/requirements.txt
```

`data/reference/passengers.csv` (5,000 fictional passengers) is already included. To regenerate it:

```bash
python scripts/generate_reference_data.py --count 5000
```

## 4. Dry run (no Kafka involved)

```bash
python producer/producer.py --dry-run --duration 10
```

You'll see JSON events printed, plus a stats line every 10 seconds. Look at one event and
note `card_id` (the message key), `amount_usd`, `ip_country` and `event_time_ms`.

## 5. Send events to Kafka

```bash
python producer/producer.py
```

Leave it running in its own terminal tab. Every 10 seconds it prints counts:
`sent`, `duplicates`, `late`, `fraud_case_*` and `fraud_events`.

In the Kafka UI, refresh the `bookings` topic:
- **Messages** tab: click a message. The **key** is the `card_id`, the **value** is the JSON.
- **Overview**: message counts per partition. They grow at roughly the same rate, because many different card keys hash across the 3 partitions.

## 6. Read the stream from the command line

Open a new terminal:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:19092 \
  --topic bookings \
  --property print.key=true \
  --property print.partition=true
```

New events scroll by, each showing its partition and key. Press Ctrl+C to stop.

Add `--from-beginning` to replay everything already in the topic. Kafka keeps messages after
they are read, so any consumer can re-read history. That's the key difference from a queue.

## 7. Experiment: consumer groups

Open **two** terminals and run the same command in both, with a group name:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:19092 --topic bookings --group demo \
  --property print.partition=true
```

The two consumers **split** the 3 partitions between them: one gets 2, the other gets 1.
Each message is shown in only one terminal. Stop one consumer and, after a few seconds,
the other takes over all 3 partitions. This is a **rebalance**.

In a third terminal, inspect the group:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:19092 --describe --group demo
```

Columns to understand: `CURRENT-OFFSET` (where the group is), `LOG-END-OFFSET` (newest
message) and `LAG` (how far behind the group is). **Consumer lag is the #1 metric for
streaming pipelines.** If it keeps growing, your consumer can't keep up.

Stop all consumers and watch `LAG` grow while the producer keeps running. Then start one
consumer again: it resumes from its saved offset and catches up.

## 8. Look at the injected fraud

```bash
tail -5 data/ground_truth/injected_fraud.jsonl
```

Each line is a booking that belongs to a fraud case (`velocity`, `country_mismatch` or
`card_testing`). Copy a `card_id` from a `velocity` case and search for it in the Kafka UI
(Messages → search by key). You'll find 6 bookings within about 2 minutes, all in the
**same partition**, because they share the key.

## 9. Stop

```bash
# Ctrl+C in the producer terminal
docker compose stop      # pause containers, keep data
docker compose down      # remove containers; the topic data is deleted too
```

No volume is configured, so `down` wipes all messages. That's fine for this project: the
producer can always generate more.

---

## Check your understanding

Try to answer these before Step 2. They are common interview questions.

1. Why is the message key `card_id` and not `booking_id`? What would break in Step 4 if it were random?
2. With 3 partitions, what happens if you start 4 consumers in the same group?
3. The producer sets `enable.idempotence=true`, yet duplicates still reach the topic. Why?
4. A late event (`event_time` 5 minutes ago) arrives now. Where does Kafka put it, and does Kafka care that it's late?
5. What is consumer lag, and what would you do if it kept growing?

<details>
<summary>Answers</summary>

1. Per-card rules (velocity, card testing) need all events of one card in order. Same key → same partition → ordered. With random keys, one card's events would spread across partitions with no ordering between them.
2. One consumer sits idle. A partition is read by at most one consumer per group, so partitions cap a group's parallelism.
3. Idempotence only removes duplicates caused by the producer's own **network retries** of the same send. Our duplicates are separate `produce()` calls, like an app retrying a whole request. They are different messages to Kafka. Deduplicating them is the consumer's job (Flink, Step 3).
4. At the end of its partition, like any other message. Kafka orders by arrival (offset), not by event time. Handling event time and lateness is the stream processor's job: watermarks in Step 2.
5. How many messages the group still has to process (log-end offset minus committed offset). Fixes: add consumers, up to the partition count; add partitions; make processing faster; or check whether the consumer is stuck.

</details>

## Troubleshooting

| Problem | Fix |
|---|---|
| `port is already allocated` (9092 or 8080) | Another program uses the port. Stop it, or change the left side of the mapping in `docker-compose.yml`, e.g. `"8090:8080"`. |
| Producer prints `Connection refused` | Kafka isn't up yet. Check `docker compose ps` and wait until `kafka` is healthy. |
| `pip install confluent-kafka` fails | Use Python 3.12 (step 0). Very new Python versions sometimes don't have prebuilt wheels yet. |
| Kafka UI shows no cluster | Wait 30 s after `up -d`, then refresh. Check with `docker compose logs kafka-ui`. |

**Next:** Step 2 adds a Flink cluster and your first Flink SQL job: bookings per airport in 1-minute windows, using event time and watermarks.
