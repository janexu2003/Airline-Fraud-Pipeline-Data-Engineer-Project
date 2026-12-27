# Airline Fraud Pipeline

A real-time + batch data platform for airline bookings, built step by step to learn
**Kafka, Flink, Redis, Terraform, Airflow, Glue and dbt**.


Kafka moves and stores events, Flink turns events into results, Redis serves the latest results, and S3 + dbt will keep the full history. Each layer can fail, scale or be replaced independently.

This "event log → stream processor → event log → serving store" design is common in industry, at companies such as Uber, Netflix and LinkedIn. Being able to explain why each hop exists is a typical data engineering interview question.

```
conda activate fraud  
python producer/producer.py
docker compose up -d
docker compose up -d --force-recreate kafka-init     # creates the 2 new topics
pip install -r sinks/requirements.txt
# cancel old Step 2 jobs in the Flink dashboard (http://localhost:8082), keep the producer running, then:
docker compose exec jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql -f /opt/flink/sql/05_job_dedup_and_metrics.sql
python sinks/redis_writer.py
python scripts/redis_peek.py
```

scripts/submit_jobs.sh all
scripts/submit_jobs.sh step3     # dedup + metrics
scripts/submit_jobs.sh step4     # fraud rules
scripts/submit_jobs.sh archive   # Kafka → S3

# Flink jobs running + producer running for ~15–20 minutes
scripts/run_batch.sh


To open Flink SQL:
`docker compose exec jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql`



Booking events stream through Kafka into Flink, which computes live metrics and flags
fraud in seconds (served from Redis). The same raw events are archived to S3, where a
batch pipeline (Airflow → Glue → dbt) builds tested, analytics-ready tables.

## Architecture

```
Booking producer (Python)
  - normal bookings + injected fraud, duplicates, late events
        │
        ▼
Kafka topic: bookings            (local: Docker  →  AWS: Amazon MSK)
        │
        ▼
Flink SQL job                    (local: Docker  →  AWS: Managed Service for Apache Flink)
  ├─ enrich: join passengers & airports (reference data)
  ├─ live metrics: bookings per airport, 1-min windows ──► Redis (live dashboard)
  ├─ fraud rules ──────────────────────────────────────► Redis (alerts list)
  └─ archive raw events ──────────────────────────────► S3 bronze
                                                          │
                                                          │
partner loyalty files ► S3 landing ► SQS ► Glue Crawler ──┤
                                                          ▼
                                 dbt on Athena: silver (dedup) ► gold (KPIs, SCD2, reconciliation)
```

Strategy: **build and debug everything locally in Docker first** (free), then move the
streaming services to AWS with **Terraform** for a short demo and tear them down.

## Roadmap

| Step | What you build | What you learn | Where |
|---|---|---|---|
| **1** | Kafka broker + booking producer | Topics, partitions, keys, producers, consumers | Local |
| **2** | Flink cluster + first Flink SQL job | Sources, event time, watermarks, tumbling windows | Local |
| **3** | Redis + live metrics sink, deduplication | Sinks, stateful dedup, serving layer | Local |
| **4** | Enrichment + fraud rules + CEP | Lookup joins, velocity rules, `MATCH_RECOGNIZE` | Local |
| **5** | Live dashboard (Streamlit) | Reading from Redis, demo-ability | Local |
| **6** | Terraform: S3 + Glue; Flink → S3 bronze | IaC basics, data lake layout, partitioning | Local + AWS |
| **7a** | Partner file ingestion: S3 landing → S3 event → SQS → Glue Crawler | Event-driven ingestion, SQS + DLQ, crawlers, IAM roles | AWS |
| **7b** | Batch layer: dbt on Athena (silver dedup, gold KPIs, reconciliation) | dbt models and tests, Athena, orchestration | Local + AWS |
| **8** | Terraform: MSK, Managed Flink, ElastiCache, EC2 in a VPC | Running the same SQL on managed services, VPC networking, cost control | AWS (demo, then destroy) |
| **9** | Reconciliation check + polish | Real-time vs batch consistency, resume write-up | — |

Each step has its own guide in [`docs/`](docs/).

## Event schema (`bookings` topic)

```json
{
  "booking_id": "b-4f1c...",
  "passenger_id": "p-00042",
  "card_id": "card-00042",
  "origin": "SFO",
  "destination": "NRT",
  "amount_usd": 1342.50,
  "ip_country": "US",
  "event_time": "2026-12-17T21:40:00.123Z",
  "event_time_ms": 1797565200123
}
```

Message key = `card_id`, so all events for one card land in the same partition (in order).

The producer deliberately injects the problems a real pipeline must handle:

| Injected problem | Default rate | Solved in |
|---|---|---|
| Duplicate messages (same `booking_id` re-sent) | 5% | Step 3 |
| Late events (`event_time` 30 s – 10 min in the past) | 3% | Steps 2–3 |
| Fraud: **velocity** (one card, 6 bookings in ~2 min) | ~1 per 2 min | Step 4 |
| Fraud: **country mismatch** (foreign IP + large amount) | ~1 per 2 min | Step 4 |
| Fraud: **card testing** (tiny charge, then a large one) | ~1 per 2 min | Step 4 (CEP) |

Every injected fraud case is logged to `data/ground_truth/injected_fraud.jsonl`, so you
can later measure how many your rules caught (recall) and how many alerts were false
(precision).

## Project layout

```
airline-fraud-pipeline/
├── docker-compose.yml        # local Kafka, Flink, Redis
├── flink/                    # Flink image (Dockerfile), SQL files, aws_app/ (runs the SQL on Managed Flink)
├── producer/                 # Python booking event producer
├── sinks/                    # Python Kafka -> Redis writer (metrics + fraud alerts)
├── dashboard/                # Streamlit live dashboard (reads Redis)
├── infra/terraform/          # AWS resources as code (S3 lake, Glue, Athena, IAM, SQS, crawler)
├── infra/terraform-stream/   # Step 8: VPC, MSK, Managed Flink, ElastiCache, EC2 (created per demo)
├── dbt/                      # batch layer: silver + gold models and tests (dbt-athena)
├── scripts/                  # helper scripts (reference data generator, ...)
├── data/reference/           # airports.csv, passengers.csv
├── data/ground_truth/        # injected fraud log (git-ignored)
└── docs/                     # one guide per step
```
