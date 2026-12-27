# Step 7b — The batch layer: dbt on Athena

**Goal:** turn the raw files in the lake into clean, tested tables with **dbt**, running on
**Athena**. Then answer business questions that need *complete* data, and **measure how accurate
the real-time layer was** (reconciliation).

Time: about 2 hours. **Cost:** cents. Athena bills by data scanned, and these tables are a few MB.

```
S3 / Glue (bronze + landing)          silver (Parquet)                       gold (business tables)
──────────────────────────           ─────────────────────────              ─────────────────────────────────────────
afp_bronze.bookings          ──►  silver_bookings (dedup) ─────────┬──►  fct_bookings_daily  (per day / airport / tier)
afp_bronze.fraud_alerts      ──►  silver_fraud_alerts (dedup) ─────┼──►  fraud_kpis_daily    (per day / rule)
afp_landing.passengers       ──►  silver_member_snapshots ─► dim_members (SCD2 history) ──►  fraud_alerts_enriched
afp_bronze.airport_metrics_1m──►  silver_airport_metrics_realtime ─┴──►  recon_airport_minute (real-time vs. batch)
```

---

## What each layer does

| Layer | Purpose | Here |
|---|---|---|
| **Bronze** | Untouched copy of what arrived | Step 6 (Flink → S3) and Step 7a (partner files) |
| **Silver** | Clean, deduplicated, correctly typed; still one row per real-world thing | Duplicates removed, timestamps parsed, JSON → **Parquet** |
| **Gold** | Answers to business questions, ready for dashboards and analysts | Daily facts, KPIs, member history, reconciliation |

## The models

| Model | What it answers | Technique worth noticing |
|---|---|---|
| `silver_bookings` | One row per booking, with `arrival_delay_s` and `duplicates_dropped` | Same "keep first" dedup as Flink in Step 3, but over complete history: `row_number()` by `kafka_ts`, then offset |
| `silver_fraud_alerts` | One row per alert, with `detection_latency_s` | Removes alerts re-raised when the Step 4 job restarted |
| `silver_member_snapshots` | Partner members per day, typed | Dedups re-uploaded days using Athena's `"$path"` column (the file each row came from) |
| `silver_airport_metrics_realtime` | The **final** real-time count per (minute, airport) | The **upsert rule in SQL**: newest Kafka offset per key wins |
| `dim_members` | Each member's history: home country, tier, verification | **SCD Type 2** with *gaps-and-islands*: `lag()` flags changes, a running `sum()` numbers the versions; `valid_from` / `valid_to` |
| `fct_bookings_daily` | Bookings and revenue per day, airport and **tier at the time** | **Point-in-time join**: the tier valid *on the booking date*, so a later upgrade doesn't rewrite history |
| `fraud_kpis_daily` | Alerts, cards, money flagged and alerts per 1,000 bookings, per rule | Joins two aggregates by date |
| `fraud_alerts_enriched` | Was the member's profile changed shortly before the alert? | Combines **real-time alerts** with the **partner batch file**: an account-takeover signal |
| `recon_airport_minute` | Did the real-time numbers match the truth? | Full outer join of batch vs. real-time; status `match` / `mismatch` / `missing_in_*` |

**Tests (18):** `unique` and `not_null` on keys, `accepted_values` for `rule`, `loyalty_tier` and
`status`, and three custom SQL tests in `dbt/tests/`:
- every member has exactly **one current version**;
- a member's versions **never overlap**;
- reconciliation differences, with severity **warn**: reported, but they don't fail the build.

---

## Why reconciliation matters

The real-time layer (Flink → Redis) is fast but works with incomplete information. The batch
layer recomputes the same numbers from **all** the data, so it can tell you how wrong real time
was, and why. Expected mismatches in this project:

- **A Flink job restart mid-minute.** Local Flink keeps no checkpoints after a restart, so the
  Step 3 job starts with empty state: the minute in progress is undercounted. This is exactly why
  production jobs restart from **savepoints**.
- **The first and last minutes** of a real-time run, which only saw part of the minute.
- **A booking arriving later than the Flink state TTL** (1 hour). That won't happen with this
  producer (at most 10 minutes late).

Being able to say *"I measured the real-time layer against a batch recomputation and explained
every difference"* is a strong interview story.

---

## 0. What changed

```
dbt/                                  the dbt project (models, tests, profiles.yml)
scripts/run_batch.sh                  runs dbt with the right settings
flink/sql/00_init.sql                 + airport_metrics_changelog source
flink/sql/07_job_archive_s3.sql       + archives every real-time metric update to bronze
infra/terraform/main.tf               + Glue table afp_bronze.airport_metrics_1m
```

## 1. Install dbt for Athena

In the `fraud` conda env:

```bash
pip install "dbt-athena==1.11.*"
dbt --version          # Core 1.12.x, plugin athena 1.11.x
```

## 2. Add the new bronze table, and archive the real-time metrics

```bash
cd ~/Desktop/project/airline-fraud-pipeline/infra/terraform
terraform plan          # 1 to add (aws_glue_catalog_table.bronze_airport_metrics)
terraform apply
cd ../..
```

The archive job gained a third output, so replace the running one. In the Flink UI, open
**step6-archive-to-s3** → **Cancel Job**, then:

```bash
scripts/submit_jobs.sh archive
```

It resumes bookings and alerts from its saved offsets, and copies the `airport-metrics-1m`
topic from the beginning. **Let the pipeline run for 15–20 minutes** so there's enough data to
reconcile.

## 3. Run dbt

```bash
scripts/run_batch.sh
```

`dbt build` runs every model and its tests in dependency order: silver first, then gold. Expect
something like:

```
... OK created sql table model afp_silver.silver_bookings ......... [OK in 6.2s]
... PASS unique_silver_bookings_booking_id ......................... [PASS in 2.1s]
... OK created sql table model afp_gold.dim_members ............... [OK in 5.0s]
... WARN 3 warn_realtime_batch_mismatches .......................... [WARN 3 in 2.4s]
Done. PASS=17 WARN=1 ERROR=0 SKIP=0 TOTAL=18
```

The **WARN** is the reconciliation reporting differences. That's expected, so read them in step 4.
Any **ERROR** or **FAIL** is a real problem; send it to me.

## 4. Look at the results in Athena (workgroup `afp`)

```sql
-- Data quality in silver: how many duplicates and late events did bronze contain?
SELECT COUNT(*)                                           AS bookings,
       SUM(duplicates_dropped)                            AS duplicate_messages_removed,
       SUM(CASE WHEN arrival_delay_s > 10 THEN 1 ELSE 0 END) AS late_bookings,
       MAX(arrival_delay_s)                               AS max_delay_s
FROM afp_silver.silver_bookings;
```

```sql
-- Revenue by loyalty tier (tier valid on the booking date)
SELECT loyalty_tier, SUM(bookings) AS bookings, SUM(revenue_usd) AS revenue_usd
FROM afp_gold.fct_bookings_daily
GROUP BY loyalty_tier
ORDER BY revenue_usd DESC;
```

```sql
-- Fraud KPIs per rule
SELECT * FROM afp_gold.fraud_kpis_daily ORDER BY alert_date DESC, alerts DESC;
```

```sql
-- Reconciliation summary, and the minutes that differ
SELECT status, COUNT(*) AS minutes_x_airports, SUM(ABS(diff_bookings)) AS bookings_off
FROM afp_gold.recon_airport_minute
GROUP BY status;

SELECT minute_utc, origin, batch_bookings, realtime_bookings, diff_bookings
FROM afp_gold.recon_airport_minute
WHERE status <> 'match'
ORDER BY minute_utc;
```

Compare the mismatched minutes with when you (re)submitted the Step 3 job: they should line up.

```sql
-- Member history: members whose profile changed
SELECT * FROM afp_gold.dim_members WHERE version_no > 1 ORDER BY passenger_id, version_no LIMIT 20;
```

## 5. Where dbt put things

- **Glue:** tables in the `afp_silver` and `afp_gold` databases.
- **S3:** Parquet files under `s3://<bucket>/dbt/afp_silver/...` and `.../afp_gold/...`.
- **Docs:** `cd dbt && dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .` opens a website with every model, its columns, its tests, and the **lineage graph** from bronze to gold.

Every run rebuilds the tables completely (`materialized: table`). At this size that's simplest
and costs nothing. With large data you'd switch the big models to **incremental** (only process
new `dt` partitions).

---

## Check your understanding

1. Flink already deduplicates in Step 3. Why dedup again in silver?
2. Why does `fct_bookings_daily` join on the tier valid *on the booking date* instead of the current tier?
3. Why is the reconciliation test a **warn**, not an **error**?
4. In `dim_members`, why isn't `points_balance` part of the versioning?

<details>
<summary>Answers</summary>

1. Bronze keeps the raw messages, including duplicates, on purpose. Flink's dedup has a 1-hour state TTL and starts empty after a restart. The batch dedup sees all history, so it's the authoritative version, and it doesn't depend on the streaming job having been healthy.
2. So history stays correct: a member who became Gold today was Silver when they booked last week. Using the current tier would move last week's revenue into the Gold bucket. Point-in-time correctness is the whole point of SCD2.
3. Some differences are expected and explainable (job restarts, partial first and last minutes). A warning makes them visible without blocking the pipeline. If you'd agreed on a tolerance, you'd make it an error above that threshold.
4. It changes almost every day. Versioning it would create a new version per member per day, and the history would become useless. Changing measures belong in facts or snapshots; slowly changing attributes belong in the dimension.

</details>

## Troubleshooting

| Problem | Fix |
|---|---|
| `dbt: command not found` | Step 1, in the `fraud` env (`conda activate fraud`). |
| `Env var required but not provided: 'LAKE_BUCKET'` | Run dbt through `scripts/run_batch.sh`, which sets it from `.env`. |
| `AccessDenied` on Athena or Glue | dbt is using the Flink user. `run_batch.sh` unsets those keys; check `aws sts get-caller-identity` shows your admin user. |
| `Table afp_bronze.airport_metrics_1m does not exist` | Step 2: `terraform apply` for the new table. |
| `silver_airport_metrics_realtime` / recon is empty | The archive job wasn't replaced (step 2), or hasn't written files yet (wait 3–5 minutes). |
| `TABLE_NOT_FOUND: afp_landing.passengers` | Step 7a's crawler hasn't run yet. |
| `HIVE_BAD_DATA` or JSON errors in silver | A corrupt bronze file; check the Flink archive job for errors, or exclude that `dt` partition. |

**Next:** Step 8 moves the streaming layer to AWS (MSK, Managed Flink, MemoryDB), deployed with
Terraform for a demo, then destroyed.
