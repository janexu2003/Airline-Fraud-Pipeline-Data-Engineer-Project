# Step 6 — Terraform + the S3 data lake (bronze layer)

**Goal:** create the AWS foundation **as code** with Terraform, and have your local Flink
archive every raw event to S3, where you can query it with SQL in Athena.

Time: about 2 hours. **Cost:** a few cents (S3 storage, Glue Data Catalog and Athena at this
size are nearly free). Nothing here runs by the hour.

```
local Docker                                          AWS (us-west-2)
──────────────────────────────────                    ─────────────────────────────────────────────
bookings      ─┐                                      S3  afp-lake-<account>-<random>/
               ├─► Flink job "step6-archive-to-s3" ──►     bronze/bookings/dt=2026-12-20/hr=23/part-...
fraud-alerts  ─┘    (IAM user: this bucket only)           bronze/fraud_alerts/dt=.../hr=.../part-...
                                                           athena-results/
                                                      Glue Data Catalog: afp_bronze.bookings, afp_bronze.fraud_alerts
                                                      Athena workgroup "afp"  ──►  SQL over the files
```

---

## What Terraform creates

| Resource | Why |
|---|---|
| S3 bucket (private, encrypted, files expire after 30 days) | The data lake. Bronze now; silver and gold in Step 7 |
| Glue databases `afp_bronze`, `afp_silver`, `afp_gold` | Catalog: "which tables exist, where are their files, what columns" |
| Glue tables `afp_bronze.bookings`, `afp_bronze.fraud_alerts` | With **partition projection**: Athena works out the `dt=/hr=` folders from rules, so **no Glue Crawler** is needed |
| Athena workgroup `afp` | Runs SQL on the files; query results go to `athena-results/` |
| IAM user `afp-flink-local` + access key | **Least privilege**: can only read and write this one bucket. Its key goes into `.env` for Flink. Your admin key never enters Docker |

## Concepts (only what matters)

- **Infrastructure as code.** `.tf` files describe what should exist. `terraform plan` shows the difference between that and what exists now; `terraform apply` makes it so; `terraform destroy` removes it all. The same files can rebuild everything in a new account in minutes.
- **State.** Terraform remembers what it created in `infra/terraform/terraform.tfstate`. It's git-ignored and contains the IAM secret key, so keep it private and don't delete it while the resources exist.
- **Bronze layer.** An exact copy of what arrived, *including* duplicates and late events, plus Kafka lineage (`kafka_partition`, `kafka_offset`, `kafka_ts`). Cleaning happens in silver (Step 7), so it can always be redone from bronze.
- **Partitioning by event time, in UTC.** A booking that happened at 22:59 UTC goes into `hr=22`, even if it arrived at 23:05. Queries that filter on `dt` / `hr` read only those folders: faster and cheaper.
- **Small files.** Flink closes a file every 2 minutes (`sink.rolling-policy.rollover-interval`). Fresher data means more small files, which makes queries slower. The silver layer will compact them into fewer Parquet files.

---

## 0. Prerequisites

1. **Terraform:**
   ```bash
   brew tap hashicorp/tap
   brew install hashicorp/tap/terraform
   terraform -version
   ```
2. **AWS CLI credentials** from earlier (`aws configure`, region `us-west-2`) must work:
   ```bash
   aws sts get-caller-identity
   ```

## 1. Create the AWS resources

```bash
cd ~/Desktop/project/airline-fraud-pipeline/infra/terraform
terraform init        # downloads the AWS provider (once)
terraform validate    # checks the files
terraform plan        # shows what WOULD be created; read it, nothing changes yet
terraform apply       # type "yes" to create
```

The plan should say **14 to add, 0 to change, 0 to destroy**. After `apply`, Terraform
prints the outputs, including `lake_bucket`. The secret key shows as `(sensitive value)`.

## 2. Write the `.env` file for Flink

```bash
cd ~/Desktop/project/airline-fraud-pipeline
scripts/write_env.sh
```

This creates `.env` (git-ignored, readable only by you) with the bucket name, region and the
S3-only IAM key.

## 3. Rebuild Flink and submit all jobs

The Flink image gained the **S3 plugin**, and the containers now read `.env`, so rebuild them:

```bash
docker compose up -d --build
scripts/submit_jobs.sh all          # step3 + step4 + archive
```

Recreating Flink stops the running jobs, so `submit_jobs.sh all` submits all three again.
Kafka, Redis, the producer and `redis_writer.py` keep running.
In the Flink UI (http://localhost:8082) you should see **step3-dedup-and-metrics**,
**step4-fraud-rules** and **step6-archive-to-s3** running.

On its first run, the archive job reads `bookings` **from the beginning** (everything Kafka
still has), then continues live. From then on it resumes from its consumer group's offsets.

## 4. See the files in S3

After about 3 minutes (2-minute roll + checkpoint):

```bash
source .env
aws s3 ls "s3://$LAKE_BUCKET/bronze/bookings/" --recursive | tail -5
```

Or AWS Console → S3 → your `afp-lake-...` bucket → `bronze/` → `bookings/` → `dt=...` → `hr=...`.

## 5. Query with Athena

AWS Console → **Athena** → Query editor → top right: workgroup **afp** → database **afp_bronze**.

```sql
-- Messages vs. unique bookings per hour: the difference is the duplicates (~5%)
SELECT dt, hr, COUNT(*) AS messages, COUNT(DISTINCT booking_id) AS bookings
FROM afp_bronze.bookings
WHERE dt = CAST(current_date AS varchar)   -- today (Athena runs in UTC)
GROUP BY dt, hr
ORDER BY hr;
```

```sql
-- Late arrivals: how long after the booking did the message reach Kafka?
SELECT booking_id,
       from_unixtime(event_time_ms / 1000)                 AS happened_utc,
       kafka_ts                                            AS arrived_utc,
       date_diff('second', from_unixtime(event_time_ms / 1000), CAST(kafka_ts AS timestamp)) AS delay_s
FROM afp_bronze.bookings
WHERE dt = CAST(current_date AS varchar)
ORDER BY delay_s DESC
LIMIT 10;
```

```sql
-- Alerts per rule
SELECT rule, COUNT(*) AS alerts
FROM afp_bronze.fraud_alerts
WHERE dt = CAST(current_date AS varchar)
GROUP BY rule;
```

Notice: no crawler ran, yet Athena finds every new `dt=/hr=` folder. That's partition projection.

## 6. Costs and cleanup

Leave everything in place for Step 7: the batch layer reads these files. When you're done with the project:

```bash
cd infra/terraform
terraform destroy     # type "yes": deletes the bucket (and its files), Glue tables, workgroup and IAM user
```

Then delete `.env`.

---

## Check your understanding

1. Why does bronze keep the duplicates instead of reading `bookings-clean`?
2. Why are `dt` and `hr` computed from the event time and not from the arrival time? Why UTC?
3. What replaces the Glue Crawler here, and what would you need without it?
4. Why does Flink use a separate IAM user instead of your own access key?

<details>
<summary>Answers</summary>

1. Bronze is the untouched record of what arrived. If the dedup logic ever has a bug, or the rules change, silver can be rebuilt from bronze. It also lets you *measure* data quality, such as the duplicate rate.
2. Queries ask about when things happened ("bookings on Dec 20"), so the data should be filed by event time. UTC because a lake is shared across teams and time zones, and UTC has no daylight-saving jumps or ambiguity.
3. Partition projection in the Glue table: rules describe the `dt` / `hr` folders, so Athena computes them. Without it you'd need a crawler, `MSCK REPAIR TABLE`, or `ALTER TABLE ADD PARTITION` after every new hour.
4. Least privilege. If the key in `.env` leaked, the damage is limited to one bucket. Your admin key could delete the whole account.

</details>

## Troubleshooting

| Problem | Fix |
|---|---|
| `terraform: command not found` | Step 0. |
| `apply` fails with AccessDenied | The AWS profile lacks permissions; your IAM user should be in the Admin group. Check with `aws sts get-caller-identity`. |
| Archive job fails: `Could not find a file system implementation for scheme 's3a'` | The image wasn't rebuilt: `docker compose build --no-cache jobmanager taskmanager && docker compose up -d`, then `scripts/submit_jobs.sh all`. |
| Archive job fails with `403` / `AccessDenied` / no credentials | `.env` missing or not loaded: run `scripts/write_env.sh`, then `docker compose up -d --force-recreate jobmanager taskmanager`, then resubmit. |
| No files in S3 after 5 minutes | Check the archive job is RUNNING and its checkpoints succeed (Flink UI → job → Checkpoints). Files appear only after a roll **and** a checkpoint. |
| Athena returns 0 rows | `dt` is the date **in UTC** (after 4 pm in California it's already tomorrow), so try yesterday's or tomorrow's date. Check the workgroup is `afp`. |

**Next:** Step 7, the batch layer: turn bronze into clean **silver** tables (dedup, Parquet) and tested **gold** models with **dbt**, orchestrated by Airflow.
