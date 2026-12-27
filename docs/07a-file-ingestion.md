# Step 7a — Event-driven file ingestion (S3 → SQS → Glue Crawler)

**Goal:** add a second data source that arrives as **daily files** from a partner, and have
AWS catalog every new file automatically, so it's queryable in Athena minutes after upload.

Time: about 1.5 hours. **Cost:** cents. The crawler only bills when a file has arrived.

```
partner (scripts/upload_partner_file.py)
   │  uploads  s3://<lake>/landing/passengers/dt=2026-12-21/passengers_20261221.json
   ▼
S3 event notification   (ObjectCreated, prefix landing/passengers/, suffix .json)
   ▼
SQS queue  afp-landing-events  ──(fails 3×)──►  afp-landing-events-dlq
   ▼  read by
Glue Crawler  afp-landing-passengers   (event mode, hourly at :15 UTC, or start it by hand)
   ▼
Glue Data Catalog: afp_landing.passengers  (schema inferred, dt partitions added)
   ▼
Athena  (and dbt in Step 7b)
```

---

## The business story: the loyalty program

Airlines run a **loyalty program** (frequent-flyer program): members earn points ("miles")
on flights, credit-card spending and hotel stays, and reach tiers such as Silver, Gold and
Platinum with perks like lounge access and free upgrades.

The loyalty program is usually a **separate system**, often run by a different department
or an outside vendor. It doesn't stream events to our Kafka. Instead, once a day it exports a
**snapshot of all member profiles** as a file and drops it into a landing folder. Daily file
exchange like this (S3 drops, SFTP) is extremely common between companies and with legacy
systems.

What's in the file, and why the data team cares:

| Field | Business meaning | Why it matters to us |
|---|---|---|
| `loyalty_tier` | BASIC / SILVER / GOLD / PLATINUM | Revenue and analytics by customer value. High-tier, long-standing members are usually low fraud risk, but also attractive targets for **account takeover** |
| `points_balance` | Miles saved up | Points are effectively money: **points theft** is a real fraud type |
| `home_country` | The member's current country, maintained by the member | Fresher than our static passenger table. Feeds the **country-mismatch** check |
| `profile_updated_at` | When the profile last changed | A profile change (country, email) **just before** a large foreign booking is a classic **account-takeover signal** |
| `email_verified` | Has the member confirmed their email? | Unverified accounts are riskier |
| `snapshot_date` | Which day the export describes | Every file is a full snapshot; comparing two days shows **who changed what** |

So this file gives the fraud team a second, independent view of each customer, and gives
analysts the customer-value dimension. In Step 7b, dbt turns the daily snapshots into a
history of each member and combines it with the bookings from Kafka.

**Why files and not streaming?** Profiles change slowly (a few members per day), the partner's
system only does nightly exports, and file transfer is simple and easy to audit. Not
everything needs to be real time. Choosing batch where it fits is part of good architecture.

---

## Concepts (only what matters)

| Concept | Here |
|---|---|
| **S3 event notification** | S3 itself announces "an object was created" for keys matching a prefix/suffix. No polling of the bucket. |
| **SQS (queue)** | Holds the event messages until a consumer processes them. **Decouples** the uploader from the processor: the crawler can be down, or run only hourly, and no event is lost. |
| **Visibility timeout** (300 s) | While a consumer works on a message, the message is hidden from others. If it isn't deleted in time, it becomes visible again and is retried. |
| **Dead-letter queue (DLQ)** | After 3 failed receives a message moves to `...-dlq`, to be investigated instead of retried forever. |
| **Glue Crawler** | Reads files, **infers the schema**, creates or updates the table and adds partitions (`dt=...`). Ideal for **files you don't control**, like a partner's. |
| **Event mode** | The first run lists the whole folder. After that, each run only reads the folders named in the queued S3 events: faster and cheaper. An empty queue means no work and no cost. |
| **IAM role** | The crawler runs with a **role**: Glue assumes it and gets temporary credentials. No access keys exist. Compare with the Flink *user* in Step 6, which needed keys because it runs outside AWS. |
| **Crawler vs. partition projection** | Bronze (Step 6) is data **we** write with a known layout, so projection fits: no crawler at all. Partner files may change shape, so a crawler fits. Knowing when to use each is a good interview point. |

---

## 0. What changed

```
infra/terraform/ingestion.tf        SQS queue + DLQ, queue policy, S3 notification, crawler + IAM role
infra/terraform/main.tf             + Glue database afp_landing
infra/terraform/outputs.tf          + landing_path, landing_queue_url, landing_crawler
scripts/upload_partner_file.py      the "partner": builds and uploads a daily member snapshot
```

Install boto3 (the AWS SDK for Python) in your `fraud` env:

```bash
pip install boto3
```

## 1. Create the new resources

```bash
cd ~/Desktop/project/airline-fraud-pipeline/infra/terraform
terraform plan
terraform apply
```

The plan should show **`9 to add, 0 to change, 0 to destroy`**. Terraform adds only the new
pieces; the 14 resources from Step 6 stay untouched.

## 2. Look at the new resources in the Console (us-west-2)

- **SQS → Queues:** `afp-landing-events` (redrive policy → DLQ) and `afp-landing-events-dlq`.
- **S3 → your bucket → Properties → Event notifications:** `landing-passengers`, prefix `landing/passengers/`, suffix `.json`, destination the SQS queue.
- **Glue → Crawlers → `afp-landing-passengers`:** schedule hourly, data source with *Crawl based on events*, database `afp_landing`.
- **IAM → Roles → `afp-glue-crawler`:** *Trust relationships* shows `glue.amazonaws.com` may assume it; *Permissions* has the AWS-managed Glue policy plus our inline policy.

## 3. The partner uploads files

Upload yesterday's and today's snapshot (dates in UTC):

```bash
cd ~/Desktop/project/airline-fraud-pipeline
python scripts/upload_partner_file.py --date 2026-12-20
python scripts/upload_partner_file.py
```

Each prints the member count, tier counts, how many members moved country, and the S3 path.
A local copy is kept in `data/landing/`.

Check that S3 put the events in the queue:

```bash
aws sqs get-queue-attributes \
  --queue-url "$(terraform -chdir=infra/terraform output -raw landing_queue_url)" \
  --attribute-names ApproximateNumberOfMessages
```

Expect `"ApproximateNumberOfMessages": "2"` (it can briefly show more: S3 also sends one
`s3:TestEvent` when the notification is created).

**Don't "poll" the queue in the SQS Console:** reading a message there counts as a receive, and
after 3 receives it moves to the dead-letter queue, so the crawler would never see it.

## 4. Run the crawler

It would start by itself at :15 past the hour (UTC). To start it now:

```bash
aws glue start-crawler --name afp-landing-passengers
aws glue get-crawler --name afp-landing-passengers --query 'Crawler.State'   # RUNNING ... STOPPING ... READY
```

It takes 1–2 minutes. Then **Glue → Crawlers → afp-landing-passengers → Crawler runs** shows
"1 table created, 2 partitions added". Its CloudWatch logs mention whether it ran in
event mode or listing mode. The very first run always lists the whole folder.

**Glue → Tables → `passengers`** (database `afp_landing`): the crawler inferred columns like
`loyalty_tier string`, `points_balance int`, `email_verified boolean`, plus partition `dt`.

## 5. Query it with Athena (workgroup `afp`)

```sql
-- Members per tier in the newest snapshot
SELECT loyalty_tier, COUNT(*) AS members, ROUND(AVG(points_balance)) AS avg_points
FROM afp_landing.passengers
WHERE dt = (SELECT MAX(dt) FROM afp_landing.passengers)
GROUP BY loyalty_tier
ORDER BY members DESC;
```

```sql
-- Who moved country between the two snapshots? (comparing daily snapshots = change detection)
SELECT t.passenger_id, y.home_country AS before, t.home_country AS after, t.loyalty_tier
FROM afp_landing.passengers t
JOIN afp_landing.passengers y
  ON t.passenger_id = y.passenger_id
WHERE t.dt = '2026-12-21' AND y.dt = '2026-12-20'
  AND t.home_country <> y.home_country;
```

```sql
-- Streaming meets batch: bookings (from Kafka, via bronze) by loyalty tier
SELECT p.loyalty_tier, COUNT(DISTINCT b.booking_id) AS bookings, ROUND(SUM(b.amount_usd)) AS revenue_usd
FROM afp_bronze.bookings b
LEFT JOIN afp_landing.passengers p
  ON b.passenger_id = p.passenger_id AND p.dt = (SELECT MAX(dt) FROM afp_landing.passengers)
WHERE b.dt = CAST(current_date AS varchar)
GROUP BY p.loyalty_tier
ORDER BY revenue_usd DESC;
```

`loyalty_tier` is NULL for non-members (30% of passengers). (`SUM(amount_usd)` still includes
the ~5% duplicates in bronze. Step 7b's silver layer fixes that.)

## 6. Schema evolution: the partner adds a column

```bash
python scripts/upload_partner_file.py --date 2026-12-22 --new-column
aws glue start-crawler --name afp-landing-passengers
```

After the run, the `passengers` table has a new column `phone_verified boolean`
(`MergeNewColumns` in the crawler configuration). Older partitions show NULL for it. A pipeline
that doesn't break when a partner adds a field is exactly what a crawler is for.

This run is in **event mode**: it only reads the new `dt=2026-12-22` folder. The run log says it
is consuming S3 events.

---

## Check your understanding

1. Why put SQS between S3 and the crawler instead of starting the crawler directly on each upload?
2. What happens to an S3 event message if the crawler fails while processing it?
3. Why does the crawler use an IAM **role**, while local Flink used an IAM **user** with keys?
4. For bronze (Step 6) we avoided crawlers; here we use one. Why the difference?

<details>
<summary>Answers</summary>

1. Decoupling and buffering. Uploads and crawls don't have to happen at the same moment: events wait in the queue until the next scheduled run, and many uploads become one crawl. Nothing is lost if the crawler is busy or failing.
2. It isn't deleted, so after the visibility timeout it becomes visible again and is retried. After 3 failed receives (`maxReceiveCount`) it moves to the dead-letter queue for investigation.
3. The crawler runs inside AWS, where a service can *assume* a role and get short-lived credentials automatically, with no keys to leak. Local Flink runs outside AWS, so it needs long-lived keys (in Step 8, Managed Flink on AWS also uses a role).
4. Bronze is written by our own job with a fixed schema and folder layout, so partition projection computes partitions with no crawling. The partner's files are outside our control and can change shape (new columns), so schema inference and evolution by a crawler is worth its cost.

</details>

## Troubleshooting

| Problem | Fix |
|---|---|
| `terraform apply`: *Unable to validate the following destination configurations* (S3 notification) | The queue policy wasn't active yet. Run `terraform apply` again. |
| Queue shows 0 messages after upload | The key must start with `landing/passengers/` and end with `.json`. Check the event notification in the S3 Console. |
| Messages sitting in the DLQ | They were received 3 times without being deleted (Console polling, or crawler errors). Check the crawler's CloudWatch logs; re-upload the file to create a new event. |
| Crawler run fails with AccessDenied | Check **IAM → Roles → afp-glue-crawler** has both policies; then rerun the crawler. |
| Athena: table not found | The crawler hasn't finished: `aws glue get-crawler --name afp-landing-passengers --query 'Crawler.State'` must be `READY`, and check the run history. |
| `upload_partner_file.py`: AccessDenied | If you ran `source .env` in this terminal, the script uses the Flink user (allowed for this bucket). Otherwise it uses your default profile. Check with `aws sts get-caller-identity`. |

**Next:** Step 7b, the batch layer with dbt on Athena: silver (deduplicated bookings and alerts in Parquet), gold (fraud KPIs, bookings by loyalty tier, a member history from the daily snapshots), and a reconciliation of real-time vs. batch numbers.
