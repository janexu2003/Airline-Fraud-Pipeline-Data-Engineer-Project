# Step 8 — The streaming layer on AWS (MSK, Managed Flink, ElastiCache)

**Goal:** run the same pipeline you built in Docker on managed AWS services, deployed with
Terraform, demo it, then **destroy it the same day**.

Time: about 1.5 hours, most of it waiting for AWS. **Cost: about $0.80–1 per hour while it
exists**, so a 3-hour demo is a few dollars. Forgetting it for a month would cost several hundred.

```
                         VPC 10.20.0.0/16  (Terraform: infra/terraform-stream)
 ┌───────────────────────────────────────────────────────────────────────────────────────┐
 │ public subnet                         private subnets (no internet)                   │
 │ ┌──────────────────────┐             ┌───────────────────────┐                        │
 │ │ EC2 t3.small         │  bookings   │ Amazon MSK            │                        │
 │ │  producer ───────────┼────────────►│ 2 × kafka.t3.small    │◄──────┐                │
 │ │  redis-writer ◄──────┼─────────────│ 4 topics              │       │ read / write   │
 │ │  dashboard :8501     │  metrics,   └───────────────────────┘       │                │
 │ └──────┬───────────────┘  alerts                                    │                │
 │        │ writes                       ┌──────────────────────────────┴───────────┐   │
 │        ▼                              │ Managed Service for Apache Flink          │   │
 │ ┌──────────────────────┐              │  afp-step3    dedup + metrics            │   │
 │ │ ElastiCache Redis    │              │  afp-step4    fraud rules                │   │
 │ │ cache.t4g.micro      │              │  afp-archive  Kafka -> S3 bronze ────────┼───┼──► S3 lake (Step 6)
 │ └──────────────────────┘              └───────────────────────────────────────────┘   │   via free S3 endpoint
 └───────────────────────────────────────────────────────────────────────────────────────┘
   You: dashboard + shell through AWS Systems Manager (no SSH key, no open port)
```

## Local → AWS mapping

| Local (Docker) | AWS | What changed |
|---|---|---|
| Kafka container | **Amazon MSK** (2 brokers, 2 AZs) | Address; topics created by `scripts/create_topics.py` |
| Flink jobmanager + taskmanager | **Managed Service for Apache Flink** (3 applications) | **Nothing in the SQL.** `flink/aws_app/main.py` runs the same `.sql` files and swaps the addresses |
| `sql-client.sh -f …` | `main.py` (PyFlink) | SET → config, CREATE → catalog, all INSERTs → one statement set = one job |
| Redis container | **ElastiCache for Redis** | Address |
| Terminal windows (producer, writer, Streamlit) | **EC2** + systemd services | Started at boot; producer started by the script |
| `data/reference/*.jsonl` mounted into Docker | `s3://<lake>/reference/` | Uploaded by Terraform |
| — | **VPC**, subnets, security groups, S3 endpoint | New: managed services live in a private network |

**Design choices worth explaining in an interview:**
- **Separate Terraform stack** (`infra/terraform-stream`) from the data lake (`infra/terraform`). They
  have different lifecycles: the lake stays; the streaming stack is created and destroyed per demo.
  The stream stack reads the bucket name from the lake stack's state (`terraform_remote_state`).
- **No NAT gateway.** Flink only needs Kafka (in the VPC) and S3 (free gateway endpoint), so the
  private subnets have no internet route. Cheaper and more secure.
- **Three Flink applications, not one.** Step 3 sets a 1-hour state TTL; in the same job it would
  also expire the passenger versions in Step 4's temporal join.
- **ElastiCache, not MemoryDB.** Redis is a cache of results that can be rebuilt from Kafka, not a
  primary database.
- **Plaintext Kafka inside the VPC** keeps the demo simple. Production: IAM authentication + TLS.

## Approximate cost (us-west-2, check the AWS pricing pages)

| Resource | Size | ≈ per hour |
|---|---|---|
| MSK | 2 × kafka.t3.small + 20 GB | $0.10 |
| Managed Flink | 3 apps × (1 KPU + 1 orchestration KPU) | $0.66 **(only while started)** |
| ElastiCache | cache.t4g.micro | $0.02 |
| EC2 | t3.small + public IPv4 | $0.03 |
| **Total** | | **≈ $0.80** (≈ $0.15 with Flink stopped) |

S3, CloudWatch Logs and data transfer are cents. Creating MSK takes ~25 minutes, so plan the demo
in one sitting.

---

## 0. Prerequisites (on your Mac, one time)

```bash
aws --version                                      # AWS CLI v2
terraform version                                  # >= 1.6
brew install --cask session-manager-plugin         # for the dashboard tunnel and the EC2 shell
```

Step 6's lake must exist (`infra/terraform` applied). The new stack reads its state file.

## 1. Check the configuration

```bash
cd ~/Desktop/project/airline-fraud-pipeline
scripts/aws_stream.sh build                         # downloads the Kafka connector, makes build/*.zip
terraform -chdir=infra/terraform-stream init
terraform -chdir=infra/terraform-stream validate    # "Success! The configuration is valid."
```

## 2. Create everything (~30 minutes)

```bash
scripts/aws_stream.sh up
```

Read the plan before typing `yes`: about **40 resources to add, 0 to change, 0 to destroy**. If it
wants to destroy anything, stop and send me the output.

Optional cost alarm (recommended):

```bash
terraform -chdir=infra/terraform-stream apply -var budget_email=you@example.com
```

## 3. Start the pipeline

```bash
scripts/aws_stream.sh start
```

It waits for the EC2 machine (packages + Kafka topics, ~5 min after `up`), starts the three Flink
applications, waits until all are **RUNNING** (~3–5 min), and only then starts the producer.

## 4. Watch it work

```bash
scripts/aws_stream.sh status           # Flink apps + EC2 services
scripts/aws_stream.sh dashboard        # then open http://localhost:8501  (Ctrl+C to close)
scripts/aws_stream.sh logs step4       # recent log lines of one Flink app
```

In the AWS console (region **us-west-2**), take screenshots for your README:
- **Managed Apache Flink → Applications:** three apps, status *Running*. Open one → **Open Apache
  Flink dashboard** shows the same job graph you saw locally.
- **MSK → Clusters → afp-kafka:** 2 brokers, metrics.
- **S3 → your lake bucket → bronze/:** new files every ~2 minutes in the current hour folder.
- **CloudWatch → Log groups → /aws/managed-flink/afp.**

After ~15 minutes, run the batch layer against the AWS-produced data, as in Step 7b:

```bash
scripts/run_batch.sh
```

## 5. Tear down — the same day

```bash
scripts/aws_stream.sh down          # stops everything, then terraform destroy (~15 min)
```

Type `yes`. It removes only the streaming stack. The lake, its data, Glue and Athena stay. Then
check the **Billing → Bills** page the next day.

Short break instead of destroying? `scripts/aws_stream.sh stop` stops Flink (the biggest cost) but
MSK, Redis and EC2 keep running (~$0.15/hour).

---

## Check your understanding

1. Why can the Flink applications run in subnets without internet access?
2. What would break if all three jobs ran as one Flink application?
3. Why does `start` launch the producer only after the Flink apps are RUNNING?
4. Why are the zip files built with fixed timestamps?

<details>
<summary>Answers</summary>

1. They only talk to MSK (inside the VPC) and S3, which they reach through the S3 gateway endpoint. The code is fetched and logs are shipped by the managed service, not through our subnets.
2. Settings are per job. Step 3's 1-hour state TTL would also apply to Step 4's temporal join and could expire passenger versions, so enrichment (and the country rule) would silently fail for some passengers.
3. The Step 3 job reads `bookings` from the latest offset. Bookings sent before it runs would never be counted or checked for fraud, and would show up as reconciliation mismatches.
4. Terraform names the S3 object after the file's hash. An unchanged build must give the same hash, otherwise every `up` would redeploy Flink and replace the EC2 machine.

</details>

## Troubleshooting

| Problem | Fix |
|---|---|
| `terraform_remote_state`: no `lake_bucket` output | Apply the lake stack first: `terraform -chdir=infra/terraform apply` |
| MSK: version or instance type not supported | `terraform -chdir=infra/terraform-stream apply -var kafka_version=3.9.x` (see the MSK console for supported versions) |
| `start` waits forever for the EC2 machine | `scripts/aws_stream.sh shell`, then `sudo tail -50 /var/log/cloud-init-output.log` |
| A Flink app goes RUNNING → back to READY, or restarts | `scripts/aws_stream.sh logs <job>`; look for the first `Exception`. Send it to me |
| Archive app: S3 timeouts in the logs | The S3 endpoint must be attached to the private route table (it is in `network.tf`); re-run `up` |
| Dashboard: "Needs the Session Manager plugin" | `brew install --cask session-manager-plugin` |
| Dashboard shows no data | `status`: is `afp-redis-writer` active? Are step3 and step4 RUNNING? |
| `destroy` hangs on the VPC or subnets | Flink's network interfaces are released a few minutes after the apps stop; run `down` again |
