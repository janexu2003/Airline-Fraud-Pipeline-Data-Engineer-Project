#!/usr/bin/env bash
# Submit the pipeline's Flink jobs (they keep running on the cluster after this script ends).
#
#   scripts/submit_jobs.sh step3     dedup + per-minute metrics      (05_job_dedup_and_metrics.sql)
#   scripts/submit_jobs.sh step4     enrichment + fraud rules        (06_job_fraud_rules.sql)
#   scripts/submit_jobs.sh archive   Kafka -> S3 bronze              (07_job_archive_s3.sql, needs .env)
#   scripts/submit_jobs.sh all       all of the above
#
# Handy after `docker compose up -d` recreated Flink: recreating the containers stops all jobs.
# Check the result in the Flink UI: http://localhost:8082 -> Running Jobs.
set -euo pipefail
cd "$(dirname "$0")/.."

run_sql() {
  echo "==> submitting $1"
  docker compose exec -T jobmanager ./bin/sql-client.sh -i /opt/flink/sql/00_init.sql -f "/opt/flink/sql/$1" \
    | grep -E "Job ID|ERROR|Exception" || true
}

archive() {
  if [[ ! -f .env ]]; then
    echo "No .env file. Do Step 6 first: terraform apply, then scripts/write_env.sh" >&2
    exit 1
  fi
  # shellcheck disable=SC1091
  source .env
  : "${LAKE_BUCKET:?LAKE_BUCKET missing in .env}"
  # Flink SQL can't read environment variables, so fill the bucket name into a copy of the job file.
  sed "s/__LAKE_BUCKET__/${LAKE_BUCKET}/g" flink/sql/07_job_archive_s3.sql > flink/sql/.rendered_07_job_archive_s3.sql
  run_sql .rendered_07_job_archive_s3.sql
}

case "${1:-}" in
  step3)   run_sql 05_job_dedup_and_metrics.sql ;;
  step4)   run_sql 06_job_fraud_rules.sql ;;
  archive) archive ;;
  all)     run_sql 05_job_dedup_and_metrics.sql; run_sql 06_job_fraud_rules.sql; archive ;;
  *)       echo "usage: $0 step3|step4|archive|all" >&2; exit 1 ;;
esac
