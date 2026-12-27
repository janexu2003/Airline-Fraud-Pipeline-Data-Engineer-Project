#!/usr/bin/env bash
# Run the batch layer (Step 7b): dbt builds silver + gold on Athena and runs all tests.
#
#   scripts/run_batch.sh                         # dbt build (run models + tests, in dependency order)
#   scripts/run_batch.sh --select silver         # only the silver models (+ their tests)
#   scripts/run_batch.sh --select +recon_airport_minute   # one model and everything it depends on
#
# dbt uses YOUR AWS profile (admin), not the Flink user in .env: the Flink user may only touch
# the bucket, while dbt also needs Athena and the Glue catalog.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ ! -f .env ]]; then
  echo "No .env file. Do Step 6 first (terraform apply, scripts/write_env.sh)." >&2
  exit 1
fi

# Take only the bucket name and region from .env, never its access keys.
LAKE_BUCKET=$(grep '^LAKE_BUCKET=' .env | cut -d= -f2-)
AWS_REGION=$(grep '^AWS_REGION=' .env | cut -d= -f2-)
export LAKE_BUCKET AWS_REGION
# If `source .env` was run in this terminal, the Flink user's keys would override the profile.
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

cd dbt
dbt build --profiles-dir . "$@"
