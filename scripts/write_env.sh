#!/usr/bin/env bash
# Write the project's .env file from the Terraform outputs (Step 6).
# The Flink containers read it (docker-compose env_file); scripts/submit_jobs.sh reads LAKE_BUCKET.
# .env holds a secret key: it is git-ignored and readable only by you (chmod 600).
#
# Run from anywhere, after `terraform apply`:
#     scripts/write_env.sh
set -euo pipefail
cd "$(dirname "$0")/.."

TF_DIR=infra/terraform
out() { terraform -chdir="$TF_DIR" output -raw "$1"; }

BUCKET=$(out lake_bucket)
REGION=$(out region)
KEY_ID=$(out flink_access_key_id)
SECRET=$(out flink_secret_access_key)

umask 077
cat > .env <<EOF
# Written by scripts/write_env.sh from Terraform outputs. Do not commit.
AWS_REGION=${REGION}
LAKE_BUCKET=${BUCKET}
# IAM user ${KEY_ID:0:4}... can only access s3://${BUCKET}
AWS_ACCESS_KEY_ID=${KEY_ID}
AWS_SECRET_ACCESS_KEY=${SECRET}
EOF

echo "Wrote .env (bucket: ${BUCKET}, region: ${REGION})."
echo "Recreate the Flink containers so they pick it up:  docker compose up -d --force-recreate jobmanager taskmanager"
