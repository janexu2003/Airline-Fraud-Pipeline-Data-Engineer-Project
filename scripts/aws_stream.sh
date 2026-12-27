#!/usr/bin/env bash
# Step 8: run the streaming half of the pipeline on AWS (MSK, Managed Flink, ElastiCache, EC2).
#
#   scripts/aws_stream.sh build       package the Flink app and the EC2 app into build/
#   scripts/aws_stream.sh up          build + terraform apply            (~30 min, MSK is slow to create)
#   scripts/aws_stream.sh start       start the 3 Flink apps, then the producer
#   scripts/aws_stream.sh status      Flink app states + EC2 services
#   scripts/aws_stream.sh dashboard   open the Streamlit dashboard at http://localhost:8501 (Ctrl+C to close)
#   scripts/aws_stream.sh logs step3  recent log lines of one Flink app (step3 | step4 | archive)
#   scripts/aws_stream.sh shell       a terminal on the EC2 machine (Systems Manager, no SSH)
#   scripts/aws_stream.sh stop        stop the producer and the Flink apps (MSK, Redis, EC2 keep running)
#   scripts/aws_stream.sh down        stop + terraform destroy           (~15 min)   <- don't forget!
#
# Costs roughly $0.80–1 per hour while it exists, mostly whether or not data flows.
set -euo pipefail
cd "$(dirname "$0")/.."

TF_DIR=infra/terraform-stream
JAR=flink-sql-connector-kafka-3.4.0-1.20.jar
JAR_URL="https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/$JAR"

# Use your admin profile, never the Flink user's keys from .env (see Step 6).
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

say() { printf '\n==> %s\n' "$*"; }
tf_out() { terraform -chdir="$TF_DIR" output -raw "$1"; }
aws_() { aws --region "$(tf_out region)" "$@"; }
flink_apps() {
  terraform -chdir="$TF_DIR" output -json flink_applications \
    | python3 -c 'import json,sys; print(" ".join(json.load(sys.stdin)))'
}

# ------------------------------------------------------------------------- packaging
# Zips are made reproducible (fixed timestamps, sorted file list): an unchanged build gives
# the same file hash, so Terraform doesn't redeploy Flink or replace the EC2 machine for nothing.
make_zip() {   # make_zip <dir> <zip>
  find "$1" -name '__pycache__' -prune -exec rm -rf {} + 2>/dev/null || true
  find "$1" -name '.DS_Store' -delete
  find "$1" -exec touch -t 202601010000 {} +
  rm -f "$2"
  (cd "$1" && find . -type f | LC_ALL=C sort | zip -X -q "$OLDPWD/$2" -@)
}

build() {
  mkdir -p build/cache
  if [[ ! -f build/cache/$JAR ]]; then
    say "downloading the Kafka connector ($JAR)"
    if ! curl -fsSL -o "build/cache/$JAR.part" "$JAR_URL"; then
      echo "download failed; copying it from the local Flink image instead (needs Docker running)"
      cid=$(docker create afp-flink:1.20)
      docker cp "$cid:/opt/flink/lib/$JAR" "build/cache/$JAR.part"
      docker rm "$cid" >/dev/null
    fi
    mv "build/cache/$JAR.part" "build/cache/$JAR"
  fi

  say "packaging the Flink application -> build/flink-app.zip"
  rm -rf build/flink-app && mkdir -p build/flink-app/sql build/flink-app/lib
  cp flink/aws_app/main.py build/flink-app/
  cp flink/sql/00_init.sql flink/sql/05_job_dedup_and_metrics.sql \
     flink/sql/06_job_fraud_rules.sql flink/sql/07_job_archive_s3.sql build/flink-app/sql/
  cp "build/cache/$JAR" build/flink-app/lib/
  make_zip build/flink-app build/flink-app.zip

  say "packaging the EC2 application -> build/ec2-app.zip"
  rm -rf build/ec2-app && mkdir -p build/ec2-app/scripts build/ec2-app/data
  cp -R producer sinks dashboard build/ec2-app/
  cp scripts/create_topics.py build/ec2-app/scripts/
  cp -R data/reference build/ec2-app/data/
  cp "$TF_DIR/requirements-ec2.txt" build/ec2-app/
  make_zip build/ec2-app build/ec2-app.zip
  ls -l build/*.zip
}

# ------------------------------------------------------------------------- EC2 helpers
ec2_run() {   # ec2_run "<shell command>"  -> prints its output
  local id cmd_id status params
  id=$(tf_out ec2_instance_id)
  params=$(python3 -c 'import json,sys; print(json.dumps({"commands": [sys.argv[1]]}))' "$1")
  cmd_id=$(aws_ ssm send-command --instance-ids "$id" --document-name AWS-RunShellScript \
             --parameters "$params" --query Command.CommandId --output text)
  for _ in $(seq 1 30); do
    sleep 2
    status=$(aws_ ssm get-command-invocation --command-id "$cmd_id" --instance-id "$id" \
               --query Status --output text 2>/dev/null || echo Pending)
    case "$status" in Pending|InProgress|Delayed) continue ;; esac
    aws_ ssm get-command-invocation --command-id "$cmd_id" --instance-id "$id" \
      --query StandardOutputContent --output text
    return 0
  done
  echo "(no answer from the EC2 machine)"
}

wait_ec2_ready() {
  say "waiting for the EC2 machine to finish setting up (packages, Kafka topics)"
  for _ in $(seq 1 60); do
    if out=$(ec2_run "test -f /opt/afp/READY && echo READY || echo SETTING-UP" 2>/dev/null) \
        && [[ "$out" == *READY* && "$out" != *SETTING-UP* ]]; then
      echo "EC2 ready"; return 0
    fi
    echo "  not ready yet (normal for the first ~5 minutes after 'up')"; sleep 20
  done
  echo "EC2 machine not ready after 20 minutes: run 'scripts/aws_stream.sh shell' and check /var/log/cloud-init-output.log" >&2
  exit 1
}

app_status() { aws_ kinesisanalyticsv2 describe-application --application-name "$1" \
                 --query ApplicationDetail.ApplicationStatus --output text; }

# ------------------------------------------------------------------------- commands
up() {
  build
  say "terraform apply (MSK takes ~25 minutes to create)"
  [[ -d "$TF_DIR/.terraform" ]] || terraform -chdir="$TF_DIR" init
  terraform -chdir="$TF_DIR" apply
  echo
  echo "Next: scripts/aws_stream.sh start"
}

start() {
  wait_ec2_ready
  say "starting the Flink applications"
  for app in $(flink_apps); do
    s=$(app_status "$app")
    if [[ "$s" == READY ]]; then
      aws_ kinesisanalyticsv2 start-application --application-name "$app" \
        --run-configuration '{"ApplicationRestoreConfiguration":{"ApplicationRestoreType":"SKIP_RESTORE_FROM_SNAPSHOT"}}' >/dev/null
      echo "  $app: starting"
    else
      echo "  $app: $s"
    fi
  done

  say "waiting until all Flink applications are RUNNING (usually 3–5 minutes)"
  for _ in $(seq 1 60); do
    all=1; line=""
    for app in $(flink_apps); do
      s=$(app_status "$app"); line+=" $app=$s"
      [[ "$s" == RUNNING ]] || all=0
    done
    echo " $line"
    [[ $all == 1 ]] && break
    sleep 15
  done
  [[ $all == 1 ]] || { echo "Not all apps are RUNNING. Check: scripts/aws_stream.sh logs <job>" >&2; exit 1; }

  say "starting the producer (after Flink, so the Step 3 job sees every booking)"
  ec2_run "sudo systemctl start afp-producer && systemctl is-active afp-producer"
  echo
  echo "Watch it: scripts/aws_stream.sh dashboard  (then open http://localhost:8501)"
}

status() {
  say "Flink applications"
  for app in $(flink_apps); do printf '  %-14s %s\n' "$app" "$(app_status "$app")"; done
  say "EC2 services (producer, Redis writer, dashboard)"
  ec2_run 'for s in afp-producer afp-redis-writer afp-dashboard; do echo "  $s: $(systemctl is-active $s)"; done'
}

dashboard() {
  command -v session-manager-plugin >/dev/null || {
    echo "Needs the Session Manager plugin for the AWS CLI:  brew install --cask session-manager-plugin" >&2; exit 1; }
  say "dashboard on http://localhost:8501 (Ctrl+C to close the tunnel)"
  aws_ ssm start-session --target "$(tf_out ec2_instance_id)" \
    --document-name AWS-StartPortForwardingSession \
    --parameters '{"portNumber":["8501"],"localPortNumber":["8501"]}'
}

logs() {
  local job=${1:-step3}
  aws_ logs tail "$(tf_out flink_log_group)" --log-stream-names "$job" --since 30m --format short
}

shell() {
  command -v session-manager-plugin >/dev/null || {
    echo "Needs the Session Manager plugin for the AWS CLI:  brew install --cask session-manager-plugin" >&2; exit 1; }
  aws_ ssm start-session --target "$(tf_out ec2_instance_id)"
}

stop() {
  say "stopping the producer"
  ec2_run "sudo systemctl stop afp-producer; systemctl is-active afp-producer || true" || true
  say "stopping the Flink applications (no Flink charges while stopped)"
  for app in $(flink_apps); do
    s=$(app_status "$app")
    if [[ "$s" == RUNNING || "$s" == STARTING ]]; then
      aws_ kinesisanalyticsv2 stop-application --application-name "$app" --force >/dev/null
      echo "  $app: stopping"
    else
      echo "  $app: $s"
    fi
  done
  echo
  echo "MSK, Redis and EC2 still run (and cost money). To remove everything: scripts/aws_stream.sh down"
}

down() {
  if terraform -chdir="$TF_DIR" output -raw ec2_instance_id >/dev/null 2>&1; then
    stop || true
  fi
  say "terraform destroy (the data lake from Step 6 is NOT touched)"
  terraform -chdir="$TF_DIR" destroy
}

case "${1:-}" in
  build)     build ;;
  up)        up ;;
  start)     start ;;
  status)    status ;;
  dashboard) dashboard ;;
  logs)      logs "${2:-step3}" ;;
  shell)     shell ;;
  stop)      stop ;;
  down)      down ;;
  *) sed -n '2,13p' "$0"; exit 1 ;;
esac
