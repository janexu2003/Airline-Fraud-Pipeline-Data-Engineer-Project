"""
Runs this project's Flink SQL jobs on Amazon Managed Service for Apache Flink (Step 8).

Locally, the Flink SQL client runs the .sql files (scripts/submit_jobs.sh). The managed
service has no SQL client: it runs a program. This small PyFlink program does the client's
job, so the SAME SQL files run in Docker and on AWS:

  1. read which job to run (step3 | step4 | archive) and the AWS addresses from the
     application properties that Terraform sets
  2. load 00_init.sql + the job's file, and swap the local addresses for the AWS ones:
       kafka:19092                  -> the MSK bootstrap brokers
       /opt/flink/data/reference/   -> s3a://<lake bucket>/reference/
       __LAKE_BUCKET__              -> the lake bucket name
  3. execute the statements: SET -> table config, CREATE -> catalog,
     every INSERT -> one statement set, submitted as ONE Flink job

Run it locally (only to check that the SQL parses, without Kafka):
    AFP_JOB=step3 AFP_DRY_RUN=1 python flink/aws_app/main.py
"""
import json
import os
import re
import sys

PROPERTIES_FILE = "/etc/flink/application_properties.json"   # written by the managed service
PROPERTY_GROUP = "afp"                                          # our group, set in Terraform
HERE = os.path.dirname(os.path.abspath(__file__))

JOB_FILES = {
    "step3": "05_job_dedup_and_metrics.sql",
    "step4": "06_job_fraud_rules.sql",
    "archive": "07_job_archive_s3.sql",
}

# The service controls these (Terraform sets parallelism and checkpointing), and the
# result mode only means something in the SQL client. Ignore them if a SQL file sets them.
IGNORED_SETTINGS = {
    "parallelism.default",
    "execution.checkpointing.interval",
    "sql-client.execution.result-mode",
}

SET_RE = re.compile(r"^SET\s+'([^']+)'\s*=\s*'([^']*)'$", re.IGNORECASE | re.DOTALL)
STATEMENT_SET_RE = re.compile(r"^EXECUTE\s+STATEMENT\s+SET\s+BEGIN\b", re.IGNORECASE)


def log(msg: str) -> None:
    print(f"[afp] {msg}", flush=True)


# --------------------------------------------------------------------------- settings
def load_settings() -> dict:
    """Application properties on AWS; environment variables when run locally."""
    if os.path.isfile(PROPERTIES_FILE):
        with open(PROPERTIES_FILE) as f:
            for group in json.load(f):
                if group.get("PropertyGroupId") == PROPERTY_GROUP:
                    return group["PropertyMap"]
        sys.exit(f"property group '{PROPERTY_GROUP}' not found in {PROPERTIES_FILE}")
    return {
        "job": os.environ.get("AFP_JOB", "step3"),
        "kafka_bootstrap": os.environ.get("AFP_KAFKA_BOOTSTRAP", "localhost:9092"),
        "lake_bucket": os.environ.get("AFP_LAKE_BUCKET", "local-test-bucket"),
        "local": "true",
        "dry_run": os.environ.get("AFP_DRY_RUN", ""),
        "jar": os.environ.get("AFP_KAFKA_JAR", ""),
    }


# --------------------------------------------------------------------------- SQL handling
def split_statements(text: str) -> list[str]:
    """Split a SQL script on ';' the way the SQL client does.

    Ignores ';' inside quoted strings, drops '-- line comments' and '/* block comments */',
    but keeps '/*+ hints */' (the OPTIONS hints in the archive job are hints, not comments).
    """
    statements, buf = [], []
    i, n, in_quote = 0, len(text), False
    while i < n:
        c = text[i]
        if in_quote:
            buf.append(c)
            if c == "'":
                if i + 1 < n and text[i + 1] == "'":      # '' = an escaped quote inside a string
                    buf.append("'")
                    i += 1
                else:
                    in_quote = False
        elif c == "'":
            in_quote = True
            buf.append(c)
        elif text.startswith("--", i):
            end = text.find("\n", i)
            i = n if end == -1 else end                  # keep the newline
            continue
        elif text.startswith("/*", i) and not text.startswith("/*+", i):
            end = text.find("*/", i + 2)
            i = n if end == -1 else end + 2
            continue
        elif c == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
        else:
            buf.append(c)
        i += 1
    stmt = "".join(buf).strip()
    if stmt:
        statements.append(stmt)
    return statements


def localize(sql: str, settings: dict) -> str:
    """Swap the Docker addresses in the SQL files for the AWS ones."""
    bucket = settings["lake_bucket"]
    sql = sql.replace("kafka:19092", settings["kafka_bootstrap"])
    sql = sql.replace("/opt/flink/data/reference/", f"s3a://{bucket}/reference/")
    sql = sql.replace("__LAKE_BUCKET__", bucket)
    return sql


def load_job_statements(job: str, settings: dict) -> list[str]:
    if job not in JOB_FILES:
        sys.exit(f"unknown job '{job}', expected one of {sorted(JOB_FILES)}")
    statements = []
    for name in ("00_init.sql", JOB_FILES[job]):
        with open(os.path.join(HERE, "sql", name)) as f:
            statements += split_statements(localize(f.read(), settings))
    leftover = [s for s in statements if "kafka:19092" in s or "__LAKE_BUCKET__" in s]
    if leftover:
        sys.exit("a local address was not replaced:\n" + leftover[0][:300])
    return statements


def apply_statements(t_env, statement_set, statements: list[str]) -> int:
    """SET -> config, CREATE -> catalog, INSERT -> statement set. Returns the number of INSERTs."""
    inserts = 0
    for stmt in statements:
        m = SET_RE.match(stmt)
        if m:
            key, value = m.groups()
            if key in IGNORED_SETTINGS:
                log(f"skip  SET {key} (managed by the service)")
            else:
                t_env.get_config().set(key, value)
                log(f"SET   {key} = {value}")
            continue

        if STATEMENT_SET_RE.match(stmt):                # 'EXECUTE STATEMENT SET BEGIN INSERT ...'
            stmt = STATEMENT_SET_RE.sub("", stmt).strip()
            if not stmt:
                continue
        if stmt.upper() == "END":
            continue

        first_word = stmt.split(None, 1)[0].upper()
        if first_word == "INSERT":
            statement_set.add_insert_sql(stmt)
            inserts += 1
            log(f"add   {' '.join(stmt.split()[:3])}")
        elif first_word in ("CREATE", "DROP", "ALTER", "USE"):
            t_env.execute_sql(stmt)
            log(f"exec  {' '.join(stmt.split()[:4])}")
        else:
            log(f"skip  {first_word} statement (only CREATE/SET/INSERT run in a job)")
    return inserts


# --------------------------------------------------------------------------- main
def main() -> None:
    from pyflink.table import EnvironmentSettings, TableEnvironment

    settings = load_settings()
    job = settings["job"]
    log(f"job={job} kafka={settings['kafka_bootstrap']} bucket={settings['lake_bucket']}")

    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    if settings.get("local") and settings.get("jar"):
        t_env.get_config().set("pipeline.jars", f"file://{os.path.abspath(settings['jar'])}")

    statement_set = t_env.create_statement_set()
    inserts = apply_statements(t_env, statement_set, load_job_statements(job, settings))
    if inserts == 0:
        sys.exit("no INSERT statements found: nothing to run")

    if settings.get("dry_run"):
        log(f"dry run: {inserts} INSERT statements parsed and validated, not submitted")
        return

    result = statement_set.execute()        # submits ONE job containing every INSERT
    log(f"submitted {inserts} INSERT statements as one job")
    if settings.get("local"):
        result.wait()                       # locally, keep the process alive; on AWS the service does


if __name__ == "__main__":
    main()
