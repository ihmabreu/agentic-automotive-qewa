"""Tear QEWA down, or reset its pipeline for a new demo run.

  uv run qewa-destroy                 # delete everything that costs money, including the environment
  uv run qewa-destroy --keep-core     # reset: delete the pipeline and its topics, keep environment and cluster;
                                      # then `uv run qewa-deploy --skip-core` builds a clean pipeline again

Stop the local simulator, API, and dashboard first (Ctrl-C in their terminals). The pipeline steps use the
Confluent Cloud REST APIs with the API keys in .env and credentials.env. Only the last step of a full destroy, which
deletes the Terraform deploy key, uses the Confluent CLI session.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time

from dotenv import dotenv_values

from qewa import flink_sql
from qewa.config import CORE_TF_DIR, CREDENTIALS_FILE, ENV_FILE, FLINK_DIR, ROOT, kafka_config
from qewa.confluent_cloud import ConfluentCloud
from qewa.deploy import (
    HTTP_SINK_NAME,
    LIGHTNING_TOPICS,
    RTCE_CONNECTION,
    TABLEFLOW_TOPICS,
    run,
    step,
    terraform_env,
    write_env_file,
)

# Topics that the HTTP Sink V2 connector writes: delivery errors, delivery receipts, and the dead letter queue.
CONNECTOR_TOPICS = ("qewa_delivery_errors", "qewa_delivery_receipts", "qewa_delivery_dlq")
CREATED = re.compile(r"CREATE\s+(TABLE|VIEW|MODEL|TOOL|AGENT)\s+IF\s+NOT\s+EXISTS\s+`?(\w+)`?", re.IGNORECASE)


def drop_statements() -> list[str]:
    """DROP statements for every object that flink/0*.sql creates, in reverse order: agents before the tool and the
    model, views before their tables. Older versions of each agent (name_v1 ... and the unversioned name) go too."""
    drops: list[str] = []
    for sql_file in sorted(FLINK_DIR.glob("0*.sql"), reverse=True):
        for kind, name in reversed(CREATED.findall(sql_file.read_text(encoding="utf-8"))):
            kind = kind.upper()
            if kind == "AGENT":
                base, _, version = name.rpartition("_v")
                if base and version.isdigit():
                    drops += [f"DROP AGENT IF EXISTS {base}_v{older}" for older in range(1, int(version))]
                    drops.append(f"DROP AGENT IF EXISTS {base}")
                drops.append(f"DROP AGENT IF EXISTS {name}")
            elif kind == "TABLE":
                drops.append(f"DROP TABLE IF EXISTS `{name}`")
            else:
                drops.append(f"DROP {kind} IF EXISTS {name}")
    return drops


def delete_statements(session: flink_sql.FlinkSession) -> None:
    names = session.list_names()
    for name in names:
        session.delete(name, wait_seconds=0)
    deadline = time.monotonic() + 300
    while session.list_names() and time.monotonic() < deadline:
        time.sleep(5)
    print(f"  deleted {len(names)} Flink statements")


def drop_objects(session: flink_sql.FlinkSession) -> None:
    for index, sql in enumerate(drop_statements(), start=1):
        name = f"{flink_sql.STATEMENT_PREFIX}reset-{int(time.time())}-{index}"
        try:
            print(f"  {sql}: {session.apply(name, sql)}")
        finally:
            session.delete(name, wait_seconds=0)


def delete_connector_topics() -> None:
    from confluent_kafka.admin import AdminClient

    admin = AdminClient(kafka_config())
    present = [topic for topic in CONNECTOR_TOPICS if topic in admin.list_topics(timeout=30).topics]
    for topic, future in admin.delete_topics(present, operation_timeout=60).items() if present else []:
        try:
            future.result()
            print(f"  {topic}: deleted")
        except Exception as exc:  # report and continue: the reset must not stop half-way
            print(f"  {topic}: {exc}")
    if not present:
        print("  no connector topics")


def report(outcomes: dict[str, str]) -> None:
    for name, outcome in outcomes.items():
        print(f"  {name}: {outcome}")


def teardown_pipeline(client: ConfluentCloud) -> flink_sql.FlinkSession:
    step("Flink statements")
    session = flink_sql.FlinkSession()
    delete_statements(session)
    step("HTTP Sink V2 connector")
    print(f"  {HTTP_SINK_NAME}: {client.delete_connector(HTTP_SINK_NAME)}")
    step("Tableflow")
    report(client.disable_tableflow(TABLEFLOW_TOPICS))
    step("Lightning Tables and RTCE")
    report(client.delete_rtce_topics(LIGHTNING_TOPICS))
    return session


def main() -> None:
    parser = argparse.ArgumentParser(description="Tear down QEWA on Confluent Cloud")
    parser.add_argument("--keep-core", action="store_true",
                        help="Reset the pipeline only: keep the environment, cluster, compute pool, and keys")
    parser.add_argument("--yes", action="store_true", help="Do not ask for confirmation")
    args = parser.parse_args()
    os.chdir(ROOT)
    if not ENV_FILE.exists():
        sys.exit("No .env: nothing was deployed from this checkout.")
    env = {k: v for k, v in dotenv_values(ENV_FILE).items() if v is not None}
    creds = {k: v for k, v in dotenv_values(CREDENTIALS_FILE).items() if v} if CREDENTIALS_FILE.exists() else {}
    target = f"environment {env.get('CONFLUENT_ENVIRONMENT_ID')} / cluster {env.get('KAFKA_CLUSTER_ID')}"
    what = "the QEWA pipeline and all its topics" if args.keep_core else "EVERYTHING, including the environment"
    if not args.yes and input(f"This deletes {what} in {target}. Type 'yes' to continue: ").strip() != "yes":
        sys.exit("Cancelled.")

    client = ConfluentCloud(env, creds)
    session = teardown_pipeline(client)
    if args.keep_core:
        step("Agents, tool, model, view, and tables (topics)")
        drop_objects(session)
        step("Connector topics")
        delete_connector_topics()
        print("\n✓ Pipeline reset. Rebuild it with: uv run qewa-deploy --skip-core")
        return

    step("Flink connection to RTCE")
    print(f"  {RTCE_CONNECTION}: {client.delete_flink_connection(RTCE_CONNECTION)}")
    step("Core infrastructure (terraform destroy)")
    run(["terraform", f"-chdir={CORE_TF_DIR}", "destroy", "-input=false", "-auto-approve", "-no-color"],
        env=terraform_env(creds))
    print("  environment, cluster, compute pool, service accounts, and keys deleted")
    step("Terraform deploy key")
    key = creds.get("TF_VAR_confluent_cloud_api_key")
    if key:
        result = run(["confluent", "api-key", "delete", key, "--force"], check=False)
        if result.returncode != 0:
            print(f"  could not delete {key} (sign in with `confluent login`, then delete it in the Cloud UI or "
                  f"with `confluent api-key delete {key}`)")
        else:
            remaining = {k: v for k, v in creds.items() if not k.startswith("TF_VAR_confluent_cloud_api_")}
            write_env_file(CREDENTIALS_FILE, remaining, "# QEWA deploy settings (gitignored). Do not commit.")
            print(f"  deleted {key}")
    print("\n✓ QEWA is destroyed. .env still names the deleted resources; the next deploy rewrites it.")


if __name__ == "__main__":
    main()
