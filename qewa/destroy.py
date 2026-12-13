"""Tear QEWA down, or reset its pipeline for a new demo run.

  uv run qewa-destroy                 # delete everything that costs money, including the environment
  uv run qewa-destroy --keep-core     # reset: delete the pipeline and its topics, keep environment and cluster;
                                      # then `uv run qewa-deploy --skip-core` builds a clean pipeline again

Stop the local simulator, API, and dashboard first (Ctrl-C in their terminals).
"""

from __future__ import annotations

import argparse
import os
import sys
import time

from dotenv import dotenv_values

from qewa import flink_sql
from qewa.config import CORE_TF_DIR, CREDENTIALS_FILE, ENV_FILE, ROOT
from qewa.deploy import (
    HTTP_SINK_NAME,
    LIGHTNING_TOPICS,
    RTCE_CONNECTION,
    TABLEFLOW_TOPICS,
    delete_connector,
    find_connector,
    flink_scope,
    run,
    step,
    terraform_env,
    write_env_file,
)

AGENTS = ("quality_investigator_agent", "containment_planner_agent", "parts_reorder_agent")
TABLES = ("reorder_decisions", "demand_forecast", "containment_actions", "case_decisions", "quality_cases",
          "cohort_health", "parts_usage", "suppliers", "inventory", "workshop_capacity", "ota_campaigns",
          "fleet_cohorts", "vehicle_fault_events")


def outcome(result, done: str) -> str:
    if result.returncode == 0:
        return done
    error = (result.stderr or result.stdout).strip()
    return "already gone" if "not found" in error.lower() else error[:200]


def delete_statements(session: flink_sql.FlinkSession) -> None:
    names = session.list_names()
    for name in names:
        session.delete(name)
    print(f"  deleted {len(names)} Flink statements")


def drop_objects(session: flink_sql.FlinkSession) -> None:
    drops = [f"DROP AGENT IF EXISTS {agent}" for agent in AGENTS]
    drops += ["DROP TOOL IF EXISTS fleet_live_context", "DROP MODEL IF EXISTS qewa_reasoning_model"]
    drops += [f"DROP TABLE IF EXISTS `{table}`" for table in TABLES]
    for index, sql in enumerate(drops, start=1):
        name = f"{flink_sql.STATEMENT_PREFIX}reset-{int(time.time())}-{index}"
        try:
            print(f"  {sql}: {session.apply(name, sql)}")
        finally:
            session.delete(name)


def teardown_pipeline(env: dict[str, str]) -> flink_sql.FlinkSession:
    scope = ["--cluster", env["KAFKA_CLUSTER_ID"], "--environment", env["CONFLUENT_ENVIRONMENT_ID"]]
    step("Flink statements")
    session = flink_sql.FlinkSession()
    delete_statements(session)
    step("HTTP Sink V2 connector")
    connector = find_connector(env, HTTP_SINK_NAME)
    if connector:
        delete_connector(env, connector["id"])
        print(f"  deleted {connector['id']}")
    step("Tableflow")
    result = run(["confluent", "tableflow", "topic", "disable", *TABLEFLOW_TOPICS, *scope, "--force"], check=False)
    print(f"  {outcome(result, 'disabled')}")
    step("Lightning Tables and RTCE")
    result = run(["confluent", "rtce", "rtce-topic", "delete", *LIGHTNING_TOPICS, *scope, "--force"], check=False)
    print(f"  {outcome(result, 'disabled')}")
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
    target = f"environment {env.get('CONFLUENT_ENVIRONMENT_ID')} / cluster {env.get('KAFKA_CLUSTER_ID')}"
    what = "the QEWA pipeline and all its topics" if args.keep_core else "EVERYTHING, including the environment"
    if not args.yes and input(f"This deletes {what} in {target}. Type 'yes' to continue: ").strip() != "yes":
        sys.exit("Cancelled.")

    session = teardown_pipeline(env)
    if args.keep_core:
        step("Agents, tool, model, and tables (topics)")
        drop_objects(session)
        print("\n✓ Pipeline reset. Rebuild it with: uv run qewa-deploy --skip-core")
        return

    step("Flink connection to RTCE")
    run(["confluent", "flink", "connection", "delete", RTCE_CONNECTION, *flink_scope(env), "--force"], check=False)
    step("Core infrastructure (terraform destroy)")
    creds = {k: v for k, v in dotenv_values(CREDENTIALS_FILE).items() if v} if CREDENTIALS_FILE.exists() else {}
    run(["terraform", f"-chdir={CORE_TF_DIR}", "destroy", "-input=false", "-auto-approve", "-no-color"],
        env=terraform_env(creds))
    print("  environment, cluster, compute pool, service accounts, and keys deleted")
    step("Terraform deploy key")
    key = creds.get("TF_VAR_confluent_cloud_api_key")
    if key:
        run(["confluent", "api-key", "delete", key, "--force"], check=False)
        remaining = {k: v for k, v in creds.items() if not k.startswith("TF_VAR_confluent_cloud_api_")}
        write_env_file(CREDENTIALS_FILE, remaining, "# QEWA deploy settings (gitignored). Do not commit.")
        print(f"  deleted {key}")
    print("\n✓ QEWA is destroyed. .env still names the deleted resources; the next deploy rewrites it.")


if __name__ == "__main__":
    main()
