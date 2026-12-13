"""One-command deploy of QEWA on Confluent Cloud.

  uv run qewa-deploy                # everything, idempotent: rerun it to finish or repair a deployment
  uv run qewa-deploy --skip-core    # reuse the core infrastructure that already exists

Steps:
 1. Create a Cloud API key for Terraform in credentials.env. This is the only step that uses the Confluent CLI
    session (`confluent login`), and only when credentials.env has no key yet.
 2. Apply terraform/core: environment, Kafka cluster, Flink compute pool, service accounts, API keys (Kafka, Schema
    Registry, Flink, Tableflow), and the Global API key of the Real-Time Context Engine (RTCE).
 3. Write `.env` for the simulator, the API, and the dashboard, with one sign-in token per demo engineer.
 4. Create the Flink MCP connection `rtce-connection` that the Streaming Agents use to query Lightning Tables.
 5. Create the tables, the model, the tool, and the agents (flink/0*.sql).
 6. Enable Lightning Tables and RTCE on every topic.
 7. Start the continuous Flink jobs (flink/1*.sql). A job whose `-- version:` header went up replaces the running
    older version and starts from the latest offset.
 8. Create the HTTP Sink V2 connector that sends plans, outcomes, 8D drafts, and agent alerts to the webhook.
 9. Enable Tableflow (Iceberg, Confluent Managed Storage) on the case, outcome, and health history topics.

Steps 4, 6, 8, and 9 call the Confluent Cloud REST APIs with API keys (qewa/confluent_cloud.py), so an expired CLI
session does not break a deploy. Every step is idempotent: rerun the deploy to finish or repair it.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import subprocess
import sys
import time
from pathlib import Path

import requests
from dotenv import dotenv_values

from qewa import flink_sql
from qewa.config import CORE_TF_DIR, CREDENTIALS_FILE, ENV_FILE, FLINK_DIR, ROOT
from qewa.confluent_cloud import ConfluentCloud

RTCE_CONNECTION = "rtce-connection"
HTTP_SINK_NAME = "qewa-containment-webhook"
# Actions, outcomes, supplier 8D drafts, and agent alerts go downstream.
SINK_TOPICS = ("containment_actions", "case_outcomes", "supplier_8d_reports", "agent_alerts")

# Topics the agents and the app read through Lightning Tables / RTCE.
LIGHTNING_TOPICS = {
    "vehicle_fault_events": "Fault codes reported by connected vehicles, with the vehicle configuration (synthetic)",
    "fleet_cohorts": "Vehicle cohorts that share powertrain, component, and a configuration item",
    "ota_campaigns": "Over-the-air software campaigns and their rollout progress",
    "workshop_capacity": "Free workshop slots per market for the next seven days",
    "inventory": "Spare-part stock on hand",
    "suppliers": "Spare-part supplier lead times and minimum order quantities",
    "cohort_health": "Fault rate per 1,000 online vehicles per cohort and minute, with the ML_DETECT_ANOMALIES verdict",
    "cohort_market_health": "Vehicles that reported faults in the last 10 minutes per cohort and market (Flink counts)",
    "quality_cases": "Quality cases opened by the quality investigator agent, one per anomaly episode",
    "case_reviews": "Second opinions on CRITICAL cases from the reflection agent (drafter and critic)",
    "case_decisions": "Approvals and rejections of quality cases by signed-in quality engineers",
    "containment_actions": "Containment plans written by the containment planner agent",
    "case_outcomes": "Effectiveness checks of containment: EFFECTIVE or ESCALATED",
    "supplier_8d_reports": "8D report drafts for suppliers of failing parts",
    "demand_forecast": "Spare-part demand forecast from ML_FORECAST",
    "reorder_decisions": "Spare-part reorder recommendations from the parts reorder agent",
    "agent_trace_log": "Agent runtime log: model messages, tool calls, tool responses, and errors per request",
    "agent_alerts": "Alerts for agent runs that fell back to a deterministic rule",
    "agent_health": "Runs, fallbacks, and fallback rate per agent",
    "case_status": "Lifecycle of every quality case, joined in Flink",
}
TABLEFLOW_TOPICS = ("quality_cases", "containment_actions", "cohort_health", "case_outcomes", "supplier_8d_reports")

GENERATED_KEYS_NOTE = "# Written by `uv run qewa-deploy` from terraform/core outputs. Gitignored: it holds secrets."
# Illustrative assumptions for the business-impact panel, not measured values. Edit them in .env.
KPI_DEFAULTS = {
    "KPI_BASELINE_DETECTION_DAYS": "30",
    "KPI_FAILURE_RATE_WITHOUT_ACTION_PCT": "2",
    "KPI_EUR_PER_WORKSHOP_REPAIR": "500",
    "KPI_EUR_PER_ROADSIDE_RECOVERY": "300",
    "KPI_EUR_PER_OTA_RECOVERY": "600",
    "KPI_EUR_PER_HV_BATTERY_INCIDENT": "15000",
}


def run(cmd: list[str], *, env: dict[str, str] | None = None, check: bool = True, timeout: int = 1800):
    exe = shutil.which(cmd[0])
    if not exe:
        sys.exit(f"`{cmd[0]}` is not installed or not on PATH.")
    result = subprocess.run(
        [exe, *cmd[1:]],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        env=env,
        timeout=timeout,
    )
    if check and result.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd[:4])} ... failed:\n{(result.stderr or result.stdout).strip()[:1500]}")
    return result


def step(title: str) -> None:
    print(f"\n=== {title}")


# ---------------------------------------------------------------------------- 1-3: core infrastructure


def ensure_cli_login(quiet: bool = False) -> None:
    """Only step 1 uses the Confluent CLI session: to create the Terraform deploy key."""
    result = run(["confluent", "organization", "describe", "-o", "json"], check=False)
    if result.returncode != 0:
        sys.exit("The Confluent CLI is not signed in (or the session expired). Run `confluent login`, then "
                 "`uv run qewa-deploy --skip-core` to finish: every step is idempotent.")
    if not quiet:
        org = json.loads(result.stdout)
        print(f"✓ Confluent CLI signed in to organization {org.get('name')} ({org.get('id')})")


def ensure_deploy_key() -> dict[str, str]:
    creds = {k: v for k, v in dotenv_values(CREDENTIALS_FILE).items() if v} if CREDENTIALS_FILE.exists() else {}
    if creds.get("TF_VAR_confluent_cloud_api_key"):
        print("✓ Deploy key found in credentials.env")
        return creds
    ensure_cli_login()
    result = run(["confluent", "api-key", "create", "--resource", "cloud", "--description", "qewa deploy key",
                  "-o", "json"])
    key = json.loads(result.stdout[result.stdout.index("{") :])
    creds.update(
        {
            "TF_VAR_confluent_cloud_api_key": key["api_key"],
            "TF_VAR_confluent_cloud_api_secret": key["api_secret"],
            "TF_VAR_cloud_region": creds.get("TF_VAR_cloud_region", "eu-central-1"),
            "TF_VAR_resource_prefix": creds.get("TF_VAR_resource_prefix", "qewa"),
        }
    )
    write_env_file(CREDENTIALS_FILE, creds, "# QEWA deploy settings (gitignored). Do not commit.")
    print(f"✓ Created the Terraform deploy key {key['api_key']} (secret saved to credentials.env only)")
    time.sleep(20)  # a new Cloud API key takes a moment to work
    return creds


# The Confluent Terraform provider reads these variables as provider settings. `.env` sets some of them for the
# app, so Terraform must not inherit them.
PROVIDER_ENV_PREFIXES = ("KAFKA_", "SCHEMA_REGISTRY_", "FLINK_", "CONFLUENT_", "TABLEFLOW_")


def terraform_env(creds: dict[str, str]) -> dict[str, str]:
    env = {k: v for k, v in os.environ.items() if not k.startswith(PROVIDER_ENV_PREFIXES)}
    env.update({k: v for k, v in creds.items() if k.startswith("TF_VAR_")})
    env["TF_IN_AUTOMATION"] = "1"
    return env


def apply_core(creds: dict[str, str]) -> None:
    env = terraform_env(creds)
    run(["terraform", f"-chdir={CORE_TF_DIR}", "init", "-input=false", "-no-color"], env=env)
    print("  terraform apply (the first run takes several minutes)...")
    run(["terraform", f"-chdir={CORE_TF_DIR}", "apply", "-input=false", "-auto-approve", "-no-color"], env=env)
    print("✓ Core infrastructure is up to date")


def core_outputs() -> dict[str, str]:
    result = run(["terraform", f"-chdir={CORE_TF_DIR}", "output", "-json"])
    outputs = {key: value["value"] for key, value in json.loads(result.stdout).items()}
    if not outputs.get("confluent_environment_id"):
        sys.exit("terraform/core has no outputs yet. Run `uv run qewa-deploy` without --skip-core.")
    return outputs


def write_env_file(path: Path, values: dict[str, str], header: str) -> None:
    lines = [header] + [f"{key}={value}" for key, value in values.items()]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    try:
        path.chmod(0o600)
    except OSError:
        pass


# Fictional quality engineers who sign in to the app. Two of them are needed to approve a CRITICAL case.
DEMO_ENGINEERS = (
    ("ana.ribeiro", "Ana Ribeiro", "Quality engineer"),
    ("bruno.costa", "Bruno Costa", "Quality engineer"),
    ("carla.mendes", "Carla Mendes", "Quality lead"),
)


def engineer_tokens(existing: str | None) -> str:
    """Keep the engineers and tokens from .env, or create them: one random bearer token per engineer."""
    if existing:
        try:
            if json.loads(existing):
                return existing
        except ValueError:
            pass
    return json.dumps([{"id": i, "name": n, "role": r, "token": secrets.token_urlsafe(18)}
                       for i, n, r in DEMO_ENGINEERS])


def write_dotenv(outputs: dict[str, str]) -> dict[str, str]:
    region = outputs["cloud_region"]
    bootstrap = str(outputs["confluent_kafka_cluster_bootstrap_endpoint"]).removeprefix("SASL_SSL://")
    generated = {
        "CC_REGION": region,
        "CONFLUENT_ORG_ID": outputs["confluent_organization_id"],
        "CONFLUENT_ENVIRONMENT_ID": outputs["confluent_environment_id"],
        "KAFKA_CLUSTER_ID": outputs["confluent_kafka_cluster_id"],
        "BOOTSTRAP_SERVERS": bootstrap,
        "KAFKA_API_KEY": outputs["app_manager_kafka_api_key"],
        "KAFKA_API_SECRET": outputs["app_manager_kafka_api_secret"],
        "SCHEMA_REGISTRY_URL": outputs["confluent_schema_registry_rest_endpoint"],
        "SCHEMA_REGISTRY_API_KEY": outputs["app_manager_schema_registry_api_key"],
        "SCHEMA_REGISTRY_API_SECRET": outputs["app_manager_schema_registry_api_secret"],
        "FLINK_REST_ENDPOINT": outputs["confluent_flink_rest_endpoint"],
        "FLINK_API_KEY": outputs["app_manager_flink_api_key"],
        "FLINK_API_SECRET": outputs["app_manager_flink_api_secret"],
        "FLINK_COMPUTE_POOL_ID": outputs["confluent_flink_compute_pool_id"],
        "FLINK_CATALOG": outputs["confluent_environment_display_name"],
        "FLINK_DATABASE": outputs["confluent_kafka_cluster_display_name"],
        "APP_SERVICE_ACCOUNT_ID": outputs["app_manager_service_account_id"],
        "LIGHTNING_QUERY_ENDPOINT": f"https://sql.{region}.aws.confluent.cloud/query/v1",
        "LIGHTNING_API_KEY": outputs["rtce_global_api_key"],
        "LIGHTNING_API_SECRET": outputs["rtce_global_api_secret"],
        "TABLEFLOW_API_KEY": outputs.get("app_manager_tableflow_api_key", ""),
        "TABLEFLOW_API_SECRET": outputs.get("app_manager_tableflow_api_secret", ""),
        "RTCE_MCP_ENDPOINT": (
            f"https://mcp.{region}.aws.confluent.cloud/mcp/v1/context-engine"
            f"/organizations/{outputs['confluent_organization_id']}"
            f"/environments/{outputs['confluent_environment_id']}"
            f"/kafka-clusters/{outputs['confluent_kafka_cluster_id']}"
        ),
    }
    existing = {k: v for k, v in dotenv_values(ENV_FILE).items() if v is not None} if ENV_FILE.exists() else {}
    defaults = {"QEWA_API_URL": "http://127.0.0.1:8000", "WEBHOOK_URL": "", "QEWA_DEMO_SIGN_IN": "true",
                **KPI_DEFAULTS}
    merged = {**generated, **{k: existing.get(k) or v for k, v in defaults.items()}}
    merged.update({k: v for k, v in existing.items() if k not in merged})
    merged["QEWA_ENGINEERS"] = engineer_tokens(existing.get("QEWA_ENGINEERS"))
    write_env_file(ENV_FILE, merged, GENERATED_KEYS_NOTE)
    for key, value in merged.items():
        os.environ[key] = value
    print(f"✓ Wrote {ENV_FILE.name} for environment {generated['CONFLUENT_ENVIRONMENT_ID']} in {region}")
    return merged


# ---------------------------------------------------------------------------- 4: RTCE connection for the agents


def cloud(env: dict[str, str]) -> ConfluentCloud:
    creds = {k: v for k, v in dotenv_values(CREDENTIALS_FILE).items() if v} if CREDENTIALS_FILE.exists() else {}
    return ConfluentCloud(env, creds)


def ensure_rtce_connection(env: dict[str, str]) -> None:
    outcome = cloud(env).create_or_update_mcp_connection(RTCE_CONNECTION, env["RTCE_MCP_ENDPOINT"],
                                                         env["LIGHTNING_API_KEY"], env["LIGHTNING_API_SECRET"])
    print(f"✓ Flink connection {RTCE_CONNECTION} {outcome} (streamable HTTP to the RTCE MCP server)")


# ---------------------------------------------------------------------------- 5 and 7: Flink SQL


def sql_files(prefix: str) -> list[Path]:
    return sorted(p for p in FLINK_DIR.glob(f"{prefix}*.sql"))


def apply_sql(prefix: str) -> None:
    session = flink_sql.FlinkSession()
    for sql_file in sql_files(prefix):
        print(f"→ {sql_file.name}")
        flink_sql.apply_file(session, sql_file)


# ---------------------------------------------------------------------------- 6: Lightning Tables / RTCE


def enable_lightning(env: dict[str, str]) -> None:
    client = cloud(env)
    enabled = client.rtce_topics()
    failures = []
    for topic, description in LIGHTNING_TOPICS.items():
        if enabled.get(topic) not in (None, "FAILED", "DELETING"):
            print(f"  {topic}: already enabled ({enabled[topic]})")
            continue
        try:
            print(f"  {topic}: {client.enable_rtce_topic(topic, description)}")
        except RuntimeError as exc:
            print(f"  {topic}: FAILED {str(exc)[:300]}")
            failures.append(topic)
    if failures:
        sys.exit(f"Lightning Tables could not be enabled on {', '.join(failures)}. The agents need them. "
                 "Fix the cause, then run `uv run qewa-deploy --skip-core` again.")


# ---------------------------------------------------------------------------- 8: HTTP Sink V2 to the webhook


def ensure_webhook_url(env: dict[str, str]) -> str:
    if env.get("WEBHOOK_URL"):
        return env["WEBHOOK_URL"]
    response = requests.post("https://webhook.site/token", json={"default_status": 200}, timeout=30)
    response.raise_for_status()
    url = f"https://webhook.site/{response.json()['uuid']}"
    env["WEBHOOK_URL"] = url
    write_env_file(ENV_FILE, env, GENERATED_KEYS_NOTE)
    print(f"✓ Created a webhook.site inbox for the containment actions: {url}")
    return url


def wait_for_connector(client: ConfluentCloud, timeout: int = 900) -> str:
    """Connect accepts a connector before it provisions it, and provisioning can still fail: wait for the outcome."""
    deadline, status = time.monotonic() + timeout, "PROVISIONING"
    while time.monotonic() < deadline:
        status = (client.find_connector(HTTP_SINK_NAME) or {}).get("status", "UNKNOWN")
        if status in ("RUNNING", "FAILED"):
            return status
        time.sleep(10)
    return status


def ensure_http_sink(env: dict[str, str]) -> None:
    client = cloud(env)
    existing = client.find_connector(HTTP_SINK_NAME)
    if existing and existing["status"] != "FAILED":
        print(f"✓ Connector {HTTP_SINK_NAME} already exists ({existing['status']})")
        return
    if existing:
        print(f"  Replacing the FAILED connector {existing['id']}")
        client.delete_connector(HTTP_SINK_NAME)
        time.sleep(15)
    url = ensure_webhook_url(env)
    topics = ",".join(SINK_TOPICS)
    config = {
        "connector.class": "HttpSinkV2",
        "topics": topics,
        "input.data.format": "AVRO",
        "kafka.auth.mode": "KAFKA_API_KEY",
        "kafka.api.key": env["KAFKA_API_KEY"],
        "kafka.api.secret": env["KAFKA_API_SECRET"],
        "http.api.base.url": url,
        "auth.type": "NONE",
        "https.ssl.enabled": "false",
        # Failed deliveries are reported to an error topic instead of stopping the connector, records that cannot be
        # converted go to a dead letter queue, and successful deliveries leave a receipt.
        "behavior.on.error": "IGNORE",
        "reporter.error.topic.name": "qewa_delivery_errors",
        "reporter.result.topic.name": "qewa_delivery_receipts",
        "errors.tolerance": "all",
        "errors.deadletterqueue.topic.name": "qewa_delivery_dlq",
        "apis.num": "1",
        "api1.topics": topics,
        "api1.http.request.method": "POST",
        "api1.request.body.format": "JSON",
        # The record key (for example CA-<case>) is the idempotency key, so the receiver can drop a redelivery.
        "api1.http.request.headers": "Idempotency-Key: ${key}|X-QEWA-Topic: ${topic}",
        "api1.http.request.headers.separator": "|",
        "api1.max.batch.size": "1",
        "api1.batch.json.as.array": "false",
        "api1.behavior.on.null.values": "IGNORE",
        "api1.max.retries": "3",
        "tasks.max": "1",
    }
    client.create_connector(HTTP_SINK_NAME, config)
    print("  connector accepted, provisioning (this takes a few minutes)...")
    status = wait_for_connector(client)
    if status != "RUNNING":
        sys.exit(f"Connector {HTTP_SINK_NAME} is {status}. Check it in the Confluent Cloud UI, then run "
                 "`uv run qewa-deploy --skip-core --only sink`.")
    print(f"✓ Connector {HTTP_SINK_NAME} RUNNING: {topics} → {url}")


# ---------------------------------------------------------------------------- 9: Tableflow


def enable_tableflow(env: dict[str, str]) -> None:
    client = cloud(env)
    enabled = client.tableflow_topics()
    for topic in TABLEFLOW_TOPICS:
        if enabled.get(topic) not in (None, "FAILED"):
            print(f"  {topic}: Tableflow already enabled ({enabled[topic]})")
            continue
        try:
            print(f"  {topic}: {client.enable_tableflow(topic)}")
        except RuntimeError as exc:
            print(f"  {topic}: FAILED {str(exc)[:300]}")


# ---------------------------------------------------------------------------- main


def main() -> None:
    parser = argparse.ArgumentParser(description="Deploy QEWA on Confluent Cloud (idempotent)")
    parser.add_argument("--skip-core", action="store_true", help="Do not run terraform for the core infrastructure")
    parser.add_argument("--only", choices=("env", "connection", "ddl", "lightning", "jobs", "sink", "tableflow"),
                        help="Run one step only (for repairs)")
    args = parser.parse_args()
    os.chdir(ROOT)

    if not args.skip_core and not args.only:
        step("1-2. Core infrastructure (Terraform)")
        apply_core(ensure_deploy_key())
    step("3. Settings")
    env = write_dotenv(core_outputs())
    steps = {
        "connection": ("4. Flink connection to the Real-Time Context Engine", lambda: ensure_rtce_connection(env)),
        "ddl": ("5. Tables, model, tool, and agents", lambda: apply_sql("0")),
        "lightning": ("6. Lightning Tables and RTCE on every topic", lambda: enable_lightning(env)),
        "jobs": ("7. Continuous Flink jobs", lambda: apply_sql("[1-9]")),
        "sink": ("8. HTTP Sink V2 connector", lambda: ensure_http_sink(env)),
        "tableflow": ("9. Tableflow (Iceberg, Confluent Managed Storage)", lambda: enable_tableflow(env)),
    }
    for key, (title, action) in steps.items():
        if args.only and args.only != key:
            continue
        step(title)
        action()
    if args.only:
        return
    print(
        "\n✓ QEWA is deployed. Next, in three terminals:\n"
        "  uv run qewa-simulator      # synthetic fleet, faults, campaigns, stock\n"
        "  uv run qewa-api            # FastAPI backend on http://127.0.0.1:8000\n"
        "  uv run qewa-dashboard      # Streamlit UI on http://localhost:8501\n"
        "Stop everything (billable) with: uv run qewa-destroy"
    )


if __name__ == "__main__":
    main()
