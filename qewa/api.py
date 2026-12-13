"""FastAPI backend of QEWA: reads the current state through Lightning Tables and records the decisions of quality
engineers (the human in the loop) in the case_decisions topic.

  uv run qewa-api          # http://127.0.0.1:8000, OpenAPI docs at /docs
"""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Any, Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from qewa import kpi, lightning
from qewa.config import optional_setting
from qewa.lightning import newest_per_key

ACTIONS = ("OTA_HOLD", "CHARGE_LIMIT_ADVISORY", "WORKSHOP_CAMPAIGN", "MONITOR")
CACHE_SECONDS = 4.0
HISTORY_CACHE_SECONDS = 120.0

# Flink snapshot queries (sql.snapshot.mode = now). On a Tableflow-enabled topic, a snapshot query reads the
# history that Tableflow materialized as Iceberg tables, unioned with the newest messages in Kafka.
HISTORY_QUERIES = {
    "cases_by_powertrain": (
        "SELECT powertrain, COUNT(*) AS cases, "
        "CAST(AVG(TIMESTAMPDIFF(SECOND, anomaly_window_start, opened_at)) AS INT) AS avg_seconds_to_case, "
        "SUM(CASE WHEN decided_by = 'AGENT' THEN 1 ELSE 0 END) AS decided_by_agent "
        "FROM quality_cases GROUP BY powertrain"
    ),
    "plans_by_action": (
        "SELECT containment_action, COUNT(*) AS plans, SUM(parts_reserved) AS parts_reserved, "
        "SUM(workshop_slots) AS workshop_slots, SUM(CASE WHEN decided_by = 'AGENT' THEN 1 ELSE 0 END) "
        "AS planned_by_agent FROM containment_actions GROUP BY containment_action"
    ),
    "anomalies_by_cohort": (
        "SELECT cohort_id, COUNT(*) AS minutes_observed, "
        "SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) AS abnormal_minutes, "
        "MAX(fault_count) AS peak_faults_per_minute FROM cohort_health GROUP BY cohort_id"
    ),
}

QUERIES = {
    "cohorts": "SELECT * FROM `fleet_cohorts` ORDER BY as_of DESC LIMIT 200",
    "campaigns": "SELECT * FROM `ota_campaigns` ORDER BY as_of DESC LIMIT 200",
    "inventory": "SELECT * FROM `inventory` ORDER BY updated_at DESC LIMIT 200",
    "suppliers": "SELECT * FROM `suppliers` ORDER BY updated_at DESC LIMIT 50",
    "workshops": "SELECT * FROM `workshop_capacity` ORDER BY as_of DESC LIMIT 50",
    "health": "SELECT * FROM `cohort_health` ORDER BY window_start DESC LIMIT 200",
    "cases": "SELECT * FROM `quality_cases` ORDER BY opened_at DESC LIMIT 200",
    "decisions": "SELECT * FROM `case_decisions` ORDER BY decided_at ASC LIMIT 200",
    "actions": "SELECT * FROM `containment_actions` ORDER BY planned_at DESC LIMIT 200",
    "forecasts": "SELECT * FROM `demand_forecast` ORDER BY window_start DESC LIMIT 200",
    "reorders": "SELECT * FROM `reorder_decisions` ORDER BY decided_at DESC LIMIT 200",
}
INTEGERS = {
    "vehicles_in_field", "wave", "vehicles_targeted", "vehicles_updated", "workshops", "free_slots_next_7_days",
    "on_hand", "lead_time_days", "min_order_qty", "fault_count", "vehicles_reporting", "affected_vehicles",
    "stock_on_hand", "parts_reserved", "workshop_slots", "demand_quantity", "stock_after_reservation",
    "order_quantity", "odometer_km", "quantity", "minutes_observed", "abnormal_minutes", "peak_faults_per_minute",
    "cases", "avg_seconds_to_case", "decided_by_agent", "plans", "planned_by_agent",
}
FLOATS = {"unit_price_eur", "expected_faults", "expected_upper_bound", "forecast_mean", "forecast_lower",
          "forecast_upper"}


def typed(row: dict[str, Any]) -> dict[str, Any]:
    """Lightning returns every value as text. Convert the numeric and boolean columns."""
    out = dict(row)
    for name, value in row.items():
        if value is None:
            continue
        if name in INTEGERS:
            out[name] = kpi.to_int(value)
        elif name in FLOATS:
            try:
                out[name] = round(float(value), 2)
            except ValueError:
                out[name] = None
        elif name == "is_anomaly":
            out[name] = str(value).lower() in ("true", "t", "1")
    return out


class Snapshot:
    """Runs the Lightning queries side by side and caches the results for a few seconds."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}
        self._pool = ThreadPoolExecutor(max_workers=len(QUERIES))
        self.errors: dict[str, str] = {}

    def _run(self, name: str) -> list[dict[str, Any]]:
        try:
            rows = [typed(row) for row in lightning.query(QUERIES[name])]
            self.errors.pop(name, None)
            return rows
        except Exception as exc:  # one failing table must not blank the whole page
            self.errors[name] = str(exc)[:300]
            cached = self._cache.get(name)
            return cached[1] if cached else []

    def get(self, *names: str, fresh: bool = False) -> dict[str, list[dict[str, Any]]]:
        now = time.monotonic()
        with self._lock:
            stale = [n for n in names if fresh or n not in self._cache or now - self._cache[n][0] > CACHE_SECONDS]
        results = dict(zip(stale, self._pool.map(self._run, stale), strict=True))
        with self._lock:
            for name, rows in results.items():
                self._cache[name] = (time.monotonic(), rows)
            return {name: self._cache[name][1] for name in names}


snapshot = Snapshot()
_decided: set[str] = set()
_publisher_lock = threading.Lock()
_publisher: dict[str, Any] = {}

app = FastAPI(title="QEWA · Quality Early Warning & Act API", version="1.0.0")


# ---------------------------------------------------------------------------------------------- read models


def fleet_view(data: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    cohorts = sorted(newest_per_key(data["cohorts"], "cohort_id", "as_of"), key=lambda c: c["cohort_id"])
    campaigns = newest_per_key(data["campaigns"], "campaign_id", "as_of")
    health = sorted(data["health"], key=lambda h: (h["cohort_id"], str(h["window_start"])))
    return {"cohorts": cohorts, "campaigns": campaigns, "health": health}


def case_status(case: dict[str, Any]) -> str:
    decision = case.get("decision")
    if case.get("action"):
        return "CONTAINMENT_PLANNED"
    if not decision:
        return "AWAITING_APPROVAL"
    return "REJECTED" if decision.get("decision") == "REJECTED" else "APPROVED_PLANNING"


def cases_view(data: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    decisions: dict[str, dict[str, Any]] = {}
    for decision in data["decisions"]:  # oldest first: the first decision of a case counts
        decisions.setdefault(decision["case_id"], decision)
    actions = {a["case_id"]: a for a in newest_per_key(data["actions"], "case_id", "planned_at")}
    reorders = {r["case_id"]: r for r in newest_per_key(data["reorders"], "case_id", "decided_at")}
    cohorts = {c["cohort_id"]: c for c in newest_per_key(data["cohorts"], "cohort_id", "as_of")}
    campaigns = {c["cohort_id"]: c for c in newest_per_key(data["campaigns"], "campaign_id", "as_of")}
    merged = []
    for case in newest_per_key(data["cases"], "case_id", "opened_at"):
        row = {
            **case,
            "cohort": cohorts.get(case["cohort_id"]),
            "campaign": campaigns.get(case["cohort_id"]),
            "decision": decisions.get(case["case_id"]),
            "action": actions.get(case["case_id"]),
            "reorder": reorders.get(case["case_id"]),
        }
        row["status"] = case_status(row)
        merged.append(row)
    return sorted(merged, key=lambda c: str(c.get("opened_at")), reverse=True)


def parts_view(data: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    forecasts = newest_per_key(data["forecasts"], "part_id", "window_start")
    return {
        "inventory": sorted(newest_per_key(data["inventory"], "part_id", "updated_at"), key=lambda p: p["part_id"]),
        "suppliers": newest_per_key(data["suppliers"], "part_id", "updated_at"),
        "forecasts": forecasts,
        "forecast_history": sorted(data["forecasts"], key=lambda f: (f["part_id"], str(f["window_start"]))),
        "reorders": data["reorders"],
        "workshops": sorted(newest_per_key(data["workshops"], "market", "as_of"), key=lambda w: w["market"]),
    }


# ---------------------------------------------------------------------------------------------- endpoints


@app.get("/api/status")
def status() -> dict[str, Any]:
    return {"status": "ok", "lightning_errors": snapshot.errors, "time": datetime.now(UTC).isoformat()}


@app.get("/api/overview")
def overview() -> dict[str, Any]:
    data = snapshot.get(*QUERIES)
    cases = cases_view(data)
    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "fleet": fleet_view(data),
        "cases": cases,
        "parts": parts_view(data),
        "kpis": kpi.summary(cases),
        "webhook_url": optional_setting("WEBHOOK_URL"),
        "lightning_errors": snapshot.errors,
    }


@app.get("/api/cases")
def cases() -> list[dict[str, Any]]:
    return cases_view(snapshot.get(*QUERIES))


_history_cache: dict[str, Any] = {}


def run_history_queries() -> dict[str, Any]:
    from qewa.flink_sql import FlinkSession

    session = FlinkSession()

    def run(sql: str) -> list[dict[str, Any]]:
        return [typed(row) for row in session.query(sql, extra_properties={"sql.snapshot.mode": "now"})]

    with ThreadPoolExecutor(max_workers=len(HISTORY_QUERIES)) as pool:
        results = dict(zip(HISTORY_QUERIES, pool.map(run, HISTORY_QUERIES.values()), strict=True))
    return {"generated_at": datetime.now(UTC).isoformat(), "queries": HISTORY_QUERIES, "results": results}


@app.get("/api/history")
def history() -> dict[str, Any]:
    """Historical analytics over the Tableflow tables. Cached, because every call runs Flink statements."""
    cached = _history_cache.get("value")
    if cached and time.monotonic() - _history_cache["at"] < HISTORY_CACHE_SECONDS:
        return cached
    try:
        value = run_history_queries()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Snapshot query failed: {str(exc)[:300]}") from exc
    _history_cache.update(value=value, at=time.monotonic())
    return value


class DecisionRequest(BaseModel):
    decision: Literal["APPROVED", "REJECTED"]
    engineer: str = Field(min_length=2, max_length=80)
    note: str | None = Field(default=None, max_length=500)
    approved_action: Literal["OTA_HOLD", "CHARGE_LIMIT_ADVISORY", "WORKSHOP_CAMPAIGN", "MONITOR"] | None = None


def decision_record(case: dict[str, Any], request: DecisionRequest, data: dict[str, list[dict[str, Any]]],
                    now: datetime) -> dict[str, Any]:
    """The case_decisions row: the decision plus what the engineer saw, as an audit record and guardrail limits."""
    cohort = case.get("cohort") or {}
    part_id = cohort.get("repair_part_id")
    stock = {p["part_id"]: p for p in newest_per_key(data["inventory"], "part_id", "updated_at")}.get(part_id) or {}
    campaign = case.get("campaign") or {}
    return {
        "case_id": case["case_id"],
        "cohort_id": case["cohort_id"],
        "decision": request.decision,
        "approved_action": request.approved_action or case.get("proposed_action") or "MONITOR",
        "engineer": request.engineer.strip(),
        "engineer_note": (request.note or "").strip() or None,
        "ota_campaign_id": campaign.get("campaign_id"),
        "repair_part_id": part_id,
        "stock_on_hand": stock.get("on_hand"),
        "affected_vehicles": case.get("affected_vehicles") or cohort.get("vehicles_in_field"),
        "decided_at": now,
    }


def publish_decision(record: dict[str, Any]) -> None:
    from confluent_kafka import Producer
    from confluent_kafka.schema_registry import SchemaRegistryClient
    from confluent_kafka.schema_registry.avro import AvroSerializer
    from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

    from qewa.config import kafka_config, schema_registry_config

    with _publisher_lock:
        if not _publisher:
            registry = SchemaRegistryClient(schema_registry_config())
            schema = registry.get_latest_version("case_decisions-value").schema.schema_str
            _publisher["producer"] = Producer(kafka_config())
            _publisher["value"] = AvroSerializer(registry, schema, lambda r, _c: r,
                                                 {"auto.register.schemas": False, "use.latest.version": True})
            _publisher["key"] = StringSerializer("utf_8")
        producer = _publisher["producer"]
        value = _publisher["value"](record, SerializationContext("case_decisions", MessageField.VALUE))
        producer.produce("case_decisions", key=_publisher["key"](record["case_id"]), value=value)
        if producer.flush(15) > 0:
            raise HTTPException(status_code=503, detail="Kafka did not confirm the decision. Try again.")


@app.post("/api/cases/{case_id}/decision")
def decide(case_id: str, request: DecisionRequest) -> dict[str, Any]:
    data = snapshot.get(*QUERIES, fresh=True)
    case = next((c for c in cases_view(data) if c["case_id"] == case_id), None)
    if case is None:
        raise HTTPException(status_code=404, detail=f"No quality case {case_id}")
    if case.get("decision") or case_id in _decided:
        raise HTTPException(status_code=409, detail=f"{case_id} already has a decision")
    record = decision_record(case, request, data, datetime.now(UTC))
    publish_decision(record)
    _decided.add(case_id)
    return {"status": "recorded", "decision": {**record, "decided_at": record["decided_at"].isoformat()}}


def main() -> None:
    import uvicorn

    uvicorn.run("qewa.api:app", host="127.0.0.1", port=8000, log_level="warning")


if __name__ == "__main__":
    main()
