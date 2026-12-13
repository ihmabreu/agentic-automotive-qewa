"""FastAPI backend of QEWA: reads the current state through Lightning Tables and records the decisions of signed-in
quality engineers (the human in the loop) in the case_decisions topic.

  uv run qewa-api          # http://127.0.0.1:8000, OpenAPI docs at /docs

Engineers sign in with a bearer token (QEWA_ENGINEERS in .env, written by the deploy). A CRITICAL case needs the
second opinion of the review agents and then two different engineers (four-eyes): the first approval is recorded as
FIRST_APPROVAL, the second as APPROVED. The decision rows are the audit trail.
"""

from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field

from qewa import kpi, lightning
from qewa.config import optional_setting
from qewa.lightning import newest_per_key, quote

ACTIONS = ("OTA_HOLD", "CHARGE_LIMIT_ADVISORY", "WORKSHOP_CAMPAIGN", "MONITOR")
SEVERITY_ORDER = {"LOW": 0, "MEDIUM": 1, "HIGH": 2, "CRITICAL": 3}
STAGE_ORDER = ["AWAITING_REVIEW", "AWAITING_APPROVAL", "AWAITING_SECOND_APPROVAL", "REJECTED", "APPROVED_PLANNING",
               "CONTAINMENT_PLANNED", "EFFECTIVE", "ESCALATED"]
CACHE_SECONDS = 5.0
HEALTH_MINUTES = 90
HISTORY_CACHE_SECONDS = 120.0

QUERIES = {
    "cohorts": "SELECT * FROM `fleet_cohorts` ORDER BY as_of DESC LIMIT 200",
    "campaigns": "SELECT * FROM `ota_campaigns` ORDER BY as_of DESC LIMIT 100",
    "inventory": "SELECT * FROM `inventory` ORDER BY updated_at DESC LIMIT 200",
    "suppliers": "SELECT * FROM `suppliers` ORDER BY updated_at DESC LIMIT 50",
    "workshops": "SELECT * FROM `workshop_capacity` ORDER BY as_of DESC LIMIT 50",
    "status": "SELECT * FROM `case_status` ORDER BY updated_at DESC LIMIT 200",
    "cases": "SELECT * FROM `quality_cases` ORDER BY opened_at DESC LIMIT 200",
    "reviews": "SELECT * FROM `case_reviews` ORDER BY reviewed_at DESC LIMIT 100",
    "decisions": "SELECT * FROM `case_decisions` ORDER BY decided_at ASC LIMIT 200",
    "actions": "SELECT * FROM `containment_actions` ORDER BY planned_at DESC LIMIT 200",
    "outcomes": "SELECT * FROM `case_outcomes` ORDER BY checked_at DESC LIMIT 200",
    "reports": "SELECT * FROM `supplier_8d_reports` ORDER BY drafted_at DESC LIMIT 50",
    "forecasts": "SELECT * FROM `demand_forecast` ORDER BY window_start DESC LIMIT 200",
    "reorders": "SELECT * FROM `reorder_decisions` ORDER BY decided_at DESC LIMIT 200",
    "agent_health": "SELECT * FROM `agent_health` ORDER BY last_decision_at DESC LIMIT 50",
    "alerts": "SELECT * FROM `agent_alerts` ORDER BY alerted_at DESC LIMIT 50",
}
INTEGERS = {
    "vehicles_in_field", "wave", "vehicles_targeted", "vehicles_updated", "workshops", "free_slots_next_7_days",
    "on_hand", "lead_time_days", "min_order_qty", "fault_count", "vehicles_reporting", "vehicles_online",
    "affected_vehicles", "reviewed_affected_vehicles", "stock_on_hand", "parts_reserved", "workshop_slots",
    "demand_quantity", "stock_after_reservation", "order_quantity", "odometer_km", "quantity", "runs", "fallbacks",
    "iteration", "minutes_observed", "abnormal_minutes", "cases", "plans", "planned_by_agent", "decided_by_agent",
    "avg_seconds_to_case", "faults",
}
FLOATS = {"unit_price_eur", "fault_rate_per_1000", "expected_rate_per_1000", "upper_bound_per_1000", "forecast_mean",
          "forecast_lower", "forecast_upper", "baseline_upper_per_1000", "peak_rate_per_1000", "rate_after_per_1000",
          "reduction_pct", "fallback_pct", "peak_rate"}
HISTORY_QUERIES = {
    "cases_by_powertrain": (
        "SELECT powertrain, COUNT(*) AS cases, "
        "CAST(AVG(TIMESTAMPDIFF(SECOND, episode_start, opened_at)) AS INT) AS avg_seconds_to_case, "
        "SUM(CASE WHEN decided_by = 'AGENT' THEN 1 ELSE 0 END) AS decided_by_agent "
        "FROM quality_cases GROUP BY powertrain"
    ),
    "outcomes_by_action": (
        "SELECT containment_action, outcome, COUNT(*) AS plans, ROUND(AVG(reduction_pct), 1) AS reduction_pct "
        "FROM case_outcomes GROUP BY containment_action, outcome"
    ),
    "anomalies_by_cohort": (
        "SELECT cohort_id, COUNT(*) AS minutes_observed, "
        "SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) AS abnormal_minutes, "
        "ROUND(MAX(fault_rate_per_1000), 2) AS peak_rate FROM cohort_health GROUP BY cohort_id"
    ),
}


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
                out[name] = round(float(value), 3)
            except ValueError:
                out[name] = None
        elif name == "is_anomaly":
            out[name] = str(value).lower() in ("true", "t", "1")
    return out


class Snapshot:
    """Runs Lightning queries side by side and caches the results for a few seconds."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._cache: dict[str, tuple[float, list[dict[str, Any]]]] = {}
        self._pool = ThreadPoolExecutor(max_workers=24)
        self.errors: dict[str, str] = {}

    def _run(self, item: tuple[str, str]) -> list[dict[str, Any]]:
        name, sql = item
        try:
            rows = [typed(row) for row in lightning.query(sql)]
            self.errors.pop(name, None)
            return rows
        except Exception as exc:  # one failing table must not blank the whole page
            self.errors[name] = str(exc)[:300]
            cached = self._cache.get(name)
            return cached[1] if cached else []

    def run(self, queries: dict[str, str], fresh: bool = False) -> dict[str, list[dict[str, Any]]]:
        now = time.monotonic()
        with self._lock:
            stale = {n: q for n, q in queries.items()
                     if fresh or n not in self._cache or now - self._cache[n][0] > CACHE_SECONDS}
        results = dict(zip(stale, self._pool.map(self._run, stale.items()), strict=True))
        with self._lock:
            for name, rows in results.items():
                self._cache[name] = (time.monotonic(), rows)
            return {name: self._cache[name][1] for name in queries}

    def get(self, *names: str, fresh: bool = False) -> dict[str, list[dict[str, Any]]]:
        data = self.run({n: QUERIES[n] for n in names}, fresh=fresh)
        if "cohorts" in names:
            cohort_ids = sorted({c["cohort_id"] for c in data["cohorts"]})
            health = self.run({f"health:{c}": (f"SELECT * FROM `cohort_health` WHERE cohort_id = {quote(c)} "
                                                f"ORDER BY window_start DESC LIMIT {HEALTH_MINUTES}")
                               for c in cohort_ids}, fresh=fresh)
            data["health"] = [row for rows in health.values() for row in rows]
        return data


snapshot = Snapshot()
_decisions_sent: dict[str, list[dict[str, Any]]] = {}
_publisher_lock = threading.Lock()
_publisher: dict[str, Any] = {}

app = FastAPI(title="QEWA · Quality Early Warning & Act API", version="2.0.0")


# ---------------------------------------------------------------------------------------------- identity


def engineers() -> list[dict[str, str]]:
    raw = optional_setting("QEWA_ENGINEERS", "[]")
    try:
        return [e for e in json.loads(raw) if e.get("token") and e.get("name")]
    except ValueError:
        return []


def current_engineer(authorization: str = Header(default="")) -> dict[str, str]:
    token = authorization.removeprefix("Bearer ").strip()
    match = next((e for e in engineers() if token and e["token"] == token), None)
    if match is None:
        raise HTTPException(status_code=401, detail="Sign in with a valid engineer token.")
    return {"id": match["id"], "name": match["name"], "role": match.get("role", "Quality engineer")}


# ---------------------------------------------------------------------------------------------- read models


def fleet_view(data: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    cohorts = sorted(newest_per_key(data["cohorts"], "cohort_id", "as_of"), key=lambda c: c["cohort_id"])
    campaigns = newest_per_key(data["campaigns"], "campaign_id", "as_of")
    # One row per cohort and minute: a reprocessed detection job appends the same minute again.
    minutes = {(h["cohort_id"], str(h["window_start"])): h for h in data["health"]}
    health = sorted(minutes.values(), key=lambda h: (h["cohort_id"], str(h["window_start"])))
    latest = {}
    for row in health:
        latest[row["cohort_id"]] = row
    pulse = []
    for cohort in cohorts:
        last = latest.get(cohort["cohort_id"], {})
        recent = [h for h in health if h["cohort_id"] == cohort["cohort_id"]][-10:]
        pulse.append({
            **cohort,
            "fault_rate_per_1000": last.get("fault_rate_per_1000"),
            "upper_bound_per_1000": last.get("upper_bound_per_1000"),
            "expected_rate_per_1000": last.get("expected_rate_per_1000"),
            "vehicles_online": last.get("vehicles_online"),
            "last_minute": last.get("window_start"),
            "abnormal_recently": any(h.get("is_anomaly") for h in recent),
            "spark": [h.get("fault_rate_per_1000") for h in recent],
        })
    return {"cohorts": cohorts, "campaigns": campaigns, "health": health, "pulse": pulse}


def decisions_by_case(data: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, Any]]]:
    """Decisions from Lightning plus the ones this API just wrote (Lightning shows producer writes within seconds)."""
    merged: dict[str, dict[str, dict[str, Any]]] = {}
    for row in data["decisions"]:
        merged.setdefault(row["case_id"], {})[f"{row['decision']}|{row['engineer_id']}"] = row
    for case_id, rows in _decisions_sent.items():
        for row in rows:
            merged.setdefault(case_id, {}).setdefault(f"{row['decision']}|{row['engineer_id']}", row)
    return {case_id: sorted(rows.values(), key=lambda r: str(r["decided_at"])) for case_id, rows in merged.items()}


def effective_severity(case: dict[str, Any]) -> str:
    review = case.get("review") or {}
    severities = [s for s in (case.get("severity"), review.get("reviewed_severity")) if s in SEVERITY_ORDER]
    return max(severities, key=SEVERITY_ORDER.get) if severities else "HIGH"


def derived_status(case: dict[str, Any]) -> str:
    """The most advanced stage that any source shows: the Flink case_status view, or a fresher decision or plan."""
    stages = [case.get("flink_status") or "AWAITING_APPROVAL"]
    decisions = case.get("decisions") or []
    if any(d["decision"] == "REJECTED" for d in decisions):
        stages.append("REJECTED")
    elif any(d["decision"] == "APPROVED" for d in decisions):
        stages.append("APPROVED_PLANNING")
    elif any(d["decision"] == "FIRST_APPROVAL" for d in decisions):
        stages.append("AWAITING_SECOND_APPROVAL")
    if case.get("action"):
        stages.append("CONTAINMENT_PLANNED")
    if case.get("outcome"):
        stages.append(case["outcome"]["outcome"])
    status = max(stages, key=lambda s: STAGE_ORDER.index(s) if s in STAGE_ORDER else 0)
    # A CRITICAL case waits for the second opinion, also before Flink's case_status shows the case.
    if status == "AWAITING_APPROVAL" and effective_severity(case) == "CRITICAL" and not case.get("review"):
        return "AWAITING_REVIEW"
    return status


def cases_view(data: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    status = {s["case_id"]: s for s in newest_per_key(data["status"], "case_id", "updated_at")}
    reviews = {r["case_id"]: r for r in newest_per_key(data["reviews"], "case_id", "reviewed_at")}
    actions = {a["case_id"]: a for a in newest_per_key(data["actions"], "case_id", "planned_at")}
    outcomes = {o["case_id"]: o for o in newest_per_key(data["outcomes"], "case_id", "checked_at")}
    reorders = {r["case_id"]: r for r in newest_per_key(data["reorders"], "case_id", "decided_at")}
    reports = {r["case_id"]: r for r in newest_per_key(data["reports"], "case_id", "drafted_at")}
    cohorts = {c["cohort_id"]: c for c in newest_per_key(data["cohorts"], "cohort_id", "as_of")}
    campaigns = {c["cohort_id"]: c for c in newest_per_key(data["campaigns"], "campaign_id", "as_of")}
    decisions = decisions_by_case(data)
    merged = []
    for case in newest_per_key(data["cases"], "case_id", "opened_at"):
        case_id = case["case_id"]
        row = {
            **case,
            "flink_status": (status.get(case_id) or {}).get("status"),
            "cohort": cohorts.get(case["cohort_id"]),
            "campaign": campaigns.get(case["cohort_id"]),
            "review": reviews.get(case_id),
            "decisions": decisions.get(case_id, []),
            "action": actions.get(case_id),
            "outcome": outcomes.get(case_id),
            "reorder": reorders.get(case_id),
            "report": reports.get(case_id),
        }
        final = [d for d in row["decisions"] if d["decision"] in ("APPROVED", "REJECTED")]
        row["decision"] = final[0] if final else None
        row["effective_severity"] = effective_severity(row)
        row["needs_two_approvals"] = row["effective_severity"] == "CRITICAL"
        row["status"] = derived_status(row)
        merged.append(row)
    return sorted(merged, key=lambda c: str(c.get("opened_at")), reverse=True)


def parts_view(data: dict[str, list[dict[str, Any]]]) -> dict[str, Any]:
    return {
        "inventory": sorted(newest_per_key(data["inventory"], "part_id", "updated_at"), key=lambda p: p["part_id"]),
        "suppliers": newest_per_key(data["suppliers"], "part_id", "updated_at"),
        "forecasts": newest_per_key(data["forecasts"], "part_id", "window_start"),
        "forecast_history": sorted(data["forecasts"], key=lambda f: (f["part_id"], str(f["window_start"]))),
        "reorders": data["reorders"],
        "workshops": sorted(newest_per_key(data["workshops"], "market", "as_of"), key=lambda w: w["market"]),
    }


def action_items(cases: list[dict[str, Any]], agents: dict[str, Any]) -> list[dict[str, Any]]:
    """What a quality engineer should look at now, most urgent first."""
    items = []
    for case in cases:
        status, severity = case["status"], case["effective_severity"]
        if status in ("AWAITING_APPROVAL", "AWAITING_SECOND_APPROVAL"):
            items.append({"kind": "DECIDE", "case_id": case["case_id"], "severity": severity, "status": status})
        elif status == "AWAITING_REVIEW":
            items.append({"kind": "REVIEW_RUNNING", "case_id": case["case_id"], "severity": severity, "status": status})
        elif status == "ESCALATED":
            items.append({"kind": "ESCALATED", "case_id": case["case_id"], "severity": severity, "status": status})
        reorder = case.get("reorder") or {}
        if reorder.get("decision") == "REORDER":
            items.append({"kind": "REORDER", "case_id": case["case_id"], "severity": "MEDIUM",
                          "part_id": reorder.get("part_id"), "order_quantity": reorder.get("order_quantity")})
        report = case.get("report") or {}
        if report.get("report_title"):
            items.append({"kind": "SUPPLIER_8D", "case_id": case["case_id"], "severity": "MEDIUM",
                          "detail": report["report_title"]})
    for alert in agents["alerts"][:10]:
        items.append({"kind": "AGENT_FALLBACK", "case_id": alert["case_id"], "severity": "MEDIUM",
                      "agent_name": alert["agent_name"], "detail": alert.get("detail")})
    rank = {"DECIDE": 0, "ESCALATED": 1, "REVIEW_RUNNING": 2, "REORDER": 3, "SUPPLIER_8D": 4, "AGENT_FALLBACK": 5}
    return sorted(items, key=lambda i: (rank[i["kind"]], -SEVERITY_ORDER.get(i["severity"], 0)))


# ---------------------------------------------------------------------------------------------- endpoints


@app.get("/api/status")
def status() -> dict[str, Any]:
    return {"status": "ok", "lightning_errors": snapshot.errors, "time": datetime.now(UTC).isoformat()}


@app.get("/api/engineers")
def list_engineers() -> list[dict[str, str]]:
    return [{"id": e["id"], "name": e["name"], "role": e.get("role", "")} for e in engineers()]


@app.get("/api/me")
def me(engineer: Annotated[dict[str, str], Depends(current_engineer)]) -> dict[str, str]:
    return engineer


@app.get("/api/overview")
def overview() -> dict[str, Any]:
    data = snapshot.get(*QUERIES)
    cases = cases_view(data)
    agents = {"health": newest_per_key(data["agent_health"], "agent_name", "last_decision_at"),
              "alerts": data["alerts"]}
    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "fleet": fleet_view(data),
        "cases": cases,
        "parts": parts_view(data),
        "agents": agents,
        "action_items": action_items(cases, agents),
        "kpis": kpi.summary(cases),
        "webhook_url": optional_setting("WEBHOOK_URL"),
        "lightning_errors": snapshot.errors,
    }


@app.get("/api/cases/{case_id}/trace")
def trace(case_id: str) -> list[dict[str, Any]]:
    """Agent runtime log of every agent run for a case (from the agent_trace_log system table)."""
    prefixes = ("", "REVIEW-", "CRITIC-", "FINAL-", "PLAN-", "REORDER-", "8D-")
    queries = {p or "TRIAGE": f"SELECT * FROM `agent_trace_log` WHERE request_id = {quote(p + case_id)} LIMIT 100"
               for p in prefixes}
    rows = snapshot.run(queries, fresh=True)
    out = []
    for step, entries in rows.items():
        for entry in entries:
            out.append({**entry, "step": step, "data": str(entry.get("data", ""))[:2000]})
    return sorted(out, key=lambda r: (prefixes.index(r["step"]) if r["step"] in prefixes else 0,
                                      r.get("iteration") or 0))


class DecisionRequest(BaseModel):
    decision: Literal["APPROVED", "REJECTED"]
    note: str | None = Field(default=None, max_length=500)
    approved_action: Literal["OTA_HOLD", "CHARGE_LIMIT_ADVISORY", "WORKSHOP_CAMPAIGN", "MONITOR"] | None = None


def peak_rate(case: dict[str, Any], health: list[dict[str, Any]]) -> float | None:
    """The highest fault rate of the cohort since the episode started: what the engineers saw when they decided."""
    start = kpi.parse_time(case.get("episode_start"))
    rates = [h["fault_rate_per_1000"] for h in health
             if h["cohort_id"] == case["cohort_id"] and h.get("fault_rate_per_1000") is not None
             and (start is None or (kpi.parse_time(h.get("window_start")) or start) >= start)]
    return max([*rates, case.get("fault_rate_per_1000") or 0.0]) or None


def decision_record(case: dict[str, Any], request: DecisionRequest, engineer: dict[str, str], decision: str,
                    approvers: str | None, action: str | None, data: dict[str, list[dict[str, Any]]],
                    now: datetime) -> dict[str, Any]:
    """The case_decisions row: the decision plus what the engineers saw, as an audit record and guardrail limits."""
    cohort = case.get("cohort") or {}
    part_id = cohort.get("repair_part_id")
    stock = {p["part_id"]: p for p in newest_per_key(data["inventory"], "part_id", "updated_at")}.get(part_id) or {}
    campaign = case.get("campaign") or {}
    review = case.get("review") or {}
    proposed = review.get("reviewed_action") or case.get("proposed_action") or "MONITOR"
    return {
        "case_id": case["case_id"],
        "cohort_id": case["cohort_id"],
        "severity": case["effective_severity"],
        "decision": decision,
        "approved_action": action or request.approved_action or proposed,
        "engineer": engineer["name"],
        "engineer_id": engineer["id"],
        "approvers": approvers,
        "engineer_note": (request.note or "").strip() or None,
        "ota_campaign_id": campaign.get("campaign_id"),
        "repair_part_id": part_id,
        "stock_on_hand": stock.get("on_hand"),
        "affected_vehicles": review.get("reviewed_affected_vehicles") or case.get("affected_vehicles")
        or cohort.get("vehicles_in_field"),
        "baseline_upper_per_1000": case.get("upper_bound_per_1000"),
        "peak_rate_per_1000": peak_rate(case, data.get("health", [])),
        "decided_at": now,
    }


def next_decision(case: dict[str, Any], request: DecisionRequest,
                  engineer: dict[str, str]) -> tuple[str, str | None, str | None]:
    """Apply the four-eyes rule. Returns the decision to record, the approvers, and the action that the second
    approval confirms (None: the action of the request)."""
    decisions = case.get("decisions") or []
    if any(d["decision"] in ("APPROVED", "REJECTED") for d in decisions):
        raise HTTPException(status_code=409, detail=f"{case['case_id']} already has a final decision")
    if request.decision == "REJECTED":
        return "REJECTED", engineer["name"], None
    if not case["needs_two_approvals"]:
        return "APPROVED", engineer["name"], None
    if not case.get("review"):
        raise HTTPException(status_code=409, detail="CRITICAL case: wait for the second opinion of the review agents.")
    first = next((d for d in decisions if d["decision"] == "FIRST_APPROVAL"), None)
    if first is None:
        return "FIRST_APPROVAL", engineer["name"], None
    if first["engineer_id"] == engineer["id"]:
        raise HTTPException(status_code=409, detail="Four-eyes rule: a second, different engineer must approve.")
    if request.approved_action and request.approved_action != first["approved_action"]:
        raise HTTPException(status_code=409, detail=f"The second approval confirms the first one "
                                                    f"({first['approved_action']}). Reject the case to change it.")
    return "APPROVED", f"{first['engineer']} & {engineer['name']}", first["approved_action"]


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
def decide(case_id: str, request: DecisionRequest,
           engineer: Annotated[dict[str, str], Depends(current_engineer)]) -> dict[str, Any]:
    data = snapshot.get(*QUERIES, fresh=True)
    case = next((c for c in cases_view(data) if c["case_id"] == case_id), None)
    if case is None:
        raise HTTPException(status_code=404, detail=f"No quality case {case_id}")
    decision, approvers, action = next_decision(case, request, engineer)
    record = decision_record(case, request, engineer, decision, approvers, action, data, datetime.now(UTC))
    publish_decision(record)
    _decisions_sent.setdefault(case_id, []).append({**record, "decided_at": record["decided_at"].isoformat()})
    return {"status": "recorded", "decision": {**record, "decided_at": record["decided_at"].isoformat()}}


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


def main() -> None:
    import uvicorn

    uvicorn.run("qewa.api:app", host="127.0.0.1", port=8000, log_level="warning")


if __name__ == "__main__":
    main()
