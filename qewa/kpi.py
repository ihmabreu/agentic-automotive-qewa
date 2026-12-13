"""Business KPIs of QEWA: detection and containment times, vehicles protected, and illustrative cost avoided.

The euro values come from the KPI_* settings in `.env`. They are illustrative assumptions, not measured savings:
an empty setting means "not set", and the app then shows no euro value for it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from qewa.config import optional_setting

ASSUMPTIONS = {
    "KPI_BASELINE_DETECTION_DAYS": "Days until a field issue is usually confirmed without streaming detection",
    "KPI_FAILURE_RATE_WITHOUT_ACTION_PCT": "Percent of exposed vehicles that fail in the field before that point",
    "KPI_EUR_PER_WORKSHOP_REPAIR": "Cost of one unplanned workshop repair after a breakdown (EUR)",
    "KPI_EUR_PER_ROADSIDE_RECOVERY": "Cost of one roadside breakdown: towing and replacement mobility (EUR)",
    "KPI_EUR_PER_OTA_RECOVERY": "Cost to recover one vehicle after a faulty software update (EUR)",
    "KPI_EUR_PER_HV_BATTERY_INCIDENT": "Cost of one high-voltage battery thermal incident (EUR)",
}


def assumptions() -> dict[str, float | None]:
    values: dict[str, float | None] = {}
    for name in ASSUMPTIONS:
        raw = optional_setting(name).strip()
        try:
            values[name] = float(raw) if raw else None
        except ValueError:
            values[name] = None
    return values


def parse_time(value: Any) -> datetime | None:
    """Parse a Lightning timestamp such as '2026-12-13 16:01:02.332000+00'."""
    if not value:
        return None
    text = str(value).strip().replace("T", " ")
    if text.endswith("+00"):
        text += ":00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)  # TIMESTAMP columns are UTC


def minutes_between(start: Any, end: Any) -> float | None:
    start_time, end_time = parse_time(start), parse_time(end)
    if not start_time or not end_time:
        return None
    return round((end_time - start_time).total_seconds() / 60, 1)


def to_int(value: Any) -> int | None:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return None


@dataclass
class CaseImpact:
    case_id: str
    action: str | None
    outcome: str | None
    detection_minutes: float | None
    approval_minutes: float | None
    containment_minutes: float | None
    vehicles_protected: int | None
    avoided_failures: float | None
    avoided_cost_eur: float | None
    cost_basis: str


def unit_cost(action: str | None, values: dict[str, float | None]) -> tuple[float | None, str]:
    if action == "OTA_HOLD":
        return values["KPI_EUR_PER_OTA_RECOVERY"], "software recovery per vehicle"
    if action == "CHARGE_LIMIT_ADVISORY":
        return values["KPI_EUR_PER_HV_BATTERY_INCIDENT"], "high-voltage battery incident"
    if action == "WORKSHOP_CAMPAIGN":
        roadside, repair = values["KPI_EUR_PER_ROADSIDE_RECOVERY"], values["KPI_EUR_PER_WORKSHOP_REPAIR"]
        if roadside is None or repair is None:
            return None, "roadside breakdown plus unplanned repair"
        return roadside + repair, "roadside breakdown plus unplanned repair"
    return None, "no containment"


def case_impact(case: dict[str, Any], values: dict[str, float | None]) -> CaseImpact:
    """KPIs of one merged case row from the API (case, final decision, plan, outcome, and OTA campaign)."""
    action_row = case.get("action") or {}
    decision = case.get("decision") or {}
    outcome = (case.get("outcome") or {}).get("outcome")
    action = action_row.get("containment_action")
    protected: int | None = None
    if action == "OTA_HOLD":
        campaign = case.get("campaign") or {}
        targeted, updated = to_int(campaign.get("vehicles_targeted")), to_int(campaign.get("vehicles_updated"))
        if targeted is not None and updated is not None:
            protected = max(targeted - updated, 0)
    elif action in ("CHARGE_LIMIT_ADVISORY", "WORKSHOP_CAMPAIGN"):
        protected = to_int(decision.get("affected_vehicles")) or to_int(case.get("affected_vehicles"))
    rate = values["KPI_FAILURE_RATE_WITHOUT_ACTION_PCT"]
    avoided_failures = round(protected * rate / 100, 1) if protected is not None and rate is not None else None
    cost, basis = unit_cost(action, values)
    avoided_cost = round(avoided_failures * cost) if avoided_failures is not None and cost is not None else None
    return CaseImpact(
        case_id=case["case_id"],
        action=action,
        outcome=outcome,
        detection_minutes=minutes_between(case.get("episode_start"), case.get("opened_at")),
        approval_minutes=minutes_between(case.get("opened_at"), decision.get("decided_at")),
        containment_minutes=minutes_between(case.get("episode_start"), action_row.get("planned_at")),
        vehicles_protected=protected,
        avoided_failures=avoided_failures,
        avoided_cost_eur=avoided_cost,
        cost_basis=basis,
    )


def average(values: list[float | None]) -> float | None:
    present = [v for v in values if v is not None]
    return round(sum(present) / len(present), 1) if present else None


def summary(cases: list[dict[str, Any]], values: dict[str, float | None] | None = None) -> dict[str, Any]:
    """Lifecycle KPIs. Only containment that the effectiveness check verified counts as avoided cost; plans that
    are not checked yet count as pending, and escalated plans (the fault rate did not fall) do not count."""
    values = values if values is not None else assumptions()
    impacts = [case_impact(case, values) for case in cases]
    contained = [i for i in impacts if i.action]
    effective = [i for i in contained if i.outcome == "EFFECTIVE"]
    pending = [i for i in contained if i.outcome is None]
    reductions = [(case.get("outcome") or {}).get("reduction_pct") for case in cases
                  if (case.get("outcome") or {}).get("outcome") == "EFFECTIVE"]
    baseline_days = values["KPI_BASELINE_DETECTION_DAYS"]
    average_detection = average([i.detection_minutes for i in impacts])

    def cost(items: list[CaseImpact]) -> float | None:
        costs = [i.avoided_cost_eur for i in items if i.avoided_cost_eur is not None]
        return sum(costs) if costs else None

    return {
        "cases_opened": len(impacts),
        "cases_decided": sum(1 for case in cases if case.get("decision")),
        "cases_rejected": sum(1 for case in cases if (case.get("decision") or {}).get("decision") == "REJECTED"),
        "cases_contained": len(contained),
        "cases_effective": len(effective),
        "cases_escalated": sum(1 for i in contained if i.outcome == "ESCALATED"),
        "average_detection_minutes": average_detection,
        "average_approval_minutes": average([i.approval_minutes for i in impacts]),
        "average_containment_minutes": average([i.containment_minutes for i in contained]),
        "average_reduction_pct": average([float(r) for r in reductions if r is not None]),
        "detection_days_saved": round(baseline_days - average_detection / 1440, 1)
        if baseline_days is not None and average_detection is not None else None,
        "vehicles_protected": sum(i.vehicles_protected or 0 for i in effective + pending),
        "avoided_failures": round(sum(i.avoided_failures or 0 for i in effective), 1),
        "avoided_cost_eur": cost(effective),
        "pending_cost_eur": cost(pending),
        "assumptions": {name: {"value": values.get(name), "meaning": meaning} for name, meaning in ASSUMPTIONS.items()},
        "per_case": [i.__dict__ for i in impacts],
    }
