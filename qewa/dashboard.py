"""Streamlit UI of QEWA: the control room of the quality engineers. It reads everything from the QEWA API
(qewa/api.py), which reads Lightning Tables, and sends decisions with the token of the signed-in engineer.

The home page answers four questions at a glance: what needs a decision now (approve or reject in place), where each
case is in its lifecycle, how each fleet cohort is doing, and whether the agents are healthy. The other tabs drill
down into one case, the fleet, spare parts, the agents, the business impact, and the Tableflow history.

  uv run qewa-dashboard     # http://localhost:8501 (start `uv run qewa-api` first)
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import altair as alt
import pandas as pd
import requests
import streamlit as st

from qewa.config import optional_setting
from qewa.kpi import parse_time

API_URL = optional_setting("QEWA_API_URL", "http://127.0.0.1:8000").rstrip("/")
HOME, CASE, FLEET, PARTS, AGENTS, IMPACT, HISTORY = (
    "🏠 Control room", "🔎 Case details", "📈 Fleet health", "🔩 Spare parts", "🤖 Agents", "💶 Business impact",
    "🗄️ History (Tableflow)",
)
VIEWS = [HOME, CASE, FLEET, PARTS, AGENTS, IMPACT, HISTORY]
ACTION_LABELS = {
    "OTA_HOLD": "Pause the over-the-air (OTA) software rollout",
    "CHARGE_LIMIT_ADVISORY": "Charging-limit advisory to owners + reserve battery modules",
    "WORKSHOP_CAMPAIGN": "Workshop campaign + reserve spare parts",
    "MONITOR": "Monitor only",
}
STAGES = {
    "AWAITING_REVIEW": ("🧐", "Critic review", "The drafter and critic agents review the CRITICAL proposal."),
    "AWAITING_APPROVAL": ("🟠", "Awaiting approval", "An engineer approves or rejects the proposal."),
    "AWAITING_SECOND_APPROVAL": ("👥", "Second approval", "CRITICAL: a second, different engineer must approve."),
    "APPROVED_PLANNING": ("🔵", "Planning", "The containment planner agent plans the approved action."),
    "CONTAINMENT_PLANNED": ("🛠️", "Verifying", "The plan went downstream. The effectiveness check follows."),
    "EFFECTIVE": ("✅", "Effective", "The fault rate fell back to the normal range."),
    "ESCALATED": ("🔺", "Escalated", "The fault rate did not fall. The escalation went downstream."),
    "REJECTED": ("⚪", "Rejected", "An engineer rejected the proposal."),
}
WAITING = ("AWAITING_REVIEW", "AWAITING_APPROVAL", "AWAITING_SECOND_APPROVAL")
ACTIVE = (*WAITING, "APPROVED_PLANNING", "CONTAINMENT_PLANNED", "ESCALATED")
SEVERITY_ORDER = {"LOW": 0, "MEDIUM": 1, "HIGH": 2, "CRITICAL": 3}
SEVERITY_ICONS = {"CRITICAL": "🔴", "HIGH": "🟠", "MEDIUM": "🟡", "LOW": "🟢"}
SEVERITY_COLORS = {"CRITICAL": "red", "HIGH": "orange", "MEDIUM": "yellow", "LOW": "gray"}
POWERTRAINS = {"BEV": "battery electric", "PHEV": "plug-in hybrid", "HEV": "full hybrid", "ICE": "combustion engine"}
AGENT_ROLES = {
    "quality_investigator_agent": "Triage: opens the quality case and proposes a containment.",
    "critical_case_drafter": "Drafts the second opinion on a CRITICAL case, then the final proposal.",
    "critical_case_critic": "Checks the draft against the safety rules (reflection).",
    "containment_planner_agent": "Plans the approved containment.",
    "parts_reorder_agent": "Decides whether the reserved parts need a reorder.",
    "supplier_8d_agent": "Drafts the 8D report for a supplier-lot issue.",
}

st.set_page_config(page_title="QEWA · Quality Early Warning & Act", page_icon="🚗", layout="wide")


# ---------------------------------------------------------------------------------------------- formatting


def euro(value: float | None) -> str:
    return "not set" if value is None else f"€{value:,.0f}"


def verified_euro(kpis: dict[str, Any]) -> str:
    """€0 while nothing is verified yet; "not set" only when the assumptions are missing."""
    if kpis["avoided_cost_eur"] is None and kpis["cases_effective"] == 0:
        return "€0"
    return euro(kpis["avoided_cost_eur"])


def minutes(value: float | None) -> str:
    return "–" if value is None else f"{value:.1f} min"


def number(value: Any, digits: int = 2) -> str:
    return "–" if value is None else f"{value:,.{digits}f}"


def clock(value: Any) -> str:
    moment = parse_time(value)
    return moment.strftime("%H:%M:%S UTC") if moment else "–"


def ago(value: Any) -> str:
    moment = parse_time(value)
    if moment is None:
        return "–"
    seconds = max((datetime.now(UTC) - moment).total_seconds(), 0)
    if seconds < 90:
        return f"{seconds:.0f} s ago"
    if seconds < 5400:
        return f"{seconds / 60:.0f} min ago"
    return f"{seconds / 3600:.1f} h ago"


def shorten(text: Any, limit: int) -> str:
    text = str(text or "").strip()
    return text if len(text) <= limit else text[: limit - 1].rsplit(" ", 1)[0] + " …"


def severity_badge(severity: str | None) -> str:
    severity = severity or "UNKNOWN"
    return f":{SEVERITY_COLORS.get(severity, 'gray')}-badge[{SEVERITY_ICONS.get(severity, '⚪')} {severity}]"


def stage_badge(status: str) -> str:
    icon, label, _ = STAGES.get(status, ("⚪", status, ""))
    return f":blue-badge[{icon} {label}]"


def cohort_line(case: dict[str, Any]) -> str:
    cohort = case.get("cohort") or {}
    parts = [cohort.get("vehicle_model"), cohort.get("component"), cohort.get("cohort_attribute")]
    return " · ".join(str(p) for p in parts if p) or case["cohort_id"]


def decided_by(value: str | None) -> str:
    return {"AGENT": "🤖 agent", "RULE_FALLBACK": "⚙️ rule (agent fallback)"}.get(value or "", value or "–")


def agent_label(name: str | None) -> str:
    return re.sub(r"_v\d+$", "", name or "")


def first_approval(case: dict[str, Any]) -> dict[str, Any] | None:
    return next((d for d in case.get("decisions") or [] if d["decision"] == "FIRST_APPROVAL"), None)


# ---------------------------------------------------------------------------------------------- API and sign-in


def auth_headers() -> dict[str, str]:
    token = st.session_state.get("token")
    return {"Authorization": f"Bearer {token}"} if token else {}


def fetch_overview() -> dict[str, Any] | None:
    try:
        response = requests.get(f"{API_URL}/api/overview", timeout=30)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as exc:
        st.error(f"The QEWA API at {API_URL} is not reachable: {exc}. Start it with `uv run qewa-api`.")
        return None


def error_detail(response: requests.Response) -> str:
    try:
        return str(response.json().get("detail", response.text))
    except ValueError:
        return response.text


def demo_engineers() -> list[dict[str, str]]:
    """The demo engineers and their tokens from .env, only when QEWA_DEMO_SIGN_IN=true (a demo convenience)."""
    if optional_setting("QEWA_DEMO_SIGN_IN", "false").strip().lower() != "true":
        return []
    try:
        return [e for e in json.loads(optional_setting("QEWA_ENGINEERS", "[]")) if e.get("id") and e.get("token")]
    except ValueError:
        return []


def sign_in(token: str) -> None:
    try:
        response = requests.get(f"{API_URL}/api/me", headers={"Authorization": f"Bearer {token}"}, timeout=15)
    except requests.RequestException as exc:
        st.session_state.update(sign_in_error=f"The API is not reachable: {exc}")
        return
    if response.ok:
        st.session_state.update(token=token, engineer=response.json(), sign_in_error=None)
    else:
        st.session_state.update(token=None, engineer=None, sign_in_error="The API did not accept this token.")


def sign_out() -> None:
    st.session_state.update(token=None, engineer=None, demo_choice="", sign_in_error=None)


def on_demo_choice() -> None:
    match = next((e for e in demo_engineers() if e["id"] == st.session_state.get("demo_choice")), None)
    if match:
        sign_in(match["token"])
    else:
        sign_out()


def on_token() -> None:
    token = (st.session_state.get("token_input") or "").strip()
    st.session_state["token_input"] = ""
    if token:
        sign_in(token)


def sidebar() -> None:
    with st.sidebar:
        st.subheader("👷 Quality engineer")
        engineer = st.session_state.get("engineer")
        if engineer:
            st.success(f"Signed in as **{engineer['name']}**  \n{engineer['role']}")
            st.button("Sign out", on_click=sign_out, width="stretch")
        else:
            st.info("Sign in to approve or reject cases. Reading needs no sign-in.")
        demo = demo_engineers()
        if demo:
            names = {e["id"]: e["name"] for e in demo}
            st.selectbox("Sign in as (demo)", ["", *names], key="demo_choice", on_change=on_demo_choice,
                         format_func=lambda i: names.get(i, "–"),
                         help="QEWA_DEMO_SIGN_IN=true in .env: the tokens of the demo engineers come from .env. "
                              "Switch engineers to try the four-eyes rule.")
        st.text_input("Engineer token", type="password", key="token_input", on_change=on_token,
                      help="Your personal token (QEWA_ENGINEERS in .env). Press Enter to sign in.")
        if st.session_state.get("sign_in_error"):
            st.error(st.session_state["sign_in_error"])
        st.divider()
        st.toggle("Auto-refresh", value=True, key="auto_refresh")
        st.slider("Refresh every (seconds)", 5, 60, 10, key="refresh_seconds",
                  disabled=not st.session_state.get("auto_refresh", True))
        st.divider()
        webhook = optional_setting("WEBHOOK_URL")
        if webhook:
            st.markdown(f"📤 [Downstream webhook (HTTP Sink V2)]"
                        f"({webhook.replace('webhook.site/', 'webhook.site/#!/view/')})")
        st.markdown(f"📘 [QEWA API docs]({API_URL}/docs)")
        st.caption("Synthetic fleet. All vehicles, fault codes, and suppliers are invented.")


def flash(message: str, icon: str = "✅") -> None:
    st.session_state.setdefault("flash", []).append((message, icon))


def open_case(case_id: str) -> None:
    """Button callback: show the case in the Case details tab."""
    st.session_state.update(selected_case=case_id, view=CASE, switch_view=True)


def submit(case: dict[str, Any], decision: str, action: str | None, note: str) -> None:
    try:
        response = requests.post(f"{API_URL}/api/cases/{case['case_id']}/decision", headers=auth_headers(),
                                 json={"decision": decision, "approved_action": action, "note": note or None},
                                 timeout=30)
    except requests.RequestException as exc:
        st.error(f"The decision was not sent: {exc}")
        return
    if not response.ok:
        st.error(f"{response.status_code}: {error_detail(response)}")
        return
    messages = {
        "FIRST_APPROVAL": "first approval recorded. A second engineer must approve (four-eyes).",
        "APPROVED": "approved. The containment planner agent takes over.",
        "REJECTED": "rejected. No containment is planned.",
    }
    flash(f"{case['case_id']}: {messages[response.json()['decision']['decision']]}")
    st.rerun(scope="fragment")


# ---------------------------------------------------------------------------------------------- control room


def kpi_strip(kpis: dict[str, Any], cases: list[dict[str, Any]]) -> None:
    waiting = sum(1 for c in cases if c["status"] in ("AWAITING_APPROVAL", "AWAITING_SECOND_APPROVAL"))
    cols = st.columns(6)
    cols[0].metric("Active quality cases", sum(1 for c in cases if c["status"] in ACTIVE),
                   f"{waiting} awaiting a decision", delta_color="inverse" if waiting else "off", border=True)
    cols[1].metric("Avg. time to open a case", minutes(kpis["average_detection_minutes"]), border=True,
                   help="From the first abnormal minute of the episode to the quality case with a proposal.")
    cols[2].metric("Avg. time to containment plan", minutes(kpis["average_containment_minutes"]), border=True,
                   help="From the first abnormal minute to the containment plan, including the engineer approval.")
    escalated = kpis["cases_escalated"]
    cols[3].metric("Containment verified effective", f"{kpis['cases_effective']} of {kpis['cases_contained']}",
                   f"{escalated} escalated", delta_color="inverse" if escalated else "off", border=True,
                   help="The effectiveness check compares the fault rate 4–5 minutes after the plan with the "
                        "normal range of the cohort.")
    cols[4].metric("Vehicles protected", f"{kpis['vehicles_protected']:,}", border=True,
                   help="OTA hold: vehicles that did not get the faulty update. Advisory or campaign: vehicles in "
                        "scope. Escalated plans do not count.")
    pending = kpis.get("pending_cost_eur")
    cols[5].metric("Cost avoided, verified (illustrative)", verified_euro(kpis),
                   f"{euro(pending)} awaiting verification" if pending else None, delta_color="off", border=True,
                   help="Only plans that the effectiveness check verified count. The KPI_* assumptions in .env "
                        "(see Business impact) make it illustrative, not a measured saving.")


def evidence(case: dict[str, Any]) -> None:
    rate, expected = case.get("fault_rate_per_1000"), case.get("expected_rate_per_1000")
    ratio = f"{rate / expected:.1f}× expected" if rate is not None and expected else None
    st.metric("Fault rate per 1,000 vehicles", number(rate), ratio, delta_color="inverse")
    affected = (case.get("review") or {}).get("reviewed_affected_vehicles") or case.get("affected_vehicles")
    st.caption(f"Normal range up to {number(case.get('upper_bound_per_1000'))} · "
               f"{'–' if affected is None else f'{affected:,}'} vehicles in scope · "
               f"proposed by {decided_by(case.get('decided_by'))}")


def decision_controls(case: dict[str, Any], proposed: str) -> None:
    engineer = st.session_state.get("engineer")
    first = first_approval(case)
    key = case["case_id"]
    if case["needs_two_approvals"]:
        st.progress(0.5 if first else 0.0, text=f"Four-eyes approval {1 if first else 0}/2"
                                                 + (f" · first: {first['engineer']}" if first else ""))
    blocked = None
    if engineer is None:
        blocked = "Sign in (sidebar) to decide."
    elif case["status"] == "AWAITING_REVIEW":
        blocked = "Approval opens when the critic review is done."
    approve_blocked = blocked
    if blocked is None and first and first.get("engineer_id") == engineer["id"]:
        approve_blocked = "You gave the first approval. A different engineer must give the second."
    options = list(ACTION_LABELS)
    if first:
        confirmed = first.get("approved_action") or proposed
        st.selectbox("Containment action (from the first approval)", [confirmed], key=f"confirm-{key}",
                     format_func=lambda a: ACTION_LABELS.get(a, a), disabled=True)
        action = None
    else:
        action = st.selectbox("Containment action", options, index=options.index(proposed) if proposed in options
                              else len(options) - 1, key=f"action-{key}", disabled=blocked is not None,
                              format_func=lambda a: ACTION_LABELS[a] + (" (proposed)" if a == proposed else ""))
    note = st.text_input("Note (optional)", key=f"note-{key}", disabled=blocked is not None, max_chars=500)
    label = "✅ Approve"
    if case["needs_two_approvals"]:
        label = "✅ Second approval" if first else "✅ First approval"
    approve, reject = st.columns(2)
    if approve.button(label, key=f"approve-{key}", type="primary", disabled=approve_blocked is not None,
                      width="stretch"):
        submit(case, "APPROVED", action, note)
    if reject.button("✖ Reject", key=f"reject-{key}", disabled=blocked is not None, width="stretch"):
        submit(case, "REJECTED", action, note)
    if approve_blocked:
        st.caption(approve_blocked)


def decision_card(case: dict[str, Any]) -> None:
    review = case.get("review") or {}
    proposed = review.get("reviewed_action") or case.get("proposed_action") or "MONITOR"
    st.markdown(f"**{case['case_id']}** {severity_badge(case['effective_severity'])} {stage_badge(case['status'])}  \n"
                f"{case.get('powertrain')} ({POWERTRAINS.get(case.get('powertrain') or '', '')}) · "
                f"{cohort_line(case)} · opened {ago(case.get('opened_at'))}")
    left, middle, right = st.columns([5, 3, 4], gap="medium")
    with left:
        st.markdown(f"**Proposal:** {ACTION_LABELS.get(proposed, proposed)}")
        root_cause = review.get("reviewed_root_cause") or case.get("suspected_root_cause")
        st.markdown(f"**Suspected root cause:** {root_cause or '–'}")
        st.caption(shorten(review.get("review_rationale") or case.get("rationale"), 420))
        if review:
            st.info(f"**Critic review:** {shorten(review.get('review_changes'), 420)}", icon="🧐")
        elif case["needs_two_approvals"]:
            st.info("The drafter and critic agents are reviewing this CRITICAL case.", icon="🧐")
    with middle:
        evidence(case)
    with right:
        decision_controls(case, proposed)
    st.button("Case details →", key=f"open-{case['case_id']}", on_click=open_case, args=(case["case_id"],),
              type="tertiary")


def decisions_section(cases: list[dict[str, Any]]) -> None:
    waiting = sorted((c for c in cases if c["status"] in WAITING),
                     key=lambda c: (-SEVERITY_ORDER.get(c["effective_severity"], 0), str(c.get("opened_at"))))
    st.subheader(f"🚨 Needs your decision · {len(waiting)}")
    if not waiting:
        st.success("No case waits for a decision. QEWA keeps watching every cohort.")
    for case in waiting:
        with st.container(border=True):
            decision_card(case)


def pipeline_section(cases: list[dict[str, Any]]) -> None:
    st.subheader("🧭 Case pipeline")
    st.caption("Every case from detection to verified containment. Select a case to open its details.")
    cols = st.columns(len(STAGES))
    for col, (stage, (icon, label, meaning)) in zip(cols, STAGES.items(), strict=True):
        in_stage = [c for c in cases if c["status"] == stage]
        with col:
            st.metric(f"{icon} {label}", len(in_stage), help=meaning, border=True)
            for case in in_stage[:5]:
                opened = parse_time(case.get("opened_at"))
                st.button(f"{SEVERITY_ICONS.get(case['effective_severity'], '⚪')} {case['cohort_id']}"
                          f"{opened.strftime(' %H:%M') if opened else ''}", key=f"chip-{case['case_id']}",
                          on_click=open_case, args=(case["case_id"],), type="tertiary",
                          help=f"{case['case_id']} · {cohort_line(case)} · opened {ago(case.get('opened_at'))}")
            if len(in_stage) > 5:
                st.caption(f"+{len(in_stage) - 5} more")


def pulse_tile(tile: dict[str, Any], series: list[float], case: dict[str, Any] | None) -> None:
    rate, expected = tile.get("fault_rate_per_1000"), tile.get("expected_rate_per_1000")
    if case:
        icon, label, _ = STAGES.get(case["status"], ("⚪", case["status"], ""))
        state = f"{icon} {label}"
    elif tile.get("abnormal_recently"):
        state = "🔴 Abnormal"
    else:
        state = "🟢 Normal"
    alarming = case is not None or bool(tile.get("abnormal_recently"))
    st.metric(f"{tile['cohort_id']} · {state}", number(rate),
              f"{rate / expected:.1f}× expected" if rate is not None and expected else None,
              delta_color="inverse" if alarming else "off", chart_data=series or None, chart_type="area",
              border=True,
              help=f"{tile.get('vehicle_model')} · {tile.get('component')} · {tile.get('cohort_attribute')}. "
                   f"{tile.get('vehicles_online') or '–'} vehicles online in the last minute. Normal range up to "
                   f"{number(tile.get('upper_bound_per_1000'))} faults per 1,000 vehicles.")


def fleet_pulse_section(fleet: dict[str, Any], cases: list[dict[str, Any]]) -> None:
    st.subheader("🚗 Fleet pulse")
    st.caption("Faults per 1,000 vehicles online, last 30 minutes. Flink derives each cohort from the vehicle "
               "configuration (software version, battery batch, or supplier lot).")
    if not fleet["pulse"]:
        st.info("No fleet data yet. Start the simulator: `uv run qewa-simulator`.")
        return
    active: dict[str, dict[str, Any]] = {}
    for case in cases:
        if case["status"] in ACTIVE:
            active.setdefault(case["cohort_id"], case)
    series: dict[str, list[float]] = {}
    for row in fleet["health"]:
        if row.get("fault_rate_per_1000") is not None:
            series.setdefault(row["cohort_id"], []).append(row["fault_rate_per_1000"])
    tiles = fleet["pulse"]
    for start in range(0, len(tiles), 4):
        for col, tile in zip(st.columns(4), tiles[start:start + 4], strict=False):
            with col:
                pulse_tile(tile, series.get(tile["cohort_id"], [])[-30:], active.get(tile["cohort_id"]))


def escalation_card(case: dict[str, Any]) -> None:
    outcome, action = case.get("outcome") or {}, case.get("action") or {}
    st.markdown(f"🔺 **{case['case_id']} escalated** · {cohort_line(case)}")
    st.markdown(f"After *{ACTION_LABELS.get(action.get('containment_action'), '–')}*, the fault rate is "
                f"{number(outcome.get('rate_after_per_1000'))} per 1,000 vehicles (peak "
                f"{number(outcome.get('peak_rate_per_1000'))}, normal up to "
                f"{number(outcome.get('baseline_upper_per_1000'))}). The escalation went downstream through the "
                f"HTTP Sink V2 connector.")
    st.caption("Next step: agree on a stronger containment with the responsible team, for example a software "
               "rollback or a workshop campaign.")
    st.button("Case details →", key=f"open-escalated-{case['case_id']}", on_click=open_case,
              args=(case["case_id"],), type="tertiary")


def report_card(case: dict[str, Any]) -> None:
    report = case["report"]
    st.markdown(f"📝 **Supplier 8D draft** · {case['case_id']} · supplier lot {report.get('supplier_lot') or '–'}")
    st.markdown(f"**{report.get('report_title')}**  \n{shorten(report.get('problem_statement'), 300)}")
    st.download_button("⬇ 8D draft (Markdown)", report.get("report_markdown") or "",
                       file_name=f"{case['case_id']}-8D-draft.md", mime="text/markdown",
                       key=f"report-{case['case_id']}", on_click="ignore")
    st.caption("For supplier quality: review the draft with the supplier of this lot before you send it.")


def reorder_card(case: dict[str, Any]) -> None:
    reorder = case["reorder"]
    st.markdown(f"📦 **Reorder recommended** · {reorder.get('order_quantity')} × {reorder.get('part_id')} · "
                f"{case['case_id']}")
    st.caption(f"{shorten(reorder.get('rationale'), 300)} For purchasing: QEWA recommends, it does not order.")


def handoffs_section(cases: list[dict[str, Any]]) -> None:
    escalated = [c for c in cases if c["status"] == "ESCALATED"]
    reports = [c for c in cases if (c.get("report") or {}).get("report_title")]
    reorders = [c for c in cases if (c.get("reorder") or {}).get("decision") == "REORDER"]
    st.subheader(f"📤 Follow-ups and hand-offs · {len(escalated) + len(reports) + len(reorders)}")
    if not (escalated or reports or reorders):
        st.caption("Escalations, supplier 8D drafts, and reorder recommendations appear here.")
    for case in escalated:
        with st.container(border=True):
            escalation_card(case)
    for case in reports:
        with st.container(border=True):
            report_card(case)
    for case in reorders:
        with st.container(border=True):
            reorder_card(case)


def agents_section(agents: dict[str, Any]) -> None:
    st.subheader("🤖 Agent operations")
    health = sorted(agents["health"], key=lambda a: list(AGENT_ROLES).index(agent_label(a["agent_name"]))
                    if agent_label(a["agent_name"]) in AGENT_ROLES else len(AGENT_ROLES))
    if not health:
        st.caption("No agent runs yet.")
    cols = st.columns(3)
    for index, agent in enumerate(health):
        fallbacks = agent.get("fallbacks") or 0
        cols[index % 3].metric(agent_label(agent["agent_name"]).replace("_", " "), f"{agent.get('runs') or 0} runs",
                               f"{fallbacks} fallbacks ({agent.get('fallback_pct') or 0:.0f}%)",
                               delta_color="inverse" if fallbacks else "off", border=True,
                               help=f"{AGENT_ROLES.get(agent_label(agent['agent_name']), '')} Last run "
                                    f"{ago(agent.get('last_decision_at'))}.")
    alerts = agents["alerts"]
    for alert in alerts[:3]:
        st.warning(f"**{agent_label(alert.get('agent_name'))}** fell back to the rule for {alert.get('case_id')} "
                   f"({ago(alert.get('alerted_at'))}): {shorten(alert.get('detail'), 200)}", icon="⚠️")
    if not alerts:
        st.caption("No fallback alerts: every agent answer passed the guardrails.")


def parts_section(parts: dict[str, Any]) -> None:
    st.subheader("🔩 Spare parts")
    st.caption("Stock on hand, demand per day (bars), and the latest reorder recommendation.")
    inventory = parts["inventory"]
    if not inventory:
        st.caption("No spare-part data yet.")
        return
    demand: dict[str, list[float]] = {}
    for row in parts["forecast_history"]:
        if row.get("demand_quantity") is not None:
            demand.setdefault(row["part_id"], []).append(row["demand_quantity"])
    latest_reorder = {r["part_id"]: r for r in sorted(parts["reorders"], key=lambda r: str(r.get("decided_at")))}
    forecasts = {f["part_id"]: f for f in parts["forecasts"]}
    cols = st.columns(2)
    for index, part in enumerate(inventory):
        reorder = latest_reorder.get(part["part_id"]) or {}
        forecast = forecasts.get(part["part_id"]) or {}
        if reorder.get("decision") == "REORDER":
            delta, color = f"reorder {reorder.get('order_quantity')}", "inverse"
        else:
            delta, color = (f"forecast {number(forecast.get('forecast_mean'), 1)}/day" if forecast else None), "off"
        on_hand = part.get("on_hand")
        cols[index % 2].metric(part.get("part_name") or part["part_id"],
                               "–" if on_hand is None else f"{on_hand:,} on hand", delta, delta_color=color,
                               chart_data=demand.get(part["part_id"], [])[-30:] or None, chart_type="bar",
                               border=True, help=f"{part['part_id']} · warehouse {part.get('warehouse_id')}")


def home(data: dict[str, Any]) -> None:
    cases = data["cases"]
    kpi_strip(data["kpis"], cases)
    decisions_section(cases)
    pipeline_section(cases)
    fleet_pulse_section(data["fleet"], cases)
    left, right = st.columns(2, gap="large")
    with left:
        handoffs_section(cases)
        parts_section(data["parts"])
    with right:
        agents_section(data["agents"])


# ---------------------------------------------------------------------------------------------- drill-down tabs


def timeline(case: dict[str, Any]) -> None:
    review, action, outcome = case.get("review") or {}, case.get("action") or {}, case.get("outcome") or {}
    final = case.get("decision") or {}
    steps = [("First abnormal minute", case.get("episode_start")), ("Case opened", case.get("opened_at"))]
    if case["needs_two_approvals"]:
        steps += [("Critic review", review.get("reviewed_at")),
                  ("First approval", (first_approval(case) or {}).get("decided_at"))]
    steps += [((final.get("decision") or "Decision").replace("_", " ").capitalize(), final.get("decided_at")),
              ("Containment planned", action.get("planned_at")), ("Effectiveness check", outcome.get("checked_at"))]
    for col, (label, moment) in zip(st.columns(len(steps)), steps, strict=True):
        col.markdown(f"{'✅' if moment else '⏳'} **{label}**  \n{clock(moment)}")


def triage_section(case: dict[str, Any]) -> None:
    st.markdown("#### 🕵️ Triage · quality investigator agent")
    st.markdown(f"{severity_badge(case.get('severity'))} **Proposal:** "
                f"{ACTION_LABELS.get(case.get('proposed_action'), '–')}")
    st.markdown(f"**Suspected root cause:** {case.get('suspected_root_cause') or '–'}")
    st.markdown(f"**Rationale:** {case.get('rationale') or '–'}")
    st.caption(f"Proposed by {decided_by(case.get('decided_by'))} (status {case.get('agent_status')}) · "
               f"rate {number(case.get('fault_rate_per_1000'))} per 1,000 (expected "
               f"{number(case.get('expected_rate_per_1000'))}, normal up to "
               f"{number(case.get('upper_bound_per_1000'))}) · {case.get('vehicles_online') or '–'} vehicles online")
    with st.expander("Raw agent answer (audit)", key=f"raw-{case['case_id']}"):
        st.code(case.get("agent_response") or "(none)", language="text")
    review = case.get("review")
    if review:
        st.markdown("#### 🧐 Second opinion · drafter and critic agents")
        st.markdown(f"{severity_badge(review.get('reviewed_severity'))} **Final proposal:** "
                    f"{ACTION_LABELS.get(review.get('reviewed_action'), '–')} · "
                    f"{review.get('reviewed_affected_vehicles') or '–'} vehicles")
        st.markdown(f"**{review.get('review_changes')}**")
        st.markdown(f"**Root cause:** {review.get('reviewed_root_cause') or '–'}  \n"
                    f"**Rationale:** {review.get('review_rationale') or '–'}")
        st.caption(f"Reviewed by {decided_by(review.get('decided_by'))} at {clock(review.get('reviewed_at'))}")


def decisions_audit(case: dict[str, Any]) -> None:
    st.markdown("#### 👥 Decisions · audit trail")
    icons = {"FIRST_APPROVAL": "☑️", "APPROVED": "✅", "REJECTED": "✖"}
    for d in case.get("decisions") or []:
        note = f" · “{d['engineer_note']}”" if d.get("engineer_note") else ""
        st.markdown(f"- {icons.get(d['decision'], '•')} **{d['decision'].replace('_', ' ').lower()}** by "
                    f"{d.get('approvers') or d['engineer']} at {clock(d.get('decided_at'))} · "
                    f"{ACTION_LABELS.get(d.get('approved_action'), d.get('approved_action'))}{note}")
    if not case.get("decisions"):
        st.caption("No decision yet." + (" CRITICAL: two different engineers must approve."
                                         if case["needs_two_approvals"] else ""))


def plan_section(case: dict[str, Any]) -> None:
    action, outcome = case.get("action"), case.get("outcome")
    st.markdown("#### 🛠️ Containment plan · containment planner agent")
    if action:
        st.markdown(f"**{ACTION_LABELS.get(action.get('containment_action'), action.get('containment_action'))}**  \n"
                    f"Parts reserved: {action.get('parts_reserved') or 0} × {action.get('repair_part_id') or '–'} "
                    f"(stock {action.get('stock_on_hand') or '–'}) · workshop slots: "
                    f"{action.get('workshop_slots') or 0} in {action.get('workshop_markets') or '–'}")
        st.markdown(f"**Message to owners:** {action.get('owner_message') or '–'}")
        st.caption(f"{action.get('rationale') or ''} · planned by {decided_by(action.get('decided_by'))} at "
                   f"{clock(action.get('planned_at'))} · approved by {action.get('approved_by') or '–'}")
    else:
        st.caption("No plan yet. The containment planner agent plans after the final approval.")
    st.markdown("#### 📏 Effectiveness check")
    if outcome:
        effective = outcome.get("outcome") == "EFFECTIVE"
        (st.success if effective else st.error)(
            f"**{outcome.get('outcome')}** · rate {number(outcome.get('rate_after_per_1000'))} per 1,000 after the "
            f"plan (peak {number(outcome.get('peak_rate_per_1000'))}, normal up to "
            f"{number(outcome.get('baseline_upper_per_1000'))}, {number(outcome.get('reduction_pct'), 0)}% lower)",
            icon="✅" if effective else "🔺")
    else:
        st.caption("Runs 4–5 minutes after the plan: compares the fault rate with the normal range of the cohort.")
    reorder = case.get("reorder")
    if reorder:
        st.markdown("#### 📦 Parts reorder agent")
        st.markdown(f"**{reorder.get('decision')}** · order {reorder.get('order_quantity') or 0} × "
                    f"{reorder.get('part_id')} · stock after the reservation {reorder.get('stock_after_reservation')}")
        st.caption(f"{reorder.get('rationale') or ''} · by {decided_by(reorder.get('decided_by'))}")
    report = case.get("report")
    if report:
        st.markdown("#### 📝 Supplier 8D draft · supplier 8D agent")
        st.markdown(f"**{report.get('report_title')}** · supplier lot {report.get('supplier_lot') or '–'}")
        with st.expander("Read the draft", key=f"read-8d-{case['case_id']}"):
            st.markdown(report.get("report_markdown") or "(empty)")
        st.download_button("⬇ 8D draft (Markdown)", report.get("report_markdown") or "",
                           file_name=f"{case['case_id']}-8D-draft.md", mime="text/markdown",
                           key=f"detail-report-{case['case_id']}", on_click="ignore")


def trace_section(case_id: str) -> None:
    st.markdown("#### 🧾 Agent trace (agent_trace_log)")
    if st.button("Load the agent trace", key=f"trace-button-{case_id}"):
        try:
            response = requests.get(f"{API_URL}/api/cases/{case_id}/trace", timeout=60)
            response.raise_for_status()
            st.session_state[f"trace-{case_id}"] = response.json()
        except requests.RequestException as exc:
            st.error(f"The trace query failed: {exc}")
    trace = st.session_state.get(f"trace-{case_id}")
    if trace is None:
        st.caption("Every agent run of this case: requests, tool calls to Lightning Tables, and answers.")
    elif not trace:
        st.caption("No trace rows yet.")
    else:
        frame = pd.DataFrame(trace)
        st.dataframe(frame[[c for c in ("step", "agent_name", "iteration", "type", "data") if c in frame]],
                     hide_index=True, width="stretch")


def case_view(data: dict[str, Any]) -> None:
    cases = data["cases"]
    if not cases:
        st.info("No quality cases yet. The quality investigator agent opens one when a cohort shows an anomaly.")
        return
    by_id = {c["case_id"]: c for c in cases}
    if st.session_state.get("selected_case") not in by_id:
        st.session_state["selected_case"] = cases[0]["case_id"]
    case_id = st.selectbox("Quality case", list(by_id), key="selected_case",
                           format_func=lambda i: f"{SEVERITY_ICONS.get(by_id[i]['effective_severity'], '⚪')} {i} · "
                                                 f"{STAGES.get(by_id[i]['status'], ('', by_id[i]['status'], ''))[1]}")
    case = by_id[case_id]
    st.markdown(f"### {case_id} {severity_badge(case['effective_severity'])} {stage_badge(case['status'])}")
    st.caption(f"{case.get('powertrain')} ({POWERTRAINS.get(case.get('powertrain') or '', '')}) · "
               f"{cohort_line(case)}")
    timeline(case)
    st.divider()
    left, right = st.columns(2, gap="large")
    with left:
        triage_section(case)
        decisions_audit(case)
        if case["status"] in WAITING:
            with st.container(border=True):
                st.markdown("**Decide**")
                review = case.get("review") or {}
                decision_controls(case, review.get("reviewed_action") or case.get("proposed_action") or "MONITOR")
    with right:
        plan_section(case)
    trace_section(case_id)


def fleet_view(data: dict[str, Any]) -> None:
    fleet = data["fleet"]
    health = pd.DataFrame(fleet["health"])
    if health.empty:
        st.info("No fleet health yet. Start the simulator: `uv run qewa-simulator`.")
        return
    cohorts = sorted(health["cohort_id"].unique())
    chosen = st.multiselect("Cohorts", cohorts, default=cohorts, key="fleet_cohorts")
    health = health[health["cohort_id"].isin(chosen)].copy()
    health["window_start"] = pd.to_datetime(health["window_start"], utc=True, format="mixed")
    base = alt.Chart(health).encode(x=alt.X("window_start:T", title="Minute (UTC)"),
                                    color=alt.Color("cohort_id:N", title="Cohort"))
    lines = base.mark_line().encode(y=alt.Y("fault_rate_per_1000:Q", title="Faults per 1,000 vehicles online"))
    bounds = base.mark_line(strokeDash=[4, 4], opacity=0.4).encode(y="upper_bound_per_1000:Q")
    anomalies = base.transform_filter(alt.datum.is_anomaly).mark_point(
        size=160, shape="diamond", filled=True, color="red").encode(y="fault_rate_per_1000:Q")
    st.altair_chart((lines + bounds + anomalies).properties(height=380), width="stretch")
    st.caption("Dashed: the upper bound that ML_DETECT_ANOMALIES expects for each cohort. Red diamond: an anomaly "
               "that also passed the warm-up and effect-size guardrails.")
    cohort_frame = pd.DataFrame(fleet["cohorts"])
    if not cohort_frame.empty:
        st.subheader("Cohorts")
        st.dataframe(cohort_frame[[c for c in ("cohort_id", "powertrain", "vehicle_model", "component",
                                               "cohort_attribute", "vehicles_in_field", "markets", "repair_part_id")
                                   if c in cohort_frame]], hide_index=True, width="stretch")
    campaigns = pd.DataFrame(fleet["campaigns"])
    if not campaigns.empty:
        st.subheader("Over-the-air (OTA) software campaigns")
        st.dataframe(campaigns[[c for c in ("campaign_id", "cohort_id", "software_version", "wave",
                                            "campaign_status", "vehicles_updated", "vehicles_targeted", "as_of")
                                if c in campaigns]], hide_index=True, width="stretch")


def parts_view(data: dict[str, Any]) -> None:
    parts = data["parts"]
    inventory = pd.DataFrame(parts["inventory"])
    if inventory.empty:
        st.info("No spare-part data yet.")
        return
    suppliers = pd.DataFrame(parts["suppliers"])
    if not suppliers.empty:
        inventory = inventory.merge(suppliers[["part_id", "lead_time_days", "min_order_qty", "unit_price_eur"]],
                                    on="part_id", how="left")
    st.dataframe(inventory[[c for c in ("part_id", "part_name", "on_hand", "lead_time_days", "min_order_qty",
                                        "unit_price_eur", "updated_at") if c in inventory]],
                 hide_index=True, width="stretch")
    history = pd.DataFrame(parts["forecast_history"])
    if not history.empty:
        history["window_start"] = pd.to_datetime(history["window_start"], utc=True, format="mixed")
        chart = alt.Chart(history).encode(x=alt.X("window_start:T", title="Minute (one minute = one day of demand)"),
                                          color=alt.Color("part_id:N", title="Spare part"))
        st.altair_chart((chart.mark_line().encode(y=alt.Y("forecast_mean:Q", title="Demand forecast (ML_FORECAST)"))
                         + chart.mark_circle().encode(y="demand_quantity:Q")).properties(height=280),
                        width="stretch")
        st.caption("Line: ARIMA forecast. Dots: actual demand, including the reservations of quality cases.")
    reorders = pd.DataFrame(parts["reorders"])
    st.subheader("Reorder recommendations (parts reorder agent)")
    if reorders.empty:
        st.info("No reorder recommendations yet. A containment plan that reserves parts triggers one.")
    else:
        st.dataframe(reorders[[c for c in ("case_id", "part_id", "parts_reserved", "stock_after_reservation",
                                           "decision", "order_quantity", "rationale", "decided_by", "decided_at")
                               if c in reorders]], hide_index=True, width="stretch")
    st.subheader("Workshop capacity")
    st.dataframe(pd.DataFrame(parts["workshops"]), hide_index=True, width="stretch")


def agents_view(data: dict[str, Any]) -> None:
    st.markdown(
        "Six Streaming Agents run inside Flink with `AI_RUN_AGENT`. Each one decides which Lightning Tables to "
        "query through the MCP tool, and ends its answer with one JSON line. Flink checks that line against "
        "guardrails and falls back to a deterministic rule when an agent fails or answers outside the rules. "
        "Every run is logged in the `agent_trace_log` system table."
    )
    health = {agent_label(a["agent_name"]): a for a in data["agents"]["health"]}
    rows = [{"agent": name, "role": role, "runs": (health.get(name) or {}).get("runs"),
             "fallbacks": (health.get(name) or {}).get("fallbacks"),
             "fallback %": (health.get(name) or {}).get("fallback_pct"),
             "last run": (health.get(name) or {}).get("last_decision_at")} for name, role in AGENT_ROLES.items()]
    st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
    st.subheader("Fallback alerts (agent_alerts, also sent to the webhook)")
    alerts = pd.DataFrame(data["agents"]["alerts"])
    if alerts.empty:
        st.success("No fallback alerts.")
    else:
        st.dataframe(alerts[[c for c in ("alerted_at", "agent_name", "case_id", "agent_status", "detail")
                             if c in alerts]], hide_index=True, width="stretch")


def impact_view(data: dict[str, Any]) -> None:
    kpis = data["kpis"]
    st.markdown(
        "**How to read this.** Without streaming detection, a field issue is usually confirmed from warranty "
        "claims after days or weeks. QEWA opens a case minutes after the first abnormal minute. Only containment "
        "that the effectiveness check verified counts as avoided cost. The euro values are **illustrative**: they "
        "multiply the vehicles protected by the assumptions in `.env`."
    )
    cols = st.columns(4)
    cols[0].metric("Detection days saved (vs. baseline)",
                   "–" if kpis["detection_days_saved"] is None else f"{kpis['detection_days_saved']} days")
    cols[1].metric("Avg. time to engineer decision", minutes(kpis.get("average_approval_minutes")))
    cols[2].metric("Field failures avoided (verified, illustrative)", kpis["avoided_failures"])
    cols[3].metric("Cost avoided (verified, illustrative)", verified_euro(kpis),
                   f"{euro(kpis.get('pending_cost_eur'))} awaiting verification" if kpis.get("pending_cost_eur")
                   else None, delta_color="off")
    cols = st.columns(4)
    cols[0].metric("Cases opened", kpis["cases_opened"])
    cols[1].metric("Rejected by engineers", kpis.get("cases_rejected", 0))
    cols[2].metric("Verified effective / escalated", f"{kpis['cases_effective']} / {kpis['cases_escalated']}")
    cols[3].metric("Avg. fault-rate reduction (effective)",
                   "–" if kpis.get("average_reduction_pct") is None else f"{kpis['average_reduction_pct']}%")
    st.dataframe(pd.DataFrame([{"setting": k, "value": v["value"] if v["value"] is not None else "not set",
                                "meaning": v["meaning"]} for k, v in kpis["assumptions"].items()]),
                 hide_index=True, width="stretch")
    if kpis["per_case"]:
        st.dataframe(pd.DataFrame(kpis["per_case"]), hide_index=True, width="stretch")


def history_view() -> None:
    st.markdown(
        "Tableflow writes the case, outcome, and health topics as Apache Iceberg tables in Confluent Managed "
        "Storage. These Flink **snapshot queries** read that history, unioned with the newest Kafka messages. They "
        "run on demand, because every run is a Flink statement."
    )
    if st.button("Run the history queries", key="run-history"):
        with st.spinner("Running Flink snapshot queries..."):
            try:
                response = requests.get(f"{API_URL}/api/history", timeout=240)
                response.raise_for_status()
                st.session_state["history"] = response.json()
            except requests.RequestException as exc:
                st.error(f"The history query failed: {exc}")
    history = st.session_state.get("history")
    if not history:
        return
    titles = {"cases_by_powertrain": "Quality cases by powertrain",
              "outcomes_by_action": "Effectiveness of containment, by action",
              "anomalies_by_cohort": "Abnormal minutes by cohort"}
    for name, rows in history["results"].items():
        st.subheader(titles.get(name, name))
        st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
        with st.expander("Flink SQL", key=f"history-sql-{name}"):
            st.code(history["queries"][name], language="sql")
    st.caption(f"Snapshot taken {clock(history['generated_at'])}")


# ---------------------------------------------------------------------------------------------- page


def live(render: Callable[[dict[str, Any]], None]) -> None:
    if st.session_state.pop("switch_view", False):
        st.rerun(scope="app")
    for message, icon in st.session_state.pop("flash", []):
        st.toast(message, icon=icon)
    data = fetch_overview()
    if data is None:
        return
    if data.get("lightning_errors"):
        st.warning(f"Some Lightning queries failed: {data['lightning_errors']}")
    render(data)
    st.caption(f"Updated {clock(data['generated_at'])} · reads Lightning Tables through {API_URL}")


def home_page() -> None:
    live(home)


def case_page() -> None:
    live(case_view)


def fleet_page() -> None:
    live(fleet_view)


def parts_page() -> None:
    live(parts_view)


def agents_page() -> None:
    live(agents_view)


def impact_page() -> None:
    live(impact_view)


PAGES = {HOME: home_page, CASE: case_page, FLEET: fleet_page, PARTS: parts_page, AGENTS: agents_page,
         IMPACT: impact_page, HISTORY: history_view}


def main() -> None:
    sidebar()
    st.title("🚗 QEWA · Quality Early Warning & Act")
    st.caption("Connected-vehicle fault codes → Flink detection per 1,000 vehicles → Streaming Agents with live "
               "context from Lightning Tables → engineer approval (four-eyes for CRITICAL) → containment → "
               "effectiveness check. Synthetic fleet, all data invented.")
    run_every = st.session_state.get("refresh_seconds", 10) if st.session_state.get("auto_refresh", True) else None
    for label, tab in zip(VIEWS, st.tabs(VIEWS, key="view", on_change="rerun"), strict=True):
        if tab.open is False:
            continue
        with tab:
            st.fragment(PAGES[label], run_every=None if label == HISTORY else run_every)()


main()
