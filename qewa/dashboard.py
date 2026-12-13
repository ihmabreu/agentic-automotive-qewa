"""Streamlit UI of QEWA. It reads everything from the QEWA API (qewa/api.py), which reads Lightning Tables.

  uv run qewa-dashboard     # http://localhost:8501 (start `uv run qewa-api` first)
"""

from __future__ import annotations

from typing import Any

import altair as alt
import pandas as pd
import requests
import streamlit as st

from qewa.config import optional_setting

API_URL = optional_setting("QEWA_API_URL", "http://127.0.0.1:8000").rstrip("/")
ACTION_LABELS = {
    "OTA_HOLD": "Pause the over-the-air (OTA) software rollout",
    "CHARGE_LIMIT_ADVISORY": "Charging-limit advisory to owners + reserve battery modules",
    "WORKSHOP_CAMPAIGN": "Workshop campaign + reserve spare parts",
    "MONITOR": "Monitor only",
}
STATUS_LABELS = {
    "AWAITING_APPROVAL": "🟠 Awaiting engineer approval",
    "APPROVED_PLANNING": "🔵 Approved, containment agent planning",
    "CONTAINMENT_PLANNED": "🟢 Containment planned and sent downstream",
    "REJECTED": "⚪ Rejected by engineer",
}
SEVERITY_ICONS = {"CRITICAL": "🔴", "HIGH": "🟠", "MEDIUM": "🟡", "LOW": "🟢"}
POWERTRAINS = {"BEV": "battery electric", "PHEV": "plug-in hybrid", "HEV": "full hybrid", "ICE": "combustion engine"}

st.set_page_config(page_title="QEWA · Quality Early Warning & Act", page_icon="🚗", layout="wide")


def fetch_overview() -> dict[str, Any] | None:
    try:
        response = requests.get(f"{API_URL}/api/overview", timeout=30)
        response.raise_for_status()
        return response.json()
    except requests.RequestException as exc:
        st.error(f"The QEWA API at {API_URL} is not reachable: {exc}. Start it with `uv run qewa-api`.")
        return None


def euro(value: float | None) -> str:
    return "not set" if value is None else f"€{value:,.0f}"


def minutes(value: float | None) -> str:
    return "–" if value is None else f"{value:.1f} min"


def header(kpis: dict[str, Any]) -> None:
    st.title("🚗 QEWA · Quality Early Warning & Act")
    st.caption(
        "Connected-vehicle fault codes → Flink anomaly detection → Streaming Agents with live context from "
        "Lightning Tables → engineer approval → containment. Synthetic fleet, all data invented."
    )
    cols = st.columns(5)
    cols[0].metric("Quality cases opened", kpis["cases_opened"], f"{kpis['cases_contained']} contained")
    cols[1].metric("Avg. time to open a case", minutes(kpis["average_detection_minutes"]),
                   help="From the first abnormal minute of a cohort to the quality case with a proposal.")
    cols[2].metric("Avg. time to containment plan", minutes(kpis["average_containment_minutes"]),
                   help="From the first abnormal minute to the containment plan, including engineer approval.")
    cols[3].metric("Vehicles protected", f"{kpis['vehicles_protected']:,}",
                   help="OTA hold: vehicles that did not get the faulty update. "
                        "Advisory or campaign: vehicles in scope.")
    cols[4].metric("Illustrative cost avoided", euro(kpis["avoided_cost_eur"]),
                   help="Assumptions from KPI_* in .env (see Business impact). Not a measured saving.")


def fleet_tab(fleet: dict[str, Any]) -> None:
    health = pd.DataFrame(fleet["health"])
    if health.empty:
        st.info("No fleet health yet. Start the simulator: `uv run qewa-simulator`.")
        return
    health["window_start"] = pd.to_datetime(health["window_start"], utc=True, format="mixed")
    base = alt.Chart(health).encode(
        x=alt.X("window_start:T", title="Minute (UTC)"),
        y=alt.Y("fault_count:Q", title="Fault codes per minute"),
        color=alt.Color("cohort_id:N", title="Cohort"),
    )
    lines = base.mark_line(point=False)
    bounds = alt.Chart(health).mark_line(strokeDash=[4, 4], opacity=0.35).encode(
        x="window_start:T", y="expected_upper_bound:Q", color="cohort_id:N")
    anomalies = base.transform_filter(alt.datum.is_anomaly).mark_point(size=160, shape="diamond", filled=True,
                                                                       color="red")
    st.altair_chart((lines + bounds + anomalies).properties(height=360), width="stretch")
    st.caption("Dashed: upper bound that ML_DETECT_ANOMALIES expects for each cohort. Red diamond: anomaly.")
    cohorts = pd.DataFrame(fleet["cohorts"])
    if not cohorts.empty:
        cohorts["powertrain"] = cohorts["powertrain"].map(lambda p: f"{p} ({POWERTRAINS.get(p, p)})")
        st.dataframe(cohorts[["cohort_id", "powertrain", "vehicle_model", "component", "cohort_attribute",
                              "vehicles_in_field", "markets", "repair_part_id"]], hide_index=True,
                     width="stretch")
    campaigns = pd.DataFrame(fleet["campaigns"])
    if not campaigns.empty:
        st.subheader("Over-the-air (OTA) software campaigns")
        st.dataframe(campaigns[["campaign_id", "cohort_id", "software_version", "wave", "campaign_status",
                                "vehicles_updated", "vehicles_targeted", "as_of"]], hide_index=True,
                     width="stretch")


def decision_form(case: dict[str, Any]) -> None:
    proposed = case.get("proposed_action") or "MONITOR"
    with st.form(f"decision-{case['case_id']}", clear_on_submit=False):
        cols = st.columns([2, 3, 3])
        engineer = cols[0].text_input("Quality engineer", value=st.session_state.get("engineer", "Quality engineer"))
        options = list(ACTION_LABELS)
        action = cols[1].selectbox("Containment action", options, index=options.index(proposed),
                                   format_func=lambda a: ACTION_LABELS[a] + (" (proposed)" if a == proposed else ""))
        note = cols[2].text_input("Note (optional)")
        approve, reject = st.columns(2)
        approved = approve.form_submit_button("✅ Approve", type="primary", width="stretch")
        rejected = reject.form_submit_button("✖ Reject", width="stretch")
    if approved or rejected:
        st.session_state["engineer"] = engineer
        body = {"decision": "APPROVED" if approved else "REJECTED", "engineer": engineer, "note": note or None,
                "approved_action": action}
        response = requests.post(f"{API_URL}/api/cases/{case['case_id']}/decision", json=body, timeout=30)
        if response.ok:
            st.success(f"Decision recorded for {case['case_id']}. The containment agent takes over.")
        else:
            st.error(f"{response.status_code}: {response.json().get('detail', response.text)}")


def cases_tab(cases: list[dict[str, Any]]) -> None:
    if not cases:
        st.info("No quality cases yet. The quality investigator agent opens one when a cohort shows an anomaly.")
        return
    for case in cases:
        icon = SEVERITY_ICONS.get(case.get("severity"), "⚪")
        cohort = case.get("cohort") or {}
        title = (f"{icon} {case['case_id']} · {case.get('severity')} · "
                 f"{cohort.get('vehicle_model', '')} {cohort.get('component', '')} · {STATUS_LABELS[case['status']]}")
        with st.expander(title, expanded=case["status"] in ("AWAITING_APPROVAL", "APPROVED_PLANNING")):
            left, right = st.columns([3, 2])
            left.markdown(f"**Suspected root cause:** {case.get('suspected_root_cause')}")
            left.markdown(f"**Proposed containment:** {ACTION_LABELS.get(case.get('proposed_action'), '–')}")
            left.markdown(f"**Agent rationale:** {case.get('rationale')}")
            decided_by = ('🤖 quality investigator agent' if case.get('decided_by') == 'AGENT'
                          else '⚙️ deterministic rule (fallback)')
            right.markdown(
                f"**Cohort:** {cohort.get('cohort_attribute', case['cohort_id'])}  \n"
                f"**Powertrain:** {case.get('powertrain')} ({POWERTRAINS.get(case.get('powertrain'), '')})  \n"
                f"**Faults in the abnormal minute:** {case.get('fault_count')} "
                f"(expected at most {case.get('expected_upper_bound')})  \n"
                f"**Vehicles affected:** {case.get('affected_vehicles') or '–'}  \n"
                f"**Decided by:** {decided_by}  \n"
                f"**Opened:** {case.get('opened_at')}"
            )
            decision = case.get("decision")
            if decision:
                st.markdown(f"**Engineer decision:** {decision['decision']} by {decision['engineer']} at "
                            f"{decision['decided_at']}" + (f" · note: {decision['engineer_note']}"
                                                           if decision.get('engineer_note') else ""))
            elif case["status"] == "AWAITING_APPROVAL":
                decision_form(case)
            action = case.get("action")
            if action:
                st.success(f"**Containment plan:** {ACTION_LABELS.get(action['containment_action'])} · "
                           f"parts reserved: {action.get('parts_reserved')} · workshop slots: "
                           f"{action.get('workshop_slots')} · markets: {action.get('workshop_markets') or '–'}  \n"
                           f"**Message to owners:** {action.get('owner_message')}")
            with st.popover("Raw agent answer (audit)"):
                st.code(case.get("agent_response") or "(none)", language="text")


def containment_tab(cases: list[dict[str, Any]], webhook_url: str) -> None:
    actions = [dict(c["action"], severity=c.get("severity")) for c in cases if c.get("action")]
    if webhook_url:
        st.markdown(f"Every plan is also pushed by the **HTTP Sink V2** connector to the downstream webhook: "
                    f"[{webhook_url}]({webhook_url.replace('webhook.site/', 'webhook.site/#!/view/')})")
    if not actions:
        st.info("No containment plans yet. Approve a quality case first.")
        return
    frame = pd.DataFrame(actions)
    frame["containment_action"] = frame["containment_action"].map(lambda a: ACTION_LABELS.get(a, a))
    st.dataframe(frame[["case_id", "containment_action", "ota_campaign_id", "repair_part_id", "parts_reserved",
                        "stock_on_hand", "workshop_markets", "workshop_slots", "owner_message", "rationale",
                        "decided_by", "approved_by", "planned_at"]], hide_index=True, width="stretch")


def parts_tab(parts: dict[str, Any]) -> None:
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
        st.caption("Line: ARIMA forecast. Dots: actual demand, including reservations of quality cases.")
    reorders = pd.DataFrame(parts["reorders"])
    st.subheader("Reorder recommendations (parts reorder agent, from PartsCast)")
    if reorders.empty:
        st.info("No reorder recommendations yet. A containment plan that reserves parts triggers one.")
    else:
        st.dataframe(reorders[["case_id", "part_id", "parts_reserved", "stock_after_reservation", "decision",
                               "order_quantity", "rationale", "decided_by", "decided_at"]],
                     hide_index=True, width="stretch")
    st.subheader("Workshop capacity")
    st.dataframe(pd.DataFrame(parts["workshops"]), hide_index=True, width="stretch")


def impact_tab(kpis: dict[str, Any]) -> None:
    st.markdown(
        "**How to read this.** Without streaming detection, a field issue is usually confirmed from warranty "
        "claims after days or weeks. QEWA opens a case minutes after the first abnormal minute. The euro values "
        "below are **illustrative**: they multiply the vehicles protected by the assumptions in `.env`."
    )
    cols = st.columns(3)
    cols[0].metric("Detection days saved (vs. baseline)", "–" if kpis["detection_days_saved"] is None
                   else f"{kpis['detection_days_saved']} days")
    cols[1].metric("Field failures avoided (illustrative)", kpis["avoided_failures"])
    cols[2].metric("Cost avoided (illustrative)", euro(kpis["avoided_cost_eur"]))
    assumptions = pd.DataFrame([{"setting": k, "value": v["value"] if v["value"] is not None else "not set",
                                 "meaning": v["meaning"]} for k, v in kpis["assumptions"].items()])
    st.dataframe(assumptions, hide_index=True, width="stretch")
    per_case = pd.DataFrame(kpis["per_case"])
    if not per_case.empty:
        st.dataframe(per_case, hide_index=True, width="stretch")


def history_tab() -> None:
    st.markdown(
        "Tableflow writes `quality_cases`, `containment_actions`, and `cohort_health` as Apache Iceberg tables in "
        "Confluent Managed Storage. These Flink **snapshot queries** read that history, unioned with the newest "
        "Kafka messages. They run on demand, because every run is a Flink statement."
    )
    if st.button("Run the history queries", key="run-history"):
        with st.spinner("Running Flink snapshot queries..."):
            try:
                response = requests.get(f"{API_URL}/api/history", timeout=240)
                response.raise_for_status()
                st.session_state["history"] = response.json()
            except requests.RequestException as exc:
                st.error(f"History query failed: {exc}")
    history = st.session_state.get("history")
    if not history:
        return
    titles = {"cases_by_powertrain": "Quality cases by powertrain",
              "plans_by_action": "Containment plans by action",
              "anomalies_by_cohort": "Abnormal minutes by cohort"}
    for name, rows in history["results"].items():
        st.subheader(titles.get(name, name))
        st.dataframe(pd.DataFrame(rows), hide_index=True, width="stretch")
        with st.expander("Flink SQL"):
            st.code(history["queries"][name], language="sql")
    st.caption(f"Snapshot taken {history['generated_at']}")


@st.fragment(run_every="5s")
def live_view() -> None:
    data = fetch_overview()
    if data is None:
        return
    header(data["kpis"])
    if data.get("lightning_errors"):
        st.warning(f"Some Lightning queries failed: {data['lightning_errors']}")
    tabs = st.tabs(["Fleet health", "Quality cases", "Containment", "Spare parts", "Business impact",
                    "History (Tableflow)"])
    with tabs[0]:
        fleet_tab(data["fleet"])
    with tabs[1]:
        cases_tab(data["cases"])
    with tabs[2]:
        containment_tab(data["cases"], data.get("webhook_url", ""))
    with tabs[3]:
        parts_tab(data["parts"])
    with tabs[4]:
        impact_tab(data["kpis"])
    with tabs[5]:
        history_tab()
    st.caption(f"Updated {data['generated_at']} · reads Lightning Tables through {API_URL}")


live_view()
