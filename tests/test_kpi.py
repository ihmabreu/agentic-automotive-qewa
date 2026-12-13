from __future__ import annotations

from qewa import kpi

VALUES = {
    "KPI_BASELINE_DETECTION_DAYS": 30.0,
    "KPI_FAILURE_RATE_WITHOUT_ACTION_PCT": 2.0,
    "KPI_EUR_PER_WORKSHOP_REPAIR": 400.0,
    "KPI_EUR_PER_ROADSIDE_RECOVERY": 300.0,
    "KPI_EUR_PER_OTA_RECOVERY": 500.0,
    "KPI_EUR_PER_HV_BATTERY_INCIDENT": 15000.0,
}


def ota_case() -> dict:
    return {
        "case_id": "QC-BEV",
        "affected_vehicles": 6700,
        "anomaly_window_start": "2026-12-13 16:03:00.000000+00",
        "opened_at": "2026-12-13 16:04:20.050000+00",
        "decision": {"decided_at": "2026-12-13 16:06:12.988000+00", "affected_vehicles": 6700},
        "action": {"containment_action": "OTA_HOLD", "planned_at": "2026-12-13 16:06:22.118000+00"},
        "campaign": {"vehicles_targeted": 18000, "vehicles_updated": 7300},
    }


def test_ota_hold_protects_the_vehicles_that_did_not_get_the_update():
    impact = kpi.case_impact(ota_case(), VALUES)
    assert impact.vehicles_protected == 10700
    assert impact.avoided_failures == 214.0
    assert impact.avoided_cost_eur == 107000
    assert impact.detection_minutes == 1.3
    assert impact.containment_minutes == 3.4


def test_an_advisory_counts_the_affected_vehicles_and_the_battery_incident_cost():
    case = {"case_id": "QC-PHEV", "affected_vehicles": 6200, "decision": {"affected_vehicles": 6200},
            "action": {"containment_action": "CHARGE_LIMIT_ADVISORY"}}
    impact = kpi.case_impact(case, VALUES)
    assert (impact.vehicles_protected, impact.avoided_failures, impact.avoided_cost_eur) == (6200, 124.0, 1860000)


def test_a_workshop_campaign_avoids_the_breakdown_and_the_unplanned_repair():
    case = {"case_id": "QC-HEV", "decision": {"affected_vehicles": 9800},
            "action": {"containment_action": "WORKSHOP_CAMPAIGN"}}
    impact = kpi.case_impact(case, VALUES)
    assert (impact.vehicles_protected, impact.avoided_failures, impact.avoided_cost_eur) == (9800, 196.0, 137200)


def test_without_assumptions_there_is_no_euro_value():
    empty = dict.fromkeys(VALUES)
    summary = kpi.summary([ota_case()], empty)
    assert summary["avoided_cost_eur"] is None
    assert summary["vehicles_protected"] == 10700
    assert summary["detection_days_saved"] is None


def test_summary_averages_and_days_saved():
    summary = kpi.summary([ota_case(), {"case_id": "QC-open", "anomaly_window_start": "2026-12-13 16:00:00+00",
                                        "opened_at": "2026-12-13 16:02:00+00"}], VALUES)
    assert summary["cases_opened"] == 2 and summary["cases_contained"] == 1
    assert summary["average_detection_minutes"] == 1.6
    assert summary["detection_days_saved"] == 30.0
