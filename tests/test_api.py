from __future__ import annotations

from fastapi.testclient import TestClient

from qewa import api


def data(decisions: list[dict] | None = None) -> dict[str, list[dict]]:
    return {
        "cohorts": [{"cohort_id": "PHEV-HVB-B2207", "repair_part_id": "hv-battery-module", "vehicles_in_field": 6200,
                     "as_of": "2026-12-13 16:00:00+00"}],
        "campaigns": [],
        "inventory": [
            {"part_id": "hv-battery-module", "on_hand": 60, "updated_at": "2026-12-13 16:00:00+00"},
            {"part_id": "hv-battery-module", "on_hand": 54, "updated_at": "2026-12-13 16:09:00+00"},
        ],
        "suppliers": [], "workshops": [], "health": [], "forecasts": [], "reorders": [], "actions": [],
        "cases": [{"case_id": "QC-PHEV-HVB-B2207", "cohort_id": "PHEV-HVB-B2207", "proposed_action":
                   "CHARGE_LIMIT_ADVISORY", "affected_vehicles": 6200, "opened_at": "2026-12-13 16:08:20+00"}],
        "decisions": decisions or [],
    }


def test_lightning_text_values_become_numbers_and_booleans():
    row = api.typed({"fault_count": "25", "expected_upper_bound": "6.04", "is_anomaly": "TRUE", "market": "PT"})
    assert row == {"fault_count": 25, "expected_upper_bound": 6.04, "is_anomaly": True, "market": "PT"}


def test_the_first_decision_counts_and_sets_the_case_status():
    decisions = [{"case_id": "QC-PHEV-HVB-B2207", "decision": "REJECTED", "decided_at": "2026-12-13 16:09:00+00"},
                 {"case_id": "QC-PHEV-HVB-B2207", "decision": "APPROVED", "decided_at": "2026-12-13 16:10:00+00"}]
    case = api.cases_view(data(decisions))[0]
    assert case["decision"]["decision"] == "REJECTED"
    assert case["status"] == "REJECTED"
    assert api.cases_view(data())[0]["status"] == "AWAITING_APPROVAL"


def test_a_decision_records_what_the_engineer_saw(monkeypatch):
    published: list[dict] = []
    monkeypatch.setattr(api.snapshot, "get", lambda *names, fresh=False: data())
    monkeypatch.setattr(api, "publish_decision", published.append)
    monkeypatch.setattr(api, "_decided", set())
    client = TestClient(api.app)

    response = client.post("/api/cases/QC-PHEV-HVB-B2207/decision",
                           json={"decision": "APPROVED", "engineer": "Ana Silva"})
    assert response.status_code == 200
    record = published[0]
    assert record["approved_action"] == "CHARGE_LIMIT_ADVISORY"
    assert (record["repair_part_id"], record["stock_on_hand"], record["affected_vehicles"]) == (
        "hv-battery-module", 54, 6200)

    again = client.post("/api/cases/QC-PHEV-HVB-B2207/decision", json={"decision": "REJECTED", "engineer": "Bob"})
    assert again.status_code == 409
    missing = client.post("/api/cases/QC-NOPE/decision", json={"decision": "APPROVED", "engineer": "Ana"})
    assert missing.status_code == 404


def test_an_action_outside_the_allowlist_is_rejected(monkeypatch):
    monkeypatch.setattr(api.snapshot, "get", lambda *names, fresh=False: data())
    client = TestClient(api.app)
    response = client.post("/api/cases/QC-PHEV-HVB-B2207/decision",
                           json={"decision": "APPROVED", "engineer": "Ana", "approved_action": "RECALL_EVERYTHING"})
    assert response.status_code == 422
