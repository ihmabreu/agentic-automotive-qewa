from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from qewa import api

ENGINEERS = [{"id": "ana", "name": "Ana Ribeiro", "role": "Quality engineer", "token": "token-ana"},
             {"id": "bruno", "name": "Bruno Costa", "role": "Quality engineer", "token": "token-bruno"}]
ANA, BRUNO = {"Authorization": "Bearer token-ana"}, {"Authorization": "Bearer token-bruno"}
PHEV = "QC-PHEV-HVB-B2207-1213-1608"


def data(severity: str = "HIGH", reviewed: bool = False) -> dict[str, list[dict]]:
    rows = {name: [] for name in api.QUERIES}
    rows.update({
        "cohorts": [{"cohort_id": "PHEV-HVB-B2207", "repair_part_id": "hv-battery-module", "vehicles_in_field": 6200,
                     "as_of": "2026-12-13 16:00:00+00"}],
        "inventory": [
            {"part_id": "hv-battery-module", "on_hand": 60, "updated_at": "2026-12-13 16:00:00+00"},
            {"part_id": "hv-battery-module", "on_hand": 54, "updated_at": "2026-12-13 16:09:00+00"},
        ],
        "health": [
            {"cohort_id": "PHEV-HVB-B2207", "window_start": "2026-12-13 16:05:00+00", "fault_rate_per_1000": 25.0},
            {"cohort_id": "PHEV-HVB-B2207", "window_start": "2026-12-13 16:08:00+00", "fault_rate_per_1000": 20.0},
            {"cohort_id": "PHEV-HVB-B2207", "window_start": "2026-12-13 16:09:00+00", "fault_rate_per_1000": 14.2},
        ],
        "cases": [{"case_id": PHEV, "cohort_id": "PHEV-HVB-B2207", "severity": severity,
                   "proposed_action": "CHARGE_LIMIT_ADVISORY", "affected_vehicles": 6200,
                   "fault_rate_per_1000": 10.1, "upper_bound_per_1000": 7.9,
                   "episode_start": "2026-12-13 16:07:00+00", "opened_at": "2026-12-13 16:08:20+00"}],
    })
    if reviewed:
        rows["reviews"] = [{"case_id": PHEV, "reviewed_severity": "CRITICAL",
                            "reviewed_action": "CHARGE_LIMIT_ADVISORY", "reviewed_affected_vehicles": 6100,
                            "reviewed_at": "2026-12-13 16:10:00+00"}]
    return rows


@pytest.fixture
def client(monkeypatch):
    published: list[dict] = []
    monkeypatch.setattr(api, "engineers", lambda: ENGINEERS)
    monkeypatch.setattr(api, "publish_decision", published.append)
    monkeypatch.setattr(api, "_decisions_sent", {})
    test_client = TestClient(api.app)
    test_client.published = published
    return test_client


def use(monkeypatch, rows: dict[str, list[dict]]) -> None:
    monkeypatch.setattr(api.snapshot, "get", lambda *names, fresh=False: rows)


def test_lightning_text_values_become_numbers_and_booleans():
    row = api.typed({"fault_count": "25", "fault_rate_per_1000": "6.04", "is_anomaly": "TRUE", "market": "PT"})
    assert row == {"fault_count": 25, "fault_rate_per_1000": 6.04, "is_anomaly": True, "market": "PT"}


def test_deciding_needs_a_valid_engineer_token(client, monkeypatch):
    use(monkeypatch, data())
    assert client.get("/api/me").status_code == 401
    assert client.get("/api/me", headers={"Authorization": "Bearer guess"}).status_code == 401
    assert client.get("/api/me", headers=ANA).json()["name"] == "Ana Ribeiro"
    assert client.post(f"/api/cases/{PHEV}/decision", json={"decision": "APPROVED"}).status_code == 401
    assert client.published == []


def test_a_decision_records_the_engineer_and_what_they_saw(client, monkeypatch):
    use(monkeypatch, data())
    response = client.post(f"/api/cases/{PHEV}/decision", json={"decision": "APPROVED", "note": "ok"}, headers=ANA)
    assert response.status_code == 200
    record = client.published[0]
    assert (record["decision"], record["engineer"], record["engineer_id"]) == ("APPROVED", "Ana Ribeiro", "ana")
    assert record["approved_action"] == "CHARGE_LIMIT_ADVISORY"
    assert (record["stock_on_hand"], record["affected_vehicles"], record["peak_rate_per_1000"]) == (54, 6200, 20.0)
    assert client.post(f"/api/cases/{PHEV}/decision", json={"decision": "REJECTED"}, headers=BRUNO).status_code == 409
    assert client.post("/api/cases/QC-NOPE/decision", json={"decision": "APPROVED"}, headers=ANA).status_code == 404


def test_a_critical_case_needs_the_review_and_two_different_engineers(client, monkeypatch):
    use(monkeypatch, data(severity="CRITICAL"))
    assert api.cases_view(data(severity="CRITICAL"))[0]["status"] == "AWAITING_REVIEW"
    waiting = client.post(f"/api/cases/{PHEV}/decision", json={"decision": "APPROVED"}, headers=ANA)
    assert waiting.status_code == 409 and "review" in waiting.json()["detail"]

    use(monkeypatch, data(severity="CRITICAL", reviewed=True))
    first = client.post(f"/api/cases/{PHEV}/decision", json={"decision": "APPROVED"}, headers=ANA)
    assert first.json()["decision"]["decision"] == "FIRST_APPROVAL"
    assert api.cases_view(data(severity="CRITICAL", reviewed=True))[0]["status"] == "AWAITING_SECOND_APPROVAL"
    assert client.post(f"/api/cases/{PHEV}/decision", json={"decision": "APPROVED"}, headers=ANA).status_code == 409
    other_action = {"decision": "APPROVED", "approved_action": "MONITOR"}
    assert client.post(f"/api/cases/{PHEV}/decision", json=other_action, headers=BRUNO).status_code == 409

    second = client.post(f"/api/cases/{PHEV}/decision", json={"decision": "APPROVED"}, headers=BRUNO)
    record = second.json()["decision"]
    assert (record["decision"], record["approvers"]) == ("APPROVED", "Ana Ribeiro & Bruno Costa")
    assert record["approved_action"] == "CHARGE_LIMIT_ADVISORY"


def test_an_action_outside_the_allowlist_is_rejected(client, monkeypatch):
    use(monkeypatch, data())
    response = client.post(f"/api/cases/{PHEV}/decision",
                           json={"decision": "APPROVED", "approved_action": "RECALL_EVERYTHING"}, headers=ANA)
    assert response.status_code == 422


def test_the_newest_stage_wins_and_open_cases_are_listed_for_action():
    rows = data()
    rows["status"] = [{"case_id": PHEV, "status": "AWAITING_APPROVAL", "updated_at": "2026-12-13 16:08:20+00"}]
    rows["actions"] = [{"case_id": PHEV, "containment_action": "CHARGE_LIMIT_ADVISORY",
                        "planned_at": "2026-12-13 16:12:00+00"}]
    rows["outcomes"] = [{"case_id": PHEV, "outcome": "ESCALATED", "checked_at": "2026-12-13 16:17:00+00"}]
    case = api.cases_view(rows)[0]
    assert case["status"] == "ESCALATED"
    items = api.action_items([case], {"alerts": []})
    assert [(i["kind"], i["case_id"]) for i in items] == [("ESCALATED", PHEV)]
