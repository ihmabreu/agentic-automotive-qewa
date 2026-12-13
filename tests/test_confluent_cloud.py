from __future__ import annotations

import json

import pytest
import requests

from qewa import confluent_cloud
from qewa.confluent_cloud import ConfluentCloud

ENV = {
    "CC_REGION": "eu-central-1",
    "CONFLUENT_ORG_ID": "org-0000",
    "CONFLUENT_ENVIRONMENT_ID": "env-test",
    "KAFKA_CLUSTER_ID": "lkc-test",
    "FLINK_REST_ENDPOINT": "https://flink.eu-central-1.aws.confluent.cloud/",
    "FLINK_API_KEY": "fake-flink-key",
    "FLINK_API_SECRET": "fake-flink-secret",
}
CREDS = {"TF_VAR_confluent_cloud_api_key": "fake-cloud-key", "TF_VAR_confluent_cloud_api_secret": "fake-cloud-secret"}
SCOPE = {"environment": "env-test", "spec.kafka_cluster": "lkc-test"}
CONNECTIONS = "https://flink.eu-central-1.aws.confluent.cloud/sql/v1/organizations/org-0000/environments/env-test/connections"
MCP_ENDPOINT = "https://mcp.eu-central-1.aws.confluent.cloud/mcp/v1/context-engine/organizations/org-0000"


class FakeApi:
    """Replaces `requests.request`: returns queued responses in order and records every call."""

    def __init__(self) -> None:
        self.responses: list[requests.Response] = []
        self.calls: list[dict] = []

    def reply(self, status: int, payload: object = None, headers: dict[str, str] | None = None) -> None:
        response = requests.Response()
        response.status_code = status
        response._content = b"" if payload is None else json.dumps(payload).encode("utf-8")
        response.encoding = "utf-8"
        response.headers.update(headers or {})
        self.responses.append(response)

    def __call__(self, method: str, url: str, **kwargs) -> requests.Response:
        assert kwargs.get("timeout"), "every request needs a timeout"
        self.calls.append({"method": method, "url": url, **kwargs})
        assert self.responses, f"unexpected request {method} {url}"
        return self.responses.pop(0)


@pytest.fixture
def api(monkeypatch) -> FakeApi:
    fake = FakeApi()
    monkeypatch.setattr(confluent_cloud.requests, "request", fake)
    return fake


def client(**env: str) -> ConfluentCloud:
    return ConfluentCloud(env={**ENV, **env}, creds=CREDS)


def test_enabling_a_lightning_table_twice_reports_already_enabled(api):
    api.reply(202, {"spec": {"topic_name": "inventory"}, "status": {"phase": "PENDING"}})
    api.reply(409, {"errors": [{"status": "409", "code": "resource_already_exists"}]})
    cloud = client()

    assert cloud.enable_rtce_topic("inventory", "Spare-part stock on hand") == "enabled"
    assert cloud.enable_rtce_topic("inventory", "Spare-part stock on hand") == "already enabled"
    call = api.calls[0]
    assert (call["method"], call["url"], call["auth"]) == (
        "POST", "https://api.confluent.cloud/rtce/v1/rtce-topics", ("fake-cloud-key", "fake-cloud-secret"))
    assert call["json"] == {"spec": {
        "cloud": "AWS", "region": "eu-central-1", "topic_name": "inventory", "description": "Spare-part stock on hand",
        "environment": {"id": "env-test"}, "kafka_cluster": {"id": "lkc-test"}}}


def test_rtce_topics_follow_metadata_next_to_the_last_page(api):
    next_page = "https://api.confluent.cloud/rtce/v1/rtce-topics?environment=env-test&page_token=p2"
    api.reply(200, {"data": [{"spec": {"topic_name": "inventory"}, "status": {"phase": "ACTIVE"}}],
                    "metadata": {"next": next_page}})
    api.reply(200, {"data": [{"spec": {"topic_name": "suppliers"}, "status": {"phase": "PROVISIONING"}}],
                    "metadata": {"next": None}})

    assert client().rtce_topics() == {"inventory": "ACTIVE", "suppliers": "PROVISIONING"}
    first, second = api.calls
    assert first["params"] == {**SCOPE, "page_size": 100}
    assert (second["url"], second["params"]) == (next_page, None)


def test_deleting_lightning_tables_reports_each_topic(api):
    api.reply(204)
    api.reply(404, {"errors": [{"status": "404", "title": "Not Found"}]})
    api.reply(403, {"errors": [{"status": "403", "detail": "Forbidden"}]})

    outcomes = client().delete_rtce_topics(["inventory", "suppliers", "fleet_cohorts"])
    assert outcomes == {"inventory": "deleted", "suppliers": "already gone", "fleet_cohorts": "HTTP 403: Forbidden"}
    assert api.calls[0]["url"] == "https://api.confluent.cloud/rtce/v1/rtce-topics/inventory"
    assert api.calls[0]["params"] == SCOPE


def test_tableflow_uses_managed_iceberg_storage_and_is_idempotent(api):
    api.reply(202, {"spec": {"display_name": "quality_cases"}, "status": {"phase": "PENDING"}})
    api.reply(409, {"errors": [{"status": "409"}]})
    cloud = client(TABLEFLOW_API_KEY="fake-tableflow-key", TABLEFLOW_API_SECRET="fake-tableflow-secret")

    assert cloud.enable_tableflow("quality_cases") == "enabled"
    assert cloud.enable_tableflow("quality_cases") == "already enabled"
    call = api.calls[0]
    assert call["url"] == "https://api.confluent.cloud/tableflow/v1/tableflow-topics"
    assert call["auth"] == ("fake-tableflow-key", "fake-tableflow-secret")
    assert call["json"] == {"spec": {
        "display_name": "quality_cases", "table_formats": ["ICEBERG"], "storage": {"kind": "Managed"},
        "environment": {"id": "env-test"}, "kafka_cluster": {"id": "lkc-test"}}}


def test_tableflow_falls_back_to_the_cloud_key_and_explains_a_refusal(api):
    api.reply(200, {"data": [{"spec": {"display_name": "quality_cases"}, "status": {"phase": "RUNNING"}}],
                    "metadata": {}})
    api.reply(204)
    api.reply(401, {"errors": [{"status": "401", "detail": "Unauthorized"}]})

    cloud = client()
    assert cloud.tableflow_topics() == {"quality_cases": "RUNNING"}
    assert api.calls[0]["auth"] == ("fake-cloud-key", "fake-cloud-secret")
    outcomes = cloud.disable_tableflow(["quality_cases", "cohort_health"])
    assert outcomes["quality_cases"] == "disabled"
    assert "TABLEFLOW_API_KEY" in outcomes["cohort_health"]


def test_find_connector_reads_every_page_and_returns_none_when_absent(api):
    sink = {"id": {"id": "lcc-123", "id_type": "ID"},
            "status": {"name": "qewa-containment-webhook", "type": "sink",
                       "connector": {"state": "RUNNING", "worker_id": "w-1"}, "tasks": []}}
    api.reply(200, {"other": {"id": {"id": "lcc-999"}}}, headers={"X-Next-Page-Token": "page-2"})
    api.reply(200, {"qewa-containment-webhook": sink})
    api.reply(200, {})
    cloud = client()

    assert cloud.find_connector("qewa-containment-webhook") == {
        "name": "qewa-containment-webhook", "status": "RUNNING", "id": "lcc-123"}
    assert cloud.find_connector("qewa-containment-webhook") is None
    first, second, _ = api.calls
    assert first["url"] == "https://api.confluent.cloud/connect/v1/environments/env-test/clusters/lkc-test/connectors"
    assert first["params"] == {"expand": "id,status", "page_size": 100}
    assert second["params"]["page_token"] == "page-2"


def test_a_refused_connector_raises_the_api_error_without_its_secret(api):
    api.reply(400, {"error": {"code": 400, "message": "Invalid secret fake-kafka-secret-1234 for kafka.api.secret"}})

    config = {"connector.class": "HttpSinkV2", "kafka.api.secret": "fake-kafka-secret-1234"}
    with pytest.raises(RuntimeError, match="Creating connector scratch failed: HTTP 400: Invalid secret") as error:
        client().create_connector("scratch", config)
    assert "fake-kafka-secret-1234" not in str(error.value)
    assert api.calls[0]["json"]["config"]["name"] == "scratch"


def test_deleting_a_missing_connector_or_connection_is_already_gone(api):
    api.reply(200, {"error": None})
    api.reply(404, {"error": {"code": 404, "message": "resource not found"}})
    api.reply(404, {"errors": [{"status": "404"}]})
    cloud = client()

    assert cloud.delete_connector("scratch") == "deleted"
    assert cloud.delete_connector("scratch") == "already gone"
    assert cloud.delete_flink_connection("scratch") == "already gone"
    assert [call["method"] for call in api.calls] == ["DELETE"] * 3
    assert api.calls[2]["url"] == f"{CONNECTIONS}/scratch"


def test_a_missing_mcp_connection_is_created_with_basic_auth_over_streamable_http(api):
    api.reply(404, {"errors": [{"status": "404"}]})
    api.reply(201, {"name": "scratch-mcp", "status": {"phase": "READY"}})

    assert client().create_or_update_mcp_connection("scratch-mcp", MCP_ENDPOINT, "fake-rtce-key",
                                                    "fake-rtce-secret") == "created"
    read, create = api.calls
    assert (read["method"], read["url"]) == ("GET", f"{CONNECTIONS}/scratch-mcp")
    assert (create["method"], create["url"], create["auth"]) == (
        "POST", CONNECTIONS, ("fake-flink-key", "fake-flink-secret"))
    spec = create["json"]["spec"]
    assert (create["json"]["name"], spec["connection_type"], spec["endpoint"]) == (
        "scratch-mcp", "MCP_SERVER", MCP_ENDPOINT)
    assert spec["auth_data"]["kind"] == "PlaintextProvider"
    assert json.loads(spec["auth_data"]["data"]) == {
        "AUTH_TYPE": "BASIC", "USERNAME": "fake-rtce-key", "PASSWORD": "fake-rtce-secret",
        "TRANSPORT_TYPE": "STREAMABLE_HTTP"}


def test_an_existing_mcp_connection_gets_new_credentials(api):
    existing = {"name": "scratch-mcp", "metadata": {"resource_version": "7"},
                "spec": {"connection_type": "MCP_SERVER", "endpoint": MCP_ENDPOINT,
                         "auth_data": {"kind": "PlaintextProvider", "data": "{\"PASSWORD\":\"old-secret\"}"}},
                "status": {"phase": "READY"}}
    api.reply(200, existing)
    api.reply(200, existing)
    api.reply(200, existing)
    cloud = client()

    assert cloud.create_or_update_mcp_connection("scratch-mcp", MCP_ENDPOINT, "fake-rtce-key",
                                                 "new-secret") == "updated"
    update = api.calls[1]
    assert (update["method"], update["url"]) == ("PUT", f"{CONNECTIONS}/scratch-mcp")
    assert update["json"]["metadata"] == {"resource_version": "7"}
    assert json.loads(update["json"]["spec"]["auth_data"]["data"])["PASSWORD"] == "new-secret"
    described = cloud.flink_connection("scratch-mcp")
    assert described == {"name": "scratch-mcp", "type": "MCP_SERVER", "endpoint": MCP_ENDPOINT, "phase": "READY",
                         "detail": ""}


def test_an_mcp_connection_to_another_endpoint_is_not_overwritten(api):
    api.reply(200, {"name": "scratch-mcp", "spec": {"connection_type": "MCP_SERVER", "endpoint": "https://old"}})

    with pytest.raises(RuntimeError, match="can't change"):
        client().create_or_update_mcp_connection("scratch-mcp", MCP_ENDPOINT, "fake-rtce-key", "fake-rtce-secret")
    assert len(api.calls) == 1


def test_a_rate_limited_call_is_retried(api, monkeypatch):
    waits: list[float] = []
    monkeypatch.setattr(confluent_cloud.time, "sleep", waits.append)
    api.reply(429, {"errors": [{"status": "429"}]}, headers={"Retry-After": "2"})
    api.reply(200, {"data": [], "metadata": {}})

    assert client().rtce_topics() == {}
    assert waits == [2.0]
