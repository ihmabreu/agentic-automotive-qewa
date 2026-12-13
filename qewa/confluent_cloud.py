"""Confluent Cloud REST client for the deploy steps that used the Confluent CLI session, which can expire mid-deploy.

It needs API keys only:
- Lightning Tables / RTCE topics (rtce/v1) and fully managed connectors (connect/v1) on https://api.confluent.cloud
  use the Cloud API key in credentials.env (TF_VAR_confluent_cloud_api_key / TF_VAR_confluent_cloud_api_secret).
- Tableflow topics (tableflow/v1) on https://api.confluent.cloud take a Tableflow API key or a Global API key, and
  refuse a Cloud API key with HTTP 401. The client uses TABLEFLOW_API_KEY / TABLEFLOW_API_SECRET from .env, else the
  key in credentials.env (which works when that key is a Global API key).
- Flink connections (sql/v1) on FLINK_REST_ENDPOINT use the Flink API key (FLINK_API_KEY / FLINK_API_SECRET).

Error messages mask every secret the client knows.
"""

from __future__ import annotations

import json
import time
from collections.abc import Iterable, Iterator
from typing import Any
from urllib.parse import quote, urljoin

import requests
from dotenv import dotenv_values

from qewa.config import CREDENTIALS_FILE, ENV_FILE

CLOUD_API = "https://api.confluent.cloud"
CLOUD = "AWS"
TIMEOUT_SECONDS = 30
PAGE_SIZE = 100
RETRY_STATUSES = (429, 503)
MAX_ATTEMPTS = 3
CLOUD_KEY = ("TF_VAR_confluent_cloud_api_key", "TF_VAR_confluent_cloud_api_secret")
TABLEFLOW_KEY = ("TABLEFLOW_API_KEY", "TABLEFLOW_API_SECRET")
FLINK_KEY = ("FLINK_API_KEY", "FLINK_API_SECRET")
TABLEFLOW_KEY_HINT = (
    "The Tableflow API accepts a Tableflow or Global API key: set TABLEFLOW_API_KEY and TABLEFLOW_API_SECRET in .env"
)


def error_text(response: requests.Response) -> str:
    """The error of an API response. Connect v1 uses {"error": {"message"}}, the other APIs {"errors": [...]}."""
    try:
        payload = response.json()
    except ValueError:
        payload = None
    messages: list[str] = []
    if isinstance(payload, dict):
        for error in payload.get("errors") or []:
            if isinstance(error, dict):
                messages.append(str(error.get("detail") or error.get("title") or error.get("code") or ""))
        error = payload.get("error")
        messages.append(str(error.get("message") or "") if isinstance(error, dict) else str(error or ""))
        messages.append(str(payload.get("message") or ""))
    text = "; ".join(message for message in messages if message) or response.text.strip()[:500]
    return f"HTTP {response.status_code}: {text}" if text else f"HTTP {response.status_code}"


class ConfluentCloud:
    """RTCE topics, Tableflow topics, connectors, and Flink connections of the QEWA environment and cluster."""

    def __init__(self, env: dict[str, str] | None = None, creds: dict[str, str] | None = None):
        env = dotenv_values(ENV_FILE) if env is None else env
        creds = dotenv_values(CREDENTIALS_FILE) if creds is None else creds
        self.env = {key: value for key, value in env.items() if value}
        self.creds = {key: value for key, value in creds.items() if value}
        self.timeout = TIMEOUT_SECONDS
        self._secrets = {
            value
            for key, value in {**self.env, **self.creds}.items()
            if ("SECRET" in key.upper() or "PASSWORD" in key.upper()) and len(value) >= 8
        }

    # ------------------------------------------------------------------ Lightning Tables (RTCE topics)

    def rtce_topics(self) -> dict[str, str]:
        """Topic name → phase: PENDING, PROVISIONING, ACTIVE, UNAVAILABLE, FAILED, or DELETING."""
        items = self._list(f"{CLOUD_API}/rtce/v1/rtce-topics", self._cloud_auth(), self._scope())
        return _phases(items, "topic_name")

    def enable_rtce_topic(self, topic: str, description: str) -> str:
        """Enable Lightning Tables (RTCE) on a topic: "enabled", or "already enabled" when it exists (409)."""
        spec = {"cloud": CLOUD, "region": self._setting("CC_REGION"), "topic_name": topic, **self._references()}
        if description:
            spec["description"] = description
        response = self._send("POST", f"{CLOUD_API}/rtce/v1/rtce-topics", self._cloud_auth(), body={"spec": spec})
        return self._enabled(response, f"Enabling Lightning Tables on {topic}")

    def delete_rtce_topics(self, topics: Iterable[str]) -> dict[str, str]:
        """Topic → "deleted", "already gone", or the API error."""
        auth, scope = self._cloud_auth(), self._scope()
        outcomes: dict[str, str] = {}
        for topic in topics:
            response = self._send("DELETE", f"{CLOUD_API}/rtce/v1/rtce-topics/{_segment(topic)}", auth, params=scope)
            outcomes[topic] = _gone(response, "deleted") or self._error(response)
        return outcomes

    # ------------------------------------------------------------------ Tableflow (Confluent Managed Storage)

    def tableflow_topics(self) -> dict[str, str]:
        """Topic name → Tableflow phase: PENDING, RUNNING, or FAILED."""
        items = self._list(f"{CLOUD_API}/tableflow/v1/tableflow-topics", self._tableflow_auth(), self._scope(),
                           hint=self._tableflow_hint())
        return _phases(items, "display_name")

    def enable_tableflow(self, topic: str) -> str:
        """Materialize a topic as an Iceberg table in Confluent Managed Storage: "enabled" or "already enabled"."""
        spec = {"display_name": topic, "table_formats": ["ICEBERG"], "storage": {"kind": "Managed"},
                **self._references()}
        response = self._send("POST", f"{CLOUD_API}/tableflow/v1/tableflow-topics", self._tableflow_auth(),
                              body={"spec": spec})
        return self._enabled(response, f"Enabling Tableflow on {topic}", hint=self._tableflow_hint())

    def disable_tableflow(self, topics: Iterable[str]) -> dict[str, str]:
        """Topic → "disabled", "already gone", or the API error."""
        auth, scope, hint = self._tableflow_auth(), self._scope(), self._tableflow_hint()
        outcomes: dict[str, str] = {}
        for topic in topics:
            url = f"{CLOUD_API}/tableflow/v1/tableflow-topics/{_segment(topic)}"
            response = self._send("DELETE", url, auth, params=scope)
            outcomes[topic] = _gone(response, "disabled") or self._error(response, hint=hint)
        return outcomes

    # ------------------------------------------------------------------ Fully managed connectors

    def find_connector(self, name: str) -> dict | None:
        """{"name", "status", "id"} of a connector, or None. Status: PROVISIONING, RUNNING, FAILED, PAUSED, ..."""
        expansion = self._connectors().get(name)
        if expansion is None:
            return None
        state = ((expansion.get("status") or {}).get("connector") or {}).get("state") or "UNKNOWN"
        return {"name": name, "status": state, "id": (expansion.get("id") or {}).get("id") or ""}

    def create_connector(self, name: str, config: dict[str, str]) -> None:
        """Create a fully managed connector. Raises RuntimeError with the API error text when Connect refuses it."""
        config = {**{key: str(value) for key, value in config.items()}, "name": name}
        secrets = [value for key, value in config.items() if "secret" in key.lower() or "password" in key.lower()]
        response = self._send("POST", self._connectors_url(), self._cloud_auth(), body={"name": name, "config": config})
        self._check(response, f"Creating connector {name}", *secrets)

    def delete_connector(self, name: str) -> str:
        """Delete a connector by name: "deleted" or "already gone"."""
        response = self._send("DELETE", f"{self._connectors_url()}/{_segment(name)}", self._cloud_auth())
        outcome = _gone(response, "deleted")
        if outcome is None:
            raise RuntimeError(f"Deleting connector {name} failed: {self._error(response)}")
        return outcome

    # ------------------------------------------------------------------ Flink connection to an MCP server

    def flink_connection(self, name: str) -> dict | None:
        """Name, type, endpoint, phase, and detail of a Flink connection (never its auth data), or None."""
        item = self._read_connection(name)
        if item is None:
            return None
        spec, status = item.get("spec") or {}, item.get("status") or {}
        return {
            "name": item.get("name") or name,
            "type": spec.get("connection_type", ""),
            "endpoint": spec.get("endpoint", ""),
            "phase": status.get("phase", ""),
            "detail": status.get("detail", ""),
        }

    def create_or_update_mcp_connection(self, name: str, endpoint: str, username: str, password: str) -> str:
        """Create an MCP server connection, or refresh the credentials of the existing one: "created" or "updated".

        The same as `confluent flink connection create <name> --type mcp_server --endpoint <endpoint>
        --username <key> --password <secret> --transport-type STREAMABLE_HTTP` (HTTP basic auth).
        """
        secret = {"AUTH_TYPE": "BASIC", "PASSWORD": password, "TRANSPORT_TYPE": "STREAMABLE_HTTP", "USERNAME": username}
        spec = {
            "connection_type": "MCP_SERVER",
            "endpoint": endpoint,
            "auth_data": {"kind": "PlaintextProvider", "data": json.dumps(secret, separators=(",", ":"))},
        }
        url, auth = self._connections_url(), self._flink_auth()
        existing = self._read_connection(name)
        if existing is None:
            response = self._send("POST", url, auth, body={"name": name, "spec": spec})
            self._check(response, f"Creating Flink connection {name}", password)
            return "created"
        current = existing.get("spec") or {}
        current_type, current_endpoint = str(current.get("connection_type", "")), str(current.get("endpoint", ""))
        if current_type.upper() != "MCP_SERVER" or current_endpoint.rstrip("/") != endpoint.rstrip("/"):
            raise RuntimeError(
                f"Flink connection {name} is {current_type} at {current_endpoint}, not MCP_SERVER at {endpoint}. "
                "The type and endpoint can't change: delete the connection, then create it again."
            )
        body: dict[str, Any] = {"name": name, "spec": spec}
        version = (existing.get("metadata") or {}).get("resource_version")
        if version:
            body["metadata"] = {"resource_version": version}
        response = self._send("PUT", f"{url}/{_segment(name)}", auth, body=body)
        self._check(response, f"Updating Flink connection {name}", password)
        return "updated"

    def delete_flink_connection(self, name: str) -> str:
        """Delete a Flink connection: "deleted" or "already gone"."""
        response = self._send("DELETE", f"{self._connections_url()}/{_segment(name)}", self._flink_auth())
        outcome = _gone(response, "deleted")
        if outcome is None:
            raise RuntimeError(f"Deleting Flink connection {name} failed: {self._error(response)}")
        return outcome

    # ------------------------------------------------------------------ settings and keys

    def _setting(self, name: str) -> str:
        value = self.env.get(name) or self.creds.get(name)
        if not value:
            raise RuntimeError(f"Missing setting {name} in .env. Run `uv run qewa-deploy` first.")
        return value

    def _key(self, names: tuple[str, str]) -> tuple[str, str] | None:
        key, secret = (self.env.get(name) or self.creds.get(name) for name in names)
        return (key, secret) if key and secret else None

    def _cloud_auth(self) -> tuple[str, str]:
        auth = self._key(CLOUD_KEY)
        if not auth:
            raise RuntimeError(f"No Cloud API key: set {' and '.join(CLOUD_KEY)} in credentials.env.")
        return auth

    def _tableflow_auth(self) -> tuple[str, str]:
        return self._key(TABLEFLOW_KEY) or self._cloud_auth()

    def _tableflow_hint(self) -> str:
        return "" if self._key(TABLEFLOW_KEY) else TABLEFLOW_KEY_HINT

    def _flink_auth(self) -> tuple[str, str]:
        auth = self._key(FLINK_KEY)
        if not auth:
            raise RuntimeError(f"No Flink API key: set {' and '.join(FLINK_KEY)} in .env.")
        return auth

    def _scope(self) -> dict[str, str]:
        """Query parameters that scope rtce/v1 and tableflow/v1 calls to the QEWA cluster."""
        return {
            "environment": self._setting("CONFLUENT_ENVIRONMENT_ID"),
            "spec.kafka_cluster": self._setting("KAFKA_CLUSTER_ID"),
        }

    def _references(self) -> dict[str, dict[str, str]]:
        return {
            "environment": {"id": self._setting("CONFLUENT_ENVIRONMENT_ID")},
            "kafka_cluster": {"id": self._setting("KAFKA_CLUSTER_ID")},
        }

    def _connectors_url(self) -> str:
        return (f"{CLOUD_API}/connect/v1/environments/{self._setting('CONFLUENT_ENVIRONMENT_ID')}"
                f"/clusters/{self._setting('KAFKA_CLUSTER_ID')}/connectors")

    def _connections_url(self) -> str:
        return (f"{self._setting('FLINK_REST_ENDPOINT').rstrip('/')}/sql/v1"
                f"/organizations/{self._setting('CONFLUENT_ORG_ID')}"
                f"/environments/{self._setting('CONFLUENT_ENVIRONMENT_ID')}/connections")

    # ------------------------------------------------------------------ HTTP

    def _send(self, method: str, url: str, auth: tuple[str, str], *, params: dict[str, Any] | None = None,
              body: dict[str, Any] | None = None) -> requests.Response:
        """One API call with a timeout. A rate limit (429) or 503 is retried after a short wait."""
        for attempt in range(1, MAX_ATTEMPTS + 1):
            response = requests.request(method, url, auth=auth, params=params, json=body, timeout=self.timeout,
                                        headers={"Accept": "application/json"})
            if response.status_code not in RETRY_STATUSES or attempt == MAX_ATTEMPTS:
                break
            time.sleep(_retry_delay(response, attempt))
        return response

    def _error(self, response: requests.Response, *secrets: str, hint: str = "") -> str:
        text = error_text(response)
        for secret in sorted(self._secrets.union(s for s in secrets if s), key=len, reverse=True):
            text = text.replace(secret, "****")
        if hint and response.status_code in (401, 403):
            text = f"{text}. {hint}"
        return text

    def _check(self, response: requests.Response, action: str, *secrets: str, hint: str = "") -> requests.Response:
        if not response.ok:
            raise RuntimeError(f"{action} failed: {self._error(response, *secrets, hint=hint)}")
        return response

    def _enabled(self, response: requests.Response, action: str, hint: str = "") -> str:
        if response.ok:
            return "enabled"
        if response.status_code == 409 or "already exist" in error_text(response).lower():
            return "already enabled"
        raise RuntimeError(f"{action} failed: {self._error(response, hint=hint)}")

    def _list(self, url: str, auth: tuple[str, str], params: dict[str, Any], hint: str = "") -> Iterator[dict]:
        """Yield every item of a paginated rtce/v1 or tableflow/v1 list, following metadata.next."""
        next_url: str | None = url
        query: dict[str, Any] | None = {**params, "page_size": PAGE_SIZE}
        seen: set[str] = set()
        while next_url and next_url not in seen:
            seen.add(next_url)
            payload = self._check(self._send("GET", next_url, auth, params=query), f"Listing {url}", hint=hint).json()
            yield from payload.get("data") or []
            next_link = (payload.get("metadata") or {}).get("next")
            next_url, query = (urljoin(url, next_link) if next_link else None), None

    def _connectors(self) -> dict[str, dict[str, Any]]:
        """Every connector of the cluster with its id and status. Further pages come with an X-Next-Page-Token."""
        url, auth = self._connectors_url(), self._cloud_auth()
        params: dict[str, Any] = {"expand": "id,status", "page_size": PAGE_SIZE}
        connectors: dict[str, dict[str, Any]] = {}
        tokens: set[str] = set()
        while True:
            response = self._check(self._send("GET", url, auth, params=params), "Listing connectors")
            connectors.update(response.json() or {})
            token = response.headers.get("X-Next-Page-Token")
            if not token or token in tokens:
                return connectors
            tokens.add(token)
            params = {**params, "page_token": token}

    def _read_connection(self, name: str) -> dict[str, Any] | None:
        response = self._send("GET", f"{self._connections_url()}/{_segment(name)}", self._flink_auth())
        if response.status_code == 404:
            return None
        return self._check(response, f"Reading Flink connection {name}").json()


def _phases(items: Iterable[dict[str, Any]], name_field: str) -> dict[str, str]:
    phases: dict[str, str] = {}
    for item in items:
        name = (item.get("spec") or {}).get(name_field)
        if name:
            phases[name] = (item.get("status") or {}).get("phase") or "UNKNOWN"
    return phases


def _gone(response: requests.Response, done: str) -> str | None:
    """`done` after a successful delete, "already gone" after a 404, and None after any other error."""
    if response.ok:
        return done
    return "already gone" if response.status_code == 404 else None


def _segment(value: str) -> str:
    return quote(value, safe="")


def _retry_delay(response: requests.Response, attempt: int) -> float:
    try:
        return max(0.0, min(float(response.headers.get("Retry-After", "")), 30.0))
    except ValueError:
        return 2.0**attempt
