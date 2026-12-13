"""Client for the Lightning Tables SQL API (adapted from PartsCast `dashboard/lightning_api.py`).

Lightning Tables limits that shape every read in this app:
- A query returns at most 200 rows. OFFSET, COUNT, and GROUP BY are rejected.
- An upsert topic returns every version of a row, so readers order by an as-of column and keep the newest row
  per key (`newest_per_key`).
"""

from __future__ import annotations

import time
from collections.abc import Iterable
from typing import Any
from urllib.parse import urljoin

import requests

from qewa.config import setting

MAX_ROWS = 200


class LightningError(RuntimeError):
    pass


def _errors(response: requests.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        return response.text[:600]
    errors = payload.get("errors", [])
    details = "; ".join(str(e.get("detail") or e.get("title") or e) for e in errors)
    return details or response.text[:600]


def query(sql: str, timeout_seconds: int = 25) -> list[dict[str, Any]]:
    """Run one read-only Lightning query and return the rows as dicts with lowercase column names."""
    endpoint = setting("LIGHTNING_QUERY_ENDPOINT")
    auth = (setting("LIGHTNING_API_KEY"), setting("LIGHTNING_API_SECRET"))
    response = requests.post(
        endpoint,
        json={
            "catalog_name": setting("CONFLUENT_ENVIRONMENT_ID"),
            "database_name": setting("KAFKA_CLUSTER_ID"),
            "query": sql,
            "options": {"max_result_rows": MAX_ROWS, "result_format": "JSON"},
        },
        auth=auth,
        timeout=timeout_seconds,
    )
    if response.status_code == 400 and "DP_TABLE_NOT_AVAILABLE" in response.text:
        return []  # the topic is enabled but has no data yet
    if response.status_code == 200:
        payload = response.json()
    elif response.status_code == 202:
        payload = _wait_for_result(endpoint, response, auth, timeout_seconds)
    else:
        raise LightningError(f"Lightning query failed with HTTP {response.status_code}: {_errors(response)}")
    result = payload.get("result", {})
    columns = [column["name"].lower() for column in result.get("schema", {}).get("columns", [])]
    return [dict(zip(columns, row, strict=False)) for row in result.get("data", [])]


def _wait_for_result(endpoint: str, response: requests.Response, auth: tuple[str, str], timeout: int) -> dict:
    location = response.headers.get("Location")
    if not location:
        raise LightningError("Lightning returned 202 without a Location header.")
    status_url = urljoin(endpoint + "/", location)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        time.sleep(0.5)
        status = requests.get(status_url, auth=auth, timeout=timeout)
        if status.status_code != 200:
            raise LightningError(f"Lightning job status failed: {_errors(status)}")
        result = status.json().get("result", {})
        if result.get("state") == "FAILED":
            raise LightningError(f"Lightning query failed: {_errors(status)}")
        if result.get("state") == "SUCCEEDED":
            urls = result.get("result_urls", [])
            if not urls:
                raise LightningError("Lightning query succeeded without a result URL.")
            download = requests.get(urls[0], timeout=timeout)
            download.raise_for_status()
            return download.json()
    raise LightningError("Timed out waiting for the Lightning query.")


def newest_per_key(rows: Iterable[dict[str, Any]], key: str, as_of: str) -> list[dict[str, Any]]:
    """Keep the newest version of every key. Rows without the as-of value lose against rows that have it."""
    newest: dict[Any, dict[str, Any]] = {}
    for row in rows:
        current = newest.get(row.get(key))
        if current is None or str(row.get(as_of) or "") > str(current.get(as_of) or ""):
            newest[row.get(key)] = row
    return list(newest.values())


def quote(value: str) -> str:
    """Quote a string literal for a Lightning query."""
    return "'" + str(value).replace("'", "''") + "'"
