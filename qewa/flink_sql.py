"""Run Flink SQL on Confluent Cloud through the Statements REST API.

Adapted from quickstart-streamhouse `scripts/pit_decisions/sql_shell.py`
(https://github.com/confluentinc/quickstart-streamhouse, Apache License 2.0).

  uv run qewa-sql --exec "SHOW TABLES"
  uv run qewa-sql --file flink/10-detect-cohort-anomalies.sql

Durable statements get stable names (`qewa-<file>-<n>`), so the deploy can skip what already runs and the
destroy can find and delete them.
"""

from __future__ import annotations

import argparse
import hashlib
import re
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

import requests

from qewa.config import setting

STATEMENT_PREFIX = "qewa-"
TERMINAL_PHASES = {"COMPLETED", "FAILED", "STOPPED"}
KEEP_PREFIXES = ("CREATE", "INSERT", "DROP", "ALTER", "EXECUTE")


def strip_leading_comments(sql: str) -> str:
    rest = sql.lstrip()
    while rest:
        if rest.startswith("--"):
            _, _, rest = rest.partition("\n")
            rest = rest.lstrip()
        elif rest.startswith("/*"):
            _, _, rest = rest.partition("*/")
            rest = rest.lstrip()
        else:
            break
    return rest


def is_durable(sql: str) -> bool:
    return strip_leading_comments(sql).upper().startswith(KEEP_PREFIXES)


def is_continuous(sql: str) -> bool:
    """INSERT and EXECUTE STATEMENT SET jobs keep running; DDL completes."""
    return strip_leading_comments(sql).upper().startswith(("INSERT", "EXECUTE"))


def split_statements(text: str) -> list[str]:
    """Split a .sql file into statements. A statement ends with a line that ends with ';' outside a comment."""
    statements: list[str] = []
    buffer: list[str] = []
    for line in text.splitlines():
        buffer.append(line)
        stripped = line.strip()
        if stripped.endswith(";") and not stripped.startswith("--"):
            sql = "\n".join(buffer).strip().rstrip(";").strip()
            buffer = []
            if sql and strip_leading_comments(sql):
                statements.append(sql)
    tail = "\n".join(buffer).strip().rstrip(";").strip()
    if tail and strip_leading_comments(tail):
        statements.append(tail)
    return statements


VERSION_HEADER = re.compile(r"^--\s*version:\s*(\d+)\s*$", re.MULTILINE)
SET_STATEMENT = re.compile(r"SET\s+'([^']+)'\s*=\s*'([^']*)'", re.IGNORECASE)


def set_property(sql: str) -> tuple[str, str] | None:
    """`SET 'key' = 'value'` as in the Flink SQL shell: a property for the statements after it in the same file."""
    match = SET_STATEMENT.fullmatch(strip_leading_comments(sql).strip())
    return (match.group(1), match.group(2)) if match else None


def file_version(text: str) -> int:
    """The job version from the `-- version: N` header of a .sql file (1 without a header)."""
    match = VERSION_HEADER.search(text)
    return int(match.group(1)) if match else 1


def file_stem(sql_file: Path) -> str:
    return re.sub(r"[^a-z0-9-]+", "-", sql_file.stem.lower()).strip("-")


def statement_name(sql_file: Path, index: int, sql: str, version: int = 1) -> str:
    """A continuous job is named after its file version (qewa-12-open-quality-cases-v2-1). A DDL statement is named
    after a hash of its text (qewa-04-agents-1-3f2a9c1b), so a changed statement runs again on the next deploy."""
    if is_continuous(sql):
        return f"{STATEMENT_PREFIX}{file_stem(sql_file)}-v{version}-{index}"
    return f"{STATEMENT_PREFIX}{file_stem(sql_file)}-{index}-{hashlib.sha256(sql.encode()).hexdigest()[:8]}"


def same_slot(name: str, sql_file: Path, index: int) -> bool:
    """True for any name that statement `index` of `sql_file` had: another version, another hash, or no suffix."""
    pattern = rf"{re.escape(STATEMENT_PREFIX + file_stem(sql_file))}-(v\d+-)?{index}(-[0-9a-f]{{8}})?"
    return re.fullmatch(pattern, name) is not None


class FlinkSession:
    def __init__(self) -> None:
        self.rest = setting("FLINK_REST_ENDPOINT").rstrip("/")
        self.org = setting("CONFLUENT_ORG_ID")
        self.env = setting("CONFLUENT_ENVIRONMENT_ID")
        self.pool = setting("FLINK_COMPUTE_POOL_ID")
        self.catalog = setting("FLINK_CATALOG")
        self.database = setting("FLINK_DATABASE")
        self.auth = (setting("FLINK_API_KEY"), setting("FLINK_API_SECRET"))
        self.base = f"{self.rest}/sql/v1/organizations/{self.org}/environments/{self.env}/statements"

    def properties(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        return {
            "sql.current-catalog": self.catalog,
            "sql.current-database": self.database,
            "sql.local-time-zone": "UTC",
            **(extra or {}),
        }

    def get(self, name: str) -> dict | None:
        response = requests.get(f"{self.base}/{name}", auth=self.auth, timeout=30)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return response.json()

    def submit(self, name: str, sql: str, extra_properties: dict[str, str] | None = None) -> None:
        body = {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.pool,
                "properties": self.properties(extra_properties),
            },
        }
        response = requests.post(self.base, json=body, auth=self.auth, timeout=30)
        if response.status_code >= 400:
            raise RuntimeError(f"Submitting {name} failed ({response.status_code}): {response.text[:800]}")

    def wait(self, name: str, timeout: int = 180, until_running: bool = True) -> dict:
        deadline = time.time() + timeout
        status: dict = {}
        while time.time() < deadline:
            status = self.get(name) or {}
            phase = status.get("status", {}).get("phase", "")
            if phase in TERMINAL_PHASES or (until_running and phase == "RUNNING"):
                return status
            time.sleep(2)
        return status

    def delete(self, name: str, wait_seconds: int = 120) -> bool:
        """Delete a statement and wait until its name is free (Confluent Cloud deletes asynchronously)."""
        response = requests.delete(f"{self.base}/{name}", auth=self.auth, timeout=30)
        if response.status_code not in (200, 202, 204, 404):
            return False
        deadline = time.monotonic() + wait_seconds
        while self.get(name) is not None:
            if time.monotonic() > deadline:
                return False
            time.sleep(2)
        return True

    def list_names(self, prefix: str = STATEMENT_PREFIX) -> list[str]:
        names: list[str] = []
        url: str | None = f"{self.base}?page_size=100"
        while url:
            response = requests.get(url, auth=self.auth, timeout=30)
            response.raise_for_status()
            payload = response.json()
            names += [item["name"] for item in payload.get("data", []) if item["name"].startswith(prefix)]
            url = (payload.get("metadata") or {}).get("next") or None
        return names

    def results(self, name: str, max_rows: int = 500, timeout: int = 90) -> Iterator[list]:
        """Yield result rows of a bounded or streaming query until it drains, goes quiet, or times out."""
        url = f"{self.base}/{name}/results"
        seen, empty_streak = 0, 0
        deadline = time.time() + timeout
        while seen < max_rows and time.time() < deadline:
            page = requests.get(url, auth=self.auth, timeout=30).json()
            data = (page.get("results") or {}).get("data") or []
            for item in data:
                yield item.get("row")
                seen += 1
                if seen >= max_rows:
                    return
            empty_streak = 0 if data else empty_streak + 1
            if seen and empty_streak >= 6:
                return
            next_url = (page.get("metadata") or {}).get("next")
            if not next_url:
                return
            url = next_url
            time.sleep(0.5 if data else 1.0)

    def query(self, sql: str, max_rows: int = 500, extra_properties: dict[str, str] | None = None) -> list[dict]:
        """Run a SELECT, return its rows as dicts, and delete the statement."""
        name = f"{STATEMENT_PREFIX}query-{uuid.uuid4().hex[:12]}"
        self.submit(name, sql, extra_properties)
        try:
            status = self.wait(name, timeout=120)
            phase = status.get("status", {}).get("phase")
            if phase == "FAILED":
                raise RuntimeError(status["status"].get("detail", "query failed")[:800])
            schema = status.get("status", {}).get("traits", {}).get("schema", {})
            columns = [c["name"] for c in schema.get("columns", [])]
            return [dict(zip(columns, row or [], strict=False)) for row in self.results(name, max_rows)]
        finally:
            self.delete(name)

    def apply(self, name: str, sql: str, *, restart_failed: bool = True, from_latest: bool = False,
              properties: dict[str, str] | None = None) -> str:
        """Submit a durable statement once. Returns what happened: created, kept, or restarted."""
        existing = self.get(name)
        if existing:
            phase = existing.get("status", {}).get("phase", "")
            if phase in ("RUNNING", "PENDING", "COMPLETED"):
                return f"kept ({phase})"
            if not restart_failed:
                return f"left as {phase}"
            self.delete(name)
            time.sleep(3)
        extra = dict(properties or {})
        if from_latest:  # a replacement job must not process again what its predecessor already processed
            extra["sql.tables.scan.startup.mode"] = "latest-offset"
        self.submit(name, sql, extra or None)
        status = self.wait(name, until_running=is_continuous(sql))
        phase = status.get("status", {}).get("phase", "UNKNOWN")
        if phase == "FAILED":
            raise RuntimeError(f"{name} failed: {status['status'].get('detail', '')[:1500]}")
        return f"{'restarted' if existing else 'created'} ({phase})"


def apply_file(session: FlinkSession, sql_file: Path) -> None:
    """Apply every statement of a file. A job whose `-- version:` header went up replaces the running older version:
    the old statement stops first, and the new one starts from the latest offset, so nothing is processed twice (no
    duplicate agent calls). A new deployment starts from the earliest offset."""
    text = sql_file.read_text(encoding="utf-8")
    version = file_version(text)
    existing = session.list_names(prefix=f"{STATEMENT_PREFIX}{file_stem(sql_file)}-")
    properties: dict[str, str] = {}
    index = 0
    for sql in split_statements(text):
        if prop := set_property(sql):
            properties[prop[0]] = prop[1]
            continue
        index += 1
        name = statement_name(sql_file, index, sql, version)
        stale = [old for old in existing if old != name and same_slot(old, sql_file, index)]
        for old in stale:
            session.delete(old)
            print(f"  {old}: deleted (replaced by {name})")
        upgrade = bool(stale) and name not in existing and is_continuous(sql)
        outcome = session.apply(name, sql, from_latest=upgrade, properties=properties)
        print(f"  {name}: {outcome}{', from the latest offset' if upgrade else ''}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Flink SQL against the QEWA compute pool")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--exec", help="Run one statement; SELECT and SHOW print their rows")
    mode.add_argument("--file", help="Apply every statement in a .sql file with stable statement names")
    args = parser.parse_args()
    session = FlinkSession()
    if args.file:
        apply_file(session, Path(args.file))
        return
    sql = args.exec.strip().rstrip(";")
    if is_durable(sql):
        name = f"{STATEMENT_PREFIX}adhoc-{int(time.time()) % 10**8}"
        print(f"{name}: {session.apply(name, sql)}")
        return
    for row in session.query(sql):
        print(row)


if __name__ == "__main__":
    main()
