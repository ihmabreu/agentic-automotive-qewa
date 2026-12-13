from __future__ import annotations

from pathlib import Path

import pytest

from qewa.destroy import drop_statements
from qewa.flink_sql import apply_file, file_version, is_continuous, set_property, split_statements, statement_name

FLINK = Path(__file__).resolve().parents[1] / "flink"
EXPECTED = {
    "01-source-tables.sql": 9,
    "02-derived-tables.sql": 14,
    "03-model-and-tool.sql": 2,
    "04-agents.sql": 6,
    "10-detect-cohort-anomalies.sql": 1,
    "11-measure-market-exposure.sql": 1,
    "12-open-quality-cases.sql": 1,
    "13-review-critical-cases.sql": 1,
    "14-plan-containment.sql": 1,
    "15-reserve-parts-for-cases.sql": 1,
    "16-forecast-parts-demand.sql": 1,
    "17-recommend-parts-reorder.sql": 1,
    "18-verify-containment.sql": 1,
    "19-draft-supplier-8d.sql": 1,
    "20-monitor-agents.sql": 2,
    "21-case-status.sql": 1,
}


@pytest.mark.parametrize("file_name, count", EXPECTED.items())
def test_each_sql_file_splits_into_whole_statements(file_name, count):
    text = (FLINK / file_name).read_text(encoding="utf-8")
    statements = [s for s in split_statements(text) if not set_property(s)]
    assert len(statements) == count
    keyword = "CREATE" if file_name.startswith("0") else "INSERT"
    assert all(keyword in s.upper() for s in statements)
    assert all(is_continuous(s) == (file_name[0] in "12") for s in statements)
    if file_name[0] in "12":
        assert file_version(text) >= 2, "every job file states its version"


def test_no_flink_sql_file_is_missing_from_the_expected_list():
    assert sorted(p.name for p in FLINK.glob("*.sql")) == sorted(EXPECTED)


def test_a_semicolon_inside_an_agent_prompt_does_not_split_the_statement():
    sql = "CREATE AGENT a\nUSING PROMPT 'Reply:\nA=<x>;B=<y>'\nWITH ('k' = 'v');\nINSERT INTO t SELECT 1;"
    assert len(split_statements(sql)) == 2


def test_a_job_is_named_after_its_version_and_ddl_after_its_text():
    job = Path("flink/12-open-quality-cases.sql")
    assert statement_name(job, 1, "INSERT INTO t SELECT 1", 3) == "qewa-12-open-quality-cases-v3-1"
    ddl = Path("flink/04-agents.sql")
    first, changed = (statement_name(ddl, 1, f"CREATE AGENT a USING PROMPT '{p}'") for p in ("x", "y"))
    assert first != changed and first.startswith("qewa-04-agents-1-")


class FakeSession:
    def __init__(self, existing: list[str]):
        self.existing, self.deleted, self.applied = existing, [], []

    def list_names(self, prefix: str = "qewa-") -> list[str]:
        return [name for name in self.existing if name.startswith(prefix)]

    def delete(self, name: str, wait_seconds: int = 120) -> bool:
        self.deleted.append(name)
        return True

    def apply(self, name: str, sql: str, *, restart_failed: bool = True, from_latest: bool = False,
              properties: dict[str, str] | None = None) -> str:
        self.applied.append((name, from_latest))
        self.properties = properties
        return "created (RUNNING)"


def job_file(tmp_path: Path, version: int) -> Path:
    path = tmp_path / "12-open-quality-cases.sql"
    path.write_text(f"-- version: {version}\nINSERT INTO quality_cases SELECT 1;\n", encoding="utf-8")
    return path


def test_a_new_job_version_replaces_the_old_one_and_starts_from_the_latest_offset(tmp_path):
    session = FakeSession(["qewa-12-open-quality-cases-v2-1", "qewa-13-review-critical-cases-v2-1"])
    apply_file(session, job_file(tmp_path, 3))
    assert session.deleted == ["qewa-12-open-quality-cases-v2-1"]
    assert session.applied == [("qewa-12-open-quality-cases-v3-1", True)]


def test_a_first_deploy_starts_from_the_earliest_offset(tmp_path):
    session = FakeSession([])
    apply_file(session, job_file(tmp_path, 2))
    assert session.deleted == [] and session.applied == [("qewa-12-open-quality-cases-v2-1", False)]


def test_a_set_line_is_a_property_of_the_job_not_a_statement(tmp_path):
    path = tmp_path / "10-detect-cohort-anomalies.sql"
    path.write_text("-- version: 3\nSET 'sql.tables.scan.idle-timeout' = '0s';\nINSERT INTO t SELECT 1;\n",
                    encoding="utf-8")
    session = FakeSession([])
    apply_file(session, path)
    assert session.applied == [("qewa-10-detect-cohort-anomalies-v3-1", False)]
    assert session.properties == {"sql.tables.scan.idle-timeout": "0s"}


def test_the_reset_drops_every_object_and_agents_before_their_model_and_tool():
    created = []
    for sql_file in sorted(FLINK.glob("0*.sql")):
        for sql in split_statements(sql_file.read_text(encoding="utf-8")):
            words = sql.split("IF NOT EXISTS", 1)[1].split()
            created.append(words[0].strip("`"))
    drops = drop_statements()
    dropped = [sql.rsplit(" ", 1)[1].strip("`") for sql in drops]
    assert set(created) <= set(dropped)
    last_agent = max(i for i, sql in enumerate(drops) if sql.startswith("DROP AGENT"))
    assert last_agent < dropped.index("fleet_live_context") < dropped.index("qewa_reasoning_model")
    assert dropped.index("fault_events_by_cohort") < dropped.index("vehicle_fault_events")
