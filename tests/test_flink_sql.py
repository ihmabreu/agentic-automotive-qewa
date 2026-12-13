from __future__ import annotations

from pathlib import Path

import pytest

from qewa.flink_sql import is_continuous, split_statements, statement_name

FLINK = Path(__file__).resolve().parents[1] / "flink"
EXPECTED = {
    "01-source-tables.sql": 7,
    "02-derived-tables.sql": 6,
    "03-model-and-tool.sql": 2,
    "04-agents.sql": 3,
    "10-detect-cohort-anomalies.sql": 1,
    "11-open-quality-cases.sql": 1,
    "12-plan-containment.sql": 1,
    "13-reserve-parts-for-cases.sql": 1,
    "14-forecast-parts-demand.sql": 1,
    "15-recommend-parts-reorder.sql": 1,
}


@pytest.mark.parametrize("file_name, count", EXPECTED.items())
def test_each_sql_file_splits_into_whole_statements(file_name, count):
    statements = split_statements((FLINK / file_name).read_text(encoding="utf-8"))
    assert len(statements) == count
    keyword = "CREATE" if file_name.startswith("0") else "INSERT"
    assert all(s.lstrip("-\n ").upper().split("\n")[-1] for s in statements)
    assert all(keyword in s.upper() for s in statements)
    assert all(is_continuous(s) == file_name.startswith("1") for s in statements)


def test_no_flink_sql_file_is_missing_from_the_expected_list():
    assert sorted(p.name for p in FLINK.glob("*.sql")) == sorted(EXPECTED)


def test_a_semicolon_inside_an_agent_reply_format_does_not_split_the_statement():
    sql = "CREATE AGENT a\nUSING PROMPT 'Reply:\nA=<x>;B=<y>'\nWITH ('k' = 'v');\nINSERT INTO t SELECT 1;"
    assert len(split_statements(sql)) == 2


def test_statement_names_are_stable_and_valid():
    name = statement_name(Path("flink/11-open-quality-cases.sql"), 1)
    assert name == "qewa-11-open-quality-cases-1"
    assert name == name.lower() and " " not in name
