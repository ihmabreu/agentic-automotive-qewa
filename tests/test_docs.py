from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
README = (ROOT / "README.md").read_text(encoding="utf-8")


@pytest.mark.parametrize("sql_file", sorted((ROOT / "flink").glob("*.sql")), ids=lambda p: p.name)
def test_readme_copies_every_flink_sql_file_verbatim(sql_file):
    block = f"#### `flink/{sql_file.name}`\n\n```sql\n{sql_file.read_text(encoding='utf-8').strip()}\n```"
    assert block in README


@pytest.mark.parametrize("schema_file", sorted((ROOT / "schemas").glob("*.avsc")), ids=lambda p: p.name)
def test_readme_copies_every_avro_schema(schema_file):
    match = re.search(rf"#### `schemas/{re.escape(schema_file.name)}`\n\n```json\n(.*?)\n```", README, re.S)
    assert match, f"README has no section for {schema_file.name}"
    assert json.loads(match.group(1)) == json.loads(schema_file.read_text(encoding="utf-8"))
