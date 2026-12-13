-- version: 2
-- Agent operations. Statement 1: one alert per agent run that fell back to a deterministic rule. The HTTP Sink V2
-- connector also sends these alerts to the downstream webhook. Statement 2: runs, fallbacks, and the fallback rate
-- per agent, kept current in an upsert table that the app shows.
INSERT INTO agent_alerts
SELECT CONCAT('AL-QC-', case_id) AS `key`, 'quality_investigator_agent_v2' AS agent_name, case_id, agent_status,
       rationale AS detail, opened_at AS alerted_at
FROM quality_cases WHERE decided_by = 'RULE_FALLBACK'
UNION ALL
SELECT CONCAT('AL-RV-', case_id), 'critical_case_drafter_v2', case_id, agent_status, review_changes, reviewed_at
FROM case_reviews WHERE decided_by = 'RULE_FALLBACK'
UNION ALL
SELECT CONCAT('AL-PL-', case_id), 'containment_planner_agent_v2', case_id, agent_status, rationale,
       CAST(planned_at AS TIMESTAMP_LTZ(3))
FROM containment_actions WHERE decided_by = 'RULE_FALLBACK'
UNION ALL
SELECT CONCAT('AL-RO-', case_id), 'parts_reorder_agent_v2', case_id, agent_status, rationale, decided_at
FROM reorder_decisions WHERE decided_by = 'RULE_FALLBACK'
UNION ALL
SELECT CONCAT('AL-8D-', case_id), 'supplier_8d_agent_v2', case_id, agent_status, report_markdown, drafted_at
FROM supplier_8d_reports WHERE decided_by = 'RULE_FALLBACK';

INSERT INTO agent_health
SELECT
  agent_name AS `key`,
  agent_name,
  COUNT(*) AS runs,
  SUM(CASE WHEN decided_by = 'RULE_FALLBACK' THEN 1 ELSE 0 END) AS fallbacks,
  ROUND(100.0 * SUM(CASE WHEN decided_by = 'RULE_FALLBACK' THEN 1 ELSE 0 END) / COUNT(*), 1) AS fallback_pct,
  MAX(decided_at) AS last_decision_at
FROM (
  SELECT 'quality_investigator_agent_v2' AS agent_name, decided_by, opened_at AS decided_at FROM quality_cases
  UNION ALL
  SELECT 'critical_case_drafter_v2', decided_by, reviewed_at FROM case_reviews
  UNION ALL
  SELECT 'containment_planner_agent_v2', decided_by, CAST(planned_at AS TIMESTAMP_LTZ(3)) FROM containment_actions
  UNION ALL
  SELECT 'parts_reorder_agent_v2', decided_by, decided_at FROM reorder_decisions
  UNION ALL
  SELECT 'supplier_8d_agent_v2', decided_by, drafted_at FROM supplier_8d_reports
)
GROUP BY agent_name;
