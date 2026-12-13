-- version: 2
-- Triage. A case opens on the first anomaly of an episode: an anomaly of a cohort with no other anomaly in the 20
-- minutes before it. The same cohort opens a new case when the problem comes back later, and the case ID carries the
-- start of the episode. The OVER window output is append-only, which AI_RUN_AGENT needs.
-- The quality investigator agent chooses its own context through the Real-Time Context Engine and answers with one
-- JSON line. Guardrails: allowlisted severity and containment, a plausible vehicle count, a successful run.
-- Otherwise a deterministic rule decides, and decided_by says RULE_FALLBACK. Agent traces go to agent_trace_log.
INSERT INTO quality_cases
WITH scored AS (
  SELECT
    *,
    SUM(CASE WHEN is_anomaly THEN 1 ELSE 0 END) OVER (
      PARTITION BY cohort_id
      ORDER BY window_end
      RANGE BETWEEN INTERVAL '20' MINUTE PRECEDING AND CURRENT ROW
    ) AS anomalies_last_20_minutes
  FROM cohort_health
),
episode_starts AS (
  SELECT
    cohort_id,
    window_start,
    CAST(window_end AS TIMESTAMP_LTZ(3)) AS window_end,
    fault_count,
    vehicles_online,
    fault_rate_per_1000,
    expected_rate_per_1000,
    upper_bound_per_1000,
    CONCAT('QC-', cohort_id, '-', DATE_FORMAT(CAST(window_start AS TIMESTAMP(3)), 'MMdd-HHmm')) AS case_id
  FROM scored
  WHERE is_anomaly AND anomalies_last_20_minutes = 1
),
investigated AS (
  SELECT e.*, r.agent_status, r.response
  FROM episode_starts e,
  LATERAL TABLE(AI_RUN_AGENT(
    'quality_investigator_agent_v2',
    CONCAT(
      'case_id=', e.case_id,
      '; cohort_id=', e.cohort_id,
      '; anomaly minute (UTC)=', DATE_FORMAT(CAST(e.window_start AS TIMESTAMP(3)), 'yyyy-MM-dd HH:mm'),
      '; faults in that minute=', COALESCE(CAST(e.fault_count AS STRING), 'unknown'),
      '; vehicles online=', COALESCE(CAST(e.vehicles_online AS STRING), 'unknown'),
      '; fault rate per 1,000 vehicles=', COALESCE(CAST(e.fault_rate_per_1000 AS STRING), 'unknown'),
      '; expected rate=', COALESCE(CAST(e.expected_rate_per_1000 AS STRING), 'unknown'),
      '; upper bound=', COALESCE(CAST(e.upper_bound_per_1000 AS STRING), 'unknown'),
      '; times the expected rate=',
      COALESCE(CAST(ROUND(e.fault_rate_per_1000 / NULLIF(e.expected_rate_per_1000, 0), 1) AS STRING), 'unknown')
    ),
    e.case_id,
    'agent_trace_log'
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    JSON_VALUE(answer, '$.severity') AS agent_severity,
    JSON_VALUE(answer, '$.containment') AS agent_action,
    JSON_VALUE(answer, '$.affected_vehicles' RETURNING INT) AS agent_affected,
    JSON_VALUE(answer, '$.root_cause') AS agent_root_cause,
    JSON_VALUE(answer, '$.rationale') AS agent_rationale
  FROM (SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM investigated)
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS'
             AND agent_severity IN ('CRITICAL', 'HIGH', 'MEDIUM', 'LOW')
             AND agent_action IN ('OTA_HOLD', 'CHARGE_LIMIT_ADVISORY', 'WORKSHOP_CAMPAIGN', 'MONITOR')
             AND agent_affected BETWEEN 1 AND 1000000
             AND CHAR_LENGTH(agent_rationale) > 0, FALSE) AS agent_ok,
    SPLIT_INDEX(cohort_id, '-', 1) AS component_code
  FROM parsed
)
SELECT
  case_id AS `key`,
  case_id,
  cohort_id,
  SPLIT_INDEX(cohort_id, '-', 0) AS powertrain,
  window_start AS episode_start,
  window_end AS anomaly_window_end,
  fault_count,
  vehicles_online,
  fault_rate_per_1000,
  expected_rate_per_1000,
  upper_bound_per_1000,
  CASE WHEN agent_ok THEN agent_severity
       WHEN component_code = 'HVB' THEN 'CRITICAL'
       ELSE 'HIGH' END AS severity,
  CASE WHEN agent_ok THEN agent_action
       WHEN component_code = 'BMS' THEN 'OTA_HOLD'
       WHEN component_code = 'HVB' THEN 'CHARGE_LIMIT_ADVISORY'
       ELSE 'WORKSHOP_CAMPAIGN' END AS proposed_action,
  CASE WHEN agent_ok THEN agent_affected END AS affected_vehicles,
  COALESCE(CASE WHEN agent_ok THEN agent_root_cause END,
           CONCAT('Rule-based triage: fault anomaly in cohort ', cohort_id)) AS suspected_root_cause,
  CASE WHEN agent_ok THEN agent_rationale
       ELSE CONCAT('The investigator agent gave no valid answer (status ', COALESCE(agent_status, 'none'),
                   '), so the containment rule for component ', component_code, ' applies.') END AS rationale,
  CASE WHEN agent_ok THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  response AS agent_response,
  CURRENT_TIMESTAMP AS opened_at
FROM checked;
