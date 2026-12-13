-- Triage: the first anomaly of a cohort opens one quality case. The quality investigator agent reads the cohort,
-- its fault trend, the latest fault events, and the OTA campaigns through the Real-Time Context Engine, and
-- proposes one containment action.
--
-- first_anomaly keeps one row per cohort and TO_CHANGELOG forwards only its first version (the INSERT), so the
-- agent runs once per cohort however long the anomaly lasts. AI_RUN_AGENT needs this append-only input.
-- Guardrails: SEVERITY and CONTAINMENT must match their allowlists, AFFECTED_VEHICLES must be a number, and the
-- run must succeed. Otherwise a deterministic rule decides, and decided_by says RULE_FALLBACK.
INSERT INTO quality_cases
WITH first_anomaly AS (
  SELECT
    cohort_id,
    MIN(window_start) AS anomaly_window_start,
    MIN(window_end) AS anomaly_window_end,
    MAX(fault_count) AS fault_count,
    MAX(expected_upper_bound) AS expected_upper_bound
  FROM cohort_health
  WHERE is_anomaly
  GROUP BY cohort_id
),
new_cases AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE first_anomaly PARTITION BY cohort_id,
    op_mapping => MAP['INSERT', 'NEW_CASE']
  )
),
investigated AS (
  SELECT n.cohort_id, n.anomaly_window_start, n.anomaly_window_end, n.fault_count, n.expected_upper_bound,
         r.agent_status, r.response
  FROM new_cases n,
  LATERAL TABLE(AI_RUN_AGENT(
    'quality_investigator_agent',
    CONCAT(
      'case_id=QC-', n.cohort_id,
      '; cohort_id=', n.cohort_id,
      '; anomaly_minute_start_utc=', DATE_FORMAT(CAST(n.anomaly_window_start AS TIMESTAMP(3)), 'yyyy-MM-dd HH:mm:ss'),
      '; faults_in_that_minute=', CAST(n.fault_count AS STRING),
      '; expected_upper_bound=', COALESCE(CAST(ROUND(n.expected_upper_bound, 1) AS STRING), 'unknown'),
      '; cohort_query=SELECT * FROM `fleet_cohorts` WHERE cohort_id = ''', n.cohort_id, ''' ORDER BY as_of DESC LIMIT 3',
      '; trend_query=SELECT window_start, fault_count, vehicles_reporting, expected_upper_bound, is_anomaly FROM `cohort_health` WHERE cohort_id = ''', n.cohort_id, ''' ORDER BY window_start DESC LIMIT 20',
      '; faults_query=SELECT fault_code, fault_description, market, software_version, battery_batch, supplier_lot, odometer_km, event_time FROM `vehicle_fault_events` WHERE cohort_id = ''', n.cohort_id, ''' ORDER BY event_time DESC LIMIT 40',
      '; campaigns_query=SELECT * FROM `ota_campaigns` ORDER BY as_of DESC LIMIT 10'
    ),
    CONCAT('QC-', n.cohort_id)
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    REGEXP_EXTRACT(response, 'SEVERITY=(CRITICAL|HIGH|MEDIUM|LOW)', 1) AS agent_severity,
    REGEXP_EXTRACT(response, 'CONTAINMENT=(OTA_HOLD|CHARGE_LIMIT_ADVISORY|WORKSHOP_CAMPAIGN|MONITOR)', 1) AS agent_action,
    TRY_CAST(REGEXP_EXTRACT(response, 'AFFECTED_VEHICLES=([0-9]{1,7})', 1) AS INT) AS agent_affected,
    TRIM(REGEXP_EXTRACT(response, 'ROOT_CAUSE=([^;]{1,300})', 1)) AS agent_root_cause,
    TRIM(REGEXP_EXTRACT(response, 'RATIONALE=([^;]{1,700})', 1)) AS agent_rationale
  FROM investigated
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_severity IS NOT NULL AND agent_action IS NOT NULL
             AND agent_affected IS NOT NULL AND agent_rationale IS NOT NULL, FALSE) AS agent_ok,
    SPLIT_INDEX(cohort_id, '-', 1) AS component_code
  FROM parsed
)
SELECT
  CONCAT('QC-', cohort_id) AS `key`,
  CONCAT('QC-', cohort_id) AS case_id,
  cohort_id,
  SPLIT_INDEX(cohort_id, '-', 0) AS powertrain,
  anomaly_window_start,
  anomaly_window_end,
  fault_count,
  expected_upper_bound,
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
