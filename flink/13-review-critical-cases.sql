-- version: 2
-- Second opinion for CRITICAL cases in the reflection pattern, as three agent steps in one job:
--   1. the drafter re-checks the evidence and writes a proposal,
--   2. the critic checks the draft against safety rules and answers APPROVED or REQUIRED_CHANGES with the issues,
--   3. the drafter writes the final proposal with the critic feedback (unchanged when the critic approved).
-- Engineers see the final proposal and the critic verdict before they approve. If the review fails, the original
-- proposal stays and decided_by says RULE_FALLBACK.
INSERT INTO case_reviews
WITH critical AS (
  SELECT
    case_id,
    cohort_id,
    severity,
    proposed_action,
    affected_vehicles,
    CONCAT(
      'Second opinion for case ', case_id, ' on cohort ', cohort_id,
      '. Original proposal: severity=', COALESCE(severity, 'unknown'),
      '; containment=', COALESCE(proposed_action, 'unknown'),
      '; affected_vehicles=', COALESCE(CAST(affected_vehicles AS STRING), 'unknown'),
      '; root cause=', COALESCE(suspected_root_cause, 'unknown'),
      '; rationale=', COALESCE(rationale, 'none'),
      '. Anomaly: fault rate per 1,000 vehicles=', COALESCE(CAST(fault_rate_per_1000 AS STRING), 'unknown'),
      ', expected=', COALESCE(CAST(expected_rate_per_1000 AS STRING), 'unknown'),
      ', upper bound=', COALESCE(CAST(upper_bound_per_1000 AS STRING), 'unknown'),
      ', vehicles online=', COALESCE(CAST(vehicles_online AS STRING), 'unknown'), '.'
    ) AS task
  FROM quality_cases
  WHERE severity = 'CRITICAL'
),
drafted AS (
  SELECT c.*, d.agent_status AS draft_status, d.response AS draft
  FROM critical c,
  LATERAL TABLE(AI_RUN_AGENT('critical_case_drafter_v2', c.task, CONCAT('REVIEW-', c.case_id), 'agent_trace_log'))
    AS d(agent_status, response)
),
criticized AS (
  SELECT d.*, k.agent_status AS critic_status, k.response AS critique
  FROM drafted d,
  LATERAL TABLE(AI_RUN_AGENT(
    'critical_case_critic_v2',
    CONCAT('Task given to the drafter: ', d.task, ' Draft to review: ', COALESCE(d.draft, 'no draft')),
    CONCAT('CRITIC-', d.case_id),
    'agent_trace_log'
  )) AS k(agent_status, response)
),
judged AS (
  SELECT
    *,
    COALESCE(JSON_VALUE(critique_json, '$.verdict'), 'NO_VERDICT') AS critic_verdict,
    COALESCE(JSON_VALUE(critique_json, '$.issues'), 'none') AS critic_issues,
    COALESCE(JSON_VALUE(critique_json, '$.suggestions'), 'none') AS critic_suggestions
  FROM (SELECT *, REGEXP_EXTRACT(critique, '(\{"[^\n]*\})[^{]*$', 1) AS critique_json FROM criticized)
),
finalized AS (
  SELECT j.*, f.agent_status, f.response
  FROM judged j,
  LATERAL TABLE(AI_RUN_AGENT(
    'critical_case_drafter_v2',
    CONCAT(j.task, ' Your previous draft: ', COALESCE(j.draft, 'none'),
           ' Critic verdict: ', j.critic_verdict, '. Issues: ', j.critic_issues,
           '. Suggestions: ', j.critic_suggestions,
           '. Write the final proposal. If the critic approved, keep your draft unchanged.'),
    CONCAT('FINAL-', j.case_id),
    'agent_trace_log'
  )) AS f(agent_status, response)
),
parsed AS (
  SELECT
    *,
    JSON_VALUE(answer, '$.severity') AS review_severity,
    JSON_VALUE(answer, '$.containment') AS review_action,
    JSON_VALUE(answer, '$.affected_vehicles' RETURNING INT) AS review_affected,
    JSON_VALUE(answer, '$.root_cause') AS review_root_cause,
    JSON_VALUE(answer, '$.rationale') AS review_rationale,
    JSON_VALUE(answer, '$.changes') AS review_changes
  FROM (SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM finalized)
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS'
             AND review_severity IN ('CRITICAL', 'HIGH', 'MEDIUM', 'LOW')
             AND review_action IN ('OTA_HOLD', 'CHARGE_LIMIT_ADVISORY', 'WORKSHOP_CAMPAIGN', 'MONITOR')
             AND review_affected BETWEEN 1 AND 1000000
             AND CHAR_LENGTH(review_rationale) > 0, FALSE) AS agent_ok
  FROM parsed
)
SELECT
  CONCAT('RV-', case_id) AS `key`,
  case_id,
  cohort_id,
  CASE WHEN agent_ok THEN review_severity ELSE severity END AS reviewed_severity,
  CASE WHEN agent_ok THEN review_action ELSE proposed_action END AS reviewed_action,
  CASE WHEN agent_ok THEN review_affected ELSE affected_vehicles END AS reviewed_affected_vehicles,
  CASE WHEN agent_ok THEN review_root_cause END AS reviewed_root_cause,
  CASE WHEN agent_ok THEN review_rationale
       ELSE CONCAT('The review agents gave no valid answer (status ', COALESCE(agent_status, 'none'),
                   '), so the original proposal stands.') END AS review_rationale,
  CONCAT('Critic verdict: ', critic_verdict, '. Issues: ', critic_issues, '. Changes: ',
         CASE WHEN agent_ok THEN COALESCE(review_changes, 'none') ELSE 'review failed, original proposal kept' END)
    AS review_changes,
  CASE WHEN agent_ok THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  response AS agent_response,
  CURRENT_TIMESTAMP AS reviewed_at
FROM checked;
