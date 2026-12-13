-- version: 2
-- Execution plan. Only final decisions count (APPROVED or REJECTED; FIRST_APPROVAL of a CRITICAL case waits for the
-- second engineer), and only the first final decision per case, so a second click cannot start a second plan.
-- The containment planner agent reads stock, supplier terms, workshop capacity, and the vehicles reporting per market
-- (counted by Flink in cohort_market_health) through the Real-Time Context Engine.
-- Guardrails: the action is the one the engineers approved, never the agent's. The OTA campaign is the one the
-- engineers saw. Parts are never more than the stock the engineers saw nor 500. Slots are never more than 2000.
-- A failed or invalid answer falls back to a rule: reserve parts for 2% of the affected vehicles, within stock.
INSERT INTO containment_actions
WITH final_decisions AS (
  SELECT
    case_id,
    MIN(decided_at) AS decided_at,
    MAX(cohort_id) AS cohort_id,
    MAX(decision) AS decision,
    MAX(approved_action) AS approved_action,
    MAX(COALESCE(approvers, engineer)) AS approvers,
    MAX(ota_campaign_id) AS ota_campaign_id,
    MAX(repair_part_id) AS repair_part_id,
    MAX(stock_on_hand) AS stock_on_hand,
    MAX(affected_vehicles) AS affected_vehicles,
    MAX(baseline_upper_per_1000) AS baseline_upper_per_1000,
    MAX(peak_rate_per_1000) AS peak_rate_per_1000
  FROM case_decisions
  WHERE decision IN ('APPROVED', 'REJECTED')
  GROUP BY case_id
),
new_decisions AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE final_decisions PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FINAL_DECISION']
  )
),
approved AS (
  SELECT case_id, decided_at, cohort_id, approved_action, approvers, ota_campaign_id, repair_part_id,
         stock_on_hand, affected_vehicles, baseline_upper_per_1000, peak_rate_per_1000
  FROM new_decisions
  WHERE decision = 'APPROVED'
),
planned AS (
  SELECT a.*, r.agent_status, r.response
  FROM approved a,
  LATERAL TABLE(AI_RUN_AGENT(
    'containment_planner_agent_v2',
    CONCAT(
      'case_id=', a.case_id,
      '; cohort_id=', a.cohort_id,
      '; approved action=', a.approved_action,
      '; approved by=', COALESCE(a.approvers, 'unknown'),
      '; affected vehicles=', COALESCE(CAST(a.affected_vehicles AS STRING), 'unknown'),
      '; repair part=', COALESCE(a.repair_part_id, 'NONE'),
      '; stock on hand that the engineers saw=', COALESCE(CAST(a.stock_on_hand AS STRING), 'unknown')
    ),
    CONCAT('PLAN-', a.case_id),
    'agent_trace_log'
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    JSON_VALUE(answer, '$.parts' RETURNING INT) AS agent_parts,
    JSON_VALUE(answer, '$.slots' RETURNING INT) AS agent_slots,
    NULLIF(TRIM(JSON_VALUE(answer, '$.markets')), 'NONE') AS agent_markets,
    JSON_VALUE(answer, '$.owner_message') AS agent_message,
    JSON_VALUE(answer, '$.rationale') AS agent_rationale,
    CAST(CEIL(COALESCE(affected_vehicles, 0) * 0.02) AS INT) AS rule_parts,
    approved_action IN ('CHARGE_LIMIT_ADVISORY', 'WORKSHOP_CAMPAIGN') AS needs_workshop
  FROM (SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM planned)
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_parts >= 0 AND agent_slots >= 0
             AND CHAR_LENGTH(agent_rationale) > 0, FALSE) AS agent_ok
  FROM parsed
)
SELECT
  CONCAT('CA-', case_id) AS `key`,
  case_id,
  COALESCE(cohort_id, 'unknown') AS cohort_id,
  approved_action AS containment_action,
  CASE WHEN approved_action = 'OTA_HOLD' THEN ota_campaign_id END AS ota_campaign_id,
  repair_part_id,
  CASE WHEN needs_workshop AND repair_part_id IS NOT NULL
       THEN GREATEST(0, LEAST(CASE WHEN agent_ok THEN agent_parts ELSE rule_parts END,
                              COALESCE(stock_on_hand, 0), 500))
       ELSE 0 END AS parts_reserved,
  stock_on_hand,
  CASE WHEN needs_workshop THEN COALESCE(CASE WHEN agent_ok THEN agent_markets END, 'ALL') END AS workshop_markets,
  CASE WHEN needs_workshop
       THEN GREATEST(0, LEAST(CASE WHEN agent_ok THEN agent_slots ELSE rule_parts END, 2000))
       ELSE 0 END AS workshop_slots,
  COALESCE(
    CASE WHEN agent_ok THEN agent_message END,
    CASE approved_action
      WHEN 'OTA_HOLD' THEN 'The latest software update for your vehicle is paused while we check it. You do not need to do anything.'
      WHEN 'CHARGE_LIMIT_ADVISORY' THEN 'Please limit charging to 80 percent and book a free battery check at your workshop.'
      WHEN 'WORKSHOP_CAMPAIGN' THEN 'Please book a free repair at your workshop. The parts for your vehicle are reserved.'
      ELSE 'No action is needed.'
    END
  ) AS owner_message,
  CASE WHEN agent_ok THEN agent_rationale
       ELSE CONCAT('The planner agent gave no valid answer (status ', COALESCE(agent_status, 'none'),
                   '), so the rule applies: reserve parts for 2 percent of the affected vehicles, within stock.') END
    AS rationale,
  CASE WHEN agent_ok THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  response AS agent_response,
  approvers AS approved_by,
  decided_at AS approved_at,
  baseline_upper_per_1000,
  peak_rate_per_1000,
  CURRENT_TIMESTAMP AS planned_at
FROM checked;
