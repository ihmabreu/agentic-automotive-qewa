-- version: 2
-- Supplier quality: the first workshop-campaign plan of a case (a hardware part from one supplier lot) runs the 8D
-- agent, which drafts the 8D problem-solving report for the supplier from the live data. The draft is a proposal for
-- the supplier quality engineer; a failed run leaves a short rule-based stub instead.
INSERT INTO supplier_8d_reports
WITH campaigns AS (
  SELECT
    case_id,
    MAX(cohort_id) AS cohort_id,
    MAX(repair_part_id) AS repair_part_id,
    MAX(parts_reserved) AS parts_reserved,
    MAX(workshop_markets) AS workshop_markets,
    MAX(workshop_slots) AS workshop_slots,
    MAX(approved_by) AS approved_by
  FROM containment_actions
  WHERE containment_action = 'WORKSHOP_CAMPAIGN'
  GROUP BY case_id
),
first_campaigns AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE campaigns PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FIRST_CAMPAIGN']
  )
),
drafted AS (
  SELECT c.case_id, c.cohort_id, c.repair_part_id, c.parts_reserved, c.workshop_markets, c.workshop_slots,
         r.agent_status, r.response
  FROM first_campaigns c,
  LATERAL TABLE(AI_RUN_AGENT(
    'supplier_8d_agent_v2',
    CONCAT(
      'case_id=', c.case_id,
      '; cohort_id=', c.cohort_id,
      '; supplier part=', COALESCE(c.repair_part_id, 'unknown'),
      '; interim containment approved by ', COALESCE(c.approved_by, 'the quality engineers'),
      ': workshop campaign with ', COALESCE(CAST(c.parts_reserved AS STRING), '0'), ' parts reserved and ',
      COALESCE(CAST(c.workshop_slots AS STRING), '0'), ' workshop slots in ', COALESCE(c.workshop_markets, 'all markets')
    ),
    CONCAT('8D-', c.case_id),
    'agent_trace_log'
  )) AS r(agent_status, response)
),
answered AS (
  SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM drafted
)
SELECT
  CONCAT('8D-', case_id) AS `key`,
  case_id,
  cohort_id,
  COALESCE(JSON_VALUE(answer, '$.supplier_lot'), SPLIT_INDEX(cohort_id, '-', 2)) AS supplier_lot,
  COALESCE(JSON_VALUE(answer, '$.report_title'), CONCAT('8D draft for cohort ', cohort_id)) AS report_title,
  JSON_VALUE(answer, '$.problem_statement') AS problem_statement,
  CASE WHEN agent_status = 'SUCCESS' AND answer IS NOT NULL
       THEN COALESCE(REGEXP_EXTRACT(response, '(?s)(# 8D.*?)\s*\{"supplier_lot"', 1), response)
       ELSE CONCAT('8D draft not generated (agent status ', COALESCE(agent_status, 'none'),
                   '). D3 interim containment: workshop campaign with ', COALESCE(CAST(parts_reserved AS STRING), '0'),
                   ' parts reserved. Complete D1 to D8 with the supplier.') END AS report_markdown,
  CASE WHEN agent_status = 'SUCCESS' AND answer IS NOT NULL THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  CURRENT_TIMESTAMP AS drafted_at
FROM answered;
