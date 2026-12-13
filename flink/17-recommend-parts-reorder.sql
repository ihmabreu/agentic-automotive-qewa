-- version: 2
-- PartsCast continuity, step 3: the first reservation of each case runs the parts reorder agent (the PartsCast reorder
-- agent), which reads the demand forecast and the supplier terms through the Real-Time Context Engine.
-- Guardrails: decision REORDER or MONITOR and an order quantity up to 5000. Otherwise a rule decides: reorder the
-- reserved quantity when the free stock fell below the reservation itself.
INSERT INTO reorder_decisions
WITH reservations AS (
  SELECT
    case_id,
    MAX(repair_part_id) AS part_id,
    MAX(parts_reserved) AS parts_reserved,
    MAX(stock_on_hand) AS stock_on_hand
  FROM containment_actions
  WHERE parts_reserved > 0 AND repair_part_id IS NOT NULL
  GROUP BY case_id
),
first_reservations AS (
  SELECT case_id, part_id, parts_reserved,
         GREATEST(COALESCE(stock_on_hand, 0) - parts_reserved, 0) AS stock_after_reservation
  FROM TO_CHANGELOG(
    input      => TABLE reservations PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FIRST_RESERVATION']
  )
),
recommended AS (
  SELECT s.*, r.agent_status, r.response
  FROM first_reservations s,
  LATERAL TABLE(AI_RUN_AGENT(
    'parts_reorder_agent_v2',
    CONCAT(
      'case_id=', s.case_id,
      '; part_id=', s.part_id,
      '; parts reserved=', CAST(s.parts_reserved AS STRING),
      '; stock_after_reservation=', CAST(s.stock_after_reservation AS STRING)
    ),
    CONCAT('REORDER-', s.case_id),
    'agent_trace_log'
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    JSON_VALUE(answer, '$.decision') AS agent_decision,
    JSON_VALUE(answer, '$.order_qty' RETURNING INT) AS agent_quantity,
    JSON_VALUE(answer, '$.rationale') AS agent_rationale
  FROM (SELECT *, REGEXP_EXTRACT(response, '(\{"[^\n]*\})[^{]*$', 1) AS answer FROM recommended)
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_decision IN ('REORDER', 'MONITOR')
             AND agent_quantity BETWEEN 0 AND 5000 AND CHAR_LENGTH(agent_rationale) > 0, FALSE) AS agent_ok
  FROM parsed
)
SELECT
  CONCAT('RO-', case_id) AS `key`,
  case_id,
  COALESCE(part_id, 'unknown') AS part_id,
  parts_reserved,
  stock_after_reservation,
  CASE WHEN agent_ok THEN agent_decision
       WHEN stock_after_reservation < parts_reserved THEN 'REORDER'
       ELSE 'MONITOR' END AS decision,
  CASE WHEN agent_ok THEN agent_quantity
       WHEN stock_after_reservation < parts_reserved THEN parts_reserved
       ELSE 0 END AS order_quantity,
  CASE WHEN agent_ok THEN agent_rationale
       ELSE CONCAT('The reorder agent gave no valid answer (status ', COALESCE(agent_status, 'none'),
                   '), so the rule applies: replace the reserved parts when free stock is below the reservation.') END
    AS rationale,
  CASE WHEN agent_ok THEN 'AGENT' ELSE 'RULE_FALLBACK' END AS decided_by,
  agent_status,
  response AS agent_response,
  CURRENT_TIMESTAMP AS decided_at
FROM checked;
