-- PartsCast continuity, step 3: every parts reservation runs the parts reorder agent (the PartsCast reorder agent),
-- which reads the demand forecast and the supplier terms through the Real-Time Context Engine.
-- Guardrails: DECISION must be REORDER or MONITOR and ORDER_QTY a number up to 5000. Otherwise a rule decides:
-- reorder the reserved quantity when the free stock fell below the reservation itself.
INSERT INTO reorder_decisions
WITH reservations AS (
  SELECT
    case_id,
    repair_part_id AS part_id,
    parts_reserved,
    GREATEST(COALESCE(stock_on_hand, 0) - parts_reserved, 0) AS stock_after_reservation
  FROM containment_actions
  WHERE parts_reserved > 0 AND repair_part_id IS NOT NULL
),
recommended AS (
  SELECT s.*, r.agent_status, r.response
  FROM reservations s,
  LATERAL TABLE(AI_RUN_AGENT(
    'parts_reorder_agent',
    CONCAT(
      'case_id=', s.case_id,
      '; part_id=', s.part_id,
      '; parts_reserved=', CAST(s.parts_reserved AS STRING),
      '; stock_after_reservation=', CAST(s.stock_after_reservation AS STRING),
      '; forecast_query=SELECT part_id, window_start, demand_quantity, forecast_mean, forecast_upper FROM `demand_forecast` WHERE part_id = ''', s.part_id, ''' ORDER BY window_start DESC LIMIT 5',
      '; supplier_query=SELECT part_id, lead_time_days, min_order_qty, unit_price_eur FROM `suppliers` WHERE part_id = ''', s.part_id, ''' LIMIT 3'
    ),
    CONCAT('RO-', s.case_id)
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    REGEXP_EXTRACT(response, 'DECISION=(REORDER|MONITOR)', 1) AS agent_decision,
    TRY_CAST(REGEXP_EXTRACT(response, 'ORDER_QTY=([0-9]{1,6})', 1) AS INT) AS agent_quantity,
    TRIM(REGEXP_EXTRACT(response, 'RATIONALE=([^;]{1,700})', 1)) AS agent_rationale
  FROM recommended
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_decision IS NOT NULL AND agent_quantity IS NOT NULL
             AND agent_quantity <= 5000 AND agent_rationale IS NOT NULL, FALSE) AS agent_ok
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
