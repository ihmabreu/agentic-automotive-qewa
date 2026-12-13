-- Execution plan: a quality engineer approved a case in the app (case_decisions). The containment planner agent
-- reads stock, supplier, workshop capacity, and fault events through the Real-Time Context Engine, and plans the
-- parts reservation, the workshop markets and slots, and the message to vehicle owners.
--
-- The first decision per case counts (a second click cannot start a second plan) and only approvals run the agent.
-- Guardrails: the action is the one the engineer approved, never the agent's. The OTA campaign is the one the
-- engineer saw. Parts are never more than the stock the engineer saw nor 500. Slots are never more than 2000.
-- A failed or unreadable answer falls back to a rule: reserve parts for 2% of the affected vehicles.
INSERT INTO containment_actions
WITH first_decision AS (
  SELECT
    case_id,
    MIN(decided_at) AS decided_at,
    MAX(cohort_id) AS cohort_id,
    MAX(decision) AS decision,
    MAX(approved_action) AS approved_action,
    MAX(engineer) AS engineer,
    MAX(ota_campaign_id) AS ota_campaign_id,
    MAX(repair_part_id) AS repair_part_id,
    MAX(stock_on_hand) AS stock_on_hand,
    MAX(affected_vehicles) AS affected_vehicles
  FROM case_decisions
  GROUP BY case_id
),
new_decisions AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE first_decision PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FIRST_DECISION']
  )
),
approved AS (
  SELECT case_id, decided_at, cohort_id, approved_action, engineer, ota_campaign_id, repair_part_id,
         stock_on_hand, affected_vehicles
  FROM new_decisions
  WHERE decision = 'APPROVED'
),
planned AS (
  SELECT a.*, r.agent_status, r.response
  FROM approved a,
  LATERAL TABLE(AI_RUN_AGENT(
    'containment_planner_agent',
    CONCAT(
      'case_id=', a.case_id,
      '; cohort_id=', a.cohort_id,
      '; approved_action=', a.approved_action,
      '; affected_vehicles=', COALESCE(CAST(a.affected_vehicles AS STRING), 'unknown'),
      '; repair_part_id=', COALESCE(a.repair_part_id, 'NONE'),
      '; inventory_query=SELECT part_id, part_name, on_hand, updated_at FROM `inventory` WHERE part_id = ''', COALESCE(a.repair_part_id, 'NONE'), ''' ORDER BY updated_at DESC LIMIT 3',
      '; supplier_query=SELECT part_id, lead_time_days, min_order_qty, unit_price_eur FROM `suppliers` WHERE part_id = ''', COALESCE(a.repair_part_id, 'NONE'), ''' LIMIT 3',
      '; workshops_query=SELECT market, market_name, free_slots_next_7_days, as_of FROM `workshop_capacity` ORDER BY as_of DESC LIMIT 15',
      '; faults_query=SELECT vin, market, fault_code, event_time FROM `vehicle_fault_events` WHERE cohort_id = ''', a.cohort_id, ''' ORDER BY event_time DESC LIMIT 60'
    ),
    CONCAT('CA-', a.case_id)
  )) AS r(agent_status, response)
),
parsed AS (
  SELECT
    *,
    TRY_CAST(REGEXP_EXTRACT(response, 'PARTS=([0-9]{1,6})', 1) AS INT) AS agent_parts,
    TRY_CAST(REGEXP_EXTRACT(response, 'SLOTS=([0-9]{1,6})', 1) AS INT) AS agent_slots,
    NULLIF(TRIM(REGEXP_EXTRACT(response, 'MARKETS=([A-Z, ]{2,60})', 1)), 'NONE') AS agent_markets,
    NULLIF(TRIM(REGEXP_EXTRACT(response, 'MESSAGE=([^;]{1,400})', 1)), 'NONE') AS agent_message,
    TRIM(REGEXP_EXTRACT(response, 'RATIONALE=([^;]{1,700})', 1)) AS agent_rationale,
    CAST(CEIL(COALESCE(affected_vehicles, 0) * 0.02) AS INT) AS rule_parts,
    approved_action IN ('CHARGE_LIMIT_ADVISORY', 'WORKSHOP_CAMPAIGN') AS needs_workshop
  FROM planned
),
checked AS (
  SELECT
    *,
    COALESCE(agent_status = 'SUCCESS' AND agent_parts IS NOT NULL AND agent_slots IS NOT NULL
             AND agent_rationale IS NOT NULL, FALSE) AS agent_ok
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
  engineer AS approved_by,
  decided_at AS approved_at,
  CURRENT_TIMESTAMP AS planned_at
FROM checked;
