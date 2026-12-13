-- Tables that the Flink jobs, the agents, and the quality engineers (through the app) write.
-- The agent tables are append-only: AI_RUN_AGENT reads only append-only input, and every row is an audit record of
-- one decision. cohort_health uses read-uncommitted so detection does not wait for the transaction commit. The
-- tables that trigger actions (decisions, plans) are read committed, so a restart cannot duplicate an action.

CREATE TABLE IF NOT EXISTS cohort_health (
  cohort_id STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  window_end TIMESTAMP_LTZ(3) NOT NULL,
  fault_count INT,
  vehicles_reporting INT,
  vehicles_online INT,
  fault_rate_per_1000 DOUBLE,
  expected_rate_per_1000 DOUBLE,
  upper_bound_per_1000 DOUBLE,
  is_anomaly BOOLEAN NOT NULL,
  WATERMARK FOR window_end AS window_end
) DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'value.format' = 'avro-registry',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
);

-- Vehicles that reported faults in the last 10 minutes per cohort and market (market ALL is the cohort total).
-- Flink counts, so the agents do not have to count rows.
CREATE TABLE IF NOT EXISTS cohort_market_health (
  cohort_id STRING NOT NULL,
  market STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  window_end TIMESTAMP_LTZ(3) NOT NULL,
  faults INT,
  vehicles_reporting INT
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS quality_cases (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  powertrain STRING,
  episode_start TIMESTAMP_LTZ(3),
  anomaly_window_end TIMESTAMP_LTZ(3),
  fault_count INT,
  vehicles_online INT,
  fault_rate_per_1000 DOUBLE,
  expected_rate_per_1000 DOUBLE,
  upper_bound_per_1000 DOUBLE,
  severity STRING,
  proposed_action STRING,
  affected_vehicles INT,
  suspected_root_cause STRING,
  rationale STRING,
  decided_by STRING,
  agent_status STRING,
  agent_response STRING,
  opened_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- Second opinion on CRITICAL cases by the reflection agent (drafter and critic).
CREATE TABLE IF NOT EXISTS case_reviews (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  reviewed_severity STRING,
  reviewed_action STRING,
  reviewed_affected_vehicles INT,
  reviewed_root_cause STRING,
  review_rationale STRING,
  review_changes STRING,
  decided_by STRING,
  agent_status STRING,
  agent_response STRING,
  reviewed_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- Written by the app (qewa/api.py) for signed-in engineers. A CRITICAL case needs two engineers: the first writes
-- FIRST_APPROVAL, the second APPROVED. The row keeps what the engineers saw, as an audit record and as guardrail limits.
CREATE TABLE IF NOT EXISTS case_decisions (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  severity STRING,
  decision STRING NOT NULL,
  approved_action STRING NOT NULL,
  engineer STRING NOT NULL,
  engineer_id STRING NOT NULL,
  approvers STRING,
  engineer_note STRING,
  ota_campaign_id STRING,
  repair_part_id STRING,
  stock_on_hand INT,
  affected_vehicles INT,
  baseline_upper_per_1000 DOUBLE,
  peak_rate_per_1000 DOUBLE,
  decided_at TIMESTAMP_LTZ(3) NOT NULL
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- planned_at is an event-time attribute, so flink/18-verify-containment.sql can join the plan with the fault rate
-- of the cohort a few minutes later. The record key is the idempotency key that the HTTP Sink V2 connector sends.
CREATE TABLE IF NOT EXISTS containment_actions (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  containment_action STRING,
  ota_campaign_id STRING,
  repair_part_id STRING,
  parts_reserved INT,
  stock_on_hand INT,
  workshop_markets STRING,
  workshop_slots INT,
  owner_message STRING,
  rationale STRING,
  decided_by STRING,
  agent_status STRING,
  agent_response STRING,
  approved_by STRING,
  approved_at TIMESTAMP_LTZ(3),
  baseline_upper_per_1000 DOUBLE,
  peak_rate_per_1000 DOUBLE,
  planned_at TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR planned_at AS planned_at - INTERVAL '5' SECOND
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- Effectiveness check: EFFECTIVE when the fault rate is back under the pre-incident upper bound, else ESCALATED.
CREATE TABLE IF NOT EXISTS case_outcomes (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  containment_action STRING,
  outcome STRING NOT NULL,
  peak_rate_per_1000 DOUBLE,
  baseline_upper_per_1000 DOUBLE,
  rate_after_per_1000 DOUBLE,
  reduction_pct DOUBLE,
  observed_minute_end TIMESTAMP_LTZ(3),
  checked_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS supplier_8d_reports (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  supplier_lot STRING,
  report_title STRING,
  problem_statement STRING,
  report_markdown STRING,
  decided_by STRING,
  agent_status STRING,
  drafted_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS demand_forecast (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  demand_quantity INT,
  forecast_mean DOUBLE,
  forecast_lower DOUBLE,
  forecast_upper DOUBLE,
  forecast_ts TIMESTAMP_LTZ(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS reorder_decisions (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  part_id STRING NOT NULL,
  parts_reserved INT,
  stock_after_reservation INT,
  decision STRING,
  order_quantity INT,
  rationale STRING,
  decided_by STRING,
  agent_status STRING,
  agent_response STRING,
  decided_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- System log table of the agent runtime (the schema is fixed by Confluent): every model message, tool call, tool
-- response, and error of every agent run, keyed by request_id (the case ID with a prefix per agent).
CREATE TABLE IF NOT EXISTS agent_trace_log (
  `agent_name` STRING NOT NULL,
  `job_id` STRING NOT NULL,
  `request_id` STRING NOT NULL,
  `statement_name` STRING NOT NULL,
  `iteration` INT NOT NULL,
  `type` STRING NOT NULL,
  `data` STRING NOT NULL,
  `metrics` STRING
) WITH ('value.format' = 'avro-registry');

-- One alert per agent run that fell back to a deterministic rule, and the running fallback rate per agent.
CREATE TABLE IF NOT EXISTS agent_alerts (
  `key` STRING NOT NULL,
  agent_name STRING NOT NULL,
  case_id STRING NOT NULL,
  agent_status STRING,
  detail STRING,
  alerted_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS agent_health (
  `key` STRING NOT NULL,
  agent_name STRING NOT NULL,
  runs BIGINT,
  fallbacks BIGINT,
  fallback_pct DOUBLE,
  last_decision_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- The lifecycle of every case in one row, joined in Flink: open, reviewed, approved, contained, effective or escalated.
CREATE TABLE IF NOT EXISTS case_status (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING,
  powertrain STRING,
  severity STRING,
  proposed_action STRING,
  triage_decided_by STRING,
  reviewed_severity STRING,
  reviewed_action STRING,
  first_approver STRING,
  approved_by STRING,
  rejected_by STRING,
  containment_action STRING,
  parts_reserved INT,
  plan_decided_by STRING,
  outcome STRING,
  rate_after_per_1000 DOUBLE,
  reorder_decision STRING,
  order_quantity INT,
  supplier_8d_title STRING,
  status STRING,
  opened_at TIMESTAMP_LTZ(3),
  reviewed_at TIMESTAMP_LTZ(3),
  decided_at TIMESTAMP_LTZ(3),
  planned_at TIMESTAMP_LTZ(3),
  checked_at TIMESTAMP_LTZ(3),
  updated_at TIMESTAMP_LTZ(3),
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');
