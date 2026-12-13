-- Tables that the Flink jobs, the agents, and the quality engineers (through the app) write.
-- The agent tables are append-only: AI_RUN_AGENT reads only append-only input, and every row is an audit
-- record of one decision. Tables that another job reads use read-uncommitted, so the next step does not wait
-- for the once-a-minute transaction commit.

CREATE TABLE IF NOT EXISTS cohort_health (
  cohort_id STRING NOT NULL,
  window_start TIMESTAMP_LTZ(3) NOT NULL,
  window_end TIMESTAMP_LTZ(3) NOT NULL,
  fault_count INT NOT NULL,
  vehicles_reporting INT NOT NULL,
  expected_faults DOUBLE,
  expected_upper_bound DOUBLE,
  is_anomaly BOOLEAN NOT NULL
) DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'value.format' = 'avro-registry',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
);

CREATE TABLE IF NOT EXISTS quality_cases (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  powertrain STRING,
  anomaly_window_start TIMESTAMP_LTZ(3),
  anomaly_window_end TIMESTAMP_LTZ(3),
  fault_count INT,
  expected_upper_bound DOUBLE,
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

-- Written by the app (qewa/api.py) when a quality engineer approves or rejects a case. The row keeps what the
-- engineer saw (campaign, spare part, stock), so the approval is an audit record and the guardrails have limits.
CREATE TABLE IF NOT EXISTS case_decisions (
  `key` STRING NOT NULL,
  case_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  decision STRING NOT NULL,
  approved_action STRING NOT NULL,
  engineer STRING NOT NULL,
  engineer_note STRING,
  ota_campaign_id STRING,
  repair_part_id STRING,
  stock_on_hand INT,
  affected_vehicles INT,
  decided_at TIMESTAMP_LTZ(3) NOT NULL
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'key.format' = 'raw', 'value.format' = 'avro-registry');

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
  planned_at TIMESTAMP_LTZ(3)
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'key.format' = 'raw',
  'value.format' = 'avro-registry',
  'kafka.consumer.isolation-level' = 'read-uncommitted'
);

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
