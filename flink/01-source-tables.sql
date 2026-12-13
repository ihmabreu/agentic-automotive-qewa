-- Source tables. The fleet simulator (qewa/fleet_simulator.py) writes these topics with the Avro schemas that
-- these statements register, and Lightning Tables serve them to the agents (through RTCE) and the app.
-- Upsert tables keep one row per key in Kafka, but Lightning Tables return every version of a row, so each one
-- carries an as-of time that readers order by to take the newest row per key.

CREATE TABLE IF NOT EXISTS vehicle_fault_events (
  event_id STRING NOT NULL,
  vin STRING NOT NULL,
  cohort_id STRING NOT NULL,
  powertrain STRING NOT NULL,
  vehicle_model STRING NOT NULL,
  component STRING NOT NULL,
  fault_code STRING NOT NULL,
  fault_description STRING NOT NULL,
  software_version STRING,
  battery_batch STRING,
  supplier_lot STRING,
  market STRING NOT NULL,
  odometer_km INT NOT NULL,
  event_time TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS fleet_cohorts (
  `key` STRING NOT NULL,
  cohort_id STRING NOT NULL,
  powertrain STRING NOT NULL,
  vehicle_model STRING NOT NULL,
  component STRING NOT NULL,
  cohort_attribute STRING NOT NULL,
  vehicles_in_field INT NOT NULL,
  markets STRING NOT NULL,
  repair_part_id STRING,
  as_of TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS ota_campaigns (
  `key` STRING NOT NULL,
  campaign_id STRING NOT NULL,
  cohort_id STRING NOT NULL,
  software_version STRING NOT NULL,
  wave INT NOT NULL,
  campaign_status STRING NOT NULL,
  vehicles_targeted INT NOT NULL,
  vehicles_updated INT NOT NULL,
  as_of TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS workshop_capacity (
  `key` STRING NOT NULL,
  market STRING NOT NULL,
  market_name STRING NOT NULL,
  workshops INT NOT NULL,
  free_slots_next_7_days INT NOT NULL,
  as_of TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS inventory (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  part_name STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  on_hand INT NOT NULL,
  updated_at TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

CREATE TABLE IF NOT EXISTS suppliers (
  `key` STRING NOT NULL,
  part_id STRING NOT NULL,
  supplier_id STRING NOT NULL,
  lead_time_days INT NOT NULL,
  min_order_qty INT NOT NULL,
  unit_price_eur DOUBLE NOT NULL,
  updated_at TIMESTAMP_LTZ(3) NOT NULL,
  PRIMARY KEY (`key`) NOT ENFORCED
) DISTRIBUTED BY HASH(`key`) INTO 1 BUCKETS
WITH ('changelog.mode' = 'upsert', 'key.format' = 'raw', 'value.format' = 'avro-registry');

-- Workshop repairs come from the simulator. Spare-part reservations of approved quality cases come from
-- flink/13-reserve-parts-for-cases.sql, so the demand forecast sees both.
CREATE TABLE IF NOT EXISTS parts_usage (
  part_id STRING NOT NULL,
  warehouse_id STRING NOT NULL,
  quantity INT NOT NULL,
  usage_type STRING NOT NULL,
  case_id STRING,
  event_time TIMESTAMP_LTZ(3) NOT NULL,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) DISTRIBUTED INTO 1 BUCKETS
WITH ('changelog.mode' = 'append', 'value.format' = 'avro-registry');
