-- version: 2
-- PartsCast continuity, step 1: a containment plan that reserves spare parts is demand for those parts. Write it to
-- parts_usage, next to the daily workshop repairs, so the demand forecast includes quality campaigns.
-- Only the first plan per case counts, so a replayed plan cannot reserve the parts twice.
INSERT INTO parts_usage
WITH reservations AS (
  SELECT
    case_id,
    MAX(repair_part_id) AS part_id,
    MAX(parts_reserved) AS quantity,
    MAX(CAST(planned_at AS TIMESTAMP_LTZ(3))) AS planned_at
  FROM containment_actions
  WHERE parts_reserved > 0 AND repair_part_id IS NOT NULL
  GROUP BY case_id
),
first_reservations AS (
  SELECT *
  FROM TO_CHANGELOG(
    input      => TABLE reservations PARTITION BY case_id,
    op_mapping => MAP['INSERT', 'FIRST_RESERVATION']
  )
)
SELECT
  COALESCE(part_id, 'unknown') AS part_id,
  'central-parts-warehouse' AS warehouse_id,
  COALESCE(quantity, 0) AS quantity,
  'QUALITY_CASE_RESERVATION' AS usage_type,
  case_id,
  COALESCE(planned_at, CURRENT_TIMESTAMP) AS event_time
FROM first_reservations;
