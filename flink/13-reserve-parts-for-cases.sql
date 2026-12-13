-- PartsCast continuity, step 1: a containment plan that reserves spare parts is demand for those parts. Write it to
-- parts_usage, next to the daily workshop repairs, so the demand forecast includes quality campaigns.
INSERT INTO parts_usage
SELECT
  COALESCE(repair_part_id, 'unknown') AS part_id,
  'central-parts-warehouse' AS warehouse_id,
  COALESCE(parts_reserved, 0) AS quantity,
  'QUALITY_CASE_RESERVATION' AS usage_type,
  case_id,
  COALESCE(planned_at, CURRENT_TIMESTAMP) AS event_time
FROM containment_actions
WHERE parts_reserved > 0 AND repair_part_id IS NOT NULL;
