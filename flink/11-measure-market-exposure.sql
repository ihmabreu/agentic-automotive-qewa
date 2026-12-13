-- version: 2
-- Vehicles that reported faults in the last 10 minutes, per cohort and market, and per cohort (market ALL), every
-- minute. The agents read these counts instead of counting rows themselves.
INSERT INTO cohort_market_health
SELECT
  COALESCE(cohort_id, 'unknown') AS cohort_id,
  COALESCE(market, 'ALL') AS market,
  window_start,
  window_end,
  CAST(COUNT(*) AS INT) AS faults,
  CAST(COUNT(DISTINCT vin) AS INT) AS vehicles_reporting
FROM TABLE(HOP(TABLE fault_events_by_cohort, DESCRIPTOR(event_time), INTERVAL '1' MINUTE, INTERVAL '10' MINUTE))
GROUP BY window_start, window_end, GROUPING SETS ((cohort_id, market), (cohort_id));
