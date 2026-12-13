-- version: 2
-- Effectiveness check: compare the fault rate of the cohort 4 to 5 minutes after the containment plan with the upper
-- bound the cohort had before the incident. EFFECTIVE when the rate is back under it, else ESCALATED: for example an
-- OTA hold stops the rollout but does not repair the vehicles that already run the faulty software.
-- An interval join on event time: the plan (planned_at) with the cohort minute (window_end) inside the check window.
INSERT INTO case_outcomes
WITH checks AS (
  SELECT
    a.case_id,
    a.cohort_id,
    a.containment_action,
    a.peak_rate_per_1000,
    a.baseline_upper_per_1000,
    CAST(h.window_end AS TIMESTAMP_LTZ(3)) AS observed_minute_end,
    h.fault_rate_per_1000
  FROM containment_actions a, cohort_health h
  WHERE h.cohort_id = a.cohort_id
    AND h.window_end BETWEEN a.planned_at + INTERVAL '4' MINUTE AND a.planned_at + INTERVAL '5' MINUTE
)
SELECT
  CONCAT('OUT-', case_id) AS `key`,
  case_id,
  cohort_id,
  containment_action,
  CASE WHEN fault_rate_per_1000 <= baseline_upper_per_1000 THEN 'EFFECTIVE' ELSE 'ESCALATED' END AS outcome,
  peak_rate_per_1000,
  baseline_upper_per_1000,
  fault_rate_per_1000 AS rate_after_per_1000,
  ROUND(100.0 * (1 - fault_rate_per_1000 / NULLIF(peak_rate_per_1000, 0)), 1) AS reduction_pct,
  observed_minute_end,
  CURRENT_TIMESTAMP AS checked_at
FROM checks;
