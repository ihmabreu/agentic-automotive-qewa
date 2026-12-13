-- version: 3
-- Fleet health: faults and connected vehicles per cohort and minute give a fault rate per 1,000 online vehicles, so a
-- growing cohort (an OTA rollout adds vehicles every minute) does not look like a problem. ML_DETECT_ANOMALIES (ARIMA,
-- built into Flink) learns the rate of each cohort and flags a minute above the 99.99% prediction interval.
-- Guardrails instead of a fixed count: the model must have seen at least 20 minutes of the cohort (warm-up), and the
-- rate must be at least twice the expected rate and twice the mean rate of the cohort so far (effect size).
-- Never mark a source idle: the union below must wait for both the faults and the vehicles online. With the default
-- idle timeout, a test run lost the faults of the 30-minute history that the simulator writes in one burst: the
-- history minutes had their vehicles online but no faults.
SET 'sql.tables.scan.idle-timeout' = '0s';

INSERT INTO cohort_health
WITH observations AS (
  SELECT cohort_id, vin, 1 AS is_fault, CAST(NULL AS INT) AS vehicles_online, event_time
  FROM fault_events_by_cohort
  UNION ALL
  SELECT cohort_id, CAST(NULL AS STRING) AS vin, 0 AS is_fault, vehicles_online, event_time
  FROM fleet_exposure
),
per_minute AS (
  SELECT
    cohort_id,
    window_start,
    window_end,
    window_time,
    CAST(SUM(is_fault) AS INT) AS fault_count,
    CAST(COUNT(DISTINCT vin) AS INT) AS vehicles_reporting,
    MAX(vehicles_online) AS vehicles_online
  FROM TABLE(TUMBLE(TABLE observations, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY cohort_id, window_start, window_end, window_time
),
rated AS (
  SELECT *, CAST(fault_count AS DOUBLE) * 1000.0 / vehicles_online AS fault_rate_per_1000
  FROM per_minute
  WHERE vehicles_online > 0
),
scored AS (
  SELECT
    *,
    ML_DETECT_ANOMALIES(
      fault_rate_per_1000,
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 12,
        'maxTrainingSize' VALUE 60,
        'confidencePercentage' VALUE 99.99,
        'enableStl' VALUE FALSE
      )
    ) OVER w AS detection,
    COUNT(*) OVER w AS minutes_observed,
    AVG(fault_rate_per_1000) OVER w AS mean_rate_per_1000
  FROM rated
  WINDOW w AS (PARTITION BY cohort_id ORDER BY window_time RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
)
SELECT
  cohort_id,
  window_start,
  window_end,
  fault_count,
  vehicles_reporting,
  vehicles_online,
  ROUND(fault_rate_per_1000, 3) AS fault_rate_per_1000,
  ROUND(detection.forecast_value, 3) AS expected_rate_per_1000,
  ROUND(detection.upper_bound, 3) AS upper_bound_per_1000,
  COALESCE(detection.is_anomaly AND detection.actual_value > detection.upper_bound
           AND detection.actual_value >= 2 * detection.forecast_value
           AND detection.actual_value >= 2 * mean_rate_per_1000
           AND minutes_observed >= 20, FALSE) AS is_anomaly
FROM scored;
