-- Fleet health: count the fault events of every cohort per minute, then let ML_DETECT_ANOMALIES (ARIMA, built into
-- Flink) learn each cohort's own baseline and flag a minute that is far above it.
-- is_anomaly also needs at least 12 faults in the minute: a materiality guardrail, so a quiet cohort that moves
-- from 2 to 6 faults does not open a quality case.
INSERT INTO cohort_health
WITH per_minute AS (
  SELECT
    cohort_id,
    window_start,
    window_end,
    window_time,
    CAST(COUNT(*) AS INT) AS fault_count,
    CAST(COUNT(DISTINCT vin) AS INT) AS vehicles_reporting
  FROM TABLE(TUMBLE(TABLE vehicle_fault_events, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY cohort_id, window_start, window_end, window_time
),
scored AS (
  SELECT
    *,
    ML_DETECT_ANOMALIES(
      CAST(fault_count AS DOUBLE),
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 12,
        'maxTrainingSize' VALUE 60,
        'confidencePercentage' VALUE 99.9,
        'enableStl' VALUE FALSE
      )
    ) OVER (
      PARTITION BY cohort_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS detection
  FROM per_minute
)
SELECT
  cohort_id,
  window_start,
  window_end,
  fault_count,
  vehicles_reporting,
  detection.forecast_value AS expected_faults,
  detection.upper_bound AS expected_upper_bound,
  COALESCE(detection.is_anomaly AND detection.actual_value > detection.upper_bound AND fault_count >= 12, FALSE)
    AS is_anomaly
FROM scored;
