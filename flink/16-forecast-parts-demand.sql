-- version: 2
-- PartsCast continuity, step 2: forecast the demand of every spare part per one-minute window (one window stands
-- for one day) with ML_FORECAST (ARIMA, built into Flink). It needs 10 windows of history per part.
-- ML_FORECAST returns ARRAY<ROW<timestamp, forecast_value, lower_bound, upper_bound, rmse, aic>>, one row per
-- horizon step: [1][2] is the forecast of the next window, [1][3] and [1][4] its bounds.
INSERT INTO demand_forecast
WITH per_minute AS (
  SELECT
    part_id,
    warehouse_id,
    window_start,
    window_time,
    CAST(SUM(quantity) AS INT) AS demand_quantity
  FROM TABLE(TUMBLE(TABLE parts_usage, DESCRIPTOR(event_time), INTERVAL '1' MINUTE))
  GROUP BY part_id, warehouse_id, window_start, window_end, window_time
),
forecasted AS (
  SELECT
    *,
    ML_FORECAST(
      CAST(demand_quantity AS DOUBLE),
      window_time,
      JSON_OBJECT('minTrainingSize' VALUE 10, 'maxTrainingSize' VALUE 40, 'enableStl' VALUE FALSE)
    ) OVER (
      PARTITION BY part_id, warehouse_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS prediction
  FROM per_minute
)
SELECT
  CONCAT(part_id, '|', DATE_FORMAT(CAST(window_start AS TIMESTAMP(3)), 'yyyy-MM-dd HH:mm')) AS `key`,
  part_id,
  warehouse_id,
  window_start,
  demand_quantity,
  GREATEST(prediction[1][2], 0.0) AS forecast_mean,
  GREATEST(prediction[1][3], 0.0) AS forecast_lower,
  GREATEST(prediction[1][4], 0.0) AS forecast_upper,
  CAST(prediction[1][1] AS TIMESTAMP_LTZ(3)) AS forecast_ts
FROM forecasted
WHERE prediction IS NOT NULL AND prediction[1][2] IS NOT NULL;
