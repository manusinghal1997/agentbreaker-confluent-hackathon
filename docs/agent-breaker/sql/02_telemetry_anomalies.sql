-- AgentBreaker Stage 1 & 2: HOP Sliding Windows + ML_DETECT_ANOMALIES
-- Computes rolling 30s metrics every 10s per agent and detects token-velocity
-- and retry-rate anomalies dynamically without static thresholds.

CREATE TABLE IF NOT EXISTS `agent_telemetry_anomalies` (
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'json-registry'
)
AS
WITH windowed AS (
  SELECT
    window_start,
    window_end,
    window_time,
    agent_id,
    MAX(workflow) AS workflow,
    MAX(model_name) AS model_name,
    ROUND(AVG(tokens_per_sec), 2) AS avg_tokens_per_sec,
    ROUND(AVG(tool_calls_per_min), 2) AS avg_tool_calls_per_min,
    ROUND(AVG(retry_rate), 4) AS avg_retry_rate,
    ROUND(AVG(cost_usd_per_min) * 60.0, 2) AS burn_rate_usd_per_hr
  FROM TABLE(
    HOP(TABLE `agent_telemetry`, DESCRIPTOR(`event_time`), INTERVAL '10' SECOND, INTERVAL '30' SECOND)
  )
  GROUP BY window_start, window_end, window_time, agent_id
),
scored AS (
  SELECT
    *,
    ML_DETECT_ANOMALIES(
      avg_tokens_per_sec,
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 8,
        'maxTrainingSize' VALUE 45,
        'confidencePercentage' VALUE 99.0,
        'enableStl' VALUE FALSE
      )
    ) OVER (
      PARTITION BY agent_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS tok_anomaly,
    ML_DETECT_ANOMALIES(
      avg_retry_rate,
      window_time,
      JSON_OBJECT(
        'minTrainingSize' VALUE 8,
        'maxTrainingSize' VALUE 45,
        'confidencePercentage' VALUE 99.0,
        'enableStl' VALUE FALSE
      )
    ) OVER (
      PARTITION BY agent_id
      ORDER BY window_time
      RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS retry_anomaly
  FROM windowed
)
SELECT
  agent_id,
  workflow,
  model_name,
  avg_tokens_per_sec,
  avg_tool_calls_per_min,
  avg_retry_rate,
  burn_rate_usd_per_hr,
  ROUND(COALESCE(tok_anomaly.upper_bound, avg_tokens_per_sec), 2) AS token_forecast_upper,
  CASE
    WHEN tok_anomaly.is_anomaly AND tok_anomaly.actual_value > tok_anomaly.upper_bound THEN TRUE
    ELSE FALSE
  END AS is_token_anomaly,
  CASE
    WHEN retry_anomaly.is_anomaly AND retry_anomaly.actual_value > retry_anomaly.upper_bound THEN TRUE
    ELSE FALSE
  END AS is_retry_anomaly,
  CASE
    WHEN (tok_anomaly.is_anomaly AND tok_anomaly.actual_value > tok_anomaly.upper_bound)
      OR (retry_anomaly.is_anomaly AND retry_anomaly.actual_value > retry_anomaly.upper_bound)
    THEN TRUE
    ELSE FALSE
  END AS is_anomaly,
  window_time AS event_time
FROM scored;
