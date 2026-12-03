-- AgentBreaker Stage 0: Source Tables with Event-Time Watermarks
-- Streams: agent_telemetry (live LLM agent metrics) + prompt_deploys (prompt/model rollouts)

CREATE TABLE IF NOT EXISTS `agent_telemetry` (
  `agent_id` STRING COMMENT 'Unique AI agent identifier',
  `workflow` STRING COMMENT 'Business workflow served by the agent',
  `model_name` STRING COMMENT 'Underlying LLM model',
  `tokens_per_sec` DOUBLE COMMENT 'Token generation & consumption rate',
  `tool_calls_per_min` DOUBLE COMMENT 'External tool invocation rate',
  `retry_rate` DOUBLE COMMENT 'Fraction of tool/LLM calls that are retries (0.0-1.0)',
  `cost_usd_per_min` DOUBLE COMMENT 'Real-time spend rate in USD per minute',
  `event_time` TIMESTAMP(3) COMMENT 'Event timestamp (UTC)',
  WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.bounded.mode' = 'unbounded',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'json-registry'
);

CREATE TABLE IF NOT EXISTS `prompt_deploys` (
  `agent_id` STRING COMMENT 'Target AI agent identifier',
  `prompt_version` STRING COMMENT 'Deployed prompt/config version',
  `model_name` STRING COMMENT 'Model configured in this deploy',
  `change_note` STRING COMMENT 'Summary of prompt or tool config change',
  `deploy_time` TIMESTAMP(3) COMMENT 'Deployment timestamp (UTC)',
  WATERMARK FOR `deploy_time` AS `deploy_time` - INTERVAL '5' SECOND
)
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.bounded.mode' = 'unbounded',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'json-registry'
);
