-- AgentBreaker Stage 3 & 4: Stream-to-Stream Interval Join + Confluent Streaming Agent
-- Defines the Confluent Streaming Agent `agent_breaker_guardian` on `llm_textgen_model`,
-- correlates anomalous telemetry windows with `prompt_deploys` in the preceding 10 minutes,
-- and invokes AI_RUN_AGENT ONLY when is_anomaly = TRUE.

CREATE AGENT IF NOT EXISTS `agent_breaker_guardian`
USING MODEL `llm_textgen_model`
USING PROMPT 'OUTPUT FORMAT — respond ONLY with these 5 exact labeled lines in this order. Plain text only, no markdown or bold.

Severity: <CRITICAL|HIGH|MEDIUM>
FailureMode: <INFINITE_TOOL_LOOP|PROMPT_REGRESSION|INJECTION_ABUSE|ORGANIC_SPIKE>
RootCause: <one concise sentence>
Action: <KILL_AND_ROLLBACK|RATE_LIMIT|DOWNGRADE_MODEL|MONITOR>
SavingsPerHourUSD: <numeric estimate based on burn rate>

---

You are AgentBreaker, an autonomous AI SRE and FinOps Streaming Agent guarding production LLM agents.

DECISION RULES:
1. If a recent prompt deploy (last 10m) is present AND tokens/sec or retry rate spiked far above the ML upper bound, classify as INFINITE_TOOL_LOOP or PROMPT_REGRESSION with Action: KILL_AND_ROLLBACK and Severity: CRITICAL or HIGH.
2. If NO recent prompt deploy is present AND tokens/sec or tool calls spiked sharply, classify as INJECTION_ABUSE or ORGANIC_SPIKE with Action: RATE_LIMIT or DOWNGRADE_MODEL.
3. If metrics are only marginally above upper bound with low retry rate, use Severity: MEDIUM and Action: MONITOR.'
WITH ('max_iterations' = '10');

CREATE TABLE IF NOT EXISTS `agent_breaker_verdicts`
DISTRIBUTED INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'append',
  'connector' = 'confluent',
  'kafka.consumer.isolation-level' = 'read-uncommitted',
  'scan.startup.mode' = 'earliest-offset',
  'value.format' = 'json-registry'
)
AS
SELECT
  a.agent_id,
  a.workflow,
  a.model_name,
  a.avg_tokens_per_sec,
  a.avg_tool_calls_per_min,
  a.avg_retry_rate,
  a.burn_rate_usd_per_hr,
  a.token_forecast_upper,
  d.prompt_version AS recent_deploy_version,
  d.change_note AS recent_deploy_note,
  d.deploy_time AS recent_deploy_time,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Severity:\*{0,2}\s*([^\n]+)', 1)) AS severity,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}FailureMode:\*{0,2}\s*([^\n]+)', 1)) AS failure_mode,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}RootCause:\*{0,2}\s*([^\n]+)', 1)) AS root_cause,
  TRIM(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}Action:\*{0,2}\s*([^\n]+)', 1)) AS recommended_action,
  CAST(
    NULLIF(REGEXP_EXTRACT(CAST(response AS STRING), '\*{0,2}SavingsPerHourUSD:\*{0,2}\s*([0-9]+(?:\.[0-9]+)?)', 1), '')
    AS DOUBLE
  ) AS savings_per_hour_usd,
  CAST(response AS STRING) AS raw_response,
  a.event_time
FROM `agent_telemetry_anomalies` a
LEFT JOIN `prompt_deploys` d
  ON a.agent_id = d.agent_id
  AND d.deploy_time BETWEEN a.event_time - INTERVAL '10' MINUTE AND a.event_time,
LATERAL TABLE(
  AI_RUN_AGENT(
    `agent_breaker_guardian`,
    CONCAT(
      'TELEMETRY:\n',
      '- Agent: ', a.agent_id, ' (workflow: ', a.workflow, ', model: ', a.model_name, ')\n',
      '- Avg Tokens/sec: ', CAST(a.avg_tokens_per_sec AS STRING), ' (ML upper bound: ', CAST(a.token_forecast_upper AS STRING), ')\n',
      '- Avg Tool Calls/min: ', CAST(a.avg_tool_calls_per_min AS STRING), '\n',
      '- Avg Retry Rate: ', CAST(ROUND(a.avg_retry_rate * 100.0, 1) AS STRING), '%\n',
      '- Current Burn Rate: $', CAST(a.burn_rate_usd_per_hr AS STRING), '/hr\n',
      'RECENT DEPLOY (last 10m): ',
      COALESCE(CONCAT(d.prompt_version, ' — "', d.change_note, '"'), 'NONE (no deploy in last 10 minutes)')
    )
  )
)
WHERE a.is_anomaly = TRUE;
