# AgentBreaker — Real-Time AI Agent Runaway & Token-Drain Circuit Breaker

**AgentBreaker** is a real-time FinOps and SRE circuit breaker built on **Confluent Cloud Flink SQL**, **Confluent Streaming Agents (`CREATE AGENT` + `AI_RUN_AGENT`)**, **`ML_DETECT_ANOMALIES`**, and **Confluent Lightning Tables (RTCE)**. It detects runaway LLM agent loops and prompt regressions within seconds, correlates them with recent prompt deployments, and autonomously triggers closed-loop rollbacks before token bills explode.

## Architecture

```mermaid
flowchart LR
  Sim["AI Agent Simulator<br/>(4 Production Agents)"] -->|"agent_telemetry<br/>(json-registry)"| Flink1["Flink SQL Stage 1 & 2<br/>HOP 30s/10s + ML_DETECT_ANOMALIES"]
  Sim -->|"prompt_deploys<br/>(json-registry)"| Join["Flink SQL Stage 3<br/>10m Stream-to-Stream Interval Left Join"]
  Flink1 -->|"agent_telemetry_anomalies<br/>(Lightning Table)"| Join
  Join -->|"is_anomaly = TRUE"| Agent["Confluent Streaming Agent<br/>AI_RUN_AGENT(agent_breaker_guardian)<br/>Claude Sonnet 4.6"]
  Agent -->|"agent_breaker_verdicts<br/>(Lightning Table)"| UI["FastAPI SRE & FinOps Dashboard<br/>(http://127.0.0.1:8002)"]
  Agent -->|"KILL_AND_ROLLBACK"| Sim
```

## Confluent Intelligence Features Used

1. **Event-Time Watermarks & `HOP` Sliding Windows** ([01_source_tables.sql](./sql/01_source_tables.sql), [02_telemetry_anomalies.sql](./sql/02_telemetry_anomalies.sql)): Computes rolling 30-second averages every 10 seconds per `agent_id`.
2. **`ML_DETECT_ANOMALIES`:** Learns per-agent dynamic baselines for `avg_tokens_per_sec` and `avg_retry_rate` (handling high-baseline agents like `code-review-agent` vs low-baseline `support-triage-agent` without static thresholds).
3. **Stream-to-Stream Interval Left Join:** Correlates anomalous windows with `prompt_deploys` in the preceding 10 minutes to distinguish deploy-induced regressions from organic/injection spikes.
4. **Confluent Streaming Agent (`CREATE AGENT` + `AI_RUN_AGENT`):** Invokes `agent_breaker_guardian` (backed by `anthropic.claude-sonnet-4-6`) **only** when `is_anomaly = TRUE` to emit structured `severity`, `failure_mode`, `root_cause`, `recommended_action`, and `savings_per_hour_usd` ([03_breaker_verdicts.sql](./sql/03_breaker_verdicts.sql)).
5. **Confluent Lightning Tables (RTCE):** Enabled on `agent_breaker_verdicts` and `agent_telemetry_anomalies` for sub-second SQL queries directly from the dashboard (`/api/lightning`).
6. **Closed-Loop Auto-Rollback Actuator:** Listens to `agent_breaker_verdicts` and automatically emits a `v2.3-auto-rollback` deploy event to halt runaway loops in real time.

## Quickstart

```bash
# 0. Install dependencies & provision Confluent Cloud + llm_textgen_model (creates tmp/agentic-pit-decisions-card.env)
uv sync
uv run deploy --lab agentic-pit-decisions

# 1. Deploy Flink SQL pipeline + Streaming Agent
uv run agentbreaker-sql --deploy

# 2. Start simulator + closed-loop auto-rollback actuator
uv run agentbreaker-sim

# 3. Start live SRE & FinOps dashboard (http://127.0.0.1:8002)
uv run agentbreaker-ui
```
