"""AgentBreaker simulator: produces `agent_telemetry` and `prompt_deploys` to Kafka.

Usage:
  uv run agentbreaker-sim                   # continuous demo loop (2s/tick)
  uv run agentbreaker-sim --tick 1.5 --once # single scenario pass
  uv run agentbreaker-sim --dry-run         # print events without Kafka
"""

from __future__ import annotations

import argparse
import json
import random
import signal
import struct
import threading
import time
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

from scripts.agent_breaker.config import load_card, need, strip_scheme

TELEMETRY_TOPIC = "agent_telemetry"
DEPLOYS_TOPIC = "prompt_deploys"
VERDICTS_TOPIC = "agent_breaker_verdicts"

TELEMETRY_SCHEMA_STR = json.dumps(
    {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "agent_telemetry",
        "type": "object",
        "properties": {
            "agent_id": {"type": ["string", "null"]},
            "workflow": {"type": ["string", "null"]},
            "model_name": {"type": ["string", "null"]},
            "tokens_per_sec": {"type": ["number", "null"]},
            "tool_calls_per_min": {"type": ["number", "null"]},
            "retry_rate": {"type": ["number", "null"]},
            "cost_usd_per_min": {"type": ["number", "null"]},
            "event_time": {"type": ["integer", "null"]},
        },
    }
)

DEPLOYS_SCHEMA_STR = json.dumps(
    {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "title": "prompt_deploys",
        "type": "object",
        "properties": {
            "agent_id": {"type": ["string", "null"]},
            "prompt_version": {"type": ["string", "null"]},
            "model_name": {"type": ["string", "null"]},
            "change_note": {"type": ["string", "null"]},
            "deploy_time": {"type": ["integer", "null"]},
        },
    }
)


@dataclass(frozen=True)
class AgentProfile:
    agent_id: str
    workflow: str
    model_name: str
    base_tokens_per_sec: float
    base_tool_calls_per_min: float
    base_retry_rate: float
    cost_per_1k_tokens: float


AGENTS: list[AgentProfile] = [
    AgentProfile("support-triage-agent", "customer-support", "claude-sonnet-4-6", 45.0, 3.0, 0.02, 0.015),
    AgentProfile("sql-analyst-agent", "bi-analytics", "claude-sonnet-4-6", 90.0, 5.0, 0.04, 0.015),
    AgentProfile("code-review-agent", "pr-automation", "claude-opus-4-6", 160.0, 8.0, 0.05, 0.045),
    AgentProfile("refund-bot", "finance-ops", "claude-haiku-4-5", 30.0, 2.0, 0.01, 0.004),
]


def _epoch_ms(ts: float | None = None) -> int:
    return int((ts if ts is not None else time.time()) * 1000)


def build_telemetry_event(
    agent: AgentProfile,
    rng: random.Random,
    *,
    tick: int,
    now_ts: float,
    mitigated: bool = False,
) -> dict[str, Any]:
    """Generate a single `agent_telemetry` reading with scripted failure phases.

    Cycle length = 90 ticks (3 minutes at 2s/tick):
      - Ticks 0..49:  Healthy baseline (100s -> 10+ HOP windows to train ML_DETECT_ANOMALIES minTrainingSize=8)
      - Ticks 50..67: support-triage-agent runaway loop after v2.4 prompt deploy at tick 47
      - Ticks 68..71: Recovery / cooldown
      - Ticks 72..84: refund-bot prompt-injection / traffic spike (NO recent deploy)
      - Ticks 85..89: Recovery / cooldown
    """
    phase = tick % 90
    tokens = agent.base_tokens_per_sec * rng.uniform(0.88, 1.12)
    tools = agent.base_tool_calls_per_min * rng.uniform(0.85, 1.15)
    retry = max(0.0, agent.base_retry_rate + rng.uniform(-0.01, 0.015))

    if not mitigated and agent.agent_id == "support-triage-agent" and 50 <= phase <= 67:
        ramp = min(1.0, (phase - 49) / 3.0)
        tokens = (45.0 + 620.0 * ramp) * rng.uniform(0.92, 1.08)
        tools = (3.0 + 45.0 * ramp) * rng.uniform(0.90, 1.10)
        retry = min(0.95, 0.15 + 0.65 * ramp + rng.uniform(-0.03, 0.03))
    elif not mitigated and agent.agent_id == "refund-bot" and 72 <= phase <= 84:
        ramp = min(1.0, (phase - 71) / 3.0)
        tokens = (30.0 + 290.0 * ramp) * rng.uniform(0.90, 1.10)
        tools = (2.0 + 18.0 * ramp) * rng.uniform(0.90, 1.10)
        retry = min(0.45, 0.05 + 0.15 * ramp)

    cost_usd_per_min = round((tokens * 60.0 / 1000.0) * agent.cost_per_1k_tokens, 4)

    return {
        "agent_id": agent.agent_id,
        "workflow": agent.workflow,
        "model_name": agent.model_name,
        "tokens_per_sec": round(tokens, 2),
        "tool_calls_per_min": round(tools, 2),
        "retry_rate": round(retry, 4),
        "cost_usd_per_min": cost_usd_per_min,
        "event_time": _epoch_ms(now_ts),
    }


def deploy_for_tick(tick: int, now_ts: float) -> dict[str, Any] | None:
    """Return a `prompt_deploys` event when the scripted cycle reaches a deploy tick."""
    phase = tick % 90
    if tick == 2:
        return {
            "agent_id": "sql-analyst-agent",
            "prompt_version": "v1.8",
            "model_name": "claude-sonnet-4-6",
            "change_note": "Add schema cache hint to reduce redundant DESCRIBE calls",
            "deploy_time": _epoch_ms(now_ts),
        }
    if phase == 47:
        cycle = tick // 90 + 1
        return {
            "agent_id": "support-triage-agent",
            "prompt_version": f"v2.{3 + cycle}",
            "model_name": "claude-sonnet-4-6",
            "change_note": "Always re-verify policy DB tool output twice before replying",
            "deploy_time": _epoch_ms(now_ts),
        }
    if phase == 86:
        cycle = tick // 90 + 1
        return {
            "agent_id": "code-review-agent",
            "prompt_version": f"v3.{cycle}",
            "model_name": "claude-opus-4-6",
            "change_note": "Routine diff-chunking cache refresh",
            "deploy_time": _epoch_ms(now_ts),
        }
    return None


def ensure_topics(bootstrap: str, api_key: str, api_secret: str) -> None:
    """Create `agent_telemetry` and `prompt_deploys` if they do not exist yet."""
    admin = AdminClient(
        {
            "bootstrap.servers": bootstrap,
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": api_key,
            "sasl.password": api_secret,
        }
    )
    existing = admin.list_topics(timeout=10).topics
    to_create = [
        NewTopic(t, num_partitions=1, replication_factor=3)
        for t in (TELEMETRY_TOPIC, DEPLOYS_TOPIC)
        if t not in existing
    ]
    if not to_create:
        return
    futures = admin.create_topics(to_create)
    for topic, fut in futures.items():
        try:
            fut.result()
            print(f"Created Kafka topic: {topic}")
        except Exception as exc:  # pragma: no cover - topic may race
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise


class JsonRegistryEncoder:
    """Encode dicts using Confluent Schema Registry's 5-byte JSON wire format."""

    def __init__(self, sr_client: SchemaRegistryClient, topic: str, schema_str: str) -> None:
        subject = f"{topic}-value"
        try:
            self.schema_id = sr_client.get_latest_version(subject).schema_id
        except Exception:
            self.schema_id = sr_client.register_schema(subject, Schema(schema_str, "JSON"))

    def encode(self, obj: dict[str, Any]) -> bytes:
        return struct.pack(">bI", 0, self.schema_id) + json.dumps(obj).encode("utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the AgentBreaker telemetry & prompt-deploy simulator")
    parser.add_argument("--creds", help="Path to credential card (default: tmp/agentic-pit-decisions-card.env)")
    parser.add_argument("--tick", type=float, default=2.0, help="Seconds between telemetry ticks (default: 2.0)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for deterministic simulation")
    parser.add_argument("--once", action="store_true", help="Run one 75-tick scenario cycle and exit")
    parser.add_argument("--dry-run", action="store_true", help="Print events to stdout instead of Kafka")
    args = parser.parse_args()

    rng = random.Random(args.seed)
    producer: Producer | None = None
    telem_enc: JsonRegistryEncoder | None = None
    deploy_enc: JsonRegistryEncoder | None = None

    if not args.dry_run:
        path, card = load_card(args.creds)
        bootstrap = strip_scheme(need(card, "F1_KAFKA_BOOTSTRAP"))
        api_key = need(card, "F1_KAFKA_API_KEY")
        api_secret = need(card, "F1_KAFKA_API_SECRET")
        sr_client = SchemaRegistryClient(
            {
                "url": need(card, "F1_SCHEMA_REGISTRY_URL"),
                "basic.auth.user.info": f"{need(card, 'F1_SR_API_KEY')}:{need(card, 'F1_SR_API_SECRET')}",
            }
        )
        print(f"Loaded credentials from {path}")
        ensure_topics(bootstrap, api_key, api_secret)
        telem_enc = JsonRegistryEncoder(sr_client, TELEMETRY_TOPIC, TELEMETRY_SCHEMA_STR)
        deploy_enc = JsonRegistryEncoder(sr_client, DEPLOYS_TOPIC, DEPLOYS_SCHEMA_STR)
        producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": api_key,
                "sasl.password": api_secret,
                "linger.ms": 50,
            }
        )

    running = True

    def _stop(_sig: int, _frame: Any) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    mitigated_agents: dict[str, float] = {}
    mitigated_lock = threading.Lock()

    if not args.dry_run and producer is not None and deploy_enc is not None:
        def _actuator_loop() -> None:
            consumer = Consumer(
                {
                    "bootstrap.servers": bootstrap,
                    "security.protocol": "SASL_SSL",
                    "sasl.mechanisms": "PLAIN",
                    "sasl.username": api_key,
                    "sasl.password": api_secret,
                    "group.id": f"agentbreaker-actuator-{int(time.time())}",
                    "auto.offset.reset": "latest",
                }
            )
            consumer.subscribe([VERDICTS_TOPIC])
            try:
                while running:
                    msg = consumer.poll(0.5)
                    if msg is None or msg.error() or not msg.value():
                        continue
                    raw = msg.value()
                    payload = raw[5:] if len(raw) > 5 and raw[0] == 0 else raw
                    try:
                        verdict = json.loads(payload.decode("utf-8"))
                    except Exception:
                        continue
                    action = verdict.get("recommended_action", "")
                    aid = verdict.get("agent_id", "")
                    if aid and action in ("KILL_AND_ROLLBACK", "RATE_LIMIT"):
                        with mitigated_lock:
                            until = mitigated_agents.get(aid, 0.0)
                            if time.time() < until:
                                continue
                            mitigated_agents[aid] = time.time() + 45.0
                        rb = {
                            "agent_id": aid,
                            "prompt_version": "v2.3-auto-rollback",
                            "model_name": verdict.get("model_name") or "claude-sonnet-4-6",
                            "change_note": f"AUTO-MITIGATED ({action}) by AgentBreaker Streaming Agent",
                            "deploy_time": _epoch_ms(),
                        }
                        producer.produce(DEPLOYS_TOPIC, key=aid.encode("utf-8"), value=deploy_enc.encode(rb))
                        print(f"[ACTUATOR] Auto-mitigated {aid} via {action} -> emitted rollback deploy")
            finally:
                consumer.close()

        threading.Thread(target=_actuator_loop, daemon=True).start()

    print("Starting AgentBreaker simulator with closed-loop auto-rollback actuator (Ctrl-C to stop)...")
    tick = 0
    max_ticks = 90 if args.once else None

    while running and (max_ticks is None or tick < max_ticks):
        now_ts = time.time()
        dep = deploy_for_tick(tick, now_ts)
        if dep is not None:
            if producer is not None and deploy_enc is not None:
                payload = deploy_enc.encode(dep)
                producer.produce(DEPLOYS_TOPIC, key=dep["agent_id"].encode("utf-8"), value=payload)
            print(f"[DEPLOY] tick={tick} {dep['agent_id']} {dep['prompt_version']}: {dep['change_note']}")

        with mitigated_lock:
            active_mitigated = {aid for aid, until in mitigated_agents.items() if now_ts < until}

        for agent in AGENTS:
            evt = build_telemetry_event(
                agent,
                rng,
                tick=tick,
                now_ts=now_ts,
                mitigated=agent.agent_id in active_mitigated,
            )
            if producer is not None and telem_enc is not None:
                payload = telem_enc.encode(evt)
                producer.produce(TELEMETRY_TOPIC, key=agent.agent_id.encode("utf-8"), value=payload)
            elif tick % 5 == 0 or evt["tokens_per_sec"] > 200:
                print(
                    f"[TELEM] tick={tick} {evt['agent_id']} "
                    f"tok/s={evt['tokens_per_sec']} retry={evt['retry_rate']} $/m={evt['cost_usd_per_min']}"
                )

        if producer is not None:
            producer.poll(0)
            if tick % 10 == 0:
                print(f"[tick={tick}] published {len(AGENTS)} telemetry events (phase={tick % 75}/75)")

        tick += 1
        time.sleep(args.tick)

    if producer is not None:
        print("Flushing Kafka producer...")
        producer.flush(10)
    print("Simulator stopped.")


if __name__ == "__main__":
    main()
