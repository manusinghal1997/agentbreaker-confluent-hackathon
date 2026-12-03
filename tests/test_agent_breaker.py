"""Unit tests for AgentBreaker simulator, SQL runner, and dashboard state store."""

from __future__ import annotations

import random
from pathlib import Path

from fastapi.testclient import TestClient

from scripts.agent_breaker.dashboard import StateStore, create_app
from scripts.agent_breaker.simulator import AGENTS, build_telemetry_event, deploy_for_tick
from scripts.agent_breaker.sql_runner import split_statements


def test_simulator_baseline_and_anomaly_phases() -> None:
    rng = random.Random(42)
    support = next(a for a in AGENTS if a.agent_id == "support-triage-agent")

    baseline = build_telemetry_event(support, rng, tick=5, now_ts=1_700_000_000.0)
    assert baseline["tokens_per_sec"] < 70.0
    assert baseline["retry_rate"] < 0.1

    assert deploy_for_tick(47, 1_700_000_094.0) is not None
    runaway = build_telemetry_event(support, rng, tick=55, now_ts=1_700_000_110.0)
    assert runaway["tokens_per_sec"] > 400.0
    assert runaway["retry_rate"] > 0.5


def test_sql_files_parse_cleanly() -> None:
    sql_files = sorted(Path("docs/agent-breaker/sql").glob("*.sql"))
    assert len(sql_files) == 3
    counts = [len(split_statements(f.read_text(encoding="utf-8"))) for f in sql_files]
    assert counts == [2, 1, 2]


def test_dashboard_state_and_api() -> None:
    app = create_app(card=None, start_consumer=False)
    store: StateStore = app.state.store
    store.ingest(
        "agent_telemetry",
        {
            "agent_id": "support-triage-agent",
            "workflow": "customer-support",
            "model_name": "claude-sonnet-4-6",
            "tokens_per_sec": 620.0,
            "tool_calls_per_min": 42.0,
            "retry_rate": 0.72,
            "cost_usd_per_min": 0.55,
            "event_time": "2026-12-03 06:00:10.000",
        },
    )
    store.ingest(
        "agent_breaker_verdicts",
        {
            "agent_id": "support-triage-agent",
            "severity": "CRITICAL",
            "failure_mode": "INFINITE_TOOL_LOOP",
            "recommended_action": "KILL_AND_ROLLBACK",
            "savings_per_hour_usd": 33.0,
            "root_cause": "Prompt v2.4 caused recursive policy DB verification.",
        },
    )

    client = TestClient(app)
    resp = client.get("/api/state")
    assert resp.status_code == 200
    body = resp.json()
    assert body["kpis"]["circuit_trips"] == 1
    assert body["kpis"]["projected_savings_hr"] == 33.0
    assert body["agents"][0]["circuit_state"] == "KILL_AND_ROLLBACK"

    reset_resp = client.post("/api/action/support-triage-agent/RESET")
    assert reset_resp.status_code == 200
    assert client.get("/api/state").json()["agents"][0]["circuit_state"] == "ACTIVE"
