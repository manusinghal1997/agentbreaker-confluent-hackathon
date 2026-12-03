"""AgentBreaker Live SRE & FinOps Command Center (FastAPI + Kafka consumer).

Usage:
  uv run agentbreaker-ui                    # http://localhost:8002
  uv run agentbreaker-ui --port 8002
"""

from __future__ import annotations

import argparse
import json
import threading
import time
import uuid
from collections import defaultdict, deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
import uvicorn
from confluent_kafka import Consumer
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

from scripts.agent_breaker.config import load_card, need, strip_scheme

STATIC_DIR = Path(__file__).parent / "static"
WATCH_TOPICS = (
    "agent_telemetry",
    "prompt_deploys",
    "agent_telemetry_anomalies",
    "agent_breaker_verdicts",
)


def _fmt_ts(val: Any) -> str:
    if isinstance(val, (int, float)):
        dt = datetime.fromtimestamp(val / 1000.0, tz=timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    return str(val or "")


class StateStore:
    """Thread-safe in-memory state fed by Kafka topics."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.agents: dict[str, dict[str, Any]] = {}
        self.history: dict[str, deque[dict[str, Any]]] = defaultdict(lambda: deque(maxlen=45))
        self.deploys: deque[dict[str, Any]] = deque(maxlen=25)
        self.verdicts: deque[dict[str, Any]] = deque(maxlen=30)
        self.tripped_agents: dict[str, str] = {}
        self.anomalies_count: int = 0
        self.topics_connected: list[str] = []
        self.last_message_ts: float | None = None

    def ingest(self, topic: str, data: dict[str, Any]) -> None:
        with self._lock:
            self.last_message_ts = time.time()
            if topic == "agent_telemetry":
                aid = data.get("agent_id", "unknown")
                prev = self.agents.get(aid, {})
                self.agents[aid] = {
                    **prev,
                    **data,
                    "burn_rate_usd_per_hr": round(float(data.get("cost_usd_per_min", 0.0)) * 60.0, 2),
                }
                self.history[aid].append(
                    {
                        "t": _fmt_ts(data.get("event_time")),
                        "tokens_per_sec": data.get("tokens_per_sec", 0),
                        "retry_rate": data.get("retry_rate", 0),
                    }
                )
            elif topic == "prompt_deploys":
                self.deploys.appendleft({**data, "deploy_time": _fmt_ts(data.get("deploy_time"))})
            elif topic == "agent_telemetry_anomalies":
                aid = data.get("agent_id", "unknown")
                is_anom = bool(data.get("is_anomaly"))
                if is_anom:
                    self.anomalies_count += 1
                prev = self.agents.get(aid, {})
                self.agents[aid] = {
                    **prev,
                    "is_anomaly": is_anom,
                    "token_forecast_upper": data.get("token_forecast_upper"),
                }
            elif topic == "agent_breaker_verdicts":
                aid = data.get("agent_id", "unknown")
                action = data.get("recommended_action") or "MONITOR"
                if action in ("KILL_AND_ROLLBACK", "RATE_LIMIT", "DOWNGRADE_MODEL"):
                    self.tripped_agents[aid] = action
                self.verdicts.appendleft(data)

    def set_agent_status(self, agent_id: str, status: str) -> None:
        with self._lock:
            if status == "RESET":
                self.tripped_agents.pop(agent_id, None)
            else:
                self.tripped_agents[agent_id] = status

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            agents_out = []
            total_burn = 0.0
            for aid, info in sorted(self.agents.items()):
                burn = float(info.get("burn_rate_usd_per_hr", 0.0))
                total_burn += burn
                agents_out.append(
                    {
                        **info,
                        "circuit_state": self.tripped_agents.get(aid, "ACTIVE"),
                        "history": list(self.history[aid]),
                    }
                )

            verdicts_list = list(self.verdicts)
            latest_savings_by_agent: dict[str, float] = {}
            for v in verdicts_list:
                aid = v.get("agent_id")
                sav = v.get("savings_per_hour_usd")
                if aid and aid not in latest_savings_by_agent and isinstance(sav, (int, float)):
                    latest_savings_by_agent[aid] = float(sav)

            return {
                "kpis": {
                    "total_burn_rate_hr": round(total_burn, 2),
                    "active_agents": len(agents_out),
                    "anomalies_detected": self.anomalies_count,
                    "circuit_trips": len(verdicts_list),
                    "projected_savings_hr": round(sum(latest_savings_by_agent.values()), 2),
                },
                "agents": agents_out,
                "deploys": list(self.deploys),
                "verdicts": verdicts_list,
                "topics_connected": self.topics_connected,
                "last_message_ts": self.last_message_ts,
            }


def _kafka_consumer_loop(store: StateStore, card: dict[str, str], stop_event: threading.Event) -> None:
    bootstrap = strip_scheme(need(card, "F1_KAFKA_BOOTSTRAP"))
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": need(card, "F1_KAFKA_API_KEY"),
            "sasl.password": need(card, "F1_KAFKA_API_SECRET"),
            "group.id": f"agentbreaker-ui-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    subscribed: set[str] = set()
    last_refresh = 0.0

    try:
        while not stop_event.is_set():
            now = time.time()
            if now - last_refresh > 5.0 and len(subscribed) < len(WATCH_TOPICS):
                try:
                    md = consumer.list_topics(timeout=5)
                    available = {t for t in WATCH_TOPICS if t in md.topics}
                    if available and available != subscribed:
                        consumer.subscribe(sorted(available))
                        subscribed = available
                        store.topics_connected = sorted(subscribed)
                except Exception:
                    pass
                last_refresh = now

            if not subscribed:
                time.sleep(0.5)
                continue

            msg = consumer.poll(0.4)
            if msg is None or msg.error():
                continue
            raw = msg.value()
            if not raw:
                continue
            try:
                payload = raw[5:] if len(raw) > 5 and raw[0] == 0 else raw
                data = json.loads(payload.decode("utf-8"))
                if isinstance(data, dict):
                    store.ingest(msg.topic(), data)
            except Exception:
                continue
    finally:
        consumer.close()


def create_app(card: dict[str, str] | None = None, *, start_consumer: bool = True) -> FastAPI:
    app = FastAPI(title="AgentBreaker SRE & FinOps Command Center")
    store = StateStore()
    app.state.store = store

    if start_consumer and card is not None:
        stop_event = threading.Event()
        thread = threading.Thread(
            target=_kafka_consumer_loop,
            args=(store, card, stop_event),
            daemon=True,
        )
        thread.start()
        app.state.stop_event = stop_event

    @app.get("/", response_class=HTMLResponse)
    def index() -> HTMLResponse:
        html_path = STATIC_DIR / "index.html"
        return HTMLResponse(html_path.read_text(encoding="utf-8"))

    @app.get("/api/state")
    def get_state() -> JSONResponse:
        return JSONResponse(store.snapshot())

    @app.post("/api/action/{agent_id}/{status}")
    def post_action(agent_id: str, status: str) -> JSONResponse:
        store.set_agent_status(agent_id, status.upper())
        return JSONResponse({"ok": True, "agent_id": agent_id, "status": status.upper()})

    @app.get("/api/lightning")
    def query_lightning() -> JSONResponse:
        if card is None:
            return JSONResponse({"rows": [], "error": "No credentials loaded"})
        rtce_key = card.get("F1_RTCE_API_KEY")
        rtce_secret = card.get("F1_RTCE_API_SECRET")
        if not rtce_key or not rtce_secret:
            return JSONResponse({"rows": [], "error": "Missing F1_RTCE_API_KEY/SECRET"})
        region = card.get("F1_REGION", "us-east-1")
        url = f"https://sql.{region}.aws.confluent.cloud/query/v1alpha1"
        body = {
            "catalog_name": card.get("F1_ENVIRONMENT_ID", ""),
            "database_name": card.get("F1_CLUSTER_ID", ""),
            "query": (
                "SELECT agent_id, severity, failure_mode, recommended_action, "
                "savings_per_hour_usd, recent_deploy_version "
                "FROM `agent_breaker_verdicts` LIMIT 10"
            ),
        }
        try:
            r = requests.post(url, auth=(rtce_key, rtce_secret), json=body, timeout=15)
            if not r.ok:
                return JSONResponse({"rows": [], "error": f"{r.status_code}: {r.text[:250]}"})
            res = r.json().get("result", {})
            cols = [c["name"] for c in res.get("schema", {}).get("columns", [])]
            rows = [dict(zip(cols, row, strict=False)) for row in res.get("data") or []]
            return JSONResponse({"rows": rows, "count": len(rows)})
        except Exception as exc:
            return JSONResponse({"rows": [], "error": str(exc)})

    return app


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the AgentBreaker live SRE & FinOps dashboard")
    parser.add_argument("--creds", help="Path to credential card")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8002, help="Bind port (default: 8002)")
    args = parser.parse_args()

    path, card = load_card(args.creds)
    print(f"Loaded credentials from {path}")
    print(f"Starting AgentBreaker UI at http://{args.host}:{args.port}")
    app = create_app(card, start_consumer=True)
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
