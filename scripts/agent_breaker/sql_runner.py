"""Deploy, monitor, or clean up AgentBreaker Flink SQL statements via Confluent REST API.

Usage:
  uv run agentbreaker-sql --deploy    # submit 01_source_tables, 02_telemetry_anomalies, 03_breaker_verdicts
  uv run agentbreaker-sql --status    # show current statement phases
  uv run agentbreaker-sql --cleanup   # stop/delete agentbreaker-* Flink statements
"""

from __future__ import annotations

import argparse
import re
import time
from pathlib import Path

import requests

from scripts.agent_breaker.config import load_card, need

SQL_DIR = Path("docs/agent-breaker/sql")
STATEMENT_PREFIX = "agentbreaker-"
TERMINAL_PHASES = {"COMPLETED", "FAILED", "STOPPED"}


def split_statements(text: str) -> list[str]:
    """Split a .sql file into individual statements terminated by `;` on non-comment lines."""
    statements: list[str] = []
    buf: list[str] = []
    for line in text.splitlines():
        buf.append(line)
        stripped = line.strip()
        if stripped.endswith(";") and not stripped.startswith("--"):
            sql = "\n".join(buf).strip().rstrip(";").strip()
            buf = []
            if sql:
                statements.append(sql)
    tail = "\n".join(buf).strip().rstrip(";").strip()
    if tail:
        # Ignore comment-only trailing blocks.
        non_comment = [ln for ln in tail.splitlines() if ln.strip() and not ln.strip().startswith("--")]
        if non_comment:
            statements.append(tail)
    return statements


class FlinkClient:
    def __init__(self, card: dict[str, str]) -> None:
        endpoint = need(card, "F1_FLINK_REST_ENDPOINT").rstrip("/")
        org_id = need(card, "F1_ORGANIZATION_ID")
        env_id = need(card, "F1_ENVIRONMENT_ID")
        self.base = f"{endpoint}/sql/v1/organizations/{org_id}/environments/{env_id}/statements"
        self.auth = (need(card, "F1_FLINK_API_KEY"), need(card, "F1_FLINK_API_SECRET"))
        self.compute_pool_id = need(card, "F1_COMPUTE_POOL_ID")
        self.catalog = need(card, "F1_CATALOG")
        self.database = need(card, "F1_DATABASE")

    def submit(self, name: str, sql: str) -> dict:
        payload = {
            "name": name,
            "spec": {
                "statement": sql,
                "compute_pool_id": self.compute_pool_id,
                "properties": {
                    "sql.current-catalog": self.catalog,
                    "sql.current-database": self.database,
                },
                "stopped": False,
            },
        }
        resp = requests.post(self.base, auth=self.auth, json=payload, timeout=60)
        if resp.status_code == 409:
            print(f"  Statement {name} already exists; fetching status...")
            return self.get(name)
        resp.raise_for_status()
        return resp.json()

    def get(self, name: str) -> dict:
        resp = requests.get(f"{self.base}/{name}", auth=self.auth, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def list_agentbreaker(self) -> list[dict]:
        resp = requests.get(self.base, auth=self.auth, params={"page_size": 100}, timeout=30)
        resp.raise_for_status()
        items = resp.json().get("data", [])
        return [item for item in items if item.get("name", "").startswith(STATEMENT_PREFIX)]

    def delete(self, name: str) -> None:
        resp = requests.delete(f"{self.base}/{name}", auth=self.auth, timeout=30)
        if resp.status_code not in (200, 202, 204, 404):
            resp.raise_for_status()

    def wait_for_ready(self, name: str, *, expect_running: bool, timeout_sec: int = 90) -> str:
        deadline = time.time() + timeout_sec
        while time.time() < deadline:
            data = self.get(name)
            status = data.get("status", {})
            phase = status.get("phase", "UNKNOWN")
            if phase == "FAILED":
                detail = status.get("detail", "unknown error")
                raise RuntimeError(f"Flink statement {name} FAILED: {detail}")
            if expect_running and phase in ("RUNNING", "COMPLETED"):
                return phase
            if not expect_running and phase == "COMPLETED":
                return phase
            time.sleep(2)
        raise TimeoutError(f"Timed out waiting for {name} (last phase={phase})")


def cmd_deploy(client: FlinkClient) -> None:
    files = sorted(SQL_DIR.glob("*.sql"))
    if not files:
        raise SystemExit(f"No SQL files found in {SQL_DIR}")

    ts_suffix = time.strftime("%H%M%S")
    for sql_file in files:
        stmts = split_statements(sql_file.read_text(encoding="utf-8"))
        for idx, sql in enumerate(stmts, start=1):
            stem = sql_file.stem.replace("_", "-")
            name = f"{STATEMENT_PREFIX}{stem}-{idx}-{ts_suffix}"
            is_ctas = bool(re.search(r"\bAS\s+(?:WITH|SELECT)\b", sql, re.IGNORECASE))
            print(f"Submitting {name} ({sql_file.name} #{idx})...")
            client.submit(name, sql)
            phase = client.wait_for_ready(name, expect_running=is_ctas, timeout_sec=120)
            print(f"  -> {name}: {phase}")


def cmd_status(client: FlinkClient) -> None:
    items = client.list_agentbreaker()
    if not items:
        print("No agentbreaker-* Flink statements found.")
        return
    for item in items:
        name = item.get("name")
        phase = item.get("status", {}).get("phase", "UNKNOWN")
        detail = item.get("status", {}).get("detail", "")
        print(f"{name:45s}  {phase:10s}  {detail[:80]}")


def cmd_cleanup(client: FlinkClient) -> None:
    items = client.list_agentbreaker()
    if not items:
        print("No agentbreaker-* Flink statements to delete.")
        return
    for item in items:
        name = item["name"]
        print(f"Deleting {name}...")
        client.delete(name)
    print("Cleanup complete.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Manage AgentBreaker Flink SQL statements")
    parser.add_argument("--creds", help="Path to credential card")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--deploy", action="store_true", help="Deploy all AgentBreaker Flink SQL files")
    group.add_argument("--status", action="store_true", help="Show AgentBreaker Flink statement status")
    group.add_argument("--cleanup", action="store_true", help="Delete all AgentBreaker Flink statements")
    args = parser.parse_args()

    _, card = load_card(args.creds)
    client = FlinkClient(card)

    if args.deploy:
        cmd_deploy(client)
    elif args.status:
        cmd_status(client)
    elif args.cleanup:
        cmd_cleanup(client)


if __name__ == "__main__":
    main()
