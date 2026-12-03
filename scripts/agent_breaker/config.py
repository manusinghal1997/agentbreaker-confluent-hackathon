"""Credential loading for AgentBreaker from the Confluent Cloud credential card."""

from __future__ import annotations

import os
import sys
from pathlib import Path

DEFAULT_CARD_PATH = Path("tmp/agentic-pit-decisions-card.env")


def strip_scheme(bootstrap: str) -> str:
    """Return host:port without any scheme prefix."""
    return bootstrap.split("://", 1)[-1] if "://" in bootstrap else bootstrap


def load_card(path: str | Path | None = None) -> tuple[Path, dict[str, str]]:
    """Load key=value pairs from the credential card."""
    card_path = Path(path) if path else DEFAULT_CARD_PATH
    if not card_path.exists():
        sys.exit(f"Credential card not found at {card_path}. Run `uv run deploy` first or pass --creds.")

    values: dict[str, str] = {}
    for raw in card_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        values[k.strip()] = v.strip().strip('"').strip("'")
    return card_path, values


def need(card: dict[str, str], key: str) -> str:
    """Return required credential value or exit with a helpful message."""
    val = os.environ.get(key) or card.get(key)
    if not val:
        sys.exit(f"Missing required key {key} in credential card.")
    return val
