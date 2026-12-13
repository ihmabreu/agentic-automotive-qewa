"""Settings shared by the simulator, the API, the dashboard, and the deploy scripts.

`uv run qewa-deploy` writes `.env` (gitignored) from the Terraform outputs. Nothing here holds a secret.
"""

from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"
CREDENTIALS_FILE = ROOT / "credentials.env"
CORE_TF_DIR = ROOT / "terraform" / "core"
FLINK_DIR = ROOT / "flink"
TMP_DIR = ROOT / "tmp"


def load_settings() -> None:
    """Load `.env` into the process environment. `.env` wins over variables that a shell exported: the deploy writes
    it for the current environment, and keys left over from a deleted environment fail with HTTP 401."""
    load_dotenv(ENV_FILE, override=True)


def setting(name: str, default: str | None = None) -> str:
    load_settings()
    value = os.getenv(name, default)
    if value is None or value == "":
        raise RuntimeError(f"Missing setting {name} in .env. Run `uv run qewa-deploy` first.")
    return value


def optional_setting(name: str, default: str = "") -> str:
    load_settings()
    return os.getenv(name, default) or default


def kafka_config() -> dict[str, str]:
    return {
        "bootstrap.servers": setting("BOOTSTRAP_SERVERS"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": setting("KAFKA_API_KEY"),
        "sasl.password": setting("KAFKA_API_SECRET"),
    }


def schema_registry_config() -> dict[str, str]:
    return {
        "url": setting("SCHEMA_REGISTRY_URL"),
        "basic.auth.user.info": f"{setting('SCHEMA_REGISTRY_API_KEY')}:{setting('SCHEMA_REGISTRY_API_SECRET')}",
    }
