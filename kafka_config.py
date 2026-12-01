"""Shared Confluent Cloud client configuration for the dashboard and the MCP server.

Reads the same .env as bid_generator.py (written by Terraform, or by hand from
.env.example). Nothing here connects until a function is called.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SCHEMA_DIR = ROOT / "schemas"

try:
    from dotenv import load_dotenv

    load_dotenv(ROOT / ".env")
except ImportError:  # pragma: no cover
    pass


def kafka_configured() -> bool:
    return all(os.environ.get(k) for k in ("BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET",
                                           "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY",
                                           "SCHEMA_REGISTRY_API_SECRET"))


def kafka_conf() -> dict:
    conf = {
        "bootstrap.servers": os.environ["BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
    }
    # librdkafka needs to find CA certificates. Serverless runtimes (Vercel sets VERCEL=1) do not
    # always expose a system bundle where it looks, so use certifi's; KAFKA_CA_LOCATION overrides.
    ca = os.environ.get("KAFKA_CA_LOCATION")
    if not ca and os.environ.get("VERCEL"):
        try:
            import certifi

            ca = certifi.where()
        except ImportError:  # pragma: no cover - certifi comes with requests
            ca = None
    if ca:
        conf["ssl.ca.location"] = ca
    return conf


def schema_registry():
    from confluent_kafka.schema_registry import SchemaRegistryClient

    return SchemaRegistryClient({
        "url": os.environ["SCHEMA_REGISTRY_URL"],
        "basic.auth.user.info": f"{os.environ['SCHEMA_REGISTRY_API_KEY']}:{os.environ['SCHEMA_REGISTRY_API_SECRET']}",
    })


def load_schema(name: str) -> str:
    return json.dumps(json.loads((SCHEMA_DIR / name).read_text()))


def ensure_topic(topic: str) -> None:
    """Create a single-partition topic if it does not exist (Terraform normally creates it)."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(kafka_conf())
    if topic in admin.list_topics(timeout=15).topics:
        return
    for _, f in admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=3)]).items():
        f.result()
