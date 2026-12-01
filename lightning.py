"""Lightning Table queries through Confluent's SQL query API (HTTP Basic, Global API key).

Shared by the dashboard (vendor watchlist) and the MCP server (auditor rulings). Stateless,
so it works the same on a laptop and in a serverless function.

Env: LIGHTNING_SQL_ENDPOINT, CONTEXT_API_KEY, CONTEXT_API_SECRET, ENV_ID, KAFKA_CLUSTER_ID
"""

from __future__ import annotations

import base64
import os
import time

import kafka_config  # noqa: F401  (loads .env)


class LightningClient:
    def __init__(self) -> None:
        self.url = os.environ["LIGHTNING_SQL_ENDPOINT"]
        token = base64.b64encode(f"{os.environ['CONTEXT_API_KEY']}:{os.environ['CONTEXT_API_SECRET']}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}", "Content-Type": "application/json"}
        self.catalog, self.database = os.environ["ENV_ID"], os.environ["KAFKA_CLUSTER_ID"]

    @staticmethod
    def configured() -> bool:
        return all(os.environ.get(k) for k in ("LIGHTNING_SQL_ENDPOINT", "CONTEXT_API_KEY", "CONTEXT_API_SECRET",
                                               "ENV_ID", "KAFKA_CLUSTER_ID"))

    def query(self, sql: str, max_rows: int = 50) -> tuple[list[dict], int]:
        """Run a read-only SQL query; returns (rows as dicts with lower-case keys, latency ms)."""
        import requests  # ships its own CA bundle (python.org macOS builds lack system CAs for urllib)

        body = {"catalog_name": self.catalog, "database_name": self.database, "query": sql,
                "options": {"max_result_rows": max_rows, "result_format": "JSON"},
                "client_info": {"app": "bidsentinel"}}
        started = time.time()
        r = requests.post(self.url, json=body, headers=self.headers, timeout=15)
        ms = int((time.time() - started) * 1000)
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}: {r.text[:160]}")
        result = (r.json() or {}).get("result") or {}
        cols = [c["name"].lower() for c in (result.get("schema") or {}).get("columns", [])]
        return [dict(zip(cols, row)) for row in result.get("data") or []], ms
