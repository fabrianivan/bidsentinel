#!/usr/bin/env python3
"""BidSentinel live dashboard.

Streams bids, risk signals and agent verdicts from Confluent Cloud into one page, and
lets an auditor CONFIRM or DISMISS each finding. The vendor watchlist is read from the
`vendor_risk_state` Lightning Table (Confluent Streamhouse) through its SQL query API. Decisions are published to the
`auditor_decisions` topic, where the MCP server picks them up and the agent sees them
on its next investigation (human in the loop).

    python dashboard/app.py                # http://127.0.0.1:8080
    python dashboard/app.py --port 9000

Reads .env (see .env.example). If GENERATOR_CONTROL_PORT is set and bid_generator.py
runs with --control-port, the Inject buttons trigger scenarios.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import OrderedDict, deque
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import kafka_config as kc  # noqa: E402

TOPICS = ("tenders", "bids", "risk_signals", "cases", "auditor_decisions")
DECISIONS = ("CONFIRMED", "DISMISSED")
INDEX_HTML = Path(__file__).with_name("index.html")


# --------------------------------------------------------------------------- parsing

def parse_finding(response: str | None) -> dict:
    """The agent is asked for one JSON object, but models sometimes wrap it in markdown.
    Take the outermost {...}; fall back to regexes for the fields the board needs."""
    if not response:
        return {}
    m = re.search(r"\{.*\}", response, re.S)
    if m:
        try:
            data = json.loads(m.group(0))
            if isinstance(data, dict):
                return data
        except json.JSONDecodeError:
            pass
    out: dict = {}
    for key, pattern in (("action", r'"action"\s*:\s*"([A-Z_]+)"'),
                         ("risk_score", r'"risk_score"\s*:\s*([0-9.]+)'),
                         ("headline", r'"headline"\s*:\s*"([^"]*)"')):
        hit = re.search(pattern, response)
        if hit:
            out[key] = float(hit.group(1)) if key == "risk_score" else hit.group(1)
    return out


def to_ms(value) -> int | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return int(value.replace(tzinfo=value.tzinfo or timezone.utc).timestamp() * 1000)
    return int(value)


def split_ids(value: str | None) -> list[str]:
    return [v for v in (value or "").split(",") if v]


# ----------------------------------------------------------------------------- state

class Board:
    """Everything the page shows, built from the Kafka topics. Thread-safe."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.version = 0
        self.bids: deque = deque(maxlen=80)
        self.bid_times: deque = deque(maxlen=20000)
        self.tenders: OrderedDict[str, dict] = OrderedDict()
        self.bidders: OrderedDict[str, list[str]] = OrderedDict()  # tender_id -> vendor_ids seen bidding
        self.signals: dict[str, dict] = {}
        self.cases: dict[str, dict] = {}
        self.decisions: dict[str, dict] = {}
        self.status = {"kafka": "connecting", "error": None, "generator_control": bool(os.environ.get("GENERATOR_CONTROL_PORT")),
                       "lightning": "off", "lightning_ms": None}
        self.watchlist: list[dict] = []

    def _bump(self) -> None:
        self.version += 1

    def apply(self, topic: str, v: dict, ts_ms: int) -> None:
        with self.lock:
            if topic == "tenders":
                self.tenders[v["tender_id"]] = {
                    "tender_id": v["tender_id"], "title": v.get("title"), "agency": v.get("agency"),
                    "category": v.get("category"), "owner_estimate": v.get("owner_estimate"),
                    "closes_at": to_ms(v.get("closes_at")),
                }
                while len(self.tenders) > 500:
                    self.tenders.popitem(last=False)
            elif topic == "bids":
                at = to_ms(v.get("submitted_at")) or ts_ms
                est = v.get("owner_estimate") or 0
                self.bids.appendleft({
                    "at": at, "tender_id": v["tender_id"], "vendor_id": v["vendor_id"],
                    "vendor_name": v.get("vendor_name"), "amount": v.get("amount"),
                    "pct": round(100 * v["amount"] / est, 1) if est else None,
                    "seconds_before_close": v.get("seconds_before_close"),
                })
                self.bid_times.append(at)
                seen = self.bidders.setdefault(v["tender_id"], [])
                if v["vendor_id"] not in seen:
                    seen.append(v["vendor_id"])
                while len(self.bidders) > 2000:
                    self.bidders.popitem(last=False)
            elif topic == "risk_signals":
                self.signals[v["tender_id"]] = {
                    "at": ts_ms, "tender_id": v["tender_id"], "title": v.get("title"), "agency": v.get("agency"),
                    "category": v.get("category"), "flags": split_ids(v.get("flags")),
                    "min_pct": v.get("min_pct"), "max_pct": v.get("max_pct"),
                    "vendor_ids": split_ids(v.get("vendor_ids")), "n_vendors": v.get("n_vendors"),
                }
            elif topic == "cases":
                finding = parse_finding(v.get("response"))
                self.cases[v["tender_id"]] = {
                    "at": ts_ms, "status": v.get("status"), "flags": split_ids(v.get("flags")),
                    "vendor_ids": split_ids(v.get("vendor_ids")),
                    "action": finding.get("action"), "risk_score": finding.get("risk_score"),
                    "headline": finding.get("headline") or (None if finding else (v.get("response") or "")[:300]),
                    "evidence": finding.get("evidence") or [], "tools_used": finding.get("tools_used") or [],
                }
            elif topic == "auditor_decisions":
                self.decisions[v["tender_id"]] = {
                    "decision": v.get("decision"), "auditor": v.get("auditor"), "note": v.get("note"),
                    "at": to_ms(v.get("decided_at")) or ts_ms,
                }
            self._bump()

    def snapshot(self) -> dict:
        now = time.time() * 1000
        with self.lock:
            rows = []
            for tid in set(self.signals) | set(self.cases):
                sig, case = self.signals.get(tid, {}), self.cases.get(tid)
                tender = self.tenders.get(tid, {})
                rows.append({
                    "tender_id": tid,
                    "title": sig.get("title") or tender.get("title"),
                    "agency": sig.get("agency") or tender.get("agency"),
                    "category": sig.get("category") or tender.get("category"),
                    "flags": sig.get("flags") or (case or {}).get("flags", []),
                    "vendor_ids": self._vendors(tid),
                    "min_pct": sig.get("min_pct"), "max_pct": sig.get("max_pct"),
                    "at": max(sig.get("at") or 0, (case or {}).get("at") or 0),
                    "stage": "decided" if tid in self.decisions else ("investigated" if case else "investigating"),
                    "case": case, "decision": self.decisions.get(tid),
                })
            rows.sort(key=lambda r: r["at"], reverse=True)
            actions = [c.get("action") for c in self.cases.values()]
            decided = [d["decision"] for d in self.decisions.values()]
            return {
                "version": self.version,
                "status": self.status,
                "kpis": {
                    "bids_5m": sum(1 for t in self.bid_times if now - t <= 5 * 60_000),
                    "open_tenders": sum(1 for t in self.tenders.values() if (t.get("closes_at") or 0) > now),
                    "signals": len(self.signals),
                    "frozen": actions.count("FREEZE_AWARD"),
                    "clarify": actions.count("CLARIFY"),
                    "proceed": actions.count("PROCEED"),
                    "awaiting_review": sum(1 for t in self.cases if t not in self.decisions),
                    "auditor_agreement": round(100 * decided.count("CONFIRMED") / len(decided)) if decided else None,
                },
                "cases": rows[:40],
                "bids": list(self.bids)[:40],
                "watchlist": list(self.watchlist),
            }

    def set_watchlist(self, rows: list[dict], ms: int) -> None:
        order = {"CONFIRMED_RISK": 0, "SUSPECTED": 1, "UNDER_REVIEW": 2, "CLEARED_BY_AUDITOR": 3}
        rows.sort(key=lambda r: (order.get(r.get("watch_status"), 9), -float(r.get("max_risk_score") or 0)))
        with self.lock:
            changed = rows != self.watchlist
            self.watchlist = rows
            self.status.update(lightning="live", lightning_ms=ms)
            if changed:
                self._bump()

    def _vendors(self, tender_id: str) -> list[str]:
        """Vendor IDs for a tender: from the signal, else the case, else the bids we saw
        (pipelines older than the vendor_ids column only have the latter)."""
        return (self.signals.get(tender_id, {}).get("vendor_ids")
                or (self.cases.get(tender_id) or {}).get("vendor_ids")
                or list(self.bidders.get(tender_id, [])))

    def case_for(self, tender_id: str) -> dict | None:
        with self.lock:
            case = self.cases.get(tender_id)
            if not case:
                return None
            return {**case, "flags": self.signals.get(tender_id, {}).get("flags") or case["flags"],
                    "vendor_ids": self._vendors(tender_id)}


BOARD = Board()


# -------------------------------------------------------------------------- Kafka I/O

def consume_forever(board: Board, stop: threading.Event) -> None:
    from confluent_kafka import Consumer
    from confluent_kafka.schema_registry.avro import AvroDeserializer
    from confluent_kafka.serialization import MessageField, SerializationContext

    deser = AvroDeserializer(kc.schema_registry())
    consumer = Consumer({
        **kc.kafka_conf(),
        "group.id": f"bidsentinel-dashboard-{uuid.uuid4().hex[:8]}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "topic.metadata.refresh.interval.ms": 10000,  # pick up risk_signals / cases once Flink creates them
    })
    consumer.subscribe(["^(" + "|".join(TOPICS) + ")$"])
    board.status.update(kafka="live", error=None)
    try:
        while not stop.is_set():
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                board.status.update(error=str(msg.error()))
                continue
            try:
                value = deser(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
            except Exception as e:  # a record we cannot decode should not stop the board
                board.status.update(error=f"{msg.topic()}: {e}")
                continue
            if value:
                board.apply(msg.topic(), value, msg.timestamp()[1])
    finally:
        consumer.close()


class LightningClient:
    """Reads a Lightning Table through Confluent's query API (HTTP Basic, Global API key)."""

    def __init__(self) -> None:
        import base64
        self.url = os.environ["LIGHTNING_SQL_ENDPOINT"]
        token = base64.b64encode(f"{os.environ['CONTEXT_API_KEY']}:{os.environ['CONTEXT_API_SECRET']}".encode()).decode()
        self.headers = {"Authorization": f"Basic {token}", "Content-Type": "application/json"}
        self.catalog, self.database = os.environ["ENV_ID"], os.environ["KAFKA_CLUSTER_ID"]

    @staticmethod
    def configured() -> bool:
        return all(os.environ.get(k) for k in ("LIGHTNING_SQL_ENDPOINT", "CONTEXT_API_KEY", "CONTEXT_API_SECRET",
                                               "ENV_ID", "KAFKA_CLUSTER_ID"))

    def query(self, sql: str, max_rows: int = 50) -> tuple[list[dict], int]:
        import requests  # ships its own CA bundle (python.org macOS builds lack system CAs for urllib)

        body = {"catalog_name": self.catalog, "database_name": self.database, "query": sql,
                "options": {"max_result_rows": max_rows, "result_format": "JSON"},
                "client_info": {"app": "bidsentinel-dashboard"}}
        started = time.time()
        r = requests.post(self.url, json=body, headers=self.headers, timeout=15)
        ms = int((time.time() - started) * 1000)
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}: {r.text[:160]}")
        payload = r.json()
        result = payload.get("result") or {}
        cols = [c["name"].lower() for c in (result.get("schema") or {}).get("columns", [])]
        return [dict(zip(cols, row)) for row in result.get("data") or []], ms


def poll_lightning(board: Board, stop: threading.Event, interval: float = 5.0) -> None:
    if not LightningClient.configured():
        board.status.update(lightning="off")
        return
    client = LightningClient()
    while not stop.is_set():
        try:
            rows, ms = client.query("SELECT * FROM vendor_risk_state")
            board.set_watchlist(rows, ms)
        except Exception as e:  # not provisioned yet, network blip, ...
            board.status.update(lightning=f"waiting: {str(e)[:80]}")
        stop.wait(interval)


class DecisionPublisher:
    def __init__(self) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry.avro import AvroSerializer

        kc.ensure_topic("auditor_decisions")
        self.producer = Producer(kc.kafka_conf())
        self.ser = AvroSerializer(kc.schema_registry(), kc.load_schema("auditor_decision.avsc"))

    def publish(self, record: dict) -> None:
        from confluent_kafka.serialization import MessageField, SerializationContext

        value = self.ser(record, SerializationContext("auditor_decisions", MessageField.VALUE))
        self.producer.produce("auditor_decisions", key=record["tender_id"].encode(), value=value)
        self.producer.flush(10)


# ---------------------------------------------------------------------------- web app

def build_app(board: Board, publisher_factory=DecisionPublisher):
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import HTMLResponse, JSONResponse, StreamingResponse
    from starlette.routing import Route

    publisher: list = []

    async def index(_: Request):
        return HTMLResponse(INDEX_HTML.read_text())

    async def state(_: Request):
        return JSONResponse(json.loads(json.dumps(board.snapshot(), default=str)))

    async def events(request: Request):
        async def stream():
            last_version, last_sent = -1, 0.0
            while not await request.is_disconnected():
                if board.version != last_version or time.time() - last_sent > 5:
                    last_version, last_sent = board.version, time.time()
                    yield f"data: {json.dumps(board.snapshot(), default=str)}\n\n"
                await asyncio.sleep(0.5)
        return StreamingResponse(stream(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    async def decide(request: Request):
        body = await request.json()
        tender_id, decision = str(body.get("tender_id", "")), str(body.get("decision", "")).upper()
        if decision not in DECISIONS:
            return JSONResponse({"error": f"decision must be one of {DECISIONS}"}, status_code=400)
        case = board.case_for(tender_id)
        if case is None:
            return JSONResponse({"error": f"no agent finding for {tender_id!r} yet"}, status_code=404)
        record = {
            "decision_id": uuid.uuid4().hex,
            "tender_id": tender_id,
            "decision": decision,
            "agent_action": case.get("action") or "UNKNOWN",
            "agent_risk_score": float(case["risk_score"]) if case.get("risk_score") is not None else None,
            "flags": ",".join(case.get("flags") or []),
            "vendor_ids": ",".join(case.get("vendor_ids") or []),
            "auditor": str(body.get("auditor") or "auditor@demo")[:80],
            "note": str(body.get("note") or "")[:500],
            "decided_at": int(time.time() * 1000),
        }
        try:
            if not publisher:
                publisher.append(publisher_factory())
            await asyncio.to_thread(publisher[0].publish, record)
        except Exception as e:
            return JSONResponse({"error": f"could not publish decision: {e}"}, status_code=502)
        board.apply("auditor_decisions", record, record["decided_at"])
        return JSONResponse({"published": record}, status_code=201)

    async def inject(request: Request):
        scenario = request.path_params["scenario"]
        port = os.environ.get("GENERATOR_CONTROL_PORT")
        if scenario not in ("cartel", "outlier"):
            return JSONResponse({"error": "unknown scenario"}, status_code=404)
        if not port:
            return JSONResponse({"error": "set GENERATOR_CONTROL_PORT and run bid_generator.py --control-port"},
                                status_code=503)

        def call():
            req = urllib.request.Request(f"http://127.0.0.1:{port}/inject/{scenario}", method="POST")
            with urllib.request.urlopen(req, timeout=5) as r:
                return json.loads(r.read())
        try:
            return JSONResponse(await asyncio.to_thread(call), status_code=202)
        except Exception as e:
            return JSONResponse({"error": f"generator not reachable on port {port}: {e}"}, status_code=502)

    return Starlette(routes=[
        Route("/", index),
        Route("/api/state", state),
        Route("/api/events", events),
        Route("/api/decision", decide, methods=["POST"]),
        Route("/api/inject/{scenario}", inject, methods=["POST"]),
    ])


def main() -> None:
    import uvicorn

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--port", type=int, default=int(os.environ.get("DASHBOARD_PORT", "8080")))
    args = p.parse_args()
    if not kc.kafka_configured():
        sys.exit("Kafka settings missing: run `terraform apply` (writes .env) or fill in .env from .env.example")

    stop = threading.Event()
    threading.Thread(target=consume_forever, args=(BOARD, stop), daemon=True).start()
    threading.Thread(target=poll_lightning, args=(BOARD, stop), daemon=True).start()
    print(f"BidSentinel dashboard on http://127.0.0.1:{args.port}", flush=True)
    try:
        uvicorn.run(build_app(BOARD), host="127.0.0.1", port=args.port, log_level="warning")
    finally:
        stop.set()


if __name__ == "__main__":
    main()
