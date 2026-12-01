#!/usr/bin/env python3
"""BidSentinel MCP server: the tools the Streaming Agent calls.

It plays the external systems an investigator would use: the company registry,
the bid archive, the audit case library, the auditors' past rulings and the alerting
channel. The data comes from sentinel_data.py, so it matches the vendors in the bid stream.

MCP runs over streamable HTTP in stateless JSON mode (create_http_app): every POST is
answered on its own, with no session, no SSE stream and no background task. The same code
runs under uvicorn on a laptop and as a serverless function on Vercel (api/index.py).

Run locally:
    python mcp_server.py                     # http://127.0.0.1:8000/mcp
On Vercel the endpoint is https://<project>.vercel.app/mcp (python tools/deploy_vercel.py).
Set mcp_endpoint to that URL in Terraform (or MCP_ENDPOINT for tools/flink.py).

Environment (all optional):
    PORT               default 8000 (local run only)
    MCP_API_KEY        if set, requests must send it as "Authorization: Bearer <key>" or "X-API-Key: <key>"
    SLACK_WEBHOOK_URL  if set, send_alert posts to this Slack incoming webhook
    RULINGS_SOURCE     "kafka" reads auditor rulings only from the local Kafka consumer. Otherwise
                       they come from the auditor_decisions Lightning Table whenever
                       LIGHTNING_SQL_ENDPOINT, CONTEXT_API_KEY, CONTEXT_API_SECRET, ENV_ID and
                       KAFKA_CLUSTER_ID are set, with the Kafka consumer as the fallback.
    FEEDBACK_LOOP      "off" disables the local Kafka consumer of auditor_decisions (default on
                       when Kafka settings are present in .env; it never runs on Vercel)
"""

from __future__ import annotations

import asyncio
import functools
import hmac
import json
import os
import re
import sys
import threading
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path
from typing import Annotated

import anyio
from mcp import types as mcp_types
from mcp.server.fastmcp import FastMCP
from pydantic import BeforeValidator
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

import lightning
import sentinel_data as data

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

ALERT_LOG = Path(__file__).with_name("alerts.log")

mcp = FastMCP(
    "bidsentinel",
    instructions="Tools for investigating public-procurement bid-rigging: company registry, bid history, "
                 "past audit cases, auditor rulings and alerting. Start with investigate_vendors: one call "
                 "returns the profile, links, bid history and auditor rulings of every vendor you pass.",
    log_level="WARNING",
)


def _log(msg: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {msg}", file=sys.stderr, flush=True)


def _split_ids(value) -> list[str]:
    return [v.strip() for v in str(value or "").split(",") if v.strip()]


def _without_vendor_id(d: dict) -> dict:
    return {k: v for k, v in d.items() if k != "vendor_id"}


@mcp.tool()
def get_vendor_profile(vendor_id: str) -> dict:
    """Company registry entry for a vendor: legal name, director, registered address,
    registration date, eligibility (blacklist status) and registry notes.

    Args:
        vendor_id: Vendor ID as it appears on bids, for example "V-901".
    """
    _log(f"tool get_vendor_profile({vendor_id})")
    v = data.VENDORS.get(vendor_id.strip())
    if v is None:
        return {"error": f"unknown vendor_id {vendor_id!r}"}
    return v.profile()


@mcp.tool()
def find_related_vendors(vendor_id: str) -> dict:
    """Other vendors linked to this one: same director, same registered address,
    or bids submitted from the same IP address. Also lists the director's former
    directorships, including companies that are now blacklisted.

    Args:
        vendor_id: Vendor ID, for example "V-903".
    """
    _log(f"tool find_related_vendors({vendor_id})")
    if vendor_id.strip() not in data.VENDORS:
        return {"error": f"unknown vendor_id {vendor_id!r}"}
    return data.related_vendors(vendor_id.strip())


@mcp.tool()
def get_bid_history(vendor_id: str) -> dict:
    """Past public tenders this vendor bid on: how often it won, its average bid as a
    percentage of the owner's estimate, which vendors it most often bids alongside,
    and the most recent tenders with every bid and the winner. Use it to spot bid
    rotation (the same firms bidding together and taking turns to win).

    Args:
        vendor_id: Vendor ID, for example "V-901".
    """
    _log(f"tool get_bid_history({vendor_id})")
    if vendor_id.strip() not in data.VENDORS:
        return {"error": f"unknown vendor_id {vendor_id!r}"}
    return data.bid_history(vendor_id.strip())


@mcp.tool()
def search_past_cases(query: str) -> dict:
    """Search closed audit cases for similar patterns and see how they ended
    (collusion confirmed, no wrongdoing, process failure).

    Args:
        query: Keywords or red-flag names, for example "SHARED_DIRECTOR ESTIMATE_HUGGING road"
               or "abnormally low bid manufacturer".
    """
    _log(f"tool search_past_cases({query!r})")
    matches = data.search_cases(query)
    return {"query": query, "matches": matches} if matches else {"query": query, "matches": [],
                                                                  "note": "no similar past cases"}


# ------------------------------------------------------------------- auditor rulings

RULING_FIELDS = ("tender_id", "decision", "agent_action", "agent_risk_score", "flags", "note", "decided_at")


class RulingStore:
    """Auditor decisions from the `auditor_decisions` topic, kept in memory.

    The dashboard publishes a decision whenever an auditor confirms or dismisses a
    finding. Reading them back here closes the loop: the agent sees how humans ruled
    on earlier findings about the same vendors. Without Kafka settings it stays empty.
    It needs a long-running process, so it only runs locally (main()); on Vercel the
    rulings come from the Lightning Table instead (LightningRulings).
    """

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.rulings: dict[str, dict] = {}  # tender_id -> latest decision
        self.connected = False

    def add(self, record: dict) -> None:
        with self.lock:
            self.rulings[record["tender_id"]] = record

    def all(self) -> list[dict]:
        with self.lock:
            return list(self.rulings.values())

    def for_vendor(self, vendor_id: str) -> list[dict]:
        rows = [r for r in self.all() if vendor_id in _split_ids(r.get("vendor_ids"))]
        return sorted(rows, key=lambda r: str(r.get("decided_at")), reverse=True)

    def start(self) -> None:
        if os.environ.get("FEEDBACK_LOOP", "on").lower() == "off":
            return
        import kafka_config as kc
        if not kc.kafka_configured():
            _log("feedback loop off: no Kafka settings in .env")
            return
        threading.Thread(target=self._consume, args=(kc,), daemon=True).start()

    def _consume(self, kc) -> None:
        from confluent_kafka import Consumer
        from confluent_kafka.schema_registry.avro import AvroDeserializer
        from confluent_kafka.serialization import MessageField, SerializationContext

        try:
            deser = AvroDeserializer(kc.schema_registry())
            consumer = Consumer({**kc.kafka_conf(), "group.id": f"bidsentinel-mcp-{os.getpid()}",
                                 "auto.offset.reset": "earliest", "enable.auto.commit": False,
                                 "topic.metadata.refresh.interval.ms": 10000})
            consumer.subscribe(["^auditor_decisions$"])
            self.connected = True
            _log("feedback loop on: reading auditor_decisions")
            while True:
                msg = consumer.poll(1.0)
                if msg is None or msg.error():
                    continue
                value = deser(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
                if value:
                    value["decided_at"] = str(value.get("decided_at"))
                    self.add(value)
                    _log(f"auditor ruling: {value['decision']} on {value['tender_id']}")
        except Exception as e:  # never take the tool server down because of the feedback loop
            self.connected = False
            _log(f"feedback loop stopped: {e}")


RULINGS = RulingStore()


def _null(value) -> bool:
    return value is None or (isinstance(value, str) and value.strip() in ("", "null", "NULL"))


def _from_lightning(row: dict) -> dict:
    """A Lightning Table row (every value a string) in the shape the Kafka consumer produces."""
    out = {k: (None if v is None or v in ("null", "NULL") else v) for k, v in row.items()}
    score = out.get("agent_risk_score")
    try:
        out["agent_risk_score"] = None if _null(score) else float(score)
    except (TypeError, ValueError):
        out["agent_risk_score"] = None
    decided = out.get("decided_at")
    if isinstance(decided, (int, float)) or (isinstance(decided, str) and decided.strip().isdigit()):
        decided = datetime.fromtimestamp(int(decided) / 1000, tz=timezone.utc)  # epoch milliseconds
    out["decided_at"] = None if _null(decided) else str(decided)
    return out


def _latest_per_tender(rows) -> list[dict]:
    """One ruling per tender, the latest, as the Kafka store keeps them (auditors can change their mind)."""
    latest: dict[str, dict] = {}
    for r in sorted(rows, key=lambda r: str(r.get("decided_at") or "")):
        if r.get("tender_id"):
            latest[str(r["tender_id"])] = r
    return list(latest.values())


class LightningRulings:
    """Auditor decisions read from the `auditor_decisions` Lightning Table (Confluent SQL API).

    One stateless HTTP query, cached in-process for `ttl` seconds and shared by every vendor
    lookup, so it works in a serverless function where no Kafka consumer runs in the background.
    A failed query is not retried for `retry_s` seconds: during an outage every tool call would
    otherwise wait on it again (up to lightning.py's 15 s timeout) for nothing.
    """

    SQL = "SELECT * FROM auditor_decisions"

    def __init__(self, ttl: float = 5.0, retry_s: float = 30.0) -> None:
        self.ttl, self.retry_s = ttl, retry_s
        self.lock = threading.Lock()
        self.rows: list[dict] | None = None
        self.fetched_at = 0.0
        self.failed_at: float | None = None  # last failure of an outage still going on

    @staticmethod
    def enabled() -> bool:
        return (os.environ.get("RULINGS_SOURCE", "").strip().lower() != "kafka"
                and lightning.LightningClient.configured())

    def clear(self) -> None:
        with self.lock:
            self.rows, self.fetched_at, self.failed_at = None, 0.0, None

    def fetch(self) -> list[dict] | None:
        """Latest ruling per tender, or None when the table is not configured or not readable."""
        if not self.enabled():
            return None
        with self.lock:
            now = time.monotonic()
            if self.rows is not None and now - self.fetched_at < self.ttl:
                return self.rows
            if self.failed_at is not None and now - self.failed_at < self.retry_s:
                return None  # failed moments ago: answer from the Kafka store without waiting again
        try:
            raw, ms = lightning.LightningClient().query(self.SQL, max_rows=1000)
            rows = _latest_per_tender(_from_lightning(r) for r in raw)
        except Exception as e:  # not provisioned yet, network blip, bad key: fall back to the Kafka store
            with self.lock:
                first, self.failed_at = self.failed_at is None, time.monotonic()
            if first:  # once per outage, not once per tool call
                _log(f"auditor_decisions Lightning Table unavailable, using the Kafka feedback loop "
                     f"(next try in {self.retry_s:.0f} s): {str(e)[:200]}")
            return None
        with self.lock:
            recovered = self.failed_at is not None
            self.rows, self.fetched_at, self.failed_at = rows, time.monotonic(), None
        _log(f"auditor_decisions Lightning Table{' is back' if recovered else ''}: {len(rows)} rulings in {ms} ms")
        return rows


LIGHTNING_RULINGS = LightningRulings()


def _all_rulings() -> tuple[list[dict], bool]:
    """Every known ruling and whether the feedback loop is live (Lightning first, then Kafka)."""
    rows = LIGHTNING_RULINGS.fetch()
    if rows is not None:
        return rows, True
    return RULINGS.all(), RULINGS.connected


def _rulings_for(vendor_id: str, rows: list[dict], connected: bool) -> dict:
    mine = sorted((r for r in rows if vendor_id in _split_ids(r.get("vendor_ids"))),
                  key=lambda r: str(r.get("decided_at")), reverse=True)
    return {
        "vendor_id": vendor_id,
        "feedback_loop_connected": connected,
        "confirmed": sum(1 for r in mine if r.get("decision") == "CONFIRMED"),
        "dismissed": sum(1 for r in mine if r.get("decision") == "DISMISSED"),
        "rulings": [{k: r.get(k) for k in RULING_FIELDS} for r in mine[:10]],
    }


@mcp.tool()
def get_auditor_rulings(vendor_id: str) -> dict:
    """How human auditors ruled on earlier BidSentinel findings that involved this vendor:
    whether they CONFIRMED or DISMISSED the agent's recommendation, and their notes.
    Use it to calibrate: repeated dismissals mean the pattern is probably benign for this
    vendor; confirmations strengthen the case.

    Args:
        vendor_id: Vendor ID, for example "V-012".
    """
    _log(f"tool get_auditor_rulings({vendor_id})")
    rows, connected = _all_rulings()
    return _rulings_for(vendor_id.strip(), rows, connected)


# --------------------------------------------------------------- one-call investigation

MAX_VENDORS = 20


def parse_vendor_ids(text: str) -> list[str]:
    """'V-901,V-902', 'V-901, V-902.', 'V-901 V-902' or '["V-901","V-902"]' -> ['V-901', 'V-902']
    (the signal text ends its vendor list with a period, which a model may copy)."""
    ids: list[str] = []
    for part in re.split(r"[\s,;.()\[\]{}\"']+", text or ""):
        part = part.strip().upper()
        if part and part not in ids:
            ids.append(part)
    return ids


def _ids_text(value):
    """A JSON array of IDs, which models often send for a plural parameter, as comma-separated text."""
    if isinstance(value, (list, tuple)):
        return ",".join(str(v) for v in value)
    return value


# Advertised to the agent as a plain string, as before; an array of IDs is accepted as well.
VendorIds = Annotated[str, BeforeValidator(_ids_text)]


@mcp.tool()
def investigate_vendors(vendor_ids: VendorIds) -> dict:
    """Everything known about several vendors, in ONE call. Call it first, once, with every
    vendor ID in the signal, instead of calling get_vendor_profile, find_related_vendors,
    get_bid_history and get_auditor_rulings for each vendor.

    For each vendor it returns: the registry profile (director, registered address,
    registration date, blacklist status, notes); related vendors (same director, same
    registered address, bids from the same IP address) and the director's former
    directorships, including blacklisted companies; the bid history (win rate, average bid
    as a percentage of the owner's estimate, most frequent co-bidders, recent tenders with
    every bid and the winner, to spot bid rotation); and how human auditors ruled on earlier
    findings that involved the vendor (CONFIRMED or DISMISSED, with their notes). It also
    lists the links found between the requested vendors themselves. Unknown IDs are
    reported inline.

    Args:
        vendor_ids: Comma-separated vendor IDs, for example "V-901,V-902,V-903".
    """
    _log(f"tool investigate_vendors({vendor_ids})")
    ids = parse_vendor_ids(_ids_text(vendor_ids))
    if not ids:
        raise ValueError(f"no vendor IDs in {vendor_ids!r}: pass them comma-separated, for example V-901,V-902")
    asked, skipped = ids[:MAX_VENDORS], ids[MAX_VENDORS:]
    known = [vid for vid in asked if vid in data.VENDORS]
    rows, connected = _all_rulings() if known else ([], False)  # one Lightning query for all vendors

    related = {vid: data.related_vendors(vid) for vid in known}
    vendors = []
    for vid in asked:
        if vid not in data.VENDORS:
            vendors.append({"vendor_id": vid, "error": f"unknown vendor_id {vid!r}"})
            continue
        vendors.append({
            "vendor_id": vid,
            "profile": _without_vendor_id(data.VENDORS[vid].profile()),
            "related": _without_vendor_id(related[vid]),
            "bid_history": _without_vendor_id(data.bid_history(vid)),
            "auditor_rulings": _without_vendor_id(_rulings_for(vid, rows, connected)),
        })

    links, seen = [], set()
    for vid in known:
        for rel in related[vid]["related_vendors"]:
            pair = frozenset((vid, rel["vendor_id"]))
            if rel["vendor_id"] in related and pair not in seen:
                seen.add(pair)
                links.append({"vendors": [vid, rel["vendor_id"]], "links": rel["links"]})

    out = {"vendor_ids": asked, "links_between_these_vendors": links, "vendors": vendors}
    if skipped:
        out["not_investigated"] = {"vendor_ids": skipped, "reason": f"at most {MAX_VENDORS} vendors per call"}
    return out


@mcp.tool()
def send_alert(tender_id: str, action: str, risk_score: float, headline: str) -> dict:
    """Notify the procurement audit team. Call only when the action is FREEZE_AWARD.

    Args:
        tender_id: The tender the finding is about.
        action: The recommended action, for example "FREEZE_AWARD".
        risk_score: Risk score between 0 and 1.
        headline: One-sentence summary of the evidence.
    """
    text = f":rotating_light: *BidSentinel: {action} on {tender_id}* (risk {risk_score:.2f})\n{headline}"
    _log("ALERT " + "=" * 60 + f"\n{text}\n" + "=" * 66)
    channel = "console and alerts.log"
    try:
        with ALERT_LOG.open("a") as f:
            f.write(json.dumps({"at": time.strftime("%Y-%m-%dT%H:%M:%S"), "tender_id": tender_id,
                                "action": action, "risk_score": risk_score, "headline": headline}) + "\n")
    except OSError as e:  # read-only file system in a serverless function: the console log is enough
        channel = "console"
        _log(f"alerts.log not written: {e}")
    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook:
        return {"delivered": True, "channel": channel}
    import requests
    try:
        r = requests.post(webhook, json={"text": text}, timeout=10)
        return {"delivered": r.ok, "channel": "slack", "status_code": r.status_code}
    except requests.RequestException as e:
        # The message can quote the webhook URL, whose path is the secret. The tool result goes to the
        # agent (so to the model provider and the agent_log topic): it gets the error type only.
        _log(f"Slack alert not delivered: {_mask_url(str(e), webhook)}")
        return {"delivered": False, "channel": "slack", "error": type(e).__name__}


def _mask_url(text: str, url: str) -> str:
    """text without the URL, or its path on its own (requests quotes only the path in most errors)."""
    path = urllib.parse.urlsplit(url).path
    text = text.replace(url, "<webhook>")
    return text.replace(path, "/…") if len(path) > 1 else text


# ------------------------------------------------------------- MCP over HTTP (stateless)

SUPPORTED_PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
DEFAULT_PROTOCOL_VERSION = "2025-06-18"
PARSE_ERROR, INVALID_REQUEST, METHOD_NOT_FOUND, INVALID_PARAMS, INTERNAL_ERROR = -32700, -32600, -32601, -32602, -32603


class InvalidParams(ValueError):
    pass


def _rpc_error(msg_id, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": msg_id, "error": {"code": code, "message": message}}


def _json(block) -> dict:
    if hasattr(block, "model_dump"):
        block = block.model_dump(by_alias=True, exclude_none=True, mode="json")
    elif not isinstance(block, dict):
        block = {"type": "text", "text": str(block)}
    if block.get("type") == "text" and isinstance(block.get("text"), str) and block["text"][:1] in ("{", "["):
        try:  # FastMCP pretty-prints dict results (indent=2); compact JSON is the same data in fewer tokens
            block = {**block, "text": json.dumps(json.loads(block["text"]), ensure_ascii=False, separators=(",", ":"))}
        except (ValueError, RecursionError):
            pass
    return block


def tool_result(result) -> dict:
    """What FastMCP.call_tool returns, as MCP CallToolResult JSON (as the low-level server builds it):
    a CallToolResult, a (content, structured) tuple, a structured dict, or a sequence of content blocks.
    JSON text blocks are sent compact."""
    if isinstance(result, mcp_types.CallToolResult):
        return result.model_dump(by_alias=True, exclude_none=True, mode="json")
    structured = None
    if isinstance(result, tuple) and len(result) == 2:
        content, structured = result
    elif isinstance(result, dict):
        content, structured = [{"type": "text", "text": json.dumps(result, default=str)}], result
    else:
        content = list(result)
    out = {"content": [_json(c) for c in content], "isError": False}
    if structured is not None:
        out["structuredContent"] = structured
    return out


def _ms(started: float) -> int:
    return int((time.perf_counter() - started) * 1000)


class StatelessMCP:
    """MCP streamable HTTP without sessions: POST a JSON-RPC message (or a batch), get JSON back.

    No SSE stream, no session manager and no task group, so nothing needs an ASGI lifespan.
    It answers on whatever path it is mounted at. Tools come from the FastMCP server through
    its public API (list_tools, call_tool).
    """

    def __init__(self, server: FastMCP) -> None:
        self.server = server
        self.methods = {"initialize": self._initialize, "ping": self._ping,
                        "tools/list": self._list_tools, "tools/call": self._call_tool}

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] == "lifespan":  # nothing to start or stop
            while True:
                message = await receive()
                if message["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif message["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        if scope["type"] != "http":
            return
        response = await self.respond(Request(scope, receive))
        await response(scope, receive, send)

    async def respond(self, request: Request) -> Response:
        if request.method != "POST":  # no server-initiated SSE stream, no session to delete
            return JSONResponse(_rpc_error(None, -32000, "Method not allowed: POST JSON-RPC messages to this endpoint"),
                                status_code=405, headers={"Allow": "POST"})
        try:
            payload = json.loads(await request.body())
        except Exception:
            return JSONResponse(_rpc_error(None, PARSE_ERROR, "Parse error: the body is not valid JSON"),
                                status_code=400)
        if isinstance(payload, list):
            if not payload:
                return JSONResponse(_rpc_error(None, INVALID_REQUEST, "Invalid Request: empty batch"), status_code=400)
            answers = [a for a in await asyncio.gather(*(self.answer(msg) for msg in payload)) if a is not None]
            return JSONResponse(answers) if answers else Response(status_code=202)
        answer = await self.answer(payload)
        if answer is None:  # a notification (or a client's response): nothing to send back
            return Response(status_code=202)
        malformed = answer.get("error", {}).get("code") == INVALID_REQUEST
        return JSONResponse(answer, status_code=400 if malformed else 200)

    async def answer(self, msg) -> dict | None:
        """The JSON-RPC response to one message, or None for notifications."""
        if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
            return _rpc_error(msg.get("id") if isinstance(msg, dict) else None, INVALID_REQUEST,
                              "Invalid Request: expected a JSON-RPC 2.0 message")
        method = msg.get("method")
        if method is None and "id" in msg and ("result" in msg or "error" in msg):
            return None  # a response to a server request; this server never sends any
        if not isinstance(method, str):
            return _rpc_error(msg.get("id"), INVALID_REQUEST, "Invalid Request: method must be a string")
        if "id" not in msg:
            return None  # notification: notifications/initialized, notifications/cancelled, ...
        msg_id, params = msg["id"], msg.get("params") or {}
        handler = self.methods.get(method)
        if handler is None:
            return _rpc_error(msg_id, METHOD_NOT_FOUND, f"Method not found: {method}")
        if not isinstance(params, dict):
            return _rpc_error(msg_id, INVALID_PARAMS, "Invalid params: expected an object")
        try:
            return {"jsonrpc": "2.0", "id": msg_id, "result": await handler(params)}
        except InvalidParams as e:
            return _rpc_error(msg_id, INVALID_PARAMS, f"Invalid params: {e}")
        except Exception as e:
            _log(f"mcp {method} failed: {e}")
            return _rpc_error(msg_id, INTERNAL_ERROR, f"Internal error: {e}")

    async def _initialize(self, params: dict) -> dict:
        requested = params.get("protocolVersion")
        result = {
            "protocolVersion": requested if requested in SUPPORTED_PROTOCOL_VERSIONS else DEFAULT_PROTOCOL_VERSION,
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "bidsentinel", "version": "1.0"},
        }
        if self.server.instructions:
            result["instructions"] = self.server.instructions
        return result

    async def _ping(self, params: dict) -> dict:
        return {}

    async def _list_tools(self, params: dict) -> dict:
        tools = await self.server.list_tools()
        return {"tools": [t.model_dump(by_alias=True, exclude_none=True, mode="json") for t in tools]}

    async def _call_tool(self, params: dict) -> dict:
        name, arguments = params.get("name"), params.get("arguments") or {}
        if not isinstance(name, str) or not name:
            raise InvalidParams("tools/call needs a tool name")
        if not isinstance(arguments, dict):
            raise InvalidParams("tools/call arguments must be an object")
        started = time.perf_counter()
        try:
            # The tools are plain functions that may wait on the network (Lightning, Slack): run them
            # on a worker thread so a slow call never blocks other requests sharing this instance.
            result = await anyio.to_thread.run_sync(functools.partial(anyio.run, self.server.call_tool, name, arguments))
            answer = tool_result(result)
        except Exception as e:  # MCP: a failing tool is a result the model can read, not a protocol error
            _log(f"tool {name} failed after {_ms(started)} ms: {e}")
            return {"content": [{"type": "text", "text": str(e)}], "isError": True}
        _log(f"tool {name} answered in {_ms(started)} ms")
        return answer


class ApiKeyMiddleware:
    """Optional shared-secret check, accepting either common header style."""

    def __init__(self, app, key: str) -> None:
        self.app, self.key = app, key

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope["headers"]}
            auth = headers.get("authorization", "")
            supplied = headers.get("x-api-key") or (auth[7:] if auth[:7].lower() == "bearer " else auth).strip()
            if not hmac.compare_digest(supplied.encode("latin-1"), self.key.encode("utf-8")):
                _log(f"rejected request without a valid API key (headers: {sorted(headers)})")
                await send({"type": "http.response.start", "status": 401,
                            "headers": [(b"content-type", b"application/json")]})
                await send({"type": "http.response.body", "body": b'{"error":"invalid api key"}'})
                return
        await self.app(scope, receive, send)


def create_http_app():
    """ASGI app serving MCP (streamable HTTP, stateless, JSON responses) at its root path "/".

    No lifespan and no background task, so it is safe in a serverless function. Mount it at
    /mcp, or use http_routes(), which also serves the exact /mcp path. When MCP_API_KEY is set,
    every request needs it as a bearer token or an X-API-Key header.
    """
    app = StatelessMCP(mcp)
    key = os.environ.get("MCP_API_KEY")
    if not key:
        _log("MCP_API_KEY is not set: anyone who knows the URL can call the tools")
        return app
    return ApiKeyMiddleware(app, key)


def http_routes(path: str = "/mcp") -> list:
    """Starlette routes serving create_http_app() at `path` and below it.

    A Mount alone does not match the bare `path`: Starlette redirects it to `path/` (or hands it
    to a catch-all mount), and MCP clients POST to the exact URL without following redirects.
    """
    from starlette.routing import Mount, Route

    endpoint = create_http_app()
    return [Route(path, endpoint=endpoint), Mount(path, app=endpoint)]


def main() -> None:
    import uvicorn
    from starlette.applications import Starlette

    port = int(os.environ.get("PORT", "8000"))
    app = Starlette(routes=http_routes("/mcp"))  # the same app Vercel serves (api/index.py)
    RULINGS.start()
    _log(f"BidSentinel MCP server on http://127.0.0.1:{port}/mcp "
         f"({'API key required' if os.environ.get('MCP_API_KEY') else 'no API key: anyone with the URL can call it'})")
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main()
