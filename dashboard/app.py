#!/usr/bin/env python3
"""BidSentinel live dashboard.

Shows bids, risk signals and agent verdicts from Confluent Cloud on one page, and lets an
auditor CONFIRM or DISMISS each finding. The vendor watchlist is read from the
`vendor_risk_state` Lightning Table (Confluent Streamhouse) through its SQL query API.
Decisions are published to the `auditor_decisions` topic, where the MCP server picks them
up and the agent sees them on its next investigation (human in the loop).

Serverless-safe (one Vercel Python function, Fluid compute): nothing runs between requests.
There is no background consumer and no server-sent events. The page polls GET api/state
every 2 s, and each poll first catches up on Kafka (KafkaTail.sync, at most once a second)
and on the Lightning Table (at most every 5 s). The same app runs locally with uvicorn:

    python dashboard/app.py                # http://127.0.0.1:8080
    python dashboard/app.py --port 9000

Environment (.env locally, project settings on Vercel; see .env.example):
    BOOTSTRAP_SERVERS, KAFKA_API_KEY, ...   Kafka and Schema Registry (kafka_config.py)
    LIGHTNING_SQL_ENDPOINT, CONTEXT_API_*   vendor watchlist (lightning.py), optional
    SIM_COMMANDS_TOPIC      topic behind the Inject buttons (default sim_commands). Terraform
                            creates it, this app never does; bid_generator.py consumes it.
    DASHBOARD_ACTION_TOKEN  if set, Confirm/Dismiss and Inject need it in the X-Action-Token
                            header (the page asks once and remembers it). Reading stays public.
    DASHBOARD_PORT          local port (default 8080)
"""

from __future__ import annotations

import argparse
import asyncio
import atexit
import hmac
import json
import math
import os
import re
import sys
import threading
import time
import uuid
from collections import OrderedDict, deque
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import kafka_config as kc  # noqa: E402
from lightning import LightningClient  # noqa: E402

TOPICS = ("tenders", "bids", "risk_signals", "cases", "auditor_decisions")
# Records per partition a fresh process reads back when it first sees a partition.
TAIL = {"tenders": 300, "bids": 300, "risk_signals": 200, "cases": 200, "auditor_decisions": 500}
DECISIONS = ("CONFIRMED", "DISMISSED")
SCENARIOS = ("cartel", "outlier")
SIM_COMMANDS_TOPIC = "sim_commands"  # default; env SIM_COMMANDS_TOPIC
INDEX_HTML = Path(__file__).with_name("index.html")
PROCESS_ID = uuid.uuid4().hex[:12]  # one consumer group id per process (never joined, see KafkaTail)

SYNC_BUDGET_S = 2.5       # longest a sync() may take
SYNC_IDLE_S = 0.2         # ... or stop after this long without news
SYNC_MIN_INTERVAL_S = 1.0  # sync() is a no-op this soon after the previous one
SYNC_RETRY_S = 5.0        # ... or this soon after one that failed (cluster unreachable)
RELIST_S = 30.0           # look for newly created topics at most this often
METADATA_TIMEOUT_S = 5.0
WATCHLIST_TTL_S = 5.0
COMMANDS_TTL_S = 30.0     # how long "the commands topic exists" is believed
SEND_TIMEOUT_S = 5.0      # flush timeout for a scenario command
STATE_WAIT_S = 3.0        # /api/state answers after this even if a refresh is still running
KAFKA_MISSING = "Kafka settings missing: run `terraform apply` (writes .env) or fill in .env from .env.example"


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
        # generator_control: the scenario commands topic exists, so the Inject buttons work
        self.status = {"kafka": "connecting", "error": None, "kafka_ms": None, "generator_control": False,
                       "lightning": "off", "lightning_ms": None}
        self.watchlist: list[dict] = []

    def _bump(self) -> None:
        self.version += 1

    def set_status(self, **fields) -> None:
        with self.lock:
            self.status.update(fields)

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
                "status": dict(self.status),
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


# --------------------------------------------------------------------- Kafka, read side

class KafkaTail:
    """Reads the dashboard topics on demand; create it through shared_tail() (one per process).

    Built for a function that may be frozen between requests: no consumer group (manual
    assign(), nothing committed, no rebalances or heartbeats to miss) and no thread of our
    own. librdkafka prefetches while the process runs; sync() takes what has arrived and
    applies it to the Board.

    - A partition seen for the first time starts at max(low, high - TAIL[topic]), so a fresh
      instance shows recent history without replaying whole topics.
    - Topics are listed at most every RELIST_S, which picks up topics created later (Flink
      creates risk_signals and cases). Topics are never created.
    - sync() returns once every partition is at its end (partition EOF events), after
      SYNC_IDLE_S without news, or after SYNC_BUDGET_S; it is a no-op within
      SYNC_MIN_INTERVAL_S of the previous sync (SYNC_RETRY_S after a failed one).
    """

    BATCH = 500

    def __init__(self, board: Board, consumer_factory=None, deserializer=None, clock=time.monotonic,
                 budget_s: float = SYNC_BUDGET_S, idle_s: float = SYNC_IDLE_S,
                 min_interval_s: float = SYNC_MIN_INTERVAL_S, relist_s: float = RELIST_S,
                 retry_s: float = SYNC_RETRY_S) -> None:
        self.board = board
        self._consumer_factory = consumer_factory
        self._deserialize = deserializer  # (topic, raw bytes) -> dict | None
        self._clock = clock
        self.budget_s, self.idle_s, self.min_interval_s = budget_s, idle_s, min_interval_s
        self.relist_s, self.retry_s = relist_s, retry_s
        self._lock = threading.Lock()
        self._consumer = None
        self._assigned: set[tuple[str, int]] = set()
        self._eof: set[tuple[str, int]] = set()  # partitions with nothing more to read right now
        self._listed_at: float | None = None
        self._synced_at: float | None = None
        self._failed = False
        self._errors: list[str] = []
        self._last_logged: str | None = None

    def consumer_config(self) -> dict:
        return {
            **kc.kafka_conf(),
            "group.id": f"bidsentinel-dashboard-{PROCESS_ID}",  # required by librdkafka, never joined
            "client.id": "bidsentinel-dashboard",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest",  # an offset lost to retention restarts at the oldest record kept
            "enable.partition.eof": True,  # tells sync() it has caught up, so it need not wait for silence
            "allow.auto.create.topics": False,  # never create topics, not even by asking for metadata
            # Flink commits its transactions about once a minute; read its rows at once, as
            # sql/pipeline/20_risk_signals.sql does. The board is keyed by tender, so a repeat is harmless.
            "isolation.level": "read_uncommitted",
            "log.connection.close": False,  # Confluent Cloud closes idle connections; that is routine
            "error_cb": self._on_error,
        }

    def _on_error(self, err) -> None:
        self._errors.append(f"Kafka: {err.str() if hasattr(err, 'str') else err}")

    def _open(self) -> None:
        if self._deserialize is None:
            from confluent_kafka.schema_registry.avro import AvroDeserializer
            from confluent_kafka.serialization import MessageField, SerializationContext

            avro = AvroDeserializer(kc.schema_registry())
            contexts = {t: SerializationContext(t, MessageField.VALUE) for t in TOPICS}
            self._deserialize = lambda topic, raw: avro(raw, contexts[topic])
        if self._consumer_factory is not None:
            self._consumer = self._consumer_factory()
        else:
            from confluent_kafka import Consumer

            self._consumer = Consumer(self.consumer_config())
            atexit.register(self.close)

    def sync(self) -> None:
        """Catch the board up with Kafka. Never raises: problems end up in board.status."""
        if not self._lock.acquire(timeout=self.budget_s):
            return  # another request is still syncing (first load): serve what the board has
        try:
            pause = self.retry_s if self._failed else self.min_interval_s
            if self._synced_at is not None and self._clock() - self._synced_at < pause:
                return
            started = self._clock()
            self._errors = []
            self._failed = True
            try:
                if self._consumer is None:
                    self._open()
                fresh = self._assign_new_partitions(started)
                now = self._clock()
                # New partitions (first load) get a full budget after the metadata round trips.
                self._drain(now + self.budget_s if fresh else max(started + self.budget_s, now + self.idle_s), fresh)
            except Exception as e:  # cluster unreachable, bad credentials, ...
                self._report(kafka="error", error=f"Kafka: {e}"[:200])
            else:
                self._failed = False
                self._report(kafka="live", error=self._errors[-1][:200] if self._errors else None,
                             kafka_ms=int((self._clock() - started) * 1000))
            finally:
                self._synced_at = self._clock()
        finally:
            self._lock.release()

    def _report(self, **status) -> None:
        self.board.set_status(**status)
        message = status.get("error")
        if message and message != self._last_logged:  # once per distinct problem, for the function logs
            print(f"dashboard: {message}", file=sys.stderr, flush=True)
        self._last_logged = message

    def _assign_new_partitions(self, now: float) -> set[tuple[str, int]]:
        if self._listed_at is not None and now - self._listed_at < self.relist_s:
            return set()
        from confluent_kafka import TopicPartition

        topics = self._consumer.list_topics(timeout=METADATA_TIMEOUT_S).topics
        new = [(t, p) for t in TOPICS if t in topics and topics[t].error is None
               for p in sorted(topics[t].partitions) if (t, p) not in self._assigned]
        starts = self._start_offsets(new)
        tps = [TopicPartition(t, p, starts[(t, p)]) for t, p in new if (t, p) in starts]
        if tps:
            if self._assigned:
                self._consumer.incremental_assign(tps)
            else:
                self._consumer.assign(tps)
            self._assigned.update((tp.topic, tp.partition) for tp in tps)
        # A partition whose watermarks could not be read is retried on the next sync.
        self._listed_at = now if len(tps) == len(new) else None
        return {(tp.topic, tp.partition) for tp in tps}

    def _start_offsets(self, parts: list[tuple[str, int]]) -> dict[tuple[str, int], int]:
        """max(low, high - TAIL[topic]) per partition; a partition whose watermarks fail is left out.

        librdkafka runs get_watermark_offsets one partition at a time, even from several threads
        (15 partitions: ~4 s at a 270 ms round trip). offsets_for_times with the protocol's
        earliest/latest markers returns the same watermarks from one ListOffsets request per
        broker (~0.3 s), so it goes first and get_watermark_offsets is the fallback."""
        from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, TopicPartition

        marks: dict[tuple[str, int], list] = {part: [None, None] for part in parts}
        try:
            for i, marker in enumerate((OFFSET_BEGINNING, OFFSET_END)):
                found = self._consumer.offsets_for_times([TopicPartition(t, p, marker) for t, p in parts],
                                                         timeout=METADATA_TIMEOUT_S) if parts else []
                for tp in found:
                    if tp.error is None and tp.offset >= 0 and (tp.topic, tp.partition) in marks:
                        marks[(tp.topic, tp.partition)][i] = tp.offset
        except Exception:  # the fallback below asks per partition
            pass
        starts = {}
        for (topic, partition), (low, high) in marks.items():
            if low is None or high is None or high < low:
                try:
                    low, high = self._consumer.get_watermark_offsets(TopicPartition(topic, partition),
                                                                     timeout=METADATA_TIMEOUT_S)
                except Exception as e:
                    self._errors.append(f"{topic} [{partition}]: {e}")
                    continue
            starts[(topic, partition)] = max(low, high - TAIL[topic])
        return starts

    def _drain(self, deadline: float, fresh: set[tuple[str, int]]) -> None:
        consumer = self._consumer
        while True:
            batch = consumer.consume(num_messages=self.BATCH, timeout=0)  # what is already fetched
            if batch:
                self._handle(batch)
                if self._clock() >= deadline:
                    return
                continue
            loading = fresh - self._eof  # newly assigned partitions still reading their tail
            if not loading and self._assigned <= self._eof:
                return  # every partition is at its end: caught up
            remaining = deadline - self._clock()
            if remaining <= 0:
                return
            # Wait for the next record or event. While new partitions load (connect, first
            # fetch), keep waiting up to the deadline; otherwise stop after idle_s of silence.
            msg = consumer.poll(min(remaining, self.idle_s))
            if msg is not None:
                self._handle([msg])
            elif not loading:
                return

    def _handle(self, batch) -> None:
        from confluent_kafka import KafkaError

        for msg in batch:
            part = (msg.topic(), msg.partition())
            err = msg.error()
            if err is not None:
                if err.code() != KafkaError._PARTITION_EOF:
                    self._errors.append(f"{msg.topic() or 'Kafka'}: {err.str()}")
                if part in self._assigned:
                    self._eof.add(part)  # at its end, or failing: nothing to wait for there now
                continue
            self._eof.discard(part)
            raw = msg.value()
            if raw is None:  # tombstone
                continue
            try:
                value = self._deserialize(msg.topic(), raw)
                if value:
                    ts = msg.timestamp()[1]
                    self.board.apply(msg.topic(), value, ts if ts and ts > 0 else int(time.time() * 1000))
            except Exception as e:  # a record we cannot decode or apply must not stop the board
                self._errors.append(f"{msg.topic()}: {e}")

    def close(self) -> None:
        if not self._lock.acquire(timeout=3):
            return
        try:
            if self._consumer is not None:
                consumer, self._consumer = self._consumer, None
                self._assigned.clear()
                self._eof.clear()
                self._listed_at = None
                consumer.close()
        except Exception:
            pass
        finally:
            self._lock.release()


_TAIL: KafkaTail | None = None
_TAIL_LOCK = threading.Lock()


def shared_tail() -> KafkaTail:
    """The process-wide KafkaTail feeding BOARD (a second consumer would duplicate bids)."""
    global _TAIL
    with _TAIL_LOCK:
        if _TAIL is None:
            _TAIL = KafkaTail(BOARD)
        return _TAIL


class LightningWatchlist:
    """Vendor watchlist from the vendor_risk_state Lightning Table, queried at most every ttl_s."""

    SQL = "SELECT * FROM vendor_risk_state"

    def __init__(self, board: Board, ttl_s: float = WATCHLIST_TTL_S, client_factory=None,
                 clock=time.monotonic) -> None:
        self.board, self.ttl_s, self._clock = board, ttl_s, clock
        self._factory = client_factory
        self._client = None
        self._lock = threading.Lock()
        self._queried_at: float | None = None

    def refresh(self) -> None:
        """Never raises: problems end up in board.status["lightning"]."""
        if not self._lock.acquire(blocking=False):
            return  # another request is querying right now: serve the current list
        try:
            now = self._clock()
            if self._queried_at is not None and now - self._queried_at < self.ttl_s:
                return
            self._queried_at = now
            if self._client is None:
                if self._factory is None and not LightningClient.configured():
                    self.board.set_status(lightning="off")
                    return
                self._client = (self._factory or LightningClient)()
            rows, ms = self._client.query(self.SQL)
            self.board.set_watchlist(rows, ms)
        except Exception as e:  # not provisioned yet, network blip, ...
            self.board.set_status(lightning=f"waiting: {str(e)[:80]}")
        finally:
            self._lock.release()


# -------------------------------------------------------------------- Kafka, write side

class DecisionPublisher:
    def __init__(self) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry.avro import AvroSerializer

        kc.ensure_topic("auditor_decisions")
        self.producer = Producer({**kc.kafka_conf(), "client.id": "bidsentinel-dashboard", "linger.ms": 0,
                                  "message.timeout.ms": 9000, "log.connection.close": False})
        self.ser = AvroSerializer(kc.schema_registry(), kc.load_schema("auditor_decision.avsc"))

    def publish(self, record: dict) -> None:
        from confluent_kafka.serialization import MessageField, SerializationContext

        value = self.ser(record, SerializationContext("auditor_decisions", MessageField.VALUE))
        failed: list = []
        self.producer.produce("auditor_decisions", key=record["tender_id"].encode(), value=value,
                              on_delivery=lambda err, _msg: err is not None and failed.append(err))
        if self.producer.flush(10):
            raise TimeoutError("Kafka did not confirm the decision within 10 s")
        if failed:
            raise RuntimeError(str(failed[0]))


def scenario_command(scenario: str) -> dict:
    """The record the generator expects on the commands topic (see bid_generator.parse_command)."""
    return {"scenario": scenario, "requested_at": int(time.time() * 1000), "source": "dashboard"}


class ScenarioCommands:
    """Sends Inject commands to bid_generator.py through the sim_commands topic: key = scenario
    name, value = plain UTF-8 JSON (no Schema Registry). Terraform creates the topic; this class
    only checks that it exists, and its producer may not auto-create topics either."""

    def __init__(self, topic: str | None = None, producer_factory=None, clock=time.monotonic) -> None:
        self.topic = topic or os.environ.get("SIM_COMMANDS_TOPIC") or SIM_COMMANDS_TOPIC
        self._factory = producer_factory
        self._clock = clock
        self._producer = None
        self._lock = threading.Lock()
        self._exists: bool | None = None
        self._checked_at = 0.0

    @staticmethod
    def producer_config() -> dict:
        return {**kc.kafka_conf(), "client.id": "bidsentinel-dashboard", "allow.auto.create.topics": False,
                "acks": "all", "linger.ms": 0, "message.timeout.ms": int(SEND_TIMEOUT_S * 1000) - 1000,
                "log.connection.close": False}

    def _client(self):
        if self._producer is None:
            if self._factory is not None:
                self._producer = self._factory()
            else:
                from confluent_kafka import Producer

                self._producer = Producer(self.producer_config())
        return self._producer

    def topic_exists(self, max_age: float = COMMANDS_TTL_S) -> bool:
        """Whether the commands topic exists, from cluster metadata at most max_age seconds old."""
        with self._lock:
            now = self._clock()
            if self._exists is None or now - self._checked_at >= max_age:
                self._exists, self._checked_at = False, now  # a failed check counts as "missing" until retried
                topic = self._client().list_topics(timeout=METADATA_TIMEOUT_S).topics.get(self.topic)
                self._exists = topic is not None and topic.error is None
            return self._exists

    def send(self, scenario: str) -> dict:
        command = scenario_command(scenario)
        failed: list = []
        with self._lock:
            producer = self._client()
            producer.produce(self.topic, key=scenario.encode(), value=json.dumps(command).encode(),
                             on_delivery=lambda err, _msg: err is not None and failed.append(err))
            unsent = producer.flush(SEND_TIMEOUT_S)
        if unsent:
            raise TimeoutError(f"Kafka did not confirm the command within {SEND_TIMEOUT_S:.0f} s")
        if failed:
            raise RuntimeError(str(failed[0]))
        return command


# ---------------------------------------------------------------------------- web app

def _finite(v):
    if isinstance(v, float) and not math.isfinite(v):
        return None
    if isinstance(v, dict):
        return {k: _finite(x) for k, x in v.items()}
    if isinstance(v, (list, tuple)):
        return [_finite(x) for x in v]
    return v


def _json(data, status_code: int = 200):
    from starlette.responses import Response

    try:
        body = json.dumps(data, default=str, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    except ValueError:  # NaN or Infinity somewhere: not valid JSON for the browser
        body = json.dumps(_finite(data), default=str, ensure_ascii=False, separators=(",", ":"))
    return Response(body, status_code=status_code, media_type="application/json",
                    headers={"Cache-Control": "no-store"})


def action_allowed(headers) -> bool:
    """POST endpoints need X-Action-Token when DASHBOARD_ACTION_TOKEN is set; reading stays public."""
    expected = os.environ.get("DASHBOARD_ACTION_TOKEN") or ""
    if not expected:
        return True
    return hmac.compare_digest((headers.get("x-action-token") or "").encode(), expected.encode())


_BACKGROUND: set = set()  # refreshes still running after /api/state answered


async def _refresh(board: Board, sync, watchlist, commands) -> None:
    def guarded(name: str, fn):
        def run() -> None:
            try:
                fn()
            except Exception as e:  # a failing refresh must not break the page
                board.set_status(error=f"{name}: {e}"[:200])
        return run

    def control() -> None:
        try:
            exists = bool(commands.topic_exists())
        except Exception:
            exists = False
        board.set_status(generator_control=exists)

    jobs = [guarded("sync", sync)] if sync else []
    if watchlist:
        jobs.append(guarded("watchlist", watchlist))
    if commands is not None:
        jobs.append(control)
    if not jobs:
        return
    tasks = [asyncio.ensure_future(asyncio.to_thread(job)) for job in jobs]  # in parallel
    _, pending = await asyncio.wait(tasks, timeout=STATE_WAIT_S)
    for task in pending:  # a slow query keeps running; its result shows on the next poll
        _BACKGROUND.add(task)
        task.add_done_callback(_BACKGROUND.discard)


def build_app(board: Board, publisher_factory=DecisionPublisher, sync=None, commands=None, watchlist=None):
    """The dashboard as a Starlette app, with injectable I/O so tests need no Kafka:

    sync()              catches the board up before /api/state answers (KafkaTail.sync)
    watchlist()         refreshes the vendor watchlist (LightningWatchlist.refresh)
    commands            ScenarioCommands (or a fake); None means the Inject buttons are unavailable
    publisher_factory() returns an object with publish(record) for auditor decisions
    """
    from starlette.applications import Starlette
    from starlette.requests import Request
    from starlette.responses import HTMLResponse
    from starlette.routing import Route

    publisher: list = []
    publisher_lock = threading.Lock()

    def publish(record: dict) -> None:
        with publisher_lock:
            if not publisher:
                publisher.append(publisher_factory())
        publisher[0].publish(record)

    async def index(_: Request):
        return HTMLResponse(INDEX_HTML.read_text(encoding="utf-8"), headers={"Cache-Control": "no-cache"})

    async def state(_: Request):
        await _refresh(board, sync, watchlist, commands)
        return _json(board.snapshot())

    async def decide(request: Request):
        if not action_allowed(request.headers):
            return _json({"error": "action token required"}, 401)
        try:
            body = await request.json()
        except ValueError:
            body = None
        if not isinstance(body, dict):
            return _json({"error": "send a JSON object"}, 400)
        tender_id, decision = str(body.get("tender_id", "")), str(body.get("decision", "")).upper()
        if decision not in DECISIONS:
            return _json({"error": f"decision must be one of {DECISIONS}"}, 400)
        case = board.case_for(tender_id)
        if case is None:
            return _json({"error": f"no agent finding for {tender_id!r} yet"}, 404)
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
            await asyncio.to_thread(publish, record)
        except Exception as e:
            return _json({"error": f"could not publish decision: {e}"}, 502)
        board.apply("auditor_decisions", record, record["decided_at"])
        return _json({"published": record}, 201)

    async def inject(request: Request):
        if not action_allowed(request.headers):
            return _json({"error": "action token required"}, 401)
        scenario = request.path_params["scenario"]
        if scenario not in SCENARIOS:
            return _json({"error": f"unknown scenario; use {' or '.join(SCENARIOS)}"}, 404)
        if commands is None:
            return _json({"error": "scenario commands need Kafka: configure it, then run terraform apply "
                                   f"(it creates the {SIM_COMMANDS_TOPIC} topic)"}, 503)
        try:  # a cached "missing" is re-checked at once: terraform apply may just have created it
            exists = await asyncio.to_thread(lambda: commands.topic_exists() or commands.topic_exists(max_age=0))
        except Exception as e:
            return _json({"error": f"Kafka not reachable: {e}"}, 502)
        board.set_status(generator_control=exists)
        if not exists:
            return _json({"error": f"topic {commands.topic!r} does not exist: run terraform apply "
                                   "(it creates the topic; this app never does)"}, 503)
        try:
            sent = await asyncio.to_thread(commands.send, scenario)
        except Exception as e:
            return _json({"error": f"could not publish the command: {e}"}, 502)
        return _json({"accepted": scenario, "topic": commands.topic, "command": sent}, 202)

    return Starlette(routes=[
        Route("/", index),
        Route("/api/state", state),
        Route("/api/decision", decide, methods=["POST"]),
        Route("/api/inject/{scenario}", inject, methods=["POST"]),
    ])


def _kafka_missing():
    raise RuntimeError(KAFKA_MISSING)


def create_app():
    """The dashboard wired to Confluent Cloud, safe for a serverless function: no lifespan, and
    nothing connects or starts a thread until the first request needs it."""
    if not kc.kafka_configured():
        return build_app(BOARD, publisher_factory=_kafka_missing,
                         sync=lambda: BOARD.set_status(kafka="off", error=KAFKA_MISSING),
                         watchlist=LightningWatchlist(BOARD).refresh)
    return build_app(BOARD, publisher_factory=DecisionPublisher, sync=shared_tail().sync,
                     commands=ScenarioCommands(), watchlist=LightningWatchlist(BOARD).refresh)


def main() -> None:
    import uvicorn

    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--port", type=int, default=int(os.environ.get("DASHBOARD_PORT") or "8080"))
    args = p.parse_args()
    if not kc.kafka_configured():
        sys.exit(KAFKA_MISSING)
    print(f"BidSentinel dashboard on http://127.0.0.1:{args.port}", flush=True)
    uvicorn.run(create_app(), host="127.0.0.1", port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
