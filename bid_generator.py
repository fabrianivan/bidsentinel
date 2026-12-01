#!/usr/bin/env python3
"""BidSentinel bid generator: simulates an e-procurement platform publishing to Kafka.

Every round (default 60 s, aligned to the wall clock) a few tenders open and close,
and honest vendors bid on them. While it runs you can inject scenarios:

    c + Enter   cartel:  3 linked vendors bid 97-99% of the estimate in the last seconds
    o + Enter   outlier: one honest manufacturer bids ~52% of the estimate (should be cleared)
    q + Enter   quit

The dashboard's Simulate buttons trigger the same scenarios through the sim_commands Kafka
topic (works wherever the dashboard runs, e.g. on Vercel). Those buttons are open to anyone,
so commands from Kafka are limited: one scenario of each kind per round (a repeat waits for
the next free round, up to SCENARIO_QUEUE_ROUNDS ahead) and SCENARIOS_PER_HOUR in any hour.
The keyboard, --inject and --control-port (localhost) are the operator's and are not limited.

Keep it running during the demo: the steady normal traffic is what moves Flink's
watermark forward so each round's window closes.

Usage:
    python bid_generator.py                     # produce to Confluent Cloud (reads .env)
    python bid_generator.py --dry-run           # print events as JSON lines, no Kafka
    python bid_generator.py --inject cartel     # inject a scenario right after start
    python bid_generator.py --commands-topic "" # ignore scenario commands from Kafka
"""

from __future__ import annotations

import argparse
import heapq
import itertools
import json
import os
import queue
import random
import re
import sys
import threading
import time
import uuid
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from sentinel_data import BENIGN_OUTLIER, CATEGORIES, CATEGORY_NAMES, CURRENCY, HONEST_VENDORS_BY_CATEGORY, RING

TENDERS_TOPIC = "tenders"
BIDS_TOPIC = "bids"
LATE_WINDOW_S = 15  # must match the LATE_BURST rule in sql/pipeline/10_tender_round_stats.sql

# Scenario commands from the dashboard: plain JSON {"scenario", "requested_at" (epoch ms), "source"}.
# Terraform creates the topic (terraform/kafka.tf); this script only reads it.
SIM_COMMANDS_TOPIC = "sim_commands"  # default; env SIM_COMMANDS_TOPIC, option --commands-topic
SCENARIO_CODES = {"cartel": "c", "outlier": "o"}  # scenario -> code on the command queue
SCENARIO_NAMES = {code: name for name, code in SCENARIO_CODES.items()}
COMMAND_MAX_AGE_MS = 120_000  # older commands are ignored: a restarted generator replays no old clicks
COMMAND_MAX_AHEAD_MS = 60_000  # clock-skew allowance for commands stamped in the future
# The dashboard's Simulate buttons are open to every viewer and each scenario costs an agent run,
# so the generator plants at most one scenario of each kind per round, and this many per hour.
# A repeat click is not dropped: it takes the next free round, up to this many rounds ahead.
SCENARIOS_PER_HOUR = 30
SCENARIO_QUEUE_ROUNDS = 3

SCHEMA_DIR = Path(__file__).with_name("schemas")
TENDER_SCHEMA = json.loads((SCHEMA_DIR / "tender.avsc").read_text())
BID_SCHEMA = json.loads((SCHEMA_DIR / "bid.avsc").read_text())


# --------------------------------------------------------------------------- sinks

class DryRunSink:
    """Prints events as JSON lines (stdout) so you can inspect the stream without Kafka."""

    def send(self, topic: str, key: str, value: dict, ts_ms: int) -> None:
        print(json.dumps({"topic": topic, "key": key, "ts": ts_ms, "value": value}), flush=True)

    def poll(self) -> None:
        pass

    def close(self) -> None:
        pass


class KafkaSink:
    """Produces Avro records (schemas registered in Schema Registry) to Confluent Cloud."""

    def __init__(self) -> None:
        from confluent_kafka import Producer
        from confluent_kafka.admin import AdminClient, NewTopic
        from confluent_kafka.schema_registry import SchemaRegistryClient
        from confluent_kafka.schema_registry.avro import AvroSerializer
        from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

        self._ctx = (SerializationContext, MessageField)
        kafka_conf = _kafka_conf()
        self._ensure_topics(AdminClient(kafka_conf), NewTopic)

        sr = SchemaRegistryClient({
            "url": _env("SCHEMA_REGISTRY_URL"),
            "basic.auth.user.info": f"{_env('SCHEMA_REGISTRY_API_KEY')}:{_env('SCHEMA_REGISTRY_API_SECRET')}",
        })
        self._value_ser = {
            TENDERS_TOPIC: AvroSerializer(sr, json.dumps(TENDER_SCHEMA)),
            BIDS_TOPIC: AvroSerializer(sr, json.dumps(BID_SCHEMA)),
        }
        self._key_ser = StringSerializer("utf_8")
        self._producer = Producer({**kafka_conf, "linger.ms": 20})

    @staticmethod
    def _ensure_topics(admin, NewTopic) -> None:
        # One partition per topic: with several partitions, idle ones hold back the
        # watermark (Confluent Cloud's idleness timeout is 5 minutes) and windows stall.
        existing = admin.list_topics(timeout=15).topics
        missing = [t for t in (TENDERS_TOPIC, BIDS_TOPIC) if t not in existing]
        for t in (TENDERS_TOPIC, BIDS_TOPIC):
            if t in existing and len(existing[t].partitions) != 1:
                print(f"WARNING: topic '{t}' has {len(existing[t].partitions)} partitions; windows may stall. "
                      f"Delete it and let this script recreate it with 1 partition.", file=sys.stderr)
        if missing:
            futures = admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=3) for t in missing])
            for t, f in futures.items():
                f.result()
                print(f"created topic {t} (1 partition)", file=sys.stderr)

    def send(self, topic: str, key: str, value: dict, ts_ms: int) -> None:
        SerializationContext, MessageField = self._ctx
        self._producer.produce(
            topic,
            key=self._key_ser(key),
            value=self._value_ser[topic](value, SerializationContext(topic, MessageField.VALUE)),
            timestamp=ts_ms,
            on_delivery=_on_delivery,
        )

    def poll(self) -> None:
        self._producer.poll(0)

    def close(self) -> None:
        self._producer.flush(15)


def _on_delivery(err, msg) -> None:
    if err is not None:
        print(f"DELIVERY FAILED {msg.topic()}: {err}", file=sys.stderr)


def _env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        sys.exit(f"Missing environment variable {name}. Copy .env.example to .env and fill it in "
                 f"(or run with --dry-run).")
    return value


def _kafka_conf() -> dict:
    return {
        "bootstrap.servers": _env("BOOTSTRAP_SERVERS"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": _env("KAFKA_API_KEY"),
        "sasl.password": _env("KAFKA_API_SECRET"),
    }


# ------------------------------------------------------------- commands from Kafka

def parse_command(value: bytes | None, now_ms: int) -> str | None:
    """One record of the commands topic -> "c" (cartel), "o" (outlier) or None (ignore it).

    The dashboard writes {"scenario": "cartel"|"outlier", "requested_at": <epoch ms>, ...}.
    Ignored: malformed JSON, an unknown scenario (so a record can never quit the generator),
    and a requested_at more than 120 s before or more than 60 s after now_ms.
    """
    try:
        data = json.loads(value)
    except (TypeError, ValueError, RecursionError):  # None (tombstone), bad UTF-8, bad JSON
        return None
    if not isinstance(data, dict):
        return None
    scenario, requested_at = data.get("scenario"), data.get("requested_at")
    if not isinstance(scenario, str) or scenario not in SCENARIO_CODES:
        return None
    if isinstance(requested_at, bool) or not isinstance(requested_at, (int, float)):
        return None
    if not now_ms - COMMAND_MAX_AGE_MS <= requested_at <= now_ms + COMMAND_MAX_AHEAD_MS:
        return None  # also rejects NaN and infinities
    return SCENARIO_CODES[scenario]


def commands_topic_from(option: str | None) -> str:
    """--commands-topic wins ("" = off); else $SIM_COMMANDS_TOPIC; else sim_commands."""
    if option is not None:
        return option
    return os.environ.get("SIM_COMMANDS_TOPIC") or SIM_COMMANDS_TOPIC


def topic_pattern(topic: str) -> str:
    """Subscription regex for exactly `topic`. librdkafka treats names starting with ^ as
    patterns, which may match nothing yet: the consumer starts before the topic exists and
    picks it up once Terraform has created it. The generator never creates it."""
    if not re.fullmatch(r"[A-Za-z0-9._-]{1,249}", topic):
        raise ValueError(f"not a valid Kafka topic name: {topic!r}")
    return "^" + topic.replace(".", "\\.") + "$"


def command_consumer_conf(kafka_conf: dict) -> dict:
    """A fresh consumer group per run, starting at the end of the topic: each generator sees
    only the commands sent while it runs, and there are no offsets to commit."""
    return {
        **kafka_conf,
        "group.id": f"bidsentinel-generator-{uuid.uuid4().hex[:12]}",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
        "allow.auto.create.topics": False,
        "topic.metadata.refresh.interval.ms": 10000,  # notice a newly created topic within ~10 s
    }


def consume_commands(consumer, topic: str, commands: queue.Queue, log, stop: threading.Event) -> None:
    """Put scenario commands from Kafka on the command queue, next to the keyboard's, until
    `stop` is set. This is how a remote (serverless) dashboard drives the simulation."""
    last_error = None
    try:
        consumer.subscribe([topic_pattern(topic)])
        log(f"scenario commands from Kafka topic '{topic}'")
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            err = msg.error()
            if err is not None:
                if str(err) != last_error:  # transient errors repeat while they last: log each once
                    last_error = str(err)
                    log(f"command consumer: {err}")
                if err.fatal():
                    break
                continue
            last_error = None
            code = parse_command(msg.value(), int(time.time() * 1000))
            if code is None:
                log(f"ignored command on {topic} (malformed, unknown scenario or stale): {(msg.value() or b'')[:80]!r}")
                continue
            log(f">>> command from Kafka: {SCENARIO_NAMES[code]}")
            commands.put((code, "kafka"))  # tagged: the open Simulate buttons, so limited
    except Exception as e:  # never take the generator down because of the command channel
        log(f"command consumer stopped: {e}")
    finally:
        try:
            consumer.close()
        except Exception:
            pass


def start_command_consumer(topic: str, commands: queue.Queue, log) -> Callable[[], None]:
    """Run consume_commands on a daemon thread; returns a function that stops it."""
    from confluent_kafka import Consumer

    stop = threading.Event()
    consumer = Consumer(command_consumer_conf(_kafka_conf()))
    thread = threading.Thread(target=consume_commands, args=(consumer, topic, commands, log, stop),
                              name="sim-commands", daemon=True)
    thread.start()

    def stop_consumer() -> None:
        stop.set()
        thread.join(timeout=5)

    return stop_consumer


# ----------------------------------------------------------------------- simulation

def load_rup(path: str | None) -> dict[str, list[dict]]:
    """Public SIRUP RUP packages per category (tools/load_rup.py). Empty dict = synthetic tenders."""
    if not path:
        return {}
    data = json.loads(Path(path).read_text())
    return {c: p for c, p in data.get("packages", {}).items() if p}


class Simulator:
    def __init__(self, sink, round_s: int, tenders_per_round: int, seed: int | None, quiet: bool,
                 rup: dict[str, list[dict]] | None = None) -> None:
        self.sink = sink
        self.rup = rup or {}
        self.round_s = round_s
        self.tenders_per_round = tenders_per_round
        self.rng = random.Random(seed)
        self.quiet = quiet
        self.events: list[tuple[float, int, str, str, dict]] = []  # (due, seq, topic, key, value)
        self.seq = itertools.count()
        self.scheduled_rounds: set[int] = set()
        self.tender_counter: dict[int, int] = {}
        self.scenario_rounds: dict[str, set[int]] = {}  # scenario -> rounds it is planted in
        self.scenario_times: list[float] = []           # when scenarios were planted, for the hourly cap

    # ---- helpers
    def log(self, msg: str) -> None:
        if not self.quiet:
            print(msg, file=sys.stderr, flush=True)

    def plan_scenario(self, name: str, round_id: int) -> int | None:
        """The round to plant a `name` scenario in: `round_id`, or the next round without one,
        at most SCENARIO_QUEUE_ROUNDS - 1 ahead. None when those rounds all have one or when
        SCENARIOS_PER_HOUR were planted in the last hour."""
        now = time.time()
        self.scenario_times = [t for t in self.scenario_times if now - t < 3600]
        if len(self.scenario_times) >= SCENARIOS_PER_HOUR:
            self.log(f">>> {name} ignored: {SCENARIOS_PER_HOUR} scenarios in the last hour is the cap")
            return None
        taken = {r for r in self.scenario_rounds.get(name, set()) if r >= round_id}
        for r in range(round_id, round_id + SCENARIO_QUEUE_ROUNDS):
            if r in taken:
                continue
            self.scenario_rounds[name] = taken | {r}
            self.scenario_times.append(now)
            if r != round_id:
                closes = time.strftime("%H:%M:%S", time.localtime(self.round_bounds(r)[1]))
                self.log(f">>> {name} queued for the round closing at {closes}: earlier rounds already have one")
            return r
        self.log(f">>> {name} ignored: the next {SCENARIO_QUEUE_ROUNDS} rounds already have one")
        return None

    def push(self, due: float, topic: str, key: str, value: dict) -> None:
        heapq.heappush(self.events, (due, next(self.seq), topic, key, value))

    def round_bounds(self, round_id: int) -> tuple[float, float]:
        return round_id * self.round_s, (round_id + 1) * self.round_s

    def new_tender(self, round_id: int, category: str, publish_at: float) -> dict:
        n = self.tender_counter.get(round_id, 0) + 1
        self.tender_counter[round_id] = n
        agency, (lo, hi), _, titles = CATEGORIES[category]
        opens, closes = self.round_bounds(round_id)
        title, estimate, currency = self.rng.choice(titles), float(round(self.rng.uniform(lo, hi), -3)), CURRENCY
        if self.rup.get(category):  # a real, publicly announced SIRUP package
            pkg = self.rng.choice(self.rup[category])
            agency, estimate, currency = pkg["agency"], float(pkg["owner_estimate"]), pkg.get("currency", "IDR")
            title = f"{pkg['title'][:110]} (RUP {pkg['rup_id']})"
        tender = {
            "tender_id": f"T{round_id % 100000:05d}-{n}",
            "round_id": round_id,
            "agency": agency,
            "title": title,
            "category": category,
            "owner_estimate": estimate,
            "currency": currency,
            "opens_at": int(opens * 1000),
            "closes_at": int(closes * 1000),
        }
        self.push(publish_at, TENDERS_TOPIC, tender["tender_id"], tender)
        return tender

    def bid(self, tender: dict, vendor, at: float, pct: float) -> None:
        closes = tender["closes_at"] / 1000
        value = {
            "bid_id": f"B-{uuid.uuid4().hex[:10]}",
            "tender_id": tender["tender_id"],
            "category": tender["category"],
            "vendor_id": vendor.vendor_id,
            "vendor_name": vendor.name,
            "director_id": vendor.director_id,
            "submitter_ip": vendor.ip,
            "vendor_age_days": vendor.registered_days_ago,
            "owner_estimate": tender["owner_estimate"],
            "amount": float(round(tender["owner_estimate"] * pct, -1)),
            "currency": tender["currency"],
            "seconds_before_close": max(0, int(closes - at)),
            "submitted_at": 0,  # set when actually sent
        }
        self.push(at, BIDS_TOPIC, tender["tender_id"], value)

    # ---- normal traffic: independent vendors, spread out, never in the last 20 s
    def schedule_round(self, round_id: int) -> None:
        if round_id in self.scheduled_rounds:
            return
        self.scheduled_rounds.add(round_id)
        opens, closes = self.round_bounds(round_id)
        earliest = max(opens + 3, time.time() + 1)
        latest = closes - (LATE_WINDOW_S + 5)
        if latest - earliest < 10:
            return  # started too late in this round; the next one gets full traffic
        for category in self.rng.sample(CATEGORY_NAMES, k=min(self.tenders_per_round, len(CATEGORY_NAMES))):
            tender = self.new_tender(round_id, category, publish_at=max(opens, time.time()))
            pool = HONEST_VENDORS_BY_CATEGORY[category]
            vendors = self.rng.sample(pool, k=min(len(pool), self.rng.randint(3, 5)))
            for v in vendors:
                self.bid(tender, v, self.rng.uniform(earliest, latest), self.rng.uniform(0.72, 0.94))

    def target_round(self, needed_s: float) -> int:
        now = time.time()
        r = int(now // self.round_s)
        _, closes = self.round_bounds(r)
        return r if closes - now >= needed_s else r + 1

    # ---- scenario: bid-rigging ring
    def inject_cartel(self, limited: bool = True) -> None:
        r = self.target_round(needed_s=LATE_WINDOW_S + 8)
        if limited and (r := self.plan_scenario("cartel", r)) is None:
            return
        self.schedule_round(r)
        tender = self.new_tender(r, "road_maintenance", publish_at=max(self.round_bounds(r)[0], time.time()))
        closes = tender["closes_at"] / 1000
        # The designated winner bids lowest; the "cover" bids sit just above it.
        for vendor, secs_left, pct in zip(RING, (12, 7, 3), (0.976, 0.986, 0.992)):
            self.bid(tender, vendor, closes - secs_left - self.rng.uniform(0, 0.8), pct)
        self.log(f">>> CARTEL scenario on {tender['tender_id']} ({tender['title']}), "
                 f"bids land in the last {LATE_WINDOW_S} s before {time.strftime('%H:%M:%S', time.localtime(closes))}")

    # ---- scenario: abnormally low but legitimate bid
    def inject_outlier(self, limited: bool = True) -> None:
        r = self.target_round(needed_s=LATE_WINDOW_S + 20)
        if limited and (r := self.plan_scenario("outlier", r)) is None:
            return
        self.schedule_round(r)
        tender = self.new_tender(r, "medical_supplies", publish_at=max(self.round_bounds(r)[0], time.time()))
        opens, closes = self.round_bounds(r)
        earliest = max(opens + 2, time.time() + 1)
        latest = closes - (LATE_WINDOW_S + 5)
        others = [v for v in HONEST_VENDORS_BY_CATEGORY["medical_supplies"] if v.vendor_id != BENIGN_OUTLIER.vendor_id]
        for v in self.rng.sample(others, k=3):
            self.bid(tender, v, self.rng.uniform(earliest, latest), self.rng.uniform(0.80, 0.92))
        self.bid(tender, BENIGN_OUTLIER, self.rng.uniform(earliest, latest), 0.52)
        self.log(f">>> OUTLIER scenario on {tender['tender_id']} ({tender['title']}): "
                 f"{BENIGN_OUTLIER.name} bids 52% of estimate")

    # ---- main loop
    def run(self, commands: queue.Queue, duration: float | None) -> None:
        started = time.time()
        while True:
            now = time.time()
            if duration is not None and now - started >= duration:
                break
            r = int(now // self.round_s)
            self.schedule_round(r)
            if now - self.round_bounds(r)[0] > 1:
                self.schedule_round(r + 1)  # pre-schedule so the next round starts with traffic

            try:
                while True:
                    cmd = commands.get_nowait()
                    # (code, "kafka") comes from the open Simulate buttons and is limited; a bare
                    # code comes from the operator (keyboard, --inject, control port) and is not.
                    cmd, limited = (cmd[0], True) if isinstance(cmd, tuple) else (cmd, False)
                    if cmd == "q":
                        return
                    if cmd == "c":
                        self.inject_cartel(limited=limited)
                    elif cmd == "o":
                        self.inject_outlier(limited=limited)
                    elif cmd:
                        self.log("commands: c = cartel, o = outlier, q = quit")
            except queue.Empty:
                pass

            while self.events and self.events[0][0] <= now:
                _, _, topic, key, value = heapq.heappop(self.events)
                ts_ms = int(time.time() * 1000)
                if topic == BIDS_TOPIC:
                    value["submitted_at"] = ts_ms
                    self.log(f"  bid  {value['tender_id']:<10} {value['vendor_id']} {value['vendor_name'][:32]:<32} "
                             f"{value['amount']:>12,.0f} ({100 * value['amount'] / value['owner_estimate']:5.1f}%) "
                             f"{value['seconds_before_close']:>3}s before close")
                else:
                    self.log(f"tender {value['tender_id']:<10} {value['category']:<20} "
                             f"estimate {value['owner_estimate']:>12,.0f}  {value['title']}")
                self.sink.send(topic, key, value, ts_ms)
            self.sink.poll()
            next_due = self.events[0][0] - time.time() if self.events else 0.5
            time.sleep(max(0.02, min(0.25, next_due)))


def _read_stdin(commands: queue.Queue) -> None:
    for line in sys.stdin:
        commands.put(line.strip().lower()[:1])


def _serve_control(port: int, commands: queue.Queue, log) -> None:
    """Tiny HTTP control API so the dashboard can trigger scenarios:
    POST /inject/cartel, POST /inject/outlier, GET /health. Bound to localhost only."""

    class Handler(BaseHTTPRequestHandler):
        def _reply(self, code: int, body: dict) -> None:
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):  # noqa: N802
            self._reply(200, {"ok": True}) if self.path == "/health" else self._reply(404, {"error": "not found"})

        def do_POST(self):  # noqa: N802
            scenario = self.path.rstrip("/").rsplit("/", 1)[-1]
            if self.path.startswith("/inject/") and scenario in ("cartel", "outlier"):
                commands.put(scenario[0])
                self._reply(202, {"accepted": scenario})
            else:
                self._reply(404, {"error": "use POST /inject/cartel or /inject/outlier"})

        def log_message(self, *args):  # keep the bid log readable
            pass

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log(f"control API on http://127.0.0.1:{port} (POST /inject/cartel | /inject/outlier)")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dry-run", action="store_true", help="print JSON events instead of producing to Kafka")
    p.add_argument("--round-seconds", type=int, default=60,
                   help="tender round length; must equal the TUMBLE interval (round_seconds in Terraform, default 60)")
    p.add_argument("--control-port", type=int, default=int(os.environ.get("GENERATOR_CONTROL_PORT", "0")) or None,
                   help="serve POST /inject/<scenario> on this localhost port (used by the dashboard)")
    p.add_argument("--tenders-per-round", type=int, default=3)
    p.add_argument("--inject", action="append", choices=["cartel", "outlier"], default=[],
                   help="inject a scenario at start (repeatable)")
    p.add_argument("--duration", type=float, help="stop after N seconds (default: run until q)")
    p.add_argument("--seed", type=int, help="random seed for reproducible runs")
    p.add_argument("--quiet", action="store_true", help="no human-readable log on stderr")
    p.add_argument("--rup", default=None,
                   help="public SIRUP packages to use as tenders (tools/load_rup.py output); default: $RUP_DATA")
    p.add_argument("--commands-topic", default=None,
                   help="Kafka topic the dashboard sends scenario commands to; \"\" = don't read it "
                        f"(default: $SIM_COMMANDS_TOPIC or {SIM_COMMANDS_TOPIC}; not used with --dry-run)")
    args = p.parse_args()

    try:
        from dotenv import load_dotenv
        load_dotenv()
    except ImportError:
        pass

    commands_topic = "" if args.dry_run else commands_topic_from(args.commands_topic)
    if commands_topic:
        try:
            topic_pattern(commands_topic)
        except ValueError as e:
            p.error(f"--commands-topic: {e}")

    sink = DryRunSink() if args.dry_run else KafkaSink()
    rup = load_rup(args.rup or os.environ.get("RUP_DATA"))
    sim = Simulator(sink, args.round_seconds, args.tenders_per_round, args.seed, args.quiet, rup)
    if rup:
        sim.log(f"tenders from public SIRUP RUP data: {sum(len(v) for v in rup.values())} packages")
    commands: queue.Queue = queue.Queue()
    for scenario in args.inject:
        commands.put(scenario[0])
    # Commands come from the keyboard, or from a pipe when run in the background:
    #   tail -f commands.txt | python bid_generator.py     then: echo c >> commands.txt
    threading.Thread(target=_read_stdin, args=(commands,), daemon=True).start()
    if args.control_port:
        _serve_control(args.control_port, commands, sim.log)
    # ...and from the dashboard wherever it runs, through Kafka.
    stop_commands = start_command_consumer(commands_topic, commands, sim.log) if commands_topic else None
    if sys.stdin.isatty():
        sim.log("running. Type c + Enter for cartel, o + Enter for outlier, q + Enter to quit.")
    try:
        sim.run(commands, args.duration)
    except KeyboardInterrupt:
        pass
    finally:
        if stop_commands:
            stop_commands()
        sink.close()


if __name__ == "__main__":
    main()
