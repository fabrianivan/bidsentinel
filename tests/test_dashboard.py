import json
import threading
import time
from collections import deque
from types import SimpleNamespace

import pytest
from confluent_kafka import OFFSET_BEGINNING, KafkaError, TopicPartition
from starlette.testclient import TestClient

import app as dash

TOKEN = {"X-Action-Token": "s3cret"}
FAKE_KAFKA_ENV = {  # "configured", but nothing real: a stray connection could not reach the cluster
    "BOOTSTRAP_SERVERS": "127.0.0.1:1", "KAFKA_API_KEY": "test-key", "KAFKA_API_SECRET": "test-secret",
    "SCHEMA_REGISTRY_URL": "http://127.0.0.1:1", "SCHEMA_REGISTRY_API_KEY": "test-key",
    "SCHEMA_REGISTRY_API_SECRET": "test-secret",
}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """The developer's .env may set these (Terraform writes them); each test sets what it needs."""
    monkeypatch.delenv("DASHBOARD_ACTION_TOKEN", raising=False)
    monkeypatch.delenv("SIM_COMMANDS_TOPIC", raising=False)
    monkeypatch.delenv("VERCEL", raising=False)  # KafkaTail checks end offsets on every sync on Vercel


def test_parse_finding_handles_markdown_and_garbage():
    assert dash.parse_finding('```json\n{"action": "CLARIFY", "risk_score": 0.2}\n```')["action"] == "CLARIFY"
    assert dash.parse_finding('Result: "action": "FREEZE_AWARD", "risk_score": 0.9')["risk_score"] == 0.9
    assert dash.parse_finding(None) == {}


def board_with_case():
    b = dash.Board()
    b.apply("tenders", {"tender_id": "T9", "title": "Bridge", "agency": "City", "category": "road_maintenance",
                        "owner_estimate": 100.0, "closes_at": 4102444800000}, 1)
    b.apply("bids", {"tender_id": "T9", "vendor_id": "V-901", "vendor_name": "Apex", "amount": 98.0,
                     "owner_estimate": 100.0, "seconds_before_close": 3, "submitted_at": 2}, 2)
    b.apply("risk_signals", {"tender_id": "T9", "flags": "SHARED_DIRECTOR,LATE_BURST", "vendor_ids": "V-901,V-902",
                             "min_pct": 97.6, "max_pct": 99.2}, 3)
    return b


def board_with_finding():
    b = board_with_case()
    b.apply("cases", {"tender_id": "T9", "flags": "SHARED_DIRECTOR", "vendor_ids": "V-901,V-902", "status": "SUCCESS",
                      "response": '{"action": "FREEZE_AWARD", "risk_score": 0.98}'}, 4)
    return b


def test_board_shows_investigating_then_verdict():
    b = board_with_case()
    s = b.snapshot()
    assert s["cases"][0]["stage"] == "investigating" and s["kpis"]["signals"] == 1
    b.apply("cases", {"tender_id": "T9", "flags": "SHARED_DIRECTOR", "vendor_ids": "V-901,V-902", "status": "SUCCESS",
                      "response": '{"action": "FREEZE_AWARD", "risk_score": 0.98, "headline": "Cartel", "evidence": ["x"]}'}, 4)
    s = b.snapshot()
    assert s["cases"][0]["case"]["action"] == "FREEZE_AWARD"
    assert s["kpis"]["frozen"] == 1 and s["kpis"]["awaiting_review"] == 1 and s["kpis"]["open_tenders"] == 1


class FakePublisher:
    sent: list = []

    def publish(self, record):
        FakePublisher.sent.append(record)


def test_decision_endpoint_publishes_to_kafka():
    b = board_with_finding()
    client = TestClient(dash.build_app(b, publisher_factory=FakePublisher))
    assert client.post("/api/decision", json={"tender_id": "T9", "decision": "maybe"}).status_code == 400
    assert client.post("/api/decision", json={"tender_id": "nope", "decision": "CONFIRMED"}).status_code == 404
    r = client.post("/api/decision", json={"tender_id": "T9", "decision": "confirmed", "note": "agree"})
    assert r.status_code == 201
    rec = FakePublisher.sent[-1]
    assert rec["decision"] == "CONFIRMED" and rec["vendor_ids"] == "V-901,V-902" and rec["agent_action"] == "FREEZE_AWARD"
    assert b.snapshot()["kpis"]["auditor_agreement"] == 100


def test_decision_catches_up_with_kafka_on_an_instance_that_never_synced(monkeypatch):
    """On Vercel a decision can land on an instance whose board is empty (it only served /mcp)."""
    b, calls = dash.Board(), []

    def sync():  # Kafka has the agent's finding; this instance has not read it yet
        calls.append(1)
        b.apply("risk_signals", {"tender_id": "T9", "flags": "SHARED_DIRECTOR", "vendor_ids": "V-901,V-902"}, 3)
        b.apply("cases", {"tender_id": "T9", "flags": "SHARED_DIRECTOR", "vendor_ids": "V-901,V-902",
                          "status": "SUCCESS", "response": '{"action": "FREEZE_AWARD", "risk_score": 0.98}'}, 4)

    monkeypatch.setenv("DASHBOARD_ACTION_TOKEN", "s3cret")
    client = TestClient(dash.build_app(b, publisher_factory=FakePublisher, sync=sync))
    decision = {"tender_id": "T9", "decision": "CONFIRMED"}
    assert client.post("/api/decision", json=decision).status_code == 401 and calls == []  # no token, no Kafka
    r = client.post("/api/decision", json=decision, headers=TOKEN)
    assert r.status_code == 201 and calls == [1]
    rec = FakePublisher.sent[-1]
    assert rec["tender_id"] == "T9" and rec["agent_action"] == "FREEZE_AWARD" and rec["vendor_ids"] == "V-901,V-902"
    assert client.post("/api/decision", json=decision, headers=TOKEN).status_code == 201 and calls == [1]  # known now
    r = client.post("/api/decision", json={"tender_id": "T404", "decision": "DISMISSED"}, headers=TOKEN)
    assert r.status_code == 404 and calls == [1, 1]  # caught up again and still unknown: a real 404


def test_decision_answers_even_when_the_catch_up_fails():
    def boom():
        raise RuntimeError("cluster on fire")

    b = dash.Board()
    r = TestClient(dash.build_app(b, publisher_factory=FakePublisher, sync=boom)).post(
        "/api/decision", json={"tender_id": "T9", "decision": "CONFIRMED"})
    assert r.status_code == 404 and "cluster on fire" in b.snapshot()["status"]["error"]


def test_inject_needs_the_commands_topic():
    client = TestClient(dash.build_app(dash.Board()))  # no Kafka: no commands publisher
    r = client.post("/api/inject/cartel")
    assert r.status_code == 503 and "terraform apply" in r.json()["error"]
    assert client.post("/api/inject/meteor").status_code == 404
    assert "BidSentinel" in client.get("/").text
    assert client.get("/api/state").json()["status"]["generator_control"] is False


def test_watchlist_orders_confirmed_risk_first():
    b = dash.Board()
    b.set_watchlist([
        {"vendor_id": "V-012", "watch_status": "CLEARED_BY_AUDITOR", "max_risk_score": "0.15"},
        {"vendor_id": "V-901", "watch_status": "CONFIRMED_RISK", "max_risk_score": "0.97"},
        {"vendor_id": "V-002", "watch_status": "UNDER_REVIEW", "max_risk_score": "0.12"},
    ], 42)
    s = b.snapshot()
    assert [r["vendor_id"] for r in s["watchlist"]] == ["V-901", "V-002", "V-012"]
    assert s["status"]["lightning"] == "live" and s["status"]["lightning_ms"] == 42


# ------------------------------------------------------------------ /api/state hooks

def test_state_runs_the_sync_hook_before_answering():
    b, calls = dash.Board(), []

    def sync():
        calls.append(1)
        b.apply("bids", {"tender_id": "T1", "vendor_id": "V-901", "vendor_name": "Apex", "amount": 98.0,
                         "owner_estimate": 100.0, "seconds_before_close": 3, "submitted_at": 5}, 5)

    client = TestClient(dash.build_app(b, sync=sync))
    r = client.get("/api/state")
    assert r.status_code == 200 and r.headers["cache-control"] == "no-store"
    assert calls == [1] and r.json()["bids"][0]["vendor_id"] == "V-901"
    assert set(r.json()) == {"version", "status", "kpis", "cases", "bids", "watchlist"}


def test_state_survives_failing_refreshes():
    def boom():
        raise RuntimeError("cluster on fire")

    client = TestClient(dash.build_app(dash.Board(), sync=boom, watchlist=boom))
    r = client.get("/api/state")
    assert r.status_code == 200 and "cluster on fire" in r.json()["status"]["error"]


def test_json_never_sends_nan():
    assert json.loads(dash._json({"score": float("nan"), "ok": [1.5]}).body) == {"score": None, "ok": [1.5]}


# ------------------------------------------------------------- actions: auth, inject

class FakeProducer:
    """Just enough of confluent_kafka.Producer for ScenarioCommands. It cannot create topics."""

    def __init__(self, topics=("sim_commands",)):
        self.topics = set(topics)
        self.produced: list = []
        self._pending: list = []

    def list_topics(self, timeout=None):
        return SimpleNamespace(topics={t: SimpleNamespace(partitions={0: None}, error=None) for t in self.topics})

    def produce(self, topic, key=None, value=None, on_delivery=None):
        assert topic in self.topics, "produced to a topic that does not exist"
        self.produced.append((topic, key, value))
        self._pending.append(on_delivery)

    def flush(self, timeout=None):
        while self._pending:
            callback = self._pending.pop()
            if callback:
                callback(None, None)  # delivered
        return 0


def commands_app(producer, board=None, **hooks):
    commands = dash.ScenarioCommands(producer_factory=lambda: producer)
    return TestClient(dash.build_app(board or dash.Board(), commands=commands, **hooks))


def test_decisions_need_the_token_but_simulating_is_open(monkeypatch):
    monkeypatch.setenv("DASHBOARD_ACTION_TOKEN", "s3cret")
    producer = FakeProducer()
    client = commands_app(producer, board_with_finding(), publisher_factory=FakePublisher)
    sent_before = len(FakePublisher.sent)
    decision = {"tender_id": "T9", "decision": "CONFIRMED"}
    r = client.post("/api/decision", json=decision)
    assert r.status_code == 401 and r.json() == {"error": "action token required"}
    assert client.post("/api/decision", json=decision, headers={"X-Action-Token": "wrong"}).status_code == 401
    assert len(FakePublisher.sent) == sent_before
    assert client.post("/api/inject/meteor").status_code == 404
    assert client.post("/api/inject/cartel").status_code == 202  # any viewer may simulate
    assert [key for _, key, _ in producer.produced] == [b"cartel"]
    assert client.get("/").status_code == 200 and client.get("/api/state").status_code == 200  # reading stays public


def test_simulating_is_throttled_per_scenario(monkeypatch):
    producer = FakeProducer()
    client = commands_app(producer)
    assert client.post("/api/inject/cartel").status_code == 202
    r = client.post("/api/inject/cartel")
    assert r.status_code == 429 and "next bidding round" in r.json()["error"]
    assert 1 <= int(r.headers["Retry-After"]) <= dash.INJECT_COOLDOWN_S
    assert client.post("/api/inject/outlier").status_code == 202  # each scenario has its own limit
    monkeypatch.setattr(dash, "INJECT_COOLDOWN_S", 0)
    assert client.post("/api/inject/cartel").status_code == 202
    assert [key for _, key, _ in producer.produced] == [b"cartel", b"outlier", b"cartel"]


def test_a_click_while_the_first_is_still_being_sent_is_told_so():
    started, go_on = threading.Event(), threading.Event()

    class SlowProducer(FakeProducer):
        def flush(self, timeout=None):
            started.set()
            go_on.wait(5)
            return super().flush(timeout)

    producer = SlowProducer()
    client = commands_app(producer)
    first: dict = {}
    sender = threading.Thread(target=lambda: first.setdefault("r", client.post("/api/inject/cartel")))
    sender.start()
    assert started.wait(5)
    r = client.post("/api/inject/cartel")
    assert r.status_code == 429 and "being sent right now" in r.json()["error"] and r.headers["Retry-After"] == "2"
    go_on.set()
    sender.join(5)
    assert first["r"].status_code == 202
    r = client.post("/api/inject/cartel")
    assert r.status_code == 429 and "already on its way" in r.json()["error"]
    assert [key for _, key, _ in producer.produced] == [b"cartel"]


def test_a_failed_send_does_not_hold_the_next_click_back():
    class Refusing(FakeProducer):
        def flush(self, timeout=None):
            self._pending.clear()
            return 1  # not delivered in time

    producer = Refusing()
    client = commands_app(producer)
    assert client.post("/api/inject/outlier").status_code == 502
    producer.__class__ = FakeProducer  # Kafka is back
    assert client.post("/api/inject/outlier").status_code == 202


def test_a_failed_topic_check_keeps_the_buttons_as_they_were():
    clock = [0.0]
    producer = FakeProducer()
    commands = dash.ScenarioCommands(producer_factory=lambda: producer, clock=lambda: clock[0])
    board = dash.Board()
    client = TestClient(dash.build_app(board, commands=commands))
    assert client.get("/api/state").json()["status"]["generator_control"] is True

    calls = []

    def unreachable(timeout=None):
        calls.append(clock[0])
        raise RuntimeError("metadata timed out")

    producer.list_topics = unreachable
    clock[0] += dash.COMMANDS_TTL_S  # the cached answer is due for a refresh
    assert client.get("/api/state").json()["status"]["generator_control"] is True  # unknown is not "missing"
    clock[0] += 1
    client.get("/api/state")
    assert len(calls) == 1  # no metadata request on every poll while Kafka is unreachable
    clock[0] += dash.SYNC_RETRY_S
    client.get("/api/state")
    assert len(calls) == 2  # retried soon, not after the full 30 s


def test_budget_comes_from_the_signal_and_old_signals_stop_counting_as_investigating():
    b = dash.Board()
    now = int(time.time() * 1000)
    b.apply("risk_signals", {"tender_id": "T1", "flags": "LATE_BURST", "vendor_ids": "V-1",
                             "owner_estimate": 5e9, "currency": "IDR", "title": "Jalan (RUP 123)"}, now)
    b.apply("risk_signals", {"tender_id": "T0", "flags": "LATE_BURST", "vendor_ids": "V-1"},
            now - dash.INVESTIGATION_STALE_MS - 1)  # no case ever came for this one
    s = b.snapshot()
    row = next(r for r in s["cases"] if r["tender_id"] == "T1")  # no tender record on this board
    assert row["budget"] == 5e9 and row["currency"] == "IDR"
    assert row["source_url"].endswith("idPaket=123")
    assert s["kpis"]["investigating"] == 1 and s["kpis"]["signals"] == 2


def test_decision_with_the_token_is_published(monkeypatch):
    monkeypatch.setenv("DASHBOARD_ACTION_TOKEN", "s3cret")
    client = TestClient(dash.build_app(board_with_finding(), publisher_factory=FakePublisher))
    r = client.post("/api/decision", json={"tender_id": "T9", "decision": "DISMISSED", "note": "honest bid"},
                    headers=TOKEN)
    assert r.status_code == 201
    assert FakePublisher.sent[-1]["decision"] == "DISMISSED" and FakePublisher.sent[-1]["note"] == "honest bid"


def test_a_decision_on_a_finding_with_a_word_for_a_risk_score_is_recorded():
    b = board_with_case()
    b.apply("cases", {"tender_id": "T9", "flags": "SHARED_DIRECTOR", "vendor_ids": "V-901,V-902", "status": "SUCCESS",
                      "response": '{"action": "CLARIFY", "risk_score": "high"}'}, 4)
    client = TestClient(dash.build_app(b, publisher_factory=FakePublisher))
    r = client.post("/api/decision", json={"tender_id": "T9", "decision": "CONFIRMED"})
    assert r.status_code == 201 and FakePublisher.sent[-1]["agent_risk_score"] is None
    assert [dash.score(v) for v in (0.9, "0.4", "high", None, float("nan"))] == [0.9, 0.4, None, None, None]


def test_inject_publishes_a_scenario_command(monkeypatch):
    monkeypatch.setenv("DASHBOARD_ACTION_TOKEN", "s3cret")
    producer = FakeProducer()
    client = commands_app(producer)
    before = int(time.time() * 1000)
    r = client.post("/api/inject/cartel", headers=TOKEN)
    after = int(time.time() * 1000)
    assert r.status_code == 202
    [(topic, key, value)] = producer.produced
    assert topic == "sim_commands" and key == b"cartel"
    command = json.loads(value.decode("utf-8"))
    assert set(command) == {"scenario", "requested_at", "source"}
    assert command["scenario"] == "cartel" and command["source"] == "dashboard"
    assert type(command["requested_at"]) is int and before <= command["requested_at"] <= after
    assert r.json()["command"] == command
    assert client.get("/api/state").json()["status"]["generator_control"] is True

    import bid_generator  # the generator must accept what the dashboard sends

    parse = getattr(bid_generator, "parse_command", None)
    if parse is not None:
        assert parse(value, after) == "c"


def test_inject_without_the_commands_topic_is_503(monkeypatch):
    monkeypatch.setenv("DASHBOARD_ACTION_TOKEN", "s3cret")
    producer = FakeProducer(topics=("bids",))
    client = commands_app(producer)
    r = client.post("/api/inject/outlier", headers=TOKEN)
    assert r.status_code == 503 and "terraform apply" in r.json()["error"]
    assert producer.produced == [] and producer.topics == {"bids"}  # nothing created
    assert client.get("/api/state").json()["status"]["generator_control"] is False

    producer.topics.add("sim_commands")  # terraform apply ran: no need to wait for the 30 s cache
    assert client.post("/api/inject/outlier", headers=TOKEN).status_code == 202
    assert [key for _, key, _ in producer.produced] == [b"outlier"]


def test_commands_topic_comes_from_the_environment(monkeypatch):
    monkeypatch.setenv("SIM_COMMANDS_TOPIC", "demo_commands")
    producer = FakeProducer(topics=("demo_commands",))
    assert commands_app(producer).post("/api/inject/cartel").status_code == 202  # no token set: open
    assert producer.produced[0][0] == "demo_commands"


def test_kafka_clients_never_create_topics(monkeypatch):
    for k, v in FAKE_KAFKA_ENV.items():
        monkeypatch.setenv(k, v)
    conf = dash.KafkaTail(dash.Board()).consumer_config()
    assert conf["allow.auto.create.topics"] is False and conf["enable.auto.commit"] is False
    assert conf["enable.partition.eof"] is True and conf["group.id"].startswith("bidsentinel-dashboard-")
    assert dash.ScenarioCommands.producer_config()["allow.auto.create.topics"] is False


def test_decision_publisher_never_creates_topics(monkeypatch):
    for k, v in FAKE_KAFKA_ENV.items():
        monkeypatch.setenv(k, v)
    import confluent_kafka
    from confluent_kafka.schema_registry import avro

    configs, producer = [], FakeProducer(topics=("auditor_decisions",))
    monkeypatch.setattr(confluent_kafka, "Producer", lambda conf: configs.append(conf) or producer)
    monkeypatch.setattr(avro, "AvroSerializer", lambda *a, **k: lambda record, ctx: json.dumps(record).encode())
    monkeypatch.setattr(dash.kc, "ensure_topic", lambda topic: pytest.fail(f"the dashboard created {topic}"))
    publisher = dash.DecisionPublisher()  # Terraform owns auditor_decisions: no admin client, no topic check
    assert configs[0]["allow.auto.create.topics"] is False
    publisher.publish({"tender_id": "T9", "decision": "CONFIRMED"})
    assert [(topic, key) for topic, key, _ in producer.produced] == [("auditor_decisions", b"T9")]


# ------------------------------------------------------------------------ KafkaTail

class FakeMessage:
    def __init__(self, topic, partition, offset, value=None, error=None):
        self._topic, self._partition, self._offset, self._value, self._error = topic, partition, offset, value, error

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def value(self):
        return self._value

    def error(self):
        return self._error

    def timestamp(self):
        return 1, 1_700_000_000_000


class FakeConsumer:
    """Enough of confluent_kafka.Consumer for KafkaTail: partition logs with a log start offset,
    watermarks, manual assignment, and EOF events like librdkafka with enable.partition.eof."""

    def __init__(self, eof=True):
        self.logs: dict = {}   # (topic, partition) -> [raw values], offsets start at low
        self.low: dict = {}
        self.positions: dict = {}
        self.eof_at: dict = {}
        self.queue: deque = deque()
        self.calls: list = []
        self.eof = eof

    def add(self, topic, records=(), partition=0, low=0):
        self.low.setdefault((topic, partition), low)
        self.logs.setdefault((topic, partition), []).extend(json.dumps(r).encode() for r in records)

    def list_topics(self, timeout=None):
        self.calls.append(("list_topics",))
        topics: dict = {}
        for topic, partition in self.logs:
            topics.setdefault(topic, SimpleNamespace(partitions={}, error=None)).partitions[partition] = None
        return SimpleNamespace(topics=topics)

    def get_watermark_offsets(self, tp, timeout=None, cached=False):
        self.calls.append(("get_watermark_offsets",))
        key = (tp.topic, tp.partition)
        return self.low[key], self.low[key] + len(self.logs[key])

    def offsets_for_times(self, tps, timeout=None):
        """ListOffsets: the markers OFFSET_BEGINNING / OFFSET_END ask for the low / high watermark."""
        self.calls.append(("offsets_for_times",))
        out = []
        for tp in tps:
            key = (tp.topic, tp.partition)
            low, high = self.low[key], self.low[key] + len(self.logs[key])
            out.append(TopicPartition(tp.topic, tp.partition, low if tp.offset == OFFSET_BEGINNING else high))
        return out

    def assign(self, tps):
        self._assign("assign", tps)

    def incremental_assign(self, tps):
        self._assign("incremental_assign", tps)

    def _assign(self, how, tps):
        self.calls.append((how, sorted((tp.topic, tp.partition, tp.offset) for tp in tps)))
        for tp in tps:
            self.positions[(tp.topic, tp.partition)] = tp.offset

    def _fetch(self):
        for key, pos in self.positions.items():
            low, log = self.low[key], self.logs[key]
            high, pos = low + len(log), max(pos, low)
            for offset in range(pos, high):
                self.queue.append(FakeMessage(key[0], key[1], offset, log[offset - low]))
            self.positions[key] = high
            if self.eof and self.eof_at.get(key) != high:
                self.eof_at[key] = high
                self.queue.append(FakeMessage(key[0], key[1], high, error=KafkaError(KafkaError._PARTITION_EOF)))

    def consume(self, num_messages=1, timeout=None):
        self.calls.append(("consume",))
        self._fetch()
        return [self.queue.popleft() for _ in range(min(num_messages, len(self.queue)))]

    def poll(self, timeout=None):
        self._fetch()
        if not self.queue:
            time.sleep(timeout or 0)
            return None
        return self.queue.popleft()

    def close(self):
        pass


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        self.now += 0.001
        return self.now


def tender(i):
    return {"tender_id": f"T{i}", "title": "Bridge", "agency": "City", "category": "road_maintenance",
            "owner_estimate": 100.0, "closes_at": 4102444800000}


def bid(i):
    return {"tender_id": "T1", "vendor_id": f"V-{i}", "vendor_name": "Apex", "amount": 98.0, "owner_estimate": 100.0,
            "seconds_before_close": 3, "submitted_at": int(time.time() * 1000)}


def make_tail(consumer, clock=None, **kw):
    board = dash.Board()
    tail = dash.KafkaTail(board, consumer_factory=lambda: consumer, deserializer=lambda topic, raw: json.loads(raw),
                          clock=clock or time.monotonic, **kw)
    return board, tail


def test_kafka_tail_reads_recent_history_then_only_news():
    consumer = FakeConsumer()
    consumer.add("tenders", [tender(i) for i in range(5)], low=50)  # offsets 50..54
    consumer.add("bids", [bid(i) for i in range(400)])  # more than TAIL["bids"] = 300
    consumer.add("cases", [], partition=0)  # empty partition
    consumer.add("cases", [{"tender_id": "T1", "flags": "LATE_BURST", "vendor_ids": "V-1", "status": "SUCCESS",
                            "response": '{"action": "CLARIFY", "risk_score": 0.4}'}], partition=1)
    consumer.add("not_ours", [{"x": 1}])
    clock = Clock()
    board, tail = make_tail(consumer, clock)

    tail.sync()
    assigned = [c for c in consumer.calls if c[0] == "assign"]
    assert assigned == [("assign", [("bids", 0, 100), ("cases", 0, 0), ("cases", 1, 0), ("tenders", 0, 50)])]
    assert consumer.calls.count(("offsets_for_times",)) == 2  # batched: low and high for all partitions
    assert ("get_watermark_offsets",) not in consumer.calls
    s = board.snapshot()
    assert len(board.bid_times) == 300 and len(board.tenders) == 5 and s["kpis"]["clarify"] == 1
    assert s["status"]["kafka"] == "live" and s["status"]["error"] is None

    n = len(consumer.calls)
    tail.sync()  # less than a second later: no-op
    assert len(consumer.calls) == n

    consumer.add("bids", [bid(400), bid(401)])
    clock.now += 2
    tail.sync()  # news only, no new topic listing within 30 s
    assert len(board.bid_times) == 302
    assert consumer.calls.count(("list_topics",)) == 1

    consumer.add("risk_signals", [{"tender_id": "T1", "flags": "LATE_BURST", "vendor_ids": "V-1"}])  # Flink made it
    clock.now += 31
    tail.sync()
    assert consumer.calls.count(("list_topics",)) == 2
    assert ("incremental_assign", [("risk_signals", 0, 0)]) in consumer.calls
    assert board.snapshot()["kpis"]["signals"] == 1
    assert not any(c[0].endswith("assign") and any(tp[0] == "not_ours" for tp in c[1]) for c in consumer.calls)


def test_kafka_tail_falls_back_to_per_partition_watermarks():
    class NoBatch(FakeConsumer):
        def offsets_for_times(self, tps, timeout=None):
            raise RuntimeError("ListOffsets by marker refused")

    consumer = NoBatch()
    consumer.add("tenders", [tender(i) for i in range(5)], low=50)
    consumer.add("bids", [bid(i) for i in range(400)])
    board, tail = make_tail(consumer)
    tail.sync()
    assert [c for c in consumer.calls if c[0] == "assign"] == [("assign", [("bids", 0, 100), ("tenders", 0, 50)])]
    assert consumer.calls.count(("get_watermark_offsets",)) == 2
    assert len(board.bid_times) == 300 and board.snapshot()["status"]["kafka"] == "live"


def test_kafka_tail_stops_as_soon_as_it_is_caught_up():
    consumer = FakeConsumer()
    consumer.add("bids", [bid(i) for i in range(10)])
    board, tail = make_tail(consumer, idle_s=1.0)
    started = time.monotonic()
    tail.sync()
    assert time.monotonic() - started < 0.5  # EOF everywhere: no waiting for a second of silence
    assert len(board.bid_times) == 10


class LazyConsumer(FakeConsumer):
    """Fetches only while the caller waits (poll with a timeout): a function instance that was
    frozen between requests has prefetched nothing."""

    def consume(self, num_messages=1, timeout=None):
        self.calls.append(("consume",))
        if timeout:
            self._fetch()
        return [self.queue.popleft() for _ in range(min(num_messages, len(self.queue)))]

    def poll(self, timeout=None):
        if timeout:
            self._fetch()
        if not self.queue:
            time.sleep(timeout or 0)
            return None
        return self.queue.popleft()


def test_kafka_tail_checks_end_offsets_only_where_instances_freeze(monkeypatch):
    assert dash.KafkaTail(dash.Board()).check_ends is False  # a local process keeps prefetching
    monkeypatch.setenv("VERCEL", "1")
    assert dash.KafkaTail(dash.Board()).check_ends is True
    consumer, clock = FakeConsumer(), Clock()
    consumer.add("bids", [bid(1)])
    _, tail = make_tail(consumer, clock, check_ends=False)
    tail.sync()
    clock.now += 2
    tail.sync()
    assert consumer.calls.count(("offsets_for_times",)) == 2  # the first load only: no round trip per sync


def test_kafka_tail_waits_for_news_a_frozen_instance_did_not_prefetch():
    consumer, clock = LazyConsumer(), Clock()
    consumer.add("bids", [bid(1)])
    consumer.add("cases", [])
    board, tail = make_tail(consumer, clock, check_ends=True)
    tail.sync()
    assert len(board.bid_times) == 1 and consumer.calls.count(("offsets_for_times",)) == 2

    clock.now += 2
    started = time.monotonic()
    tail.sync()  # nothing new: one ListOffsets request for every partition, then no waiting
    assert time.monotonic() - started < 0.1 and consumer.calls.count(("offsets_for_times",)) == 3

    consumer.add("bids", [bid(2), bid(3)])
    clock.now += 2
    tail.sync()  # the end of bids moved: wait for the fetch rather than trust the old EOF event
    assert len(board.bid_times) == 3 and board.snapshot()["status"]["kafka"] == "live"


def test_kafka_tail_polls_briefly_when_the_end_offsets_are_unknown():
    consumer, clock = LazyConsumer(), Clock()
    consumer.add("bids", [bid(1)])
    board, tail = make_tail(consumer, clock, idle_s=0.05, check_ends=True)
    tail.sync()

    def refused(tps, timeout=None):
        raise RuntimeError("ListOffsets refused")

    consumer.offsets_for_times = refused
    consumer.add("bids", [bid(2)])
    clock.now += 2
    tail.sync()  # cannot tell whether bids moved: poll for up to idle_s, which fetches the news
    assert len(board.bid_times) == 2
    clock.now += 2
    started = time.monotonic()
    tail.sync()  # still unknown and nothing new: one idle_s of silence, not the whole budget
    assert time.monotonic() - started < 0.5 and board.snapshot()["status"]["kafka"] == "live"


def test_kafka_tail_gives_up_on_a_silent_cluster_within_its_budget():
    consumer = FakeConsumer(eof=False)  # never reports an end: a slow or stuck fetch
    consumer.add("bids", [bid(1)])
    board, tail = make_tail(consumer, budget_s=0.1, load_budget_s=0.3, idle_s=0.05, min_interval_s=0)
    started = time.monotonic()
    tail.sync()  # new partition: waits for its tail until the load budget runs out
    assert 0.25 <= time.monotonic() - started < 1.0
    started = time.monotonic()
    tail.sync()  # afterwards only idle_s of silence
    assert time.monotonic() - started < 0.25
    assert len(board.bid_times) == 1


def test_kafka_tail_skips_bad_records_and_reports_them():
    consumer = FakeConsumer()
    consumer.add("bids", [bid(1), {"no": "tender_id"}, bid(2)])
    board, tail = make_tail(consumer)
    tail.sync()
    s = board.snapshot()
    assert len(board.bid_times) == 2 and s["status"]["kafka"] == "live" and "bids" in s["status"]["error"]


def test_kafka_tail_reports_an_unreachable_cluster_and_backs_off():
    class Down(FakeConsumer):
        down = True

        def list_topics(self, timeout=None):
            self.calls.append(("list_topics",))
            if self.down:
                raise RuntimeError("all brokers down")
            return super().list_topics(timeout)

    consumer, clock = Down(), Clock()
    consumer.add("bids", [bid(1)])
    board, tail = make_tail(consumer, clock)
    tail.sync()
    s = board.snapshot()["status"]
    assert s["kafka"] == "error" and "all brokers down" in s["error"]

    consumer.down = False
    clock.now += 2
    tail.sync()  # within 5 s of a failure: do not hammer the cluster (each try can take seconds)
    assert consumer.calls.count(("list_topics",)) == 1
    clock.now += 4
    tail.sync()
    s = board.snapshot()["status"]
    assert s["kafka"] == "live" and s["error"] is None and len(board.bid_times) == 1


# ---------------------------------------------------------------- Lightning, create_app

def test_watchlist_is_cached_and_never_raises():
    class FakeLightning:
        calls, fail = 0, False

        def query(self, sql, max_rows=50):
            FakeLightning.calls += 1
            if FakeLightning.fail:
                raise RuntimeError("HTTP 503: warming up")
            return [{"vendor_id": "V-901", "watch_status": "CONFIRMED_RISK", "max_risk_score": "0.97"}], 12

    clock, board = Clock(), dash.Board()
    watchlist = dash.LightningWatchlist(board, client_factory=FakeLightning, clock=clock)
    client = TestClient(dash.build_app(board, watchlist=watchlist.refresh))
    assert client.get("/api/state").json()["watchlist"][0]["vendor_id"] == "V-901"
    client.get("/api/state")
    assert FakeLightning.calls == 1  # 5 s cache

    clock.now += 5
    FakeLightning.fail = True
    s = client.get("/api/state").json()
    assert FakeLightning.calls == 2
    assert s["status"]["lightning"].startswith("waiting: HTTP 503") and s["watchlist"]  # keeps the last list


def test_create_app_connects_nothing_until_a_request_needs_it(monkeypatch):
    for k, v in FAKE_KAFKA_ENV.items():
        monkeypatch.setenv(k, v)
    threads = threading.active_count()
    app = dash.create_app()
    assert threading.active_count() == threads
    assert dash.shared_tail()._consumer is None
    paths = {route.path for route in app.routes}
    assert {"/", "/api/state", "/api/decision", "/api/inject/{scenario}"} <= paths and "/api/events" not in paths
    page = TestClient(app).get("/")
    assert page.status_code == 200 and "EventSource" not in page.text and '"api/state"' in page.text
    assert dash.shared_tail()._consumer is None
