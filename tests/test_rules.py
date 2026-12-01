import io
import json
import queue
import threading
import time

import pytest

import bid_generator as g
from rules import flag_tenders

CARTEL = {"SHARED_DIRECTOR", "SHARED_IP", "ESTIMATE_HUGGING", "LATE_BURST", "NEW_VENDOR"}


def scheduled_bids(sim):
    return [e[4] for e in sim.events if e[2] == "bids"]


def tender_bid_on_by(sim, vendor_id, max_pct=1.0):
    """The scenario's tender: V-903 only bids in the cartel; V-012's 52% bid only in the outlier."""
    return next(b["tender_id"] for b in scheduled_bids(sim)
                if b["vendor_id"] == vendor_id and b["amount"] <= max_pct * b["owner_estimate"])


@pytest.fixture
def sim():
    return g.Simulator(g.DryRunSink(), round_s=60, tenders_per_round=5, seed=7, quiet=True)


def test_normal_traffic_raises_no_flags(sim):
    base = int(time.time() // 60) + 2
    for r in range(100):
        sim.schedule_round(base + r)
    flags = flag_tenders(scheduled_bids(sim))
    assert len(flags) == 500
    assert all(f == [] for f in flags.values())


def test_cartel_raises_all_collusion_flags(sim):
    sim.inject_cartel()
    assert set(flag_tenders(scheduled_bids(sim))[tender_bid_on_by(sim, "V-903")]) == CARTEL


def test_outlier_raises_only_abnormally_low_bid(sim):
    sim.inject_outlier()
    assert flag_tenders(scheduled_bids(sim))[tender_bid_on_by(sim, "V-012", max_pct=0.6)] == ["ABNORMALLY_LOW_BID"]


def test_every_bid_lands_inside_its_tenders_round(sim):
    sim.inject_cartel()
    sim.inject_outlier()
    tenders = {e[4]["tender_id"]: e[4] for e in sim.events if e[2] == "tenders"}
    for due, _, topic, _, value in sim.events:
        if topic == "bids":
            t = tenders[value["tender_id"]]
            assert t["opens_at"] <= due * 1000 < t["closes_at"]


def scenario_rounds(sim, vendor_id, max_pct=1.0):
    """Rounds of the tenders `vendor_id` bid on (at most max_pct of the estimate), in order."""
    rounds = {e[4]["tender_id"]: e[4]["round_id"] for e in sim.events if e[2] == "tenders"}
    return sorted(rounds[b["tender_id"]] for b in scheduled_bids(sim)
                  if b["vendor_id"] == vendor_id and b["amount"] <= max_pct * b["owner_estimate"])


def test_repeat_scenarios_wait_for_the_next_free_round(sim, monkeypatch):
    r0 = int(time.time() // 60) + 5
    monkeypatch.setattr(sim, "target_round", lambda needed_s: r0)
    for _ in range(4):
        sim.inject_cartel()  # one per round: repeats take the next rounds, at most 3 rounds in all
    sim.inject_outlier()  # the other kind still fits in the first round
    assert scenario_rounds(sim, "V-903") == [r0, r0 + 1, r0 + 2]
    assert scenario_rounds(sim, "V-012", max_pct=0.6) == [r0]
    tenders = [e for e in sim.events if e[2] == "tenders" and e[4]["round_id"] == r0 + 2]
    assert tenders and all(due >= sim.round_bounds(r0 + 2)[0] for due, *_ in tenders)  # published when it opens


def test_open_simulations_are_capped_per_hour_but_the_operator_is_not(sim, monkeypatch):
    monkeypatch.setattr(g, "SCENARIOS_PER_HOUR", 2)
    r0 = int(time.time() // 60) + 5
    monkeypatch.setattr(sim, "target_round", lambda needed_s: r0)
    sim.inject_cartel()
    sim.inject_outlier()
    sim.inject_cartel()  # the third in the hour: dropped
    assert scenario_rounds(sim, "V-903") == [r0] and scenario_rounds(sim, "V-012", max_pct=0.6) == [r0]
    sim.inject_cartel(limited=False)  # keyboard, --inject or control port: no limits
    assert scenario_rounds(sim, "V-903") == [r0, r0]


def test_run_limits_commands_from_kafka_only(sim, monkeypatch):
    calls = []
    monkeypatch.setattr(sim, "inject_cartel", lambda limited=True: calls.append(("c", limited)))
    monkeypatch.setattr(sim, "inject_outlier", lambda limited=True: calls.append(("o", limited)))
    commands = queue.Queue()
    for cmd in (("c", "kafka"), "o", ("o", "kafka"), "c", "q"):
        commands.put(cmd)
    sim.run(commands, duration=5)
    assert calls == [("c", True), ("o", False), ("o", True), ("c", False)]


def test_rup_packages_become_tenders_in_idr():
    rup = {"road_maintenance": [{"rup_id": 123, "title": "Peningkatan Jalan X", "agency": "Dinas PU – Kab. Y",
                                 "owner_estimate": 5_000_000_000.0, "currency": "IDR"}]}
    sim = g.Simulator(g.DryRunSink(), round_s=60, tenders_per_round=5, seed=1, quiet=True, rup=rup)
    sim.inject_cartel()
    tender = next(e[4] for e in sim.events if e[2] == "tenders" and e[4]["category"] == "road_maintenance"
                  and "RUP 123" in e[4]["title"])
    assert tender["currency"] == "IDR" and tender["owner_estimate"] == 5_000_000_000.0
    bids = [b for b in scheduled_bids(sim) if b["tender_id"] == tender["tender_id"]]
    assert bids and all(b["currency"] == "IDR" for b in bids)


# ------------------------------------------------- scenario commands from Kafka (sim_commands)

NOW_MS = 1_764_590_400_000


def command(scenario="cartel", requested_at=NOW_MS, **extra) -> bytes:
    return json.dumps({"scenario": scenario, "requested_at": requested_at, "source": "dashboard", **extra}).encode()


@pytest.mark.parametrize("scenario, code", [("cartel", "c"), ("outlier", "o")])
def test_parse_command_accepts_fresh_scenarios(scenario, code):
    assert g.parse_command(command(scenario), NOW_MS) == code
    assert g.parse_command(command(scenario, NOW_MS - 120_000), NOW_MS) == code  # exactly 120 s old
    assert g.parse_command(command(scenario, NOW_MS + 60_000), NOW_MS) == code  # exactly 60 s ahead
    assert g.parse_command(command(scenario, float(NOW_MS - 5_000)), NOW_MS) == code


@pytest.mark.parametrize("requested_at", [NOW_MS - 120_001, NOW_MS - 3_600_000, 0])
def test_parse_command_ignores_stale_commands(requested_at):
    assert g.parse_command(command("cartel", requested_at), NOW_MS) is None


@pytest.mark.parametrize("requested_at", [NOW_MS + 60_001, NOW_MS + 86_400_000])
def test_parse_command_ignores_commands_from_the_future(requested_at):
    assert g.parse_command(command("cartel", requested_at), NOW_MS) is None


@pytest.mark.parametrize("value", [
    b"", b"c", b"not json", b"{", b"\xff\xfe\x00garbage", None,
    b'"cartel"', b'["cartel"]', b"42", b"null",
    b'{"scenario": "cartel"}',  # no requested_at
    b'{"requested_at": 1764590400000}',  # no scenario
    json.dumps({"scenario": "cartel", "requested_at": str(NOW_MS)}).encode(),
    json.dumps({"scenario": "cartel", "requested_at": True}).encode(),
    json.dumps({"scenario": "cartel", "requested_at": None}).encode(),
    b'{"scenario": "cartel", "requested_at": NaN}',
    b'{"scenario": "cartel", "requested_at": Infinity}',
    json.dumps({"scenario": ["cartel"], "requested_at": NOW_MS}).encode(),
    b"[" * 100_000,
])
def test_parse_command_ignores_malformed_records(value):
    assert g.parse_command(value, NOW_MS) is None


@pytest.mark.parametrize("scenario", ["q", "quit", "c", "o", "CARTEL", " cartel", "bribery", "", None, 1])
def test_parse_command_ignores_unknown_scenarios(scenario):
    """In particular, nothing on the topic can quit the generator."""
    assert g.parse_command(command(scenario), NOW_MS) is None


def test_commands_topic_option_env_and_default(monkeypatch):
    monkeypatch.delenv("SIM_COMMANDS_TOPIC", raising=False)
    assert g.commands_topic_from(None) == "sim_commands"
    monkeypatch.setenv("SIM_COMMANDS_TOPIC", "")
    assert g.commands_topic_from(None) == "sim_commands"
    monkeypatch.setenv("SIM_COMMANDS_TOPIC", "demo_commands")
    assert g.commands_topic_from(None) == "demo_commands"
    assert g.commands_topic_from("other") == "other"
    assert g.commands_topic_from("") == ""  # empty option = don't read commands from Kafka


def test_topic_pattern_matches_exactly_one_topic():
    assert g.topic_pattern("sim_commands") == "^sim_commands$"
    assert g.topic_pattern("bidsentinel.sim-commands") == "^bidsentinel\\.sim-commands$"
    for bad in ("", "sim commands", "sim_*", "^sim$", "a" * 250):
        with pytest.raises(ValueError):
            g.topic_pattern(bad)


def test_command_consumer_is_a_fresh_group_reading_only_new_commands():
    base = {"bootstrap.servers": "broker:9092"}
    conf = g.command_consumer_conf(base)
    assert conf["bootstrap.servers"] == "broker:9092"
    assert conf["group.id"].startswith("bidsentinel-generator-")
    assert conf["group.id"] != g.command_consumer_conf(base)["group.id"]
    assert conf["auto.offset.reset"] == "latest"
    assert conf["enable.auto.commit"] is False
    assert conf["allow.auto.create.topics"] is False


class FakeError:
    def __init__(self, text, fatal=False):
        self.text, self._fatal = text, fatal

    def fatal(self):
        return self._fatal

    def __str__(self):
        return self.text


class FakeMessage:
    def __init__(self, value=None, error=None):
        self._value, self._error = value, error

    def value(self):
        return self._value

    def error(self):
        return self._error


class FakeConsumer:
    """Replays a script of poll() results, then sets `stop` (the generator quitting)."""

    def __init__(self, script, stop):
        self.script, self.stop = list(script), stop
        self.subscribed, self.closed = None, False

    def subscribe(self, topics):
        self.subscribed = topics

    def poll(self, timeout):
        if not self.script:
            self.stop.set()
            return None
        return self.script.pop(0)

    def close(self):
        self.closed = True


def test_kafka_commands_reach_the_command_queue():
    now = int(time.time() * 1000)
    stop = threading.Event()
    consumer = FakeConsumer([
        None,
        FakeMessage(command("cartel", now)),
        FakeMessage(error=FakeError("broker transport failure")),
        FakeMessage(error=FakeError("broker transport failure")),
        FakeMessage(b"garbage"),
        FakeMessage(command("outlier", now - 600_000)),  # stale: clicked before this generator started
        FakeMessage(command("q", now)),
        FakeMessage(command("outlier", now)),
    ], stop)
    commands, logs = queue.Queue(), []
    g.consume_commands(consumer, "sim_commands", commands, logs.append, stop)

    assert consumer.subscribed == ["^sim_commands$"]  # a pattern: fine before the topic exists
    assert consumer.closed
    assert [commands.get_nowait() for _ in range(commands.qsize())] == [("c", "kafka"), ("o", "kafka")]
    assert [m for m in logs if m.startswith(">>>")] == [">>> command from Kafka: cartel",
                                                        ">>> command from Kafka: outlier"]
    assert sum("broker transport failure" in m for m in logs) == 1  # repeated errors are logged once
    assert sum(m.startswith("ignored command") for m in logs) == 3


def test_command_consumer_stops_on_a_fatal_error_and_survives_exceptions():
    stop = threading.Event()
    consumer = FakeConsumer([FakeMessage(error=FakeError("fenced", fatal=True)),
                             FakeMessage(command("cartel", int(time.time() * 1000)))], stop)
    commands, logs = queue.Queue(), []
    g.consume_commands(consumer, "sim_commands", commands, logs.append, stop)
    assert commands.empty() and consumer.closed and not stop.is_set()

    class Exploding(FakeConsumer):
        def poll(self, timeout):
            raise RuntimeError("boom")

    consumer = Exploding([], stop)
    g.consume_commands(consumer, "sim_commands", commands, logs.append, stop)
    assert consumer.closed and logs[-1] == "command consumer stopped: boom"


@pytest.fixture
def run_main(monkeypatch):
    """main() with no Kafka, no .env and no stdin; returns what happened to the command consumer."""
    events: list[str] = []

    def fake_start(topic, commands, log):
        events.append(f"start {topic}")
        return lambda: events.append("stop")

    monkeypatch.setattr(g, "KafkaSink", g.DryRunSink)
    monkeypatch.setattr(g, "start_command_consumer", fake_start)
    monkeypatch.setattr(g, "_read_stdin", lambda commands: None)
    monkeypatch.setattr(g, "_serve_control", lambda *a: pytest.fail("control port opened"))
    monkeypatch.setattr(g.sys, "stdin", io.StringIO(""))
    monkeypatch.setattr("dotenv.load_dotenv", lambda *a, **k: False)  # keep the real .env out of the tests
    # sentinel_data loads .env at import: drop what main() would pick up from it.
    for name in ("SIM_COMMANDS_TOPIC", "GENERATOR_CONTROL_PORT"):
        monkeypatch.delenv(name, raising=False)

    def run(*argv):
        events.clear()
        monkeypatch.setattr(g.sys, "argv", ["bid_generator.py", "--duration", "0", "--quiet", *argv])
        g.main()
        return list(events)

    return run


def test_main_reads_kafka_commands_unless_dry_run_or_disabled(run_main, monkeypatch):
    assert run_main() == ["start sim_commands", "stop"]
    assert run_main("--commands-topic", "demo_commands") == ["start demo_commands", "stop"]
    assert run_main("--commands-topic", "") == []
    assert run_main("--dry-run") == []  # the CI smoke run has no Kafka at all
    monkeypatch.setenv("SIM_COMMANDS_TOPIC", "from_env")
    assert run_main() == ["start from_env", "stop"]
    with pytest.raises(SystemExit):
        run_main("--commands-topic", "bad topic")
