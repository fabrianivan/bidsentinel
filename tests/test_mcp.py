import importlib.util
import json
import sys
import types
from pathlib import Path

import pytest
from starlette.applications import Starlette
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Mount, Route
from starlette.testclient import TestClient

import deploy_vercel as dv
import mcp_server as m

ROOT = Path(__file__).resolve().parent.parent
ORIGINAL_TOOLS = {"get_vendor_profile", "find_related_vendors", "get_bid_history", "search_past_cases",
                  "get_auditor_rulings", "send_alert"}


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    """Never reach the real Lightning Table, and ignore the developer's MCP_API_KEY from .env."""
    monkeypatch.setenv("RULINGS_SOURCE", "kafka")
    monkeypatch.delenv("MCP_API_KEY", raising=False)
    m.LIGHTNING_RULINGS.clear()
    yield
    m.LIGHTNING_RULINGS.clear()


def test_registry_tools():
    assert m.get_vendor_profile("V-903")["registered_days_ago"] == 12
    assert "ip" not in m.get_vendor_profile("V-901")  # the registry does not know IPs
    assert "error" in m.get_vendor_profile("V-999")
    assert m.find_related_vendors("V-903")["director"]["former_directorships"]
    assert m.get_bid_history("V-901")["tenders_bid"] == 10
    assert m.search_past_cases("SHARED_IP new_vendor")["matches"]


def test_auditor_rulings_feed_back_per_vendor():
    m.RULINGS.add({"tender_id": "T1", "decision": "DISMISSED", "vendor_ids": "V-012,V-002",
                   "agent_action": "CLARIFY", "decided_at": "2026-12-01"})
    m.RULINGS.add({"tender_id": "T2", "decision": "CONFIRMED", "vendor_ids": "V-901,V-902,V-903",
                   "agent_action": "FREEZE_AWARD", "decided_at": "2026-12-01"})
    assert m.get_auditor_rulings("V-012")["dismissed"] == 1
    assert m.get_auditor_rulings("V-903")["confirmed"] == 1
    assert m.get_auditor_rulings("V-005")["rulings"] == []


def test_api_key_middleware():
    inner = Starlette(routes=[Route("/mcp", lambda r: JSONResponse({"ok": True}), methods=["POST"])])
    client = TestClient(m.ApiKeyMiddleware(inner, "k1"))
    assert client.post("/mcp").status_code == 401
    assert client.post("/mcp", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.post("/mcp", headers={"Authorization": "Bearer k1"}).status_code == 200
    assert client.post("/mcp", headers={"X-API-Key": "k1"}).status_code == 200


# ------------------------------------------------------------- one-call investigation

def test_investigate_vendors_reports_unknown_ids_inline():
    assert m.parse_vendor_ids("V-901,V-902,V-903.") == m.parse_vendor_ids('["V-901", "V-902", "V-903"]') \
        == ["V-901", "V-902", "V-903"]
    out = m.investigate_vendors(' v-902 ; "V-999" V-902')
    assert out["vendor_ids"] == ["V-902", "V-999"]
    assert out["vendors"][0]["profile"]["name"]
    assert out["vendors"][1] == {"vendor_id": "V-999", "error": "unknown vendor_id 'V-999'"}
    assert out["links_between_these_vendors"] == []


def test_investigate_vendors_accepts_a_json_array():
    out = m.investigate_vendors(["V-901", "v-903"])  # a direct call, as the HTTP test below does over MCP
    assert out["vendor_ids"] == ["V-901", "V-903"] and out["links_between_these_vendors"]


def test_send_alert_never_returns_or_logs_the_webhook_secret(monkeypatch, tmp_path, capsys):
    import requests

    secret = "T0001/B0002/abcdefSECRETxyz"

    def refused(url, **kwargs):  # what requests raises when the connection fails: it quotes the URL path
        raise requests.ConnectionError(f"HTTPSConnectionPool(host='hooks.slack.com', port=443): Max retries "
                                       f"exceeded with url: /services/{secret} (Caused by NewConnectionError)")

    monkeypatch.setenv("SLACK_WEBHOOK_URL", f"https://hooks.slack.com/services/{secret}")
    monkeypatch.setattr(requests, "post", refused)
    monkeypatch.setattr(m, "ALERT_LOG", tmp_path / "alerts.log")
    out = m.send_alert("T1", "FREEZE_AWARD", 0.97, "cartel")
    assert out == {"delivered": False, "channel": "slack", "error": "ConnectionError"}  # goes to the agent
    err = capsys.readouterr().err
    assert "Slack alert not delivered" in err and "Max retries" in err and "SECRET" not in err


def test_investigate_vendors_matches_the_single_vendor_tools(monkeypatch):
    monkeypatch.setattr(m, "RULINGS", m.RulingStore())
    m.RULINGS.add({"tender_id": "T5", "decision": "DISMISSED", "vendor_ids": "V-012", "agent_action": "CLARIFY",
                   "note": "manufacturer", "decided_at": "2026-12-01 09:00:00+00:00"})
    (v,) = m.investigate_vendors("V-012")["vendors"]
    assert v["profile"] == {k: x for k, x in m.get_vendor_profile("V-012").items() if k != "vendor_id"}
    assert v["related"]["related_vendors"] == m.find_related_vendors("V-012")["related_vendors"]
    assert v["bid_history"]["recent_tenders"] == m.get_bid_history("V-012")["recent_tenders"]
    assert v["auditor_rulings"]["dismissed"] == m.get_auditor_rulings("V-012")["dismissed"] == 1


# ------------------------------------------------------------ rulings from Lightning

ROWS = [  # Lightning returns every value as a string
    {"decision_id": "d1", "tender_id": "T1", "decision": "DISMISSED", "agent_action": "CLARIFY",
     "agent_risk_score": "0.35", "flags": "ABNORMALLY_LOW_BID", "vendor_ids": "V-012,V-002", "auditor": "a@x",
     "note": "manufacturer, price breakdown ok", "decided_at": "1796119200000"},
    {"decision_id": "d2", "tender_id": "T2", "decision": "CONFIRMED", "agent_action": "FREEZE_AWARD",
     "agent_risk_score": "0.97", "flags": "SHARED_DIRECTOR", "vendor_ids": "V-901,V-902,V-903", "auditor": "a@x",
     "note": "cartel", "decided_at": "1796122800000"},
    {"decision_id": "d3", "tender_id": "T1", "decision": "CONFIRMED", "agent_action": "CLARIFY",
     "agent_risk_score": "null", "flags": "ABNORMALLY_LOW_BID", "vendor_ids": "V-012,V-002", "auditor": "b@x",
     "note": "second look", "decided_at": "1796126400000"},
]


@pytest.fixture
def fake_lightning(monkeypatch):
    calls, state = [], {"rows": ROWS, "fail": False}

    class FakeLightningClient:
        @staticmethod
        def configured():
            return True

        def query(self, sql, max_rows=50):
            calls.append((sql, max_rows))
            if state["fail"]:
                raise RuntimeError("HTTP 503: unavailable")
            return [dict(r) for r in state["rows"]], 7

    monkeypatch.setattr(m.lightning, "LightningClient", FakeLightningClient)
    monkeypatch.delenv("RULINGS_SOURCE", raising=False)
    monkeypatch.setattr(m, "RULINGS", m.RulingStore())
    return calls, state


def test_rulings_come_from_the_lightning_table_and_are_cached(fake_lightning):
    calls, _ = fake_lightning
    r = m.get_auditor_rulings("V-903")
    assert r["feedback_loop_connected"] is True and r["confirmed"] == 1 and r["dismissed"] == 0
    assert r["rulings"][0]["agent_risk_score"] == 0.97 and r["rulings"][0]["decided_at"].startswith("2026-12-01")
    assert set(r) == {"vendor_id", "feedback_loop_connected", "confirmed", "dismissed", "rulings"}
    # T1 was dismissed, then confirmed: the latest ruling per tender counts, as in the Kafka store
    r = m.get_auditor_rulings("V-012")
    assert (r["confirmed"], r["dismissed"]) == (1, 0) and r["rulings"][0]["agent_risk_score"] is None
    m.investigate_vendors("V-901,V-902,V-903,V-012")
    assert calls == [("SELECT * FROM auditor_decisions", 1000)]  # one query, then the 5 s cache


def test_rulings_fall_back_to_the_kafka_store_when_lightning_fails(fake_lightning):
    calls, state = fake_lightning
    state["fail"] = True
    m.RULINGS.add({"tender_id": "T9", "decision": "DISMISSED", "vendor_ids": "V-005", "agent_action": "CLARIFY",
                   "decided_at": "2026-12-01 08:00:00+00:00"})
    r = m.get_auditor_rulings("V-005")
    assert r["feedback_loop_connected"] is False and r["dismissed"] == 1 and calls


def test_a_failing_lightning_table_is_not_asked_again_for_a_while(fake_lightning, monkeypatch, capsys):
    calls, state = fake_lightning
    state["fail"] = True
    assert m.get_auditor_rulings("V-903")["feedback_loop_connected"] is False
    m.investigate_vendors("V-901,V-903")
    m.get_auditor_rulings("V-012")
    assert len(calls) == 1  # one failed query; the next tool calls do not wait on it again
    assert capsys.readouterr().err.count("Lightning Table unavailable") == 1  # logged once per outage
    state["fail"] = False
    monkeypatch.setattr(m.LIGHTNING_RULINGS, "retry_s", 0)  # the retry delay is over
    r = m.get_auditor_rulings("V-903")
    assert r["feedback_loop_connected"] is True and r["confirmed"] == 1 and len(calls) == 2
    assert "Lightning Table is back" in capsys.readouterr().err


def test_rulings_source_kafka_never_queries_lightning(fake_lightning, monkeypatch):
    calls, _ = fake_lightning
    monkeypatch.setenv("RULINGS_SOURCE", "kafka")
    assert m.get_auditor_rulings("V-903")["rulings"] == [] and calls == []


# ------------------------------------------------------------ stateless MCP over HTTP

def rpc(method, params=None, id=1):
    msg = {"jsonrpc": "2.0", "id": id, "method": method}
    if params is not None:
        msg["params"] = params
    return msg


@pytest.fixture
def client():
    return TestClient(m.create_http_app())


def call(client, method, params=None):
    r = client.post("/", json=rpc(method, params), headers={"Accept": "application/json, text/event-stream"})
    assert r.status_code == 200, r.text
    assert r.headers["content-type"].startswith("application/json")
    return r.json()


def test_http_initialize_echoes_a_supported_protocol_version(client):
    for asked, expected in (("2025-03-26", "2025-03-26"), ("2025-11-25", "2025-11-25"), ("2024-11-05", "2024-11-05"),
                            ("1999-01-01", "2025-06-18"), (None, "2025-06-18")):
        params = {"capabilities": {}, "clientInfo": {"name": "test", "version": "0"}}
        if asked:
            params["protocolVersion"] = asked
        result = call(client, "initialize", params)["result"]
        assert result["protocolVersion"] == expected
    assert result["capabilities"] == {"tools": {"listChanged": False}}
    assert result["serverInfo"] == {"name": "bidsentinel", "version": "1.0"}
    assert result["instructions"] == m.mcp.instructions and "investigate_vendors" in result["instructions"]


def test_http_notifications_get_202_without_a_body(client):
    r = client.post("/", json={"jsonrpc": "2.0", "method": "notifications/initialized"})
    assert r.status_code == 202 and r.content == b""
    assert "mcp-session-id" not in r.headers  # stateless: no sessions


def test_http_tools_list(client):
    tools = {t["name"]: t for t in call(client, "tools/list")["result"]["tools"]}
    assert ORIGINAL_TOOLS | {"investigate_vendors"} <= set(tools)
    assert tools["investigate_vendors"]["inputSchema"]["required"] == ["vendor_ids"]
    assert all(t["description"] for t in tools.values())


def test_http_investigate_vendors_returns_the_ring_links(client, monkeypatch):
    monkeypatch.setattr(m, "RULINGS", m.RulingStore())
    m.RULINGS.add({"tender_id": "T7", "decision": "CONFIRMED", "vendor_ids": "V-901,V-902,V-903",
                   "agent_action": "FREEZE_AWARD", "note": "cartel", "decided_at": "2026-12-01 10:00:00+00:00"})
    result = call(client, "tools/call", {"name": "investigate_vendors", "arguments": {"vendor_ids": "V-901,V-903"}})
    assert result["result"]["isError"] is False
    body = json.loads(result["result"]["content"][0]["text"])
    assert body["vendor_ids"] == ["V-901", "V-903"]
    (pair,) = body["links_between_these_vendors"]
    assert pair["vendors"] == ["V-901", "V-903"] and any("same registered address" in x for x in pair["links"])
    assert "\n" not in result["result"]["content"][0]["text"]  # compact JSON: fewer tokens for the model
    assert body == json.loads(json.dumps(m.investigate_vendors("V-901,V-903")))
    v901, v903 = body["vendors"]
    assert v903["profile"]["registered_days_ago"] == 12
    former = v903["related"]["director"]["former_directorships"]
    assert former[0]["vendor_id"] == "V-950" and former[0]["vendor_blacklisted"] is True
    assert {"V-901", "V-902"} <= {r["vendor_id"] for r in v903["related"]["related_vendors"]}
    assert v901["bid_history"]["tenders_bid"] == 10
    assert v901["auditor_rulings"]["confirmed"] == v903["auditor_rulings"]["confirmed"] == 1


def test_http_investigate_vendors_accepts_a_json_array(client):
    result = call(client, "tools/call", {"name": "investigate_vendors",
                                         "arguments": {"vendor_ids": ["V-901", "V-903"]}})["result"]
    assert result["isError"] is False
    assert json.loads(result["content"][0]["text"]) == json.loads(json.dumps(m.investigate_vendors("V-901,V-903")))
    tools = {t["name"]: t for t in call(client, "tools/list")["result"]["tools"]}
    assert tools["investigate_vendors"]["inputSchema"]["properties"]["vendor_ids"]["type"] == "string"  # as before


def test_http_tool_failures_are_results_not_protocol_errors(client):
    for params in ({"name": "send_alert", "arguments": {"tender_id": "T1"}},  # missing arguments
                   {"name": "no_such_tool", "arguments": {}},
                   {"name": "investigate_vendors", "arguments": {"vendor_ids": " , "}}):
        result = call(client, "tools/call", params)["result"]
        assert result["isError"] is True and result["content"][0]["type"] == "text"


def test_http_protocol_errors(client):
    r = client.post("/", json=rpc("resources/list", id=7))
    assert r.status_code == 200 and r.json()["id"] == 7 and r.json()["error"]["code"] == -32601
    r = client.post("/", content=b"{not json", headers={"Content-Type": "application/json"})
    assert r.status_code == 400 and r.json()["error"]["code"] == -32700
    r = client.post("/", json={"id": 3, "method": "ping"})  # no "jsonrpc": "2.0"
    assert r.status_code == 400 and r.json()["error"]["code"] == -32600
    assert call(client, "tools/call", {"arguments": {}})["error"]["code"] == -32602
    assert call(client, "ping") == {"jsonrpc": "2.0", "id": 1, "result": {}}


def test_http_batches(client):
    r = client.post("/", json=[rpc("ping", id=1), {"jsonrpc": "2.0", "method": "notifications/initialized"},
                               rpc("tools/list", id="b"), rpc("nope", id=2)])
    assert r.status_code == 200
    assert [a["id"] for a in r.json()] == [1, "b", 2] and r.json()[2]["error"]["code"] == -32601
    assert client.post("/", json=[{"jsonrpc": "2.0", "method": "notifications/initialized"}]).status_code == 202
    r = client.post("/", json=[])
    assert r.status_code == 400 and r.json()["error"]["code"] == -32600


def test_http_get_and_delete_are_not_allowed(client):
    for method in ("GET", "DELETE"):
        r = client.request(method, "/")
        assert r.status_code == 405 and r.headers["allow"] == "POST"


def test_http_app_requires_the_api_key_when_set(monkeypatch):
    monkeypatch.setenv("MCP_API_KEY", "k-test")
    client = TestClient(m.create_http_app())
    assert client.post("/", json=rpc("ping")).status_code == 401
    assert client.post("/", json=rpc("ping"), headers={"Authorization": "Bearer nope"}).status_code == 401
    assert client.post("/", json=rpc("ping"), headers={"Authorization": "Bearer k-test"}).json()["result"] == {}
    assert client.post("/", json=rpc("ping"), headers={"X-API-Key": "k-test"}).status_code == 200


def test_mcp_is_served_at_exactly_slash_mcp_without_a_redirect():
    app = Starlette(routes=[*m.http_routes("/mcp"), Mount("/", app=PlainTextResponse("dashboard"))])
    client = TestClient(app, follow_redirects=False)
    for path in ("/mcp", "/mcp/"):
        r = client.post(path, json=rpc("ping"))
        assert r.status_code == 200 and r.json()["result"] == {}, path
    assert client.get("/").text == "dashboard"


# ------------------------------------------------------------------ Vercel deployment

def load_vercel_entrypoint():
    spec = importlib.util.spec_from_file_location("bidsentinel_vercel_index", ROOT / "api" / "index.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_vercel_entrypoint_routes_mcp_and_the_dashboard(monkeypatch):
    board = Starlette(routes=[Route("/", lambda r: PlainTextResponse("board")),
                              Route("/api/state", lambda r: JSONResponse({"ok": True}))])
    monkeypatch.setitem(sys.modules, "bidsentinel_dashboard", types.SimpleNamespace(create_app=lambda: board))
    client = TestClient(load_vercel_entrypoint().app, follow_redirects=False)
    r = client.post("/mcp", json=rpc("tools/list"))
    assert r.status_code == 200 and "investigate_vendors" in {t["name"] for t in r.json()["result"]["tools"]}
    assert client.get("/mcp").status_code == 405
    assert client.get("/").text == "board" and client.get("/api/state").json() == {"ok": True}


def test_vercel_entrypoint_loads_the_real_dashboard(monkeypatch):
    monkeypatch.delitem(sys.modules, "bidsentinel_dashboard", raising=False)
    client = TestClient(load_vercel_entrypoint().app)
    assert "BidSentinel" in client.get("/").text
    assert client.post("/mcp", json=rpc("ping")).json()["result"] == {}


def test_vercel_config_never_uploads_secrets_but_ships_the_runtime_files():
    ignored = {line.strip() for line in (ROOT / ".vercelignore").read_text().splitlines()
               if line.strip() and not line.startswith("#")}
    assert {".env", ".env.*", "terraform", "*.tfstate*", "*.tfplan", ".venv", "tests", "data", ".github",
            "alerts.log", "commands.txt", "__pycache__", ".pytest_cache", "sql"} <= ignored
    assert set(dv.MUST_IGNORE) <= ignored
    assert not ignored & {"schemas", "schemas/", "/schemas/", "dashboard/", "api/", "*.py", "*.json", "*.avsc", "*.html"}
    cfg = json.loads((ROOT / "vercel.json").read_text())
    fn = cfg["functions"]["api/index.py"]
    assert cfg["regions"] == ["cle1"] and fn["maxDuration"] == 60 and "schemas" not in fn["excludeFiles"]
    # `routes` run before Vercel looks for a static file (`rewrites` run after it), so an uploaded
    # source file such as /mcp_server.py reaches the function too instead of being served as is.
    assert cfg["routes"] == [{"src": "/(.*)", "dest": "/api/index"}] and "rewrites" not in cfg
    assert (ROOT / ".python-version").read_text().strip() == "3.12"


def test_deploy_script_passes_only_runtime_variables_and_never_prints_values(tmp_path, capsys, monkeypatch):
    env = tmp_path / ".env"
    env.write_text("KAFKA_API_KEY=key-123456\nKAFKA_API_SECRET='s3cr3t-value-xyz'\nFLINK_API_SECRET=flink-only\n"
                   "MCP_API_KEY=\nSIM_COMMANDS_TOPIC=sim_commands\n")
    values = dv.read_env(env)
    assert values == {"KAFKA_API_KEY": "key-123456", "KAFKA_API_SECRET": "s3cr3t-value-xyz",
                      "SIM_COMMANDS_TOPIC": "sim_commands"}
    cmd = dv.build_command(values, temporary=True)
    assert cmd[:6] == ["vercel", "deploy", "--prod", "--yes", "--regions", "cle1"] and "--temporary" in cmd
    assert cmd[cmd.index("FEEDBACK_LOOP=off") - 1] == "-e" and "KAFKA_API_SECRET=s3cr3t-value-xyz" in cmd
    assert not any("FLINK" in a for a in cmd) and "--temporary" not in dv.build_command(values)

    def no_subprocess(*a, **k):
        raise AssertionError("a dry run must not run vercel")

    monkeypatch.setattr(dv.subprocess, "Popen", no_subprocess)
    monkeypatch.setattr(dv.subprocess, "run", no_subprocess)
    assert dv.main(["--dry-run", "--allow-unauthenticated", "--env-file", str(env)]) == 0
    out = capsys.readouterr().out
    assert "-e KAFKA_API_SECRET=*** " in out and "-e FEEDBACK_LOOP=off" in out and "MCP_API_KEY" in out
    assert "s3cr3t" not in out and "key-123456" not in out and "flink-only" not in out
    assert dv.scrub("bad value s3cr3t-value-xyz", ["s3cr3t-value-xyz"]) == "bad value ***"


def test_deploy_script_refuses_a_public_deployment_without_auth(tmp_path, capsys, monkeypatch):
    def no_subprocess(*a, **k):
        raise AssertionError("vercel must not run")

    monkeypatch.setattr(dv.subprocess, "Popen", no_subprocess)
    monkeypatch.setattr(dv.subprocess, "run", no_subprocess)
    env = tmp_path / ".env"
    env.write_text("KAFKA_API_KEY=key-123456\nMCP_API_KEY=mcp-token-abcdef\n")  # an .env from before the token
    for argv in (["--env-file", str(env)], ["--dry-run", "--env-file", str(env)]):
        assert dv.main(argv) == 2
        captured = capsys.readouterr()
        assert "DASHBOARD_ACTION_TOKEN" in captured.err and "--allow-unauthenticated" in captured.err
        assert "no MCP_API_KEY" not in captured.err and "mcp-token-abcdef" not in captured.out + captured.err
    env.write_text("KAFKA_API_KEY=key-123456\nMCP_API_KEY=mcp-token-abcdef\nDASHBOARD_ACTION_TOKEN=act-token-ghijkl\n")
    assert dv.main(["--dry-run", "--env-file", str(env)]) == 0  # both set: no override needed
    captured = capsys.readouterr()
    assert "WARNING" not in captured.out and "-e DASHBOARD_ACTION_TOKEN=*** " in captured.out
    assert "act-token-ghijkl" not in captured.out + captured.err
