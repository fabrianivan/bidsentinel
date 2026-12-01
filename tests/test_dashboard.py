from starlette.testclient import TestClient

import app as dash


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
    b = board_with_case()
    b.apply("cases", {"tender_id": "T9", "flags": "SHARED_DIRECTOR", "vendor_ids": "V-901,V-902", "status": "SUCCESS",
                      "response": '{"action": "FREEZE_AWARD", "risk_score": 0.98}'}, 4)
    client = TestClient(dash.build_app(b, publisher_factory=FakePublisher))
    assert client.post("/api/decision", json={"tender_id": "T9", "decision": "maybe"}).status_code == 400
    assert client.post("/api/decision", json={"tender_id": "nope", "decision": "CONFIRMED"}).status_code == 404
    r = client.post("/api/decision", json={"tender_id": "T9", "decision": "confirmed", "note": "agree"})
    assert r.status_code == 201
    rec = FakePublisher.sent[-1]
    assert rec["decision"] == "CONFIRMED" and rec["vendor_ids"] == "V-901,V-902" and rec["agent_action"] == "FREEZE_AWARD"
    assert b.snapshot()["kpis"]["auditor_agreement"] == 100


def test_inject_needs_the_generator_control_port(monkeypatch):
    monkeypatch.delenv("GENERATOR_CONTROL_PORT", raising=False)
    client = TestClient(dash.build_app(dash.Board()))
    assert client.post("/api/inject/cartel").status_code == 503
    assert client.post("/api/inject/meteor").status_code == 404
    assert "BidSentinel" in client.get("/").text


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
