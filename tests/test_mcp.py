from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Route
from starlette.testclient import TestClient

import mcp_server as m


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
