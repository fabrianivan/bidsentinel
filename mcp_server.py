#!/usr/bin/env python3
"""BidSentinel MCP server: the tools the Streaming Agent calls.

It plays the external systems an investigator would use: the company registry,
the bid archive, the audit case library and the alerting channel. The data comes
from sentinel_data.py, so it matches the vendors in the bid stream.

Run:
    python mcp_server.py                     # http://127.0.0.1:8000/mcp (streamable HTTP)
    ngrok http 8000                          # or: cloudflared tunnel --url http://localhost:8000
Then put https://<tunnel-host>/mcp in the CREATE CONNECTION statement in sql/02_agent.sql.

Environment (all optional):
    PORT               default 8000
    MCP_API_KEY        if set, requests must send it as "Authorization: Bearer <key>" or "X-API-Key: <key>"
    SLACK_WEBHOOK_URL  if set, send_alert posts to this Slack incoming webhook
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

import sentinel_data as data

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

ALERT_LOG = Path(__file__).with_name("alerts.log")

mcp = FastMCP(
    "bidsentinel",
    instructions="Tools for investigating public-procurement bid-rigging: company registry, "
                 "bid history, past audit cases and alerting.",
    stateless_http=True,
    log_level="WARNING",
    # Requests arrive through a tunnel with the tunnel's Host header, so the default
    # localhost-only Host check would reject them. Use MCP_API_KEY to restrict access.
    transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False),
)


def _log(msg: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {msg}", file=sys.stderr, flush=True)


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
    with ALERT_LOG.open("a") as f:
        f.write(json.dumps({"at": time.strftime("%Y-%m-%dT%H:%M:%S"), "tender_id": tender_id,
                            "action": action, "risk_score": risk_score, "headline": headline}) + "\n")
    webhook = os.environ.get("SLACK_WEBHOOK_URL")
    if not webhook:
        return {"delivered": True, "channel": "console and alerts.log"}
    import requests
    try:
        r = requests.post(webhook, json={"text": text}, timeout=10)
        return {"delivered": r.ok, "channel": "slack", "status_code": r.status_code}
    except requests.RequestException as e:
        return {"delivered": False, "channel": "slack", "error": str(e)}


class ApiKeyMiddleware:
    """Optional shared-secret check, accepting either common header style."""

    def __init__(self, app, key: str) -> None:
        self.app, self.key = app, key

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = {k.decode().lower(): v.decode() for k, v in scope["headers"]}
            supplied = headers.get("x-api-key") or headers.get("authorization", "").removeprefix("Bearer ").strip()
            if supplied != self.key:
                _log(f"rejected request without a valid API key (headers: {sorted(headers)})")
                await send({"type": "http.response.start", "status": 401,
                            "headers": [(b"content-type", b"application/json")]})
                await send({"type": "http.response.body", "body": b'{"error":"invalid api key"}'})
                return
        await self.app(scope, receive, send)


def main() -> None:
    import uvicorn

    port = int(os.environ.get("PORT", "8000"))
    app = mcp.streamable_http_app()
    key = os.environ.get("MCP_API_KEY")
    if key:
        app = ApiKeyMiddleware(app, key)
    _log(f"BidSentinel MCP server on http://127.0.0.1:{port}/mcp "
         f"({'API key required' if key else 'no API key: anyone with the tunnel URL can call it'})")
    uvicorn.run(app, host="127.0.0.1", port=port, log_level="warning")


if __name__ == "__main__":
    main()
