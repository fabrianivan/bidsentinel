# BidSentinel

A live watchdog for public tenders, built on Confluent Cloud. BidSentinel watches every bid
on every open tender. Flink SQL rules flag tenders that look rigged, and a Streaming Agent
investigates each flag with MCP tools. When the evidence is strong, it recommends freezing
the award and alerts the audit team, before the contract is signed.

```
bid_generator.py ──► tenders, bids                         (Kafka, Avro + Schema Registry)
                         │
             sql/01_rules.sql  per-tender window stats + red-flag rules
                         ▼
                    risk_signals
                         │
             sql/02_agent.sql  AI_RUN_AGENT('bid_investigator')
                         │        └── MCP tools (mcp_server.py): company registry,
                         ▼            bid history, past audit cases, send_alert
                       cases  ──► case_board view, Slack / console alert
```

All agencies, companies and people in the data are fictional.

## Files

| File | What it does |
|---|---|
| `bid_generator.py` | Simulates an e-procurement platform. Runs tender rounds (60 s by default) with honest bids. Type `c` to inject a bid-rigging ring and `o` to inject a legitimate but very low bid. |
| `sentinel_data.py` | The synthetic world: vendors, directors, 100 past tenders (including the ring's bid rotation) and past audit cases. Shared by the generator and the MCP server. |
| `mcp_server.py` | MCP server (streamable HTTP) exposing the tools the agent calls. |
| `sql/01_rules.sql` | Flink: per-tender statistics per round, then the red-flag rules into `risk_signals`. |
| `sql/02_agent.sql` | Flink: MCP connection, tool, agent, `cases` table and `case_board` view. |
| `sql/03_stretch.sql` | Optional: a reflection agent (investigator plus evidence critic) and learned price anomalies. |

## Red flags

| Flag | Rule (per tender, per round) |
|---|---|
| `SHARED_DIRECTOR` | fewer distinct directors than bidders |
| `SHARED_IP` | fewer distinct submitter IPs than bidders |
| `ESTIMATE_HUGGING` | 3+ bidders and every bid ≥ 97% of the owner estimate |
| `LATE_BURST` | more than half of the bids in the final 15 s |
| `NEW_VENDOR` | a bidder registered less than 30 days ago |
| `ABNORMALLY_LOW_BID` | a bid under 60% of the owner estimate |

Normal traffic raises none of these. The cartel scenario raises the first five. The outlier
scenario raises only `ABNORMALLY_LOW_BID`, and the agent should clear it (CLARIFY or PROCEED)
because the bidder is a manufacturer with a clean record.

## Run it

### 1. Install

```bash
python3 -m venv .venv && source .venv/bin/activate
```

```bash
pip install -r requirements.txt
```

### 2. Configure

Copy `.env.example` to `.env` and fill in the Kafka cluster and Schema Registry endpoints
and API keys. Reuse the environment from the workshop.

### 3. Start the bid stream (and keep it running)

```bash
python bid_generator.py
```

This creates the `tenders` and `bids` topics with **1 partition** each and registers their
Avro schemas, so Flink sees them as tables. Keep it running: the steady normal traffic
moves the watermark forward, which is what closes each round's window.

To look at the events without Kafka:

```bash
python bid_generator.py --dry-run --inject cartel --duration 90
```

### 4. Rules

In a Flink SQL workspace, run the statements in `sql/01_rules.sql` one by one. Type `c` in the
generator; a row should appear in `risk_signals` within about a minute.

### 5. Tools

```bash
python mcp_server.py
```

In a second terminal, expose it (either works; cloudflared needs no account):

```bash
ngrok http 8000
```

```bash
cloudflared tunnel --url http://localhost:8000
```

### 6. Agent

In `sql/02_agent.sql`, set the tunnel URL (keep the `/mcp` path), set the API key to your
`MCP_API_KEY` value, and replace `llm` with your model's name. Then run the statements.
Watch `SELECT * FROM case_board;`.

## Demo script (3 minutes)

1. Show normal traffic: tenders open and close, bids flow, `risk_signals` stays empty.
2. Type `c`. Three road contractors bid 97.6–99.2% of the estimate in the last 15 seconds.
3. The round closes and `risk_signals` gets a row with 5 flags.
4. Show the agent's trail: `SELECT iteration, type, data FROM agent_log WHERE request_id = '<tender_id>';`
   - The registry shows Summit Infra was registered 12 days ago, at the same address as Apex Roadworks.
   - Its director previously ran Greyline Contracting, debarred in 2025 for bid-rigging.
   - The bid history shows Apex and Meridian bid together on all of their 10 past tenders and took turns winning.
5. The alert appears in Slack or the MCP server console: FREEZE_AWARD.
6. Type `o`. The low medical-supplies bid is flagged, but the agent clears it: the bidder is
   the manufacturer, and past case AC-2025-007 shows the same pattern with no wrongdoing.
   The rules are cheap and noisy; the agent decides which flags matter.

## Troubleshooting

- **No tables in Flink:** the generator must produce at least once, and Flink must use the same environment and cluster.
- **`risk_signals` stays empty after `c`:** the window closes only when a later bid arrives, so keep the generator running. Check that `bids` has 1 partition. `--round-seconds` must match the `TUMBLE` interval.
- **Agent `status` is FAILED:** check the MCP server console for incoming calls. A `rejected request` line means the API key doesn't match. Test the tunnel URL from your laptop first.
- **`action` is empty in `case_board`:** the model didn't return JSON. Look at the raw `response` in `cases`, then tighten the prompt.
