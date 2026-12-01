# BidSentinel: technical reference

> The judge-friendly overview is the [README](../README.md). This page is the full technical write-up.


**A real-time watchdog for public procurement, built on Confluent Cloud.**
BidSentinel watches every bid on every open tender. Flink SQL rules flag tenders that look
rigged, and a Streaming Agent investigates each flag by calling tools over MCP. When the
evidence is strong, it recommends freezing the award and alerts the audit team before the
contract is signed. Auditors confirm or dismiss each finding on a live dashboard, and their
rulings flow back through Kafka into the agent's next investigation.

BidSentinel keeps each vendor's live risk in a **Streamhouse** table, served as a Confluent
**Lightning Table**. The agent queries it through the Real-Time Context Engine and the dashboard
through the SQL API. Tenders can come from **real public RUP packages announced on SIRUP**
(Indonesia's national procurement-plan system).

Everything (environment, Kafka, Schema Registry, Flink, identities, keys, topics, schemas, the
Lightning Table and every Flink statement) is provisioned with **Terraform**.

| Hackathon requirement | Where BidSentinel meets it |
|---|---|
| Confluent Intelligence: **Streaming Agents** | `CREATE AGENT bid_investigator` + `AI_RUN_AGENT` over every risk signal, with tools over MCP |
| Confluent Intelligence: **Managed Model Inference** | `CREATE MODEL … 'provider' = 'confluent'` (Claude Sonnet 4.6, no LLM keys) |
| Streamhouse: **Lightning Tables** | `vendor_risk_state` (upsert, primary key `vendor_id`) served by `confluent_rtce_topic`, queried by the agent over the Real-Time Context Engine (`getMetadata`, `queryData`) and by the dashboard over the SQL API |
| A critical business problem | Bid-rigging in public procurement, caught before the award, on real public SIRUP tenders |

> All agencies, companies and people in the data are fictional.

---

## Contents

1. [Why](#1-why)
2. [How it works: detect, investigate, act, learn](#2-how-it-works-detect-investigate-act-learn)
3. [Results on Confluent Cloud](#3-results-on-confluent-cloud)
4. [Architecture](#4-architecture)
5. [Data model](#5-data-model)
6. [Stream processing with Flink SQL](#6-stream-processing-with-flink-sql)
7. [The agent](#7-the-agent)
8. [Human in the loop](#8-human-in-the-loop) · [Streamhouse: the Lightning Table](#8a-streamhouse-the-lightning-table) · [Real public SIRUP tenders](#8b-real-public-sirup-tenders)
9. [Dashboard](#9-dashboard) · [Serverless on Vercel](#9a-serverless-on-vercel)
10. [Infrastructure as code (Terraform)](#10-infrastructure-as-code-terraform)
11. [Quick start with Terraform](#11-quick-start-with-terraform)
12. [Alternative: an existing environment, without Terraform](#12-alternative-an-existing-environment-without-terraform)
13. [Demo script](#13-demo-script)
14. [Testing and CI](#14-testing-and-ci)
15. [Configuration reference](#15-configuration-reference)
16. [Security](#16-security)
17. [Cost](#17-cost)
18. [Troubleshooting](#18-troubleshooting)
19. [Verification status, limitations and roadmap](#19-verification-status-limitations-and-roadmap)
20. [Repository layout](#20-repository-layout)

---

## 1. Why

Bid-rigging (bidders secretly agreeing who wins and at what price) is usually found by
auditors months after the money is spent. By then the contract is signed and the money
is hard to recover. The tell-tale signs are visible *while the tender is open*:

- bidders who share a director, an address or a network,
- bids that all sit just under the owner's estimate,
- a burst of bids in the final seconds,
- a "cover bidder" registered days before the deadline.

BidSentinel checks those signals continuously and puts an evidence-backed case in front
of a human **before the award**.

## 2. How it works: detect, investigate, act, learn

| Step | Where | What happens |
|---|---|---|
| **Detect** | Flink SQL | Per-tender statistics are computed for each bidding round and six red-flag rules applied. Only tenders that raise a flag become a `risk_signal`. The rules are cheap and deliberately noisy. |
| **Investigate** | Streaming Agent (managed Claude) | For each signal, the agent queries the company registry, finds hidden links between vendors, reads their bid history, looks up similar past audit cases, and checks how auditors ruled on these vendors before. |
| **Act** | Agent → MCP `send_alert` | It decides `PROCEED`, `CLARIFY` or `FREEZE_AWARD` with a risk score, a headline and cited evidence. A freeze triggers an alert in Slack or the console. |
| **Learn** | Dashboard → Kafka → MCP | An auditor confirms or dismisses the finding. The ruling goes to `auditor_decisions`, the MCP server reads it, and the agent sees it via `get_auditor_rulings` next time those vendors appear. |

## 3. Results on Confluent Cloud

Deployed from scratch with `terraform apply` into a fresh environment on Confluent Cloud
(AWS `us-east-2`, Basic cluster), with Claude Sonnet 4.6 through Managed Model Inference, then
driven from the dashboard:

| Scenario | Rules flagged | Agent decided | Auditor |
|---|---|---|---|
| **Cartel**: 3 linked road contractors bid 97.6–99.2% of the estimate in the last 15 s | `SHARED_DIRECTOR, SHARED_IP, ESTIMATE_HUGGING, LATE_BURST, NEW_VENDOR` | **FREEZE_AWARD**, risk 0.97, alert sent (15 tool calls) | Confirmed |
| **Outlier**: an honest manufacturer bids 52% of the estimate | `ABNORMALLY_LOW_BID` | **CLARIFY**, risk 0.15, no alert (17 tool calls) | Dismissed after a price breakdown |
| **Outlier again**, after the auditor's dismissal | `ABNORMALLY_LOW_BID` | **CLARIFY**, risk **0.12**; cites the dismissal: *"This directly lowers risk."* | n/a |
| **Cartel, after the Lightning Table went live** | all 5 collusion flags | **FREEZE_AWARD**, risk 0.99. Called `getMetadata`/`queryData` on `vendor_risk_state` and cited *"All three vendors carry watch_status=CONFIRMED_RISK… Zero dismissals"* | n/a |
| Normal traffic | none | not invoked | n/a |

For the cartel, the agent called `get_vendor_profile`, `find_related_vendors` and
`get_bid_history` for all three vendors, then `search_past_cases` (twice) and
`get_auditor_rulings`, and finally `send_alert`. Its headline was:

> All three bidders are linked by a shared director, shared address, shared IP, and ties to a
> debarred cartel firm; bid histories confirm classic rotation — freeze award immediately.

**Timing:** each scenario landed in a round that closed about 45 s after injection. The risk
signal appeared about 50 s after the round closed (the window closes on the next round's first
bid, then two Flink hops). The investigation took about 70 s (15–17 tool calls). So expect
roughly two minutes from the bids closing to the verdict. Auditor decisions reached the MCP
server within seconds.

The first prototype (before Terraform) produced the same verdicts (0.98 / 0.15) on a Standard
cluster. Section 19 lists exactly what has and hasn't been verified.

## 4. Architecture

```mermaid
flowchart LR
  subgraph laptop["Your machine"]
    GEN["bid_generator.py<br/>e-procurement simulator"]
    MCP["mcp_server.py<br/>registry · bid history · cases<br/>auditor rulings · alerts"]
    DASH["dashboard/app.py<br/>live board + auditor decisions"]
  end

  subgraph cc["Confluent Cloud (Terraform)"]
    T[("tenders")]
    B[("bids")]
    subgraph flink["Flink SQL (compute pool)"]
      S10["10 tender_round_stats<br/>tumbling window per round"]
      S20["20 risk_signals<br/>red-flag rules + join"]
      S80["80 AI_RUN_AGENT<br/>bid_investigator"]
    end
    RS[("risk_signals")]
    C[("cases")]
    AL[("agent_log")]
    AD[("auditor_decisions")]
    S86["86 vendor_risk_state<br/>upsert · PK vendor_id"]
    LT[["Lightning Table<br/>vendor_risk_state"]]
    RTCE["Real-Time Context Engine<br/>(managed MCP)"]
    LLM["Managed model<br/>Claude Sonnet 4.6"]
  end

  GEN -- Avro --> T & B
  B --> S10 --> S20
  T --> S20
  S20 --> RS --> S80
  S80 <-->|"reasoning"| LLM
  S80 <-->|"MCP tool calls<br/>(HTTPS tunnel, bearer token)"| MCP
  S80 --> C
  S80 --> AL
  C & AD & B --> S86 --> LT
  S80 <-->|"queryData"| RTCE --> LT
  LT -->|"SQL API"| DASH
  T & B & RS & C --> DASH
  DASH -- "CONFIRMED / DISMISSED" --> AD
  AD --> MCP
  DASH -. "inject scenario" .-> GEN
```

| Component | Tech | Responsibility |
|---|---|---|
| `bid_generator.py` | Python, `confluent-kafka`, Avro | Simulates tender rounds aligned to the wall clock, with honest bids. Injects scenarios on demand (keyboard, a pipe, or `POST /inject/<scenario>` on its control port). |
| Flink statements | Confluent Cloud Flink SQL | Window statistics, rules, the agent job, the case board view. |
| `bid_investigator` | Streaming Agent (`CREATE AGENT`) | Investigates each signal with up to 14 tool-calling iterations. |
| `mcp_server.py` | MCP streamable HTTP (`mcp` 1.x) | The external systems an investigator uses. Bearer-token protected. Reads auditor rulings from Kafka. |
| `dashboard/app.py` | Starlette, server-sent events | Live KPIs, case cards, bid ticker. Publishes auditor decisions. Proxies scenario injection. |
| `terraform/` | Confluent provider 2.96 | The entire cloud side, as code. |
| `tools/flink.py` | Flink REST API | Runs the same SQL without Terraform, reads results, rotates the MCP endpoint. |

### One cartel case, end to end

```mermaid
sequenceDiagram
  autonumber
  participant G as Generator
  participant K as Kafka
  participant F as Flink rules
  participant A as Agent (Claude)
  participant M as MCP server
  participant D as Dashboard
  participant H as Auditor

  G->>K: road tender T-4 opens
  G->>K: 3 bids at 97.6 / 98.6 / 99.2 % in the last 15 s
  G->>K: next round's first bid (moves the watermark past the window end)
  K->>F: window for the round closes
  F->>K: risk_signal T-4 · 5 flags
  K->>A: AI_RUN_AGENT(signal_summary)
  A->>M: get_vendor_profile ×3, find_related_vendors ×3
  M-->>A: shared address, shared IP, director's debarred former company
  A->>M: get_bid_history, search_past_cases, get_auditor_rulings
  M-->>A: 10/10 co-bids with rotating winners · case AC-2024-031
  A->>M: send_alert(FREEZE_AWARD, 0.98)
  A->>K: cases row (JSON finding)
  K->>D: case card appears
  H->>D: Confirm
  D->>K: auditor_decisions
  K->>M: ruling stored, available to the next investigation
```

## 5. Data model

### Topics

| Topic | Written by | Read by | Format | Partitions | Retention |
|---|---|---|---|---|---|
| `tenders` | generator | Flink (rules join), dashboard | Avro, `schemas/tender.avsc` | 1 | 7 days |
| `bids` | generator | Flink (window), dashboard | Avro, `schemas/bid.avsc` | 1 | 7 days |
| `tender_round_stats` | Flink `10` | Flink `20` | Avro (Flink-registered) | default | default |
| `risk_signals` | Flink `20` | Flink `80`, dashboard | Avro (Flink-registered) | default | default |
| `cases` | Flink `80` | dashboard, `case_board` view | Avro (Flink-registered) | default | default |
| `agent_log` | Agent runtime | you (debugging, demo) | Avro, schema fixed by Confluent | default | default |
| `auditor_decisions` | dashboard | MCP server, dashboard | Avro, `schemas/auditor_decision.avsc` | 1 | forever (audit trail) |

**Why one partition for the inputs?** Flink's watermark is the minimum across a source's
partitions. With several partitions and low traffic, idle partitions would hold the watermark
back until Confluent's idleness timeout (5 minutes), so a round's window would close minutes
late.

### Schemas

The three `.avsc` files in `schemas/` are the single source of truth. Terraform registers
them (`confluent_schema`), the generator serializes with them, and Flink infers the
`tenders` and `bids` tables from them.

`bid` carries a snapshot of the bidder's registry data (`director_id`, `submitter_ip`,
`vendor_age_days`), as an e-procurement platform would record at submission time. The
rules can then run on the bid stream alone, without joining a slowly changing vendors table,
which can stall event-time joins. The full registry stays outside Kafka, in the MCP server,
where the agent has to dig for the deeper evidence.

## 6. Stream processing with Flink SQL

Every statement is one file in [`sql/pipeline/`](../sql/pipeline). Terraform and `tools/flink.py`
render the same files with the same `${variable}` placeholders.

| File | Statement | Kind | Runs continuously | Purpose |
|---|---|---|---|---|
| `10_tender_round_stats.sql` | `CREATE TABLE … AS` | CTAS | yes | Tumbling window = one round; per-tender counts, distinct directors/IPs, min/max bid, late bids, new vendors |
| `19_drop_risk_signals.sql` | `DROP TABLE IF EXISTS` | DDL | no | Re-run by Terraform when the rules change, so `risk_signals` is rebuilt |
| `20_risk_signals.sql` | `CREATE TABLE … AS` | CTAS | yes | Joins `tenders`, applies the rules, keeps flagged tenders, builds `signal_summary` (the agent's prompt) |
| `30_model.sql` | `CREATE MODEL` | DDL | no | Managed Claude via `provider = 'confluent'` (no LLM keys) |
| `39_drop_mcp_connection.sql` | `DROP CONNECTION IF EXISTS` | DDL | no | Part of endpoint rotation (see 10.5) |
| `40_mcp_connection.sql` | `CREATE CONNECTION` | DDL | no | `mcp_server` type, streamable HTTP, bearer token |
| `50_tool.sql` | `CREATE TOOL` | DDL | no | Allows the 6 MCP tools |
| `55_context_connection.sql` | `CREATE CONNECTION` | DDL | no | Real-Time Context Engine (managed MCP for Lightning Tables), Basic auth with a Global API key |
| `56_context_tool.sql` | `CREATE TOOL` | DDL | no | Allows `getMetadata`, `queryData` |
| `59_drop_agent.sql` | `DROP AGENT IF EXISTS` | DDL | no | Re-run by Terraform when the agent changes, so prompt and tool changes take effect |
| `60_agent.sql` | `CREATE AGENT` | DDL | no | Prompt, model, both tool sets, `max_iterations = 18` |
| `70_agent_log.sql` | `CREATE TABLE` | DDL | no | System log table for every model message and tool call |
| `75_cases_table.sql` | `CREATE TABLE` | DDL | no | Explicit sink, so the agent job can be replaced without losing data |
| `80_cases.sql` | `INSERT INTO … AI_RUN_AGENT` | DML | yes | The agent job; reads `risk_signals` from the latest offset |
| `85_vendor_risk_table.sql` | `CREATE TABLE` | DDL | no | Upsert table, primary key `vendor_id`, compacted topic: the Lightning Table's source |
| `86_vendor_risk_state.sql` | `INSERT INTO … GROUP BY vendor_id` | DML | yes | Every finding (`cases`) and ruling (`auditor_decisions`), attributed to each bidder via `bids` |
| `90_case_board.sql` | `CREATE VIEW` | DDL | no | Extracts `action`, `risk_score`, `headline` with `REGEXP_EXTRACT` (robust to markdown-wrapped JSON) |

### Red-flag rules (`20_risk_signals.sql`)

| Flag | Rule, per tender per round | Signals |
|---|---|---|
| `SHARED_DIRECTOR` | fewer distinct directors than bidders | common control |
| `SHARED_IP` | fewer distinct submitter IPs than bidders | bids prepared by one party |
| `ESTIMATE_HUGGING` | ≥ 3 bidders and every bid ≥ 97% of the owner estimate | no real competition |
| `LATE_BURST` | more than half of the bids in the final 15 s | coordination at the deadline |
| `NEW_VENDOR` | a bidder registered < 30 days ago | shell or cover bidder |
| `ABNORMALLY_LOW_BID` | a bid < 60% of the owner estimate | under-pricing risk (often benign) |

### Time and windows

- **Rounds** are aligned to the wall clock (`epoch // round_seconds`), exactly like Flink's
  tumbling windows. So one window holds one round, and a tender never spans two windows.
- **Watermarks** use Confluent's default strategy on `$rowtime` (the Kafka timestamp, set to
  the bid's submission time): 180 ms of out-of-orderness tolerance, no warm-up.
- **A window closes when a later bid arrives.** The generator's steady normal traffic is what
  moves the watermark forward, so keep it running during demos.
- The interval is written `INTERVAL '${round_seconds}' SECOND(4)`. With plain `SECOND`, the
  default precision of 2 digits makes Confluent reject rounds over 99 s.

## 7. The agent

**Model:** `anthropic.claude-sonnet-4-6` through **Managed Model Inference**. Confluent runs
it on Amazon Bedrock in the compute pool's region, so there are no LLM keys to manage. Change
`llm_model` to use another model from `SHOW MODELS;` (for example Opus 4.8 or Haiku 4.5;
GPT-5.4 on Azure; Gemini on Google Cloud).

**Tools** (served by `mcp_server.py`, allowed in `50_tool.sql`):

| Tool | Returns | Why the agent needs it |
|---|---|---|
| `get_vendor_profile(vendor_id)` | name, director, address, registration date, blacklist status, notes | facts about each bidder |
| `find_related_vendors(vendor_id)` | vendors sharing a director, address or IP; the director's former companies | hidden links the bid stream can't show |
| `get_bid_history(vendor_id)` | tenders bid/won, average bid %, most frequent co-bidders, recent tenders | bid rotation |
| `search_past_cases(query)` | closed audit cases and outcomes | precedent, including benign ones |
| `get_auditor_rulings(vendor_id)` | how auditors ruled on earlier findings about this vendor, with notes | calibration from human feedback |
| `getMetadata`, `queryData` (Real-Time Context Engine) | live rows of the `vendor_risk_state` Lightning Table | each vendor's current risk across all tenders, in one lookup |
| `send_alert(tender_id, action, risk_score, headline)` | delivery status | Slack or console alert, FREEZE_AWARD only |

**Decision policy** (`60_agent.sql`):
- `PROCEED`: no credible concern.
- `CLARIFY`: ask bidders for justification before the award. This is the default for an abnormally low bid without other evidence.
- `FREEZE_AWARD`: strong evidence of collusion or an ineligible bidder. Only this action calls `send_alert`, exactly once.

The agent may cite only facts returned by tools or stated in the signal.

**Output contract:** one JSON object.

```json
{"tender_id": "T35293-4", "action": "FREEZE_AWARD", "risk_score": 0.98,
 "headline": "All three bidders are covertly linked …",
 "evidence": ["V-903 registered 12 days ago at the same address as V-901", "…"],
 "tools_used": ["get_vendor_profile", "find_related_vendors", "…"]}
```

**Observability:** every model message and tool call goes to `agent_log`
(`SELECT iteration, type, data FROM agent_log WHERE request_id = '<tender_id>'`), and the MCP
server prints each tool call as it happens.

**Optional stretch** ([`sql/stretch/reflection_and_anomalies.sql`](../sql/stretch/reflection_and_anomalies.sql)):
- a **reflection agent**, where an evidence critic must approve every finding before it is emitted;
- **learned price outliers** per category with `ML_DETECT_ANOMALIES_ROBUST`.

## 8. Human in the loop

1. The dashboard shows each finding with **Confirm** and **Dismiss**, plus an optional note.
2. The decision is published as an Avro record to `auditor_decisions`. The record holds the tender, the agent's action and score, the flags, the vendor IDs, the note and a timestamp. It's an append-only audit trail with infinite retention.
3. `mcp_server.py` consumes the topic in a background thread (`RulingStore`) and indexes rulings by vendor.
4. On the next signal involving those vendors, step 5 of the agent's prompt calls `get_auditor_rulings`. Repeated dismissals lower the risk score, with the reason stated; confirmations strengthen the case.
5. The dashboard's **Auditor agreement** KPI is the share of findings auditors confirmed, a running precision estimate for the agent.

## 8a. Streamhouse: the Lightning Table

`vendor_risk_state` is the current state of every vendor BidSentinel has seen in a finding,
one row per vendor:

| Column | Meaning |
|---|---|
| `vendor_id` (primary key), `vendor_name` | the bidder |
| `tenders_flagged` | tenders where BidSentinel raised a finding involving the vendor |
| `freeze_findings`, `clarify_findings` | findings by recommended action |
| `max_risk_score` | highest risk score so far (0–1) |
| `auditor_confirmed`, `auditor_dismissed` | human rulings on those findings |
| `last_flagged_tender` | most recent finding |
| `watch_status` | `CONFIRMED_RISK` › `SUSPECTED` › `UNDER_REVIEW` › `CLEARED_BY_AUDITOR` |

**How it's built:**
- Flink statement `86` joins `cases` and `auditor_decisions` to `bids`, so every finding and ruling is attributed to each bidder on that tender.
- It aggregates per vendor into an upsert table on a compacted topic (`85`).
- Terraform's `confluent_rtce_topic` turns that topic into a **Lightning Table**, a read-only, low-latency serving copy maintained by Confluent.

**Who reads it:**
- **The agent**, through the **Real-Time Context Engine**: Confluent's managed MCP server, connected with a Global API key owned by the least-privileged `app` service account (`55`, `56`). Step 5 of the prompt makes it call `queryData`, for example `SELECT * FROM vendor_risk_state WHERE vendor_id IN ('V-901','V-902')`.
- **The dashboard**, through the Lightning Table SQL API (`https://sql.<region>.aws.confluent.cloud/query/v1`). The vendor watchlist refreshes every 5 s and shows the query latency.

Lightning Tables are available on AWS. With `cloud` other than AWS, or `lightning_tables = false`,
the agent runs without the context tools.

## 8b. Real public SIRUP tenders

`tools/load_rup.py` reads **public RUP announcements** from SIRUP (`sirup.inaproc.id`) through the
same JSON endpoint its public *Cari Paket Penyedia* page uses. That covers package name, budget
ceiling (*pagu*), agency (*satuan kerja*, K/L/PD), procurement type, method and location.

- **What's kept:** only competitively procured packages (Tender, Tender Cepat, Seleksi), mapped to BidSentinel's five categories by keyword. For example, *jalan/jembatan* goes to road maintenance and *alat kesehatan/obat* to medical supplies.
- **Why it's public:** RUP is public information; LKPP Decision 129/2025 requires it to be announced on SIRUP.
- **What isn't used:** no login, no API key, no production database. The extract lands in `data/`, which is git-ignored.

```bash
python tools/load_rup.py --year 2026 --per-category 40
```

With `RUP_DATA=data/rup_public_2026.json` (Terraform: `rup_data_path`), the generator opens tenders
from those packages: the real title with its RUP id, the agency and the budget ceiling in IDR.

SIRUP holds plans, not bids, so **bids, vendors and the bid-rigging ring stay synthetic**. With
`BIDSENTINEL_LOCALE=id` (Terraform: `data_locale`) they become fictional Indonesian companies (PT/CV)
and people, consistently across the generator and the MCP registry.

Example tender from a live run: *PEMBANGUNAN JALAN LINTAS TENGAH PULAU LAUT (SISI SELATAN) – 2
(RUP 67932439)*, Kementerian Pekerjaan Umum, budget ceiling Rp 154,408,261,000.

## 9. Dashboard

`python dashboard/app.py` serves http://127.0.0.1:8080.

- **KPIs:** bids in the last 5 minutes, open tenders, risk signals, awards frozen, findings awaiting an auditor, auditor agreement.
- **Case board:** a card per signal. It shows a spinner while the agent investigates, then the verdict badge, risk meter, headline, collapsible evidence, the tools used, and the auditor's ruling or the decision buttons.
- **Vendor watchlist (Lightning Table):** live rows of `vendor_risk_state`, read through the Lightning Table SQL API every 5 s, with the query latency.
- **Live bids:** bids at 97% of the estimate or more, and those in the final 15 s, are highlighted; low bids are amber.
- **Simulate a cartel / Simulate a cheap but honest bid:** each publishes a command to the `sim_commands` topic, and the generator plants the scenario in the next round. The buttons are open to anyone, throttled per scenario (429 + `Retry-After`); the generator plants at most one scenario of each kind per round (a repeat waits for the next free round, up to 3 ahead) and 30 per hour.

| Endpoint | Method | Purpose |
|---|---|---|
| `/` | GET | the page |
| `/api/events` | GET | server-sent events, a full snapshot on every change (and at least every 5 s) |
| `/api/state` | GET | the same snapshot as JSON |
| `/api/decision` | POST | `{"tender_id", "decision": "CONFIRMED"\|"DISMISSED", "note"}` → Kafka |
| `/api/inject/{cartel\|outlier}` | POST | proxies to the generator's control API |

All data is HTML-escaped before rendering. The server binds to `127.0.0.1` only.

## 9a. Serverless on Vercel (in progress, not yet deployed)

The MCP tool server and the dashboard run as **one Vercel Python function**
(`api/index.py`, region `cle1` = Cleveland, next to Confluent's AWS `us-east-2`):

| Path | Serves |
|---|---|
| `/mcp` | the agent's tools: stateless MCP over streamable HTTP (JSON responses), bearer-token protected |
| `/` | the dashboard: anyone can watch and press Simulate; auditor decisions need the token |
| `/api/state` | dashboard data: tails the Kafka topics on demand and reads the Lightning Table |
| `/api/decision` | auditor decisions; requires `X-Action-Token` |
| `/api/inject/{scenario}` | the Simulate buttons; open to anyone, throttled per scenario (429 + `Retry-After`); the generator plants at most one scenario of each kind per round (a repeat waits for the next free round, up to 3 ahead) and 30 per hour |

Why it matters:

- **A stable endpoint.** The Confluent MCP connection points at the Vercel URL once. A laptop restart no longer breaks the agent, and there is no tunnel to rotate.
- **Faster investigations.** Tools answer from the same region as Confluent instead of crossing to a laptop. The new `investigate_vendors` tool returns profiles, links, bid history and rulings for every vendor in one call, so the agent needs far fewer model turns.
- **Serverless by design.** No background threads and no ASGI lifespan. The dashboard tails Kafka on each request, and the MCP server reads auditor rulings from the `auditor_decisions` Lightning Table.
- **Remote control through Kafka.** The dashboard's Simulate buttons publish to the `sim_commands` topic, and the generator, wherever it runs, consumes it.

Deploy (after `terraform apply`, which writes `.env`):

```bash
vercel login
```

```bash
python tools/deploy_vercel.py
```

The script passes only the runtime variables the function needs (`-e KEY=…`, never printed). The URL is
public, so it refuses to deploy unless `.env` sets `MCP_API_KEY` and `DASHBOARD_ACTION_TOKEN` (`terraform apply`
writes both; `--allow-unauthenticated` overrides). Then point the agent at it, in `terraform/terraform.tfvars`:

```
mcp_endpoint = "https://<your-project>.vercel.app/mcp"
```

```bash
make tf-apply
```

## 10. Infrastructure as code (Terraform)

### 10.1 What `terraform apply` creates

| Area | Resources |
|---|---|
| Environment | `confluent_environment` with the Stream Governance `ESSENTIALS` package (Schema Registry) |
| Kafka | `confluent_kafka_cluster` (`basic` or `standard`, single zone) |
| Flink | `confluent_flink_compute_pool` (`max_cfu` 10) |
| Identities | 3 × `confluent_service_account`, 6 × `confluent_role_binding`, `time_sleep` for RBAC propagation |
| Keys | Kafka, Schema Registry and Flink API keys, plus a Global API key for Lightning Table queries (`confluent_api_key`) |
| Streamhouse | `confluent_rtce_topic` serving `vendor_risk_state` as a Lightning Table |
| Data | 3 × `confluent_kafka_topic`, 3 × `confluent_schema` (from `schemas/*.avsc`) |
| Pipeline | 17 × `confluent_flink_statement` via `modules/flink_statement` (4 in stage 1, 13 in stage 2) |
| Secrets | `random_password` for the MCP bearer token |
| Local | `local_sensitive_file` → `../.env` (mode 0600), so the Python apps are configured automatically |

### 10.2 Identity and access model

| Service account | Role bindings | Used for |
|---|---|---|
| `<name>-statements-runner` | `EnvironmentAdmin` on the environment | the principal every Flink statement runs as (reads and writes topics, uses the model) |
| `<name>-flink-manager` | `FlinkAdmin` on the environment; `Assigner` on the statements-runner | owns the Flink API key; Terraform and `tools/flink.py` submit statements that run as the runner |
| `<name>-app` | `CloudClusterAdmin` on the Kafka cluster; `DeveloperRead` and `DeveloperWrite` on `subject=*` | Kafka and Schema Registry keys for the generator, dashboard and MCP server |

No human identity owns a long-lived key, and the key that submits jobs can't read data itself.

### 10.3 Staged rollout

The agent needs a public MCP endpoint, which only exists once `mcp_server.py` and a tunnel
are running. So the configuration has two stages, switched by `mcp_endpoint`:

| Stage | `mcp_endpoint` | Result |
|---|---|---|
| 1 | `""` (default) | environment, Kafka, Schema Registry, Flink pool, identities, keys, topics, schemas, `.env`, rules (`10`, `20`), model (`30`) |
| 2 | `https://<tunnel>/mcp` | + connection, tool, agent, `agent_log`, `cases` table, agent job, `case_board` view |

### 10.4 Variables

| Variable | Default | Notes |
|---|---|---|
| `confluent_cloud_api_key` / `_secret` | `null` | or `CONFLUENT_CLOUD_API_KEY` / `CONFLUENT_CLOUD_API_SECRET` |
| `name` | `bidsentinel` | prefix for everything; environment name = Flink catalog |
| `cloud` / `region` | `AWS` / `us-east-2` | needs Flink plus Managed Model Inference with your model |
| `kafka_cluster_type` | `basic` | `basic` or `standard` |
| `stream_governance_package` | `ESSENTIALS` | |
| `flink_max_cfu` | `10` | upper bound; billing follows actual use |
| `llm_model` | `anthropic.claude-sonnet-4-6` | any `system.*` model from `SHOW MODELS`, without the prefix |
| `round_seconds` | `60` | 40–3600; must equal `bid_generator.py --round-seconds` |
| `mcp_endpoint` | `""` | empty = stage 1; must be `https://…/mcp` |
| `mcp_connection_name` | `bidsentinel-mcp` | hyphens allowed, no underscores |
| `pipeline_running` | `true` | `false` stops the long-running jobs (`10`, `20`, `80`) |
| `slack_webhook_url` | `""` | optional, written to `.env` |
| `lightning_tables` | `true` | serve `vendor_risk_state` as a Lightning Table and give the agent the context tools (AWS only) |
| `data_locale` | `en` | `id` = Indonesian-style synthetic vendors (use with SIRUP tenders) |
| `rup_data_path` | `""` | e.g. `data/rup_public_2026.json` from `tools/load_rup.py` |
| `dotenv_path` | `../.env` | `""` = don't write a `.env` |

Outputs: `environment_id`, `kafka_cluster_id`, `kafka_bootstrap`, `schema_registry_url`,
`flink_compute_pool_id`, `flink_rest_endpoint`, `statements_runner_id`, `console_url`,
`agent_enabled`, `next_step`, and `mcp_api_key` (sensitive).

### 10.5 Design decisions, each one verified against Confluent Cloud

| Decision | Why |
|---|---|
| **The MCP connection is a Flink statement, not `confluent_flink_connection`** | The provider's connection resource (2.96) has no `MCP_SERVER` type, transport type or bearer token. SQL `CREATE CONNECTION` supports all three. |
| **The token is written literally in `CREATE CONNECTION`** | Confluent stores it redacted (`'token' = '******'`) in the statement text and the statement list, which we checked. The `{{sessionconfig/sql.secrets.*}}` placeholder was also tried; it isn't substituted for connections, and the MCP server received the wrong token (401). In Terraform the value comes from a sensitive `random_password`, so plans show it as `(sensitive value)`. |
| **Endpoint changes drop and recreate the connection** | `ALTER CONNECTION` can't change an endpoint ("Connection endpoint cannot be changed via ALTER CONNECTION"). Dropping and recreating under the same name keeps existing tools working, which we also checked. `39`/`40` carry `replace_trigger = mcp_endpoint`. |
| **The agent job is `INSERT INTO` an explicit table, reading from `latest-offset`** | On an endpoint change, Terraform replaces the job so it binds to the new connection. The sink table survives, and the new job doesn't re-investigate (or re-alert on) old signals. |
| **`stopped = !pipeline_running` on `10`, `20`, `80`** | Confluent supports stop and resume for CTAS and INSERT. Pausing keeps offsets and state, so resuming continues where it stopped. |
| **`SECOND(4)` in the window interval** | `INTERVAL '120' SECOND` fails on Confluent Cloud: the value exceeds the default precision. |
| **`time_sleep` after the role bindings** | Keys and topics created immediately after a role binding can fail with 403 while RBAC propagates. |
| **`ignore_statement_drift` for the connection** | We found this during the real apply. Confluent stores `CREATE CONNECTION` rewritten (token masked, options reordered), so the text Terraform reads back never matches the config, and every apply tried to re-create the connection, failing with "already exists". The module now ignores statement-text drift for that one statement; endpoint changes still force a rebuild through `replace_trigger`. After the fix, a repeat `terraform plan` reports *No changes*. |
| **Rule and agent changes rebuild what depends on them** | `rules_version` (a hash of `20`) re-runs `19` (drop `risk_signals`), then `20`, then restarts the agent job. `20` reads rounds from the latest offset. Without that, the rebuilt table replayed every historical signal, and the restarted agent re-investigated (and re-alerted on) old tenders, which we saw on the first rebuild. `agent_version` (a hash of `50`, `56`, `60`) re-runs `59` (drop agent), then `60`, then restarts the job. Both rebuilds ran on Confluent Cloud in the dependency order shown. |
| **Lightning Table description ≤ 256 characters** | Confluent rejects longer `confluent_rtce_topic` descriptions (found on the real apply). A Terraform `check` block now enforces it. |
| **Global API key owned by a service account** | Lightning Tables authenticate with a Global API key. Owned by `app`, its effective access is that account's roles: read the cluster and Schema Registry. |
| **`IF NOT EXISTS` on DDL** (including the connection) | Re-applies are idempotent and can never fail on an existing object. To change a prompt or rule, see 10.7. |

### 10.6 Operations

```bash
terraform -chdir=terraform apply -var pipeline_running=false
```

Stops the jobs and their billing. `pipeline_running=true` resumes them from where they stopped.

```bash
terraform -chdir=terraform apply -var mcp_endpoint=https://<new-tunnel>/mcp
```

Quick tunnels get a new URL on every start. This recreates the connection and the agent job.

```bash
terraform -chdir=terraform destroy
```

Deletes the whole environment, including the Flink-created tables.

### 10.7 Known limitations of the Terraform design

- **Changing `10_tender_round_stats.sql`** still needs a manual `DROP TABLE tender_round_stats;` before the apply. `20` and the agent rebuild automatically.
- **State holds secrets** (API keys, the MCP token). Use a remote backend with encryption for anything beyond a hackathon.

## 11. Quick start with Terraform

**Prerequisites:** a Confluent Cloud account, Terraform ≥ 1.6, Python ≥ 3.11, `cloudflared` (or `ngrok`).

1. **Create a Cloud API key** for Terraform (Console → *API keys* → *Cloud resource management*), then export it:

   ```bash
   export CONFLUENT_CLOUD_API_KEY=<key> CONFLUENT_CLOUD_API_SECRET=<secret>
   ```

2. **Python environment**

   ```bash
   make install
   ```

   Optional, real tenders: fetch public SIRUP packages, then set `data_locale = "id"` and `rup_data_path = "data/rup_public_2026.json"` in `terraform.tfvars`.

   ```bash
   python tools/load_rup.py
   ```

3. **Stage 1: infrastructure, rules, model and `.env`** (about 5 minutes):

   ```bash
   cp terraform/terraform.tfvars.example terraform/terraform.tfvars
   ```

   ```bash
   make tf-init tf-apply
   ```

4. **Start the bid stream.** Keep it running; it moves the watermark forward.

   ```bash
   make generator
   ```

5. **Start the tool server and expose it** (two terminals). Note the `https://….trycloudflare.com` URL.

   ```bash
   make mcp
   ```

   ```bash
   make tunnel
   ```

6. **Stage 2: the agent.** Set `mcp_endpoint = "https://<tunnel-host>/mcp"` in `terraform/terraform.tfvars`, then:

   ```bash
   make tf-apply
   ```

7. **Dashboard**

   ```bash
   make dashboard
   ```

   Open http://127.0.0.1:8080 and click **Simulate a cartel**.

8. **Pause when you're done**

   ```bash
   make tf-pause
   ```

## 12. Alternative: an existing environment, without Terraform

For a workshop environment you already have:

1. **Fill in `.env`** from `.env.example`. Create the Kafka, Schema Registry and Flink API keys with `confluent api-key create`.

2. **Start the bid stream**

   ```bash
   make generator
   ```

   It creates `tenders`/`bids` with 1 partition and registers the schemas.

3. **Run the rules and the model**

   ```bash
   python tools/flink.py pipeline --only 10,20,30
   ```

4. **Start the tool server and tunnel** (two terminals), then set `MCP_ENDPOINT` in `.env`.

   ```bash
   make mcp
   ```

   ```bash
   make tunnel
   ```

5. **Run the agent statements**

   ```bash
   python tools/flink.py pipeline --only 39,40,50,60,70,75,80,90
   ```

6. **After a tunnel restart**, update `MCP_ENDPOINT`, then:

   ```bash
   make rotate-mcp
   ```

`tools/flink.py` also does `sql`, `peek` (read a streaming query for N seconds), `list` and `stop-all`.

## 13. Demo script (3 minutes)

1. **Calm.** Open the dashboard: bids stream in, tenders open and close, and the case board is empty. Normal traffic raises no flags.
2. **Cartel.** Click *Simulate a cartel*. In the last 15 seconds of the round, three road contractors bid 97.6, 98.6 and 99.2% of the estimate. They're highlighted red in the bid ticker.
3. **Detect.** The round closes and a card appears with 5 flags and *Agent investigating…*.
4. **Investigate.** Show the MCP server console as the calls arrive: the registry shows Summit Infra was registered 12 days ago at the same address as Apex Roadworks; its director previously ran Greyline Contracting, debarred for bid-rigging in 2025; Apex and Meridian bid together on all 10 of their past tenders and took turns winning.
5. **Act.** **FREEZE_AWARD**, risk 0.98, with cited evidence; the alert fires.
6. **Precision.** Click *Simulate a cheap but honest bid*. A 52% bid is flagged, but the agent only asks for a price breakdown (CLARIFY): the bidder is the manufacturer, and case AC-2025-007 shows the same pattern with no wrongdoing.
7. **Learn.** Confirm the cartel and dismiss the outlier with a note. The rulings go to Kafka and the MCP server logs them, so the next investigation of these vendors takes them into account. Auditor agreement updates.

**Closing line:** "Audits find this months after the money is spent. BidSentinel flagged it about two
minutes after the bids closed, before the award."

## 14. Testing and CI

```bash
make test
```

This runs 26 tests, offline, in under a second:

| File | Covers |
|---|---|
| `tests/test_data.py` | only the ring shares IPs, directors or addresses; every category has enough vendors; the ring's story is discoverable through the registry; the benign outlier has a clean record |
| `tests/test_rules.py` | a Python reference implementation of the Flink rules (`tests/rules.py`) over generator output: 500 normal tenders raise nothing; the cartel raises exactly the 5 collusion flags; the outlier raises only `ABNORMALLY_LOW_BID`; every bid lands in its tender's window |
| `tests/test_sql.py` | each pipeline file renders to one statement with no leftover placeholders; templates use only variables Terraform provides; tokens are masked; the SQL splitter handles strings and comments; the agent's allowed tools match the server's tools exactly; schemas parse and match the generator |
| `tests/test_mcp.py` | registry tools, the auditor-ruling feedback per vendor, the bearer and `X-API-Key` middleware |
| `tests/test_dashboard.py` | finding parsing (plain, markdown-wrapped, garbage), board state transitions and KPIs, the decision API (validation, 404, publish), the inject proxy |

CI (`.github/workflows/ci.yml`) runs the tests, a dry-run of the generator with a cartel,
and `terraform fmt -check`, `init -backend=false` and `validate`.

## 15. Configuration reference

All Python processes read `.env` from the repository root. Terraform writes it; see
`.env.example` for the manual path.

| Variable | Used by | Meaning |
|---|---|---|
| `BOOTSTRAP_SERVERS`, `KAFKA_API_KEY`, `KAFKA_API_SECRET` | generator, dashboard, MCP | Kafka cluster |
| `SCHEMA_REGISTRY_URL`, `SCHEMA_REGISTRY_API_KEY`, `SCHEMA_REGISTRY_API_SECRET` | generator, dashboard, MCP | Schema Registry |
| `PORT` | MCP | tool server port (8000) |
| `MCP_API_KEY` | MCP, `tools/flink.py` | bearer token the Flink connection must send |
| `MCP_ENDPOINT`, `MCP_CONNECTION` | `tools/flink.py` | public URL (`…/mcp`) and connection name |
| `SLACK_WEBHOOK_URL` | MCP | optional alert channel |
| `FEEDBACK_LOOP` | MCP | `off` = don't read `auditor_decisions` |
| `FLINK_REST`, `FLINK_API_KEY`, `FLINK_API_SECRET` | `tools/flink.py` | Flink REST API |
| `FLINK_PRINCIPAL` | `tools/flink.py` | service account statements run as |
| `ORG_ID`, `ENV_ID`, `COMPUTE_POOL`, `FLINK_CATALOG`, `FLINK_DATABASE` | `tools/flink.py` | where statements run |
| `ROUND_SECONDS`, `LLM_MODEL` | `tools/flink.py` | template variables |
| `CONTEXT_MCP_ENDPOINT`, `CONTEXT_CONNECTION`, `CONTEXT_API_KEY`, `CONTEXT_API_SECRET` | `tools/flink.py`, dashboard | Real-Time Context Engine endpoint and Global API key |
| `LIGHTNING_SQL_ENDPOINT`, `KAFKA_CLUSTER_ID` | dashboard | Lightning Table SQL API |
| `BIDSENTINEL_LOCALE` | generator, MCP server | `en` or `id` synthetic vendor world (must match) |
| `RUP_DATA` | generator | public SIRUP packages to use as tenders |
| `GENERATOR_CONTROL_PORT`, `DASHBOARD_PORT` | generator, dashboard | local ports (8090, 8080) |

## 16. Security

- **MCP endpoint:** requires `Authorization: Bearer <MCP_API_KEY>` or `X-API-Key`; without it the server returns 401. The tunnel is public, so never run the server without a key. Host-header rebinding protection is disabled on purpose (tunnels rewrite `Host`), and the shared secret is the control.
- **Secrets:**
  - `.env` is mode 0600 and git-ignored.
  - Terraform state contains API keys and the token; keep it local or in an encrypted backend.
  - Connection tokens are redacted by Confluent in statement text.
- **Least privilege:** see 10.2. For production, narrow `CloudClusterAdmin` to `DeveloperRead`/`DeveloperWrite` on specific topics and consumer-group prefixes.
- **Local services** (dashboard, generator control API) bind to `127.0.0.1` only.
- **The agent can't take irreversible action.** It recommends; freezing an award stays a human decision, recorded in `auditor_decisions`.

## 17. Cost

| Item | Driver | Control |
|---|---|---|
| Flink | CFUs while statements `10`, `20`, `80` run | `make tf-pause` / `tf-resume`; `flink_max_cfu` |
| Model calls | one agent run (several model turns) per risk signal | normal traffic raises no signals; calls happen only on injected scenarios |
| Kafka | `basic` cluster, low throughput | `kafka_cluster_type` |
| Schema Registry | `ESSENTIALS` package | |

Pause the pipeline between demos, and run `make tf-destroy` when the hackathon is over.

## 18. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `tenders`/`bids` don't appear as Flink tables | The generator hasn't produced yet, or Flink points at another environment or cluster (`FLINK_CATALOG`/`FLINK_DATABASE`). |
| `risk_signals` stays empty after a scenario | The window closes only when a later bid arrives: keep the generator running. Check the topics have 1 partition and `round_seconds` matches `--round-seconds`. |
| `Failed to initialize MCP client … 401` | The connection's token doesn't match `MCP_API_KEY`. Recreate it (`make rotate-mcp` / re-apply). |
| `… 404/502` or timeouts from the MCP client | The tunnel URL changed or is down. Restart `make tunnel`, then rotate the endpoint. |
| Agent job `bidsentinel-80-cases` is **FAILED** (`Failed to initialize MCP client … 502`) | The MCP server or tunnel was down while the agent was calling a tool, and one failed run stops the whole job. Fix the server or tunnel, then `make tf-apply` (or `tf-resume`): Terraform resumes the job from its checkpoint, so pending signals are still investigated. During a demo, don't restart `mcp_server.py` while a case is being investigated. |
| `cloudflared … status 429` | Cloudflare's free quick tunnels are rate-limited; retry after a few seconds. |
| Terraform 403 right after the role bindings | RBAC still propagating: run `terraform apply` again. |
| CTAS fails with "table already exists" | See 10.7. |
| `action` empty in `case_board` | The model didn't return JSON. Inspect `cases.response` and tighten the prompt. |
| Simulate buttons disabled | The dashboard cannot see the `sim_commands` topic: run `terraform apply` (it creates the topic), and keep `make generator` running to plant the scenarios. |

## 19. Verification status, limitations and roadmap

**Verified on Confluent Cloud:**
- `terraform apply` into a fresh environment: stage 1 created 30 resources and stage 2 added 17, all statements running as the statements-runner account;
- the generator, dashboard and MCP server working with the Terraform-generated keys and `.env`;
- the full loop (detect → investigate → act → learn) with the results in section 3;
- `pipeline_running=false` then `true` then `false`: all three jobs went STOPPED → RUNNING → STOPPED;
- changing `mcp_endpoint` through Terraform (new tunnel): drop + recreate of the connection and agent-job replacement, with tool calls arriving through the new tunnel;
- the Lightning Table: created by Terraform, queried by the dashboard through the SQL API, and by the agent through the Real-Time Context Engine (`getMetadata`/`queryData` in its tool trail);
- the rule rebuild (`19` → `20` → agent job) and the agent rebuild (`59` → `60` → agent job);
- tenders from public SIRUP RUP packages (IDR) with Indonesian-style vendors;
- a repeat `terraform plan` reports *No changes*;
- token redaction, and connection drop/recreate under a live tool (checked by hand);
- the `SECOND(4)` interval and the `latest-offset` hint;
- recovery of the agent job after an MCP outage: it FAILED during a server restart, and one `terraform apply` resumed it from its checkpoint.

**Verified locally:**
- 26 unit tests;
- CI on GitHub (tests, generator smoke run, `terraform fmt`/`validate`).

**Not yet verified:**
- the reflection agent and anomaly detection in `sql/stretch/`.

**Limitations:**
- The registry, bid history and past cases are synthetic and live in the MCP server.
- In production they'd be real APIs, or Kafka topics served through Confluent's Real-Time Context Engine.
- One partition caps input throughput, which is fine for a procurement portal and not for click streams.

**Roadmap:**
- serve the company registry as Lightning Tables too, replacing the self-hosted MCP lookups;
- Tableflow to Iceberg for the case archive;
- per-agency rule thresholds learned from auditor agreement;
- an A2A hand-off to a remediation agent that drafts the clarification letter.

## 20. Repository layout

```
bidsentinel/
├── bid_generator.py            simulator → Kafka (Avro); scenarios; control API
├── sentinel_data.py            the synthetic world (vendors, history, cases)
├── mcp_server.py               MCP tools + auditor-ruling consumer + bearer auth
├── kafka_config.py             shared Kafka / Schema Registry config
├── dashboard/
│   ├── app.py                  Starlette + SSE + decision/inject APIs
│   └── index.html              the board (no build step)
├── schemas/                    tender.avsc · bid.avsc · auditor_decision.avsc
├── sql/
│   ├── pipeline/               10 … 90, one statement per file (Terraform + tools/flink.py)
│   └── stretch/                reflection agent, anomaly detection
├── terraform/
│   ├── versions.tf  variables.tf  main.tf  iam.tf  kafka.tf  flink.tf  dotenv.tf  outputs.tf
│   ├── modules/flink_statement/   stop/resume, replace trigger, redacted-statement drift
│   └── terraform.tfvars.example
├── tools/flink.py              Flink REST runner (pipeline, peek, rotate-mcp, …)
├── tools/load_rup.py           public SIRUP RUP packages → data/rup_public_<year>.json
├── tests/                      26 offline tests
├── .github/workflows/ci.yml    tests + Terraform checks
├── Makefile                    make help
├── requirements.txt  requirements-dev.txt  .env.example
```
