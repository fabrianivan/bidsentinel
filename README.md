# BidSentinel

[![ci](https://github.com/fabrianivan/bidsentinel/actions/workflows/ci.yml/badge.svg)](https://github.com/fabrianivan/bidsentinel/actions/workflows/ci.yml)

**An AI watchdog that catches bid-rigging in government tenders *before* the contract is signed, built on Confluent Intelligence.**

**Live:**
- **Dashboard:** https://bidsentinel-zeta.vercel.app. Anyone can watch it and press **Simulate** to plant a cartel or an honest low bid in the next round. Recording auditor decisions needs an action token.
- **Agent tools:** the Streaming Agent's MCP endpoint runs on Vercel at `/mcp`, next to Confluent in AWS us-east-2. It's protected with a bearer token.

---

## The problem

Governments spend huge sums through public tenders. Bid-rigging, where "competing" companies secretly agree who wins and at what price, is usually discovered by auditors **months after** the money is spent, when it's hard to recover.

The warning signs are visible **while the tender is still open**: bidders sharing a director, address or IP address, prices clustered just under the budget ceiling, last-second bid bursts, brand-new shell companies.

## What BidSentinel does

| Step | What happens |
|---|---|
| **1. Detect** | Flink SQL watches every bid. When a tender closes, six red-flag rules check it within seconds. |
| **2. Investigate** | A **Streaming Agent** (Claude, run by Confluent) investigates each flagged tender. It looks up the company registry, hidden links between bidders, past bidding patterns and similar audit cases, and reads each vendor's live risk record from a **Lightning Table**. |
| **3. Act** | It decides **PROCEED**, **CLARIFY** (ask for a price breakdown) or **FREEZE_AWARD**, with a risk score and cited evidence. A freeze alerts the audit team. |
| **4. Learn** | An auditor confirms or dismisses each finding on the dashboard. The ruling flows back through Kafka, and the agent uses it on the next case. |

The rules are cheap and noisy. The agent separates real collusion from innocent anomalies.

## Built on Confluent Intelligence

| Hackathon requirement | How BidSentinel uses it |
|---|---|
| **Streaming Agents** | `CREATE AGENT bid_investigator` runs on every risk signal with `AI_RUN_AGENT`, calling tools over MCP |
| **Lightning Tables (Streamhouse)** | `vendor_risk_state`, one live row per vendor, is served as a Lightning Table. The agent queries it through the Real-Time Context Engine; the dashboard queries it through the SQL API. |
| **Managed models** | Claude Sonnet 4.6 through `provider = 'confluent'`, so no LLM keys are needed |
| **Flink SQL on Kafka** | Windowed per-tender statistics, red-flag rules, the agent job and the vendor risk state |
| **Real data** | Tenders are **real public 2026 procurement plans (RUP) from SIRUP**, Indonesia's national procurement-planning system |
| **Infrastructure as code** | One `terraform apply` builds the whole Confluent stack: environment, Kafka, Schema Registry, Flink, service accounts, topics, Lightning Tables and every Flink statement |

## It works: results on Confluent Cloud

Runs on real public SIRUP tenders (the bidders are simulated):

| Real tender (public RUP) | What the rules saw | Agent's decision |
|---|---|---|
| *Pelebaran Penambahan Lajur Jalan Ruas Sp. Korpri – Purwotani*, Dinas Bina Marga, Prov. Lampung (RUP 64092333) | 3 bidders at 97.6–99.2% of the ceiling, last-second bids, shared director and IP, a 12-day-old company | **FREEZE_AWARD**, risk **0.99**: *"All three bidders are under common control via shared director and address; V-903's director previously ran a blacklisted cartel firm."* |
| *Penyediaan BMHP HIV/AIDS 2026*, Kementerian Kesehatan (RUP 67168281), ceiling Rp 24.0 billion | One bid at 52% of the ceiling | **CLARIFY**, risk **0.12**: the bidder is a manufacturer selling direct, and auditors cleared a similar bid before. It asks for a price breakdown instead of raising an alarm. |

**It's fast.** In the latest run, with the agent's tools on Vercel:
- The risk signal was ready **4 seconds** after the bidding round closed.
- The verdicts arrived **23–32 seconds** after the bids closed, on *Preservasi Jalan Ruas Brabasan – Wiralaga*, Prov. Lampung (RUP 63839111): **FREEZE_AWARD 0.99**.
- The agent needed **4 tool calls**: one `investigate_vendors` call for all bidders, past cases, the Lightning Table lookup, and the alert.

**It learns from auditors:**
- After an auditor *dismissed* the low-bid finding, the next similar case dropped from 0.15 to **0.12**. The agent cited the dismissal as evidence.
- After an auditor *confirmed* a cartel, the next cartel case rose from 0.97 to **0.99**.

In both SIRUP cases above, the agent's tool trail shows it querying the **`vendor_risk_state` Lightning Table** before deciding.

## How it fits together

```mermaid
flowchart LR
  SIRUP["Public SIRUP tenders"] --> GEN["Bid simulator"]
  GEN -->|tenders, bids| K[("Kafka")]
  K --> RULES["Flink SQL<br/>red-flag rules"]
  RULES -->|risk signals| AGENT["Streaming Agent<br/>(Claude, managed)"]
  AGENT <-->|MCP tools| TOOLS["Registry, bid history,<br/>past audit cases<br/>(Vercel)"]
  AGENT <-->|"Real-Time Context Engine"| LT[["Lightning Table<br/>vendor_risk_state"]]
  AGENT -->|verdicts| K
  K --> DASH["Live dashboard<br/>(Vercel)"]
  DASH -->|auditor rulings| K
  K --> LT
```

## Run it

You need a Confluent Cloud account, Terraform, Python 3.11+ and the Vercel CLI. For a laptop-only setup, `cloudflared` works instead of Vercel.

1. **Install and fetch real tenders**

   ```bash
   make install
   ```

   ```bash
   make rup
   ```

2. **Build the Confluent stack.** Export a Cloud API key (`CONFLUENT_CLOUD_API_KEY` / `CONFLUENT_CLOUD_API_SECRET`). Copy `terraform/terraform.tfvars.example` to `terraform/terraform.tfvars`, and uncomment `data_locale = "id"` and `rup_data_path` so the simulator uses the real tenders. Then:

   ```bash
   make tf-init tf-apply
   ```

3. **Deploy the agent's tools and the dashboard to Vercel.** This deploys one Python function in region `cle1`. The script passes the runtime settings from `.env` without printing them.

   ```bash
   vercel login
   ```

   ```bash
   python tools/deploy_vercel.py
   ```

4. **Connect the agent.** Put the Vercel URL in `terraform.tfvars` as `mcp_endpoint = "https://<project>.vercel.app/mcp"`, then:

   ```bash
   make tf-apply
   ```

5. **Start the bids** (the simulator also listens for the dashboard's Simulate buttons through Kafka):

   ```bash
   make generator
   ```

   Open the Vercel dashboard and click **Simulate a cartel** or **Simulate a cheap but honest bid**. No token is needed for that. It is throttled, and the generator plants at most one scenario of each kind per round (a repeat click waits for the next free round) and 30 an hour. Auditor decisions need the action token, `DASHBOARD_ACTION_TOKEN` in `.env`. Without Vercel, run `make mcp`, `make tunnel` and `make dashboard` locally instead.

6. **Pause the Flink jobs when you're done** (stops billing):

   ```bash
   make tf-pause
   ```

## Data and ethics

- **Tenders:** only **public** RUP announcements, which LKPP Decision 129/2025 requires to be published. They're read from SIRUP's public search with no login and no production systems.
- **Simulated parts:** vendors, people, bids and the cartel are fictional. No real company is accused of anything.
- **Humans decide:** the agent only recommends; freezing an award is always an auditor's decision, recorded in Kafka.

## Learn more

- **[docs/TECHNICAL.md](docs/TECHNICAL.md):** the full technical write-up, covering the data model, every Flink statement, the agent design, the Terraform design decisions verified on Confluent Cloud, security, cost and troubleshooting.
- **Tests:** `make test` runs the offline test suite. CI also checks Terraform formatting and validity.
