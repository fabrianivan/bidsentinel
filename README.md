# BidSentinel

[![ci](https://github.com/fabrianivan/bidsentinel/actions/workflows/ci.yml/badge.svg)](https://github.com/fabrianivan/bidsentinel/actions/workflows/ci.yml)
![1st Place: Confluent Streamhouse AI Day EMEA 2026](https://img.shields.io/badge/1st%20Place-Confluent%20Streamhouse%20AI%20Day%20EMEA%202026-FFB000?logo=confluent&logoColor=white)

**An AI watchdog that catches bid-rigging in government tenders *before* the contract is signed, built on Confluent Intelligence.**

> [!NOTE]
> 🥇 **1st Place** in the 2-hour hackathon at **Confluent Streamhouse AI Day – EMEA** (1 December 2026).

> [!WARNING]
> **The live demo is offline.** The Confluent Cloud resources behind it (Kafka, Flink, the Streaming Agent and the Lightning Tables) were deleted on 1 December 2026, after the hackathon. The dashboard at https://bidsentinel-zeta.vercel.app still opens, but it gets no data and **Simulate** does nothing. The [screenshots](#screenshots) show the system while it was running. To bring it back on your own Confluent Cloud account, follow [Run it](#run-it).

**Demo, while it was running:**
- **Dashboard:** https://bidsentinel-zeta.vercel.app. Anyone could watch it and press **Simulate** to plant a cartel or an honest low bid in the next round. Recording auditor decisions needed an action token.
- **Agent tools:** the Streaming Agent's MCP endpoint ran on Vercel at `/mcp`, next to Confluent in AWS us-east-2, protected with a bearer token.

![The BidSentinel dashboard while it was live: the four-step flow with live counts, the Try it live panel, the flagged tenders and the vendor risk memory Lightning Table](docs/screenshots/dashboard-overview.png)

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

## Screenshots

Captured from the live system on 1 December 2026. The tenders are real public SIRUP plans; the bidders, people and bids are simulated.

**A cartel the agent froze.** The rules raised five red flags. The agent cited 12 pieces of evidence, all pointing to collusion, and recommended freezing the award. Each evidence item is marked red when it points to collusion and green when it points to an innocent explanation.

<img src="docs/screenshots/case-freeze-evidence.png" alt="A FREEZE AWARD case card: red flags, the agent's finding, 12 evidence items and the auditor's Confirm and Dismiss buttons" width="640">

**A cheap bid it didn't panic about.** A manufacturer bid 52% of the ceiling. The agent found the price consistent with the bidder's history and an earlier auditor dismissal, so it asked for a price breakdown instead of raising an alarm.

<img src="docs/screenshots/case-clarify-evidence.png" alt="An ASK TO CLARIFY case card with a mix of suspicious and reassuring evidence" width="640">

| Vendor risk memory, a live Lightning Table | On a phone |
|---|---|
| <img src="docs/screenshots/vendor-risk-memory.png" alt="The vendor_risk_state Lightning Table on the dashboard, queried in 37 ms" width="420"> | <img src="docs/screenshots/dashboard-phone.png" alt="The dashboard on a phone" width="280"> |

### On Confluent Cloud

| | |
|---|---|
| ![Flink statements](docs/screenshots/confluent/01-flink-statements.jpg)<br>**Flink statements** of the pipeline, all created by Terraform | ![The Streaming Agent](docs/screenshots/confluent/02-streaming-agent.jpg)<br>**`CREATE AGENT bid_investigator`**: model, prompt and MCP tools |
| ![The agent job](docs/screenshots/confluent/03-agent-job.jpg)<br>**The agent job**: `AI_RUN_AGENT` on every risk signal | ![Lightning Tables](docs/screenshots/confluent/04-lightning-tables.jpg)<br>**Lightning Tables** `vendor_risk_state` and `auditor_decisions` |
| ![Querying the Lightning Table](docs/screenshots/confluent/05-lightning-query.jpg)<br>**Querying `vendor_risk_state`**, one row per vendor | ![Topics](docs/screenshots/confluent/06-topics.jpg)<br>**Topics** in the `bidsentinel-kafka` cluster |

## How it fits together

```mermaid
flowchart TB
  SIM["Bid simulator<br/><i>public SIRUP tenders, simulated bidders</i>"]
  subgraph CC["Confluent Cloud"]
    K[("Kafka<br/>tenders · bids")]
    RULES["<b>1 · Detect</b><br/>Flink SQL red-flag rules"]
    AGENT["<b>2 · Investigate</b><br/>Streaming Agent<br/>Claude, managed"]
    LT[["Lightning Table<br/>vendor_risk_state"]]
  end
  TOOLS["MCP tools on Vercel<br/>registry · hidden links<br/>bid history · past cases"]
  DASH["<b>3 · Act</b><br/>FREEZE · CLARIFY · PROCEED<br/>on the live dashboard"]
  AUD(("Auditor"))

  SIM -->|every bid| K -->|tender closes| RULES -->|risk signal| AGENT
  TOOLS <-->|MCP| AGENT
  AGENT <-->|"reads before deciding"| LT
  AGENT --> DASH --> AUD
  AUD -->|"<b>4 · Learn</b><br/>confirm or dismiss"| LT
```

Verdicts and auditor rulings travel through the Kafka topics `cases` and `auditor_decisions`. Flink folds both into `vendor_risk_state`, so the agent sees every ruling on its next case.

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
