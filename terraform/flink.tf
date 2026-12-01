# ---------------------------------------------------------------------------
# The Flink pipeline. Every statement comes from ../sql/pipeline/*.sql, the same files
# tools/flink.py runs, rendered with templatefile(). Stage 1 (mcp_endpoint empty) builds
# the rules; stage 2 (mcp_endpoint set) adds the agent.
#
#   bids, tenders ─► 10 tender_round_stats ─► 20 risk_signals ─► 80 AI_RUN_AGENT ─► cases ─► 90 case_board
#                                                                 ▲                     │
#   30 model · 39/40 MCP connection · 50 tool · 55/56 Real-Time    │                     ▼
#   Context Engine connection + tool · 59/60 agent · 70 agent_log  │   86 vendor_risk_state (upsert, PK vendor)
#                                                                  └──── Lightning Table ◄─┘  (+ auditor_decisions)
# ---------------------------------------------------------------------------

locals {
  agent_enabled     = var.mcp_endpoint != ""
  lightning_enabled = var.lightning_tables && var.cloud == "AWS"

  context_connection = "${var.name}-context"
  context_endpoint = format("https://mcp.%s.%s.confluent.cloud/mcp/v1/context-engine/organizations/%s/environments/%s/kafka-clusters/%s",
  var.region, lower(var.cloud), data.confluent_organization.this.id, confluent_environment.this.id, confluent_kafka_cluster.this.id)
  lightning_sql_endpoint = format("https://sql.%s.%s.confluent.cloud/query/v1", var.region, lower(var.cloud))

  flink = {
    organization_id = data.confluent_organization.this.id
    environment_id  = confluent_environment.this.id
    compute_pool_id = confluent_flink_compute_pool.this.id
    principal_id    = confluent_service_account.statements_runner.id
    rest_endpoint   = data.confluent_flink_region.this.rest_endpoint
    api_key         = confluent_api_key.flink.id
    api_secret      = confluent_api_key.flink.secret
    catalog         = confluent_environment.this.display_name
    database        = confluent_kafka_cluster.this.display_name
  }

  sql_vars = {
    round_seconds  = var.round_seconds
    llm_model      = var.llm_model
    mcp_connection = var.mcp_connection_name
    mcp_endpoint   = var.mcp_endpoint
    mcp_token      = "" # only 40_mcp_connection.sql gets the real (sensitive) token

    context_connection = local.context_connection
    context_endpoint   = local.context_endpoint
    context_key        = "" # only 55_context_connection.sql gets the real key
    context_secret     = ""
  }

  sql_dir = "${path.module}/../sql/pipeline"

  # Render a pipeline file and drop its comment lines.
  sql = { for f in fileset(local.sql_dir, "*.sql") :
    split("_", f)[0] => trimspace(replace(templatefile("${local.sql_dir}/${f}", local.sql_vars), "/(?m)^--.*$/", ""))
  }

  # Any change to the rules rebuilds risk_signals (drop + CTAS) and restarts the agent job.
  rules_version = sha1(local.sql["20"])

  # Any change to the agent or its tools drops and re-creates the agent and restarts its job.
  agent_version = sha1(join("\n", [local.sql["50"], local.sql["56"], local.sql["60"], tostring(local.lightning_enabled)]))
}

# --- Stage 1: rules -------------------------------------------------------------

module "tender_round_stats" {
  source    = "./modules/flink_statement"
  name      = "${var.name}-10-tender-round-stats"
  statement = local.sql["10"]
  stopped   = !var.pipeline_running
  flink     = local.flink

  depends_on = [confluent_schema.this, time_sleep.rbac_propagation]
}

module "drop_risk_signals" {
  source          = "./modules/flink_statement"
  name            = "${var.name}-19-drop-risk-signals"
  statement       = local.sql["19"]
  replace_trigger = local.rules_version
  flink           = local.flink

  depends_on = [module.tender_round_stats]
}

module "risk_signals" {
  source          = "./modules/flink_statement"
  name            = "${var.name}-20-risk-signals"
  statement       = local.sql["20"]
  stopped         = !var.pipeline_running
  replace_trigger = local.rules_version
  flink           = local.flink

  depends_on = [module.drop_risk_signals]
}

module "model" {
  source    = "./modules/flink_statement"
  name      = "${var.name}-30-model"
  statement = local.sql["30"]
  flink     = local.flink

  depends_on = [time_sleep.rbac_propagation]
}

# --- Stage 2: agent (needs a reachable MCP server) -------------------------------

module "drop_mcp_connection" {
  count           = local.agent_enabled ? 1 : 0
  source          = "./modules/flink_statement"
  name            = "${var.name}-39-drop-mcp-connection"
  statement       = local.sql["39"]
  replace_trigger = var.mcp_endpoint
  flink           = local.flink

  depends_on = [time_sleep.rbac_propagation]
}

module "mcp_connection" {
  count  = local.agent_enabled ? 1 : 0
  source = "./modules/flink_statement"
  name   = "${var.name}-40-mcp-connection"
  statement = trimspace(replace(
    templatefile("${local.sql_dir}/40_mcp_connection.sql", merge(local.sql_vars, { mcp_token = random_password.mcp_token.result })),
  "/(?m)^--.*$/", ""))
  replace_trigger = var.mcp_endpoint
  flink           = local.flink

  # Confluent stores this statement rewritten (token masked, options reordered).
  ignore_statement_drift = true

  depends_on = [module.drop_mcp_connection]
}

module "drop_tool" {
  count           = local.agent_enabled ? 1 : 0
  source          = "./modules/flink_statement"
  name            = "${var.name}-49-drop-tool"
  statement       = local.sql["49"]
  replace_trigger = local.agent_version
  flink           = local.flink

  depends_on = [module.mcp_connection]
}

# Re-created together with the agent: CREATE TOOL IF NOT EXISTS alone would keep an old allow-list.
module "tool" {
  count           = local.agent_enabled ? 1 : 0
  source          = "./modules/flink_statement"
  name            = "${var.name}-50-tool"
  statement       = local.sql["50"]
  replace_trigger = local.agent_version
  flink           = local.flink

  depends_on = [module.drop_tool]
}

module "context_connection" {
  count  = local.agent_enabled && local.lightning_enabled ? 1 : 0
  source = "./modules/flink_statement"
  name   = "${var.name}-55-context-connection"
  statement = trimspace(replace(
    templatefile("${local.sql_dir}/55_context_connection.sql", merge(local.sql_vars, {
      context_key    = confluent_api_key.app_global[0].id
      context_secret = confluent_api_key.app_global[0].secret
    })),
  "/(?m)^--.*$/", ""))
  flink = local.flink

  # Confluent stores this statement rewritten (password masked).
  ignore_statement_drift = true

  depends_on = [time_sleep.rbac_propagation]
}

module "context_tool" {
  count     = local.agent_enabled && local.lightning_enabled ? 1 : 0
  source    = "./modules/flink_statement"
  name      = "${var.name}-56-context-tool"
  statement = local.sql["56"]
  flink     = local.flink

  depends_on = [module.context_connection]
}

module "drop_agent" {
  count           = local.agent_enabled ? 1 : 0
  source          = "./modules/flink_statement"
  name            = "${var.name}-59-drop-agent"
  statement       = local.sql["59"]
  replace_trigger = local.agent_version
  flink           = local.flink

  depends_on = [module.tool, module.context_tool, module.model]
}

module "agent" {
  count  = local.agent_enabled ? 1 : 0
  source = "./modules/flink_statement"
  name   = "${var.name}-60-agent"
  # Without Lightning Tables the agent gets only the BidSentinel tools.
  statement       = local.lightning_enabled ? local.sql["60"] : replace(local.sql["60"], ", bidsentinel_context", "")
  replace_trigger = local.agent_version
  flink           = local.flink

  depends_on = [module.drop_agent]
}

module "agent_log" {
  count     = local.agent_enabled ? 1 : 0
  source    = "./modules/flink_statement"
  name      = "${var.name}-70-agent-log"
  statement = local.sql["70"]
  flink     = local.flink

  depends_on = [time_sleep.rbac_propagation]
}

module "cases_table" {
  count     = local.agent_enabled ? 1 : 0
  source    = "./modules/flink_statement"
  name      = "${var.name}-75-cases-table"
  statement = local.sql["75"]
  flink     = local.flink

  depends_on = [time_sleep.rbac_propagation]
}

# The agent job. Re-created when the MCP endpoint changes, so it always runs against
# the current connection; it starts from the latest offset, so nothing is re-alerted.
module "cases" {
  count           = local.agent_enabled ? 1 : 0
  source          = "./modules/flink_statement"
  name            = "${var.name}-80-cases"
  statement       = local.sql["80"]
  stopped         = !var.pipeline_running
  replace_trigger = "${var.mcp_endpoint}|${local.agent_version}|${local.rules_version}"
  flink           = local.flink

  depends_on = [module.agent, module.agent_log, module.cases_table, module.risk_signals]
}

module "case_board" {
  count     = local.agent_enabled ? 1 : 0
  source    = "./modules/flink_statement"
  name      = "${var.name}-90-case-board"
  statement = local.sql["90"]
  flink     = local.flink

  depends_on = [module.cases_table]
}

# --- Streamhouse: vendor risk state served as a Lightning Table --------------------

module "vendor_risk_table" {
  count     = local.agent_enabled ? 1 : 0
  source    = "./modules/flink_statement"
  name      = "${var.name}-85-vendor-risk-table"
  statement = local.sql["85"]
  flink     = local.flink

  depends_on = [time_sleep.rbac_propagation]
}

module "vendor_risk_state" {
  count     = local.agent_enabled ? 1 : 0
  source    = "./modules/flink_statement"
  name      = "${var.name}-86-vendor-risk-state"
  statement = local.sql["86"]
  stopped   = !var.pipeline_running
  flink     = local.flink

  depends_on = [module.vendor_risk_table, module.cases_table, confluent_schema.this]
}

locals {
  # Shown to agents by the Real-Time Context Engine; Confluent allows at most 256 characters.
  vendor_risk_description = "Live risk per procurement vendor (key vendor_id): tenders_flagged, freeze_findings, clarify_findings, max_risk_score, auditor_confirmed, auditor_dismissed, last_flagged_tender, watch_status (CONFIRMED_RISK, SUSPECTED, CLEARED_BY_AUDITOR, UNDER_REVIEW)."
}

check "vendor_risk_description_length" {
  assert {
    condition     = length(local.vendor_risk_description) <= 256
    error_message = "confluent_rtce_topic descriptions are limited to 256 characters."
  }
}

resource "confluent_rtce_topic" "vendor_risk_state" {
  count       = local.agent_enabled && local.lightning_enabled ? 1 : 0
  cloud       = var.cloud
  region      = var.region
  topic_name  = "vendor_risk_state"
  description = local.vendor_risk_description

  environment {
    id = confluent_environment.this.id
  }

  kafka_cluster {
    id = confluent_kafka_cluster.this.id
  }

  depends_on = [module.vendor_risk_table]
}

# --- Streamhouse: auditor rulings served as a Lightning Table -----------------------
# The append-only auditor_decisions topic (kafka.tf), queryable without a long-running
# Kafka consumer: what a serverless MCP server and dashboard need. Independent of the
# agent stage, so it exists from the first apply.

locals {
  auditor_decisions_description = "Human auditor rulings on BidSentinel findings, append-only, one row per decision: tender_id, decision (CONFIRMED or DISMISSED), agent_action, agent_risk_score, flags, vendor_ids (comma-separated), note, auditor, decided_at, decision_id."
}

check "auditor_decisions_description_length" {
  assert {
    condition     = length(local.auditor_decisions_description) <= 256
    error_message = "confluent_rtce_topic descriptions are limited to 256 characters."
  }
}

resource "confluent_rtce_topic" "auditor_decisions" {
  count       = local.lightning_enabled ? 1 : 0
  cloud       = var.cloud
  region      = var.region
  topic_name  = confluent_kafka_topic.this["auditor_decisions"].topic_name
  description = local.auditor_decisions_description

  environment {
    id = confluent_environment.this.id
  }

  kafka_cluster {
    id = confluent_kafka_cluster.this.id
  }

  depends_on = [confluent_schema.this]
}
