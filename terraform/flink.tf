# ---------------------------------------------------------------------------
# The Flink pipeline. Every statement comes from ../sql/pipeline/*.sql, the same files
# tools/flink.py runs, rendered with templatefile(). Stage 1 (mcp_endpoint empty) builds
# the rules; stage 2 (mcp_endpoint set) adds the agent.
#
#   bids, tenders ─► 10 tender_round_stats ─► 20 risk_signals ─► 80 AI_RUN_AGENT ─► cases ─► 90 case_board
#                                                                 ▲
#                    30 model · 39/40 MCP connection · 50 tool · 60 agent · 70 agent_log · 75 cases table
# ---------------------------------------------------------------------------

locals {
  agent_enabled = var.mcp_endpoint != ""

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
  }

  sql_dir = "${path.module}/../sql/pipeline"

  # Render a pipeline file and drop its comment lines.
  sql = { for f in fileset(local.sql_dir, "*.sql") :
    split("_", f)[0] => trimspace(replace(templatefile("${local.sql_dir}/${f}", local.sql_vars), "/(?m)^--.*$/", ""))
  }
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

module "risk_signals" {
  source    = "./modules/flink_statement"
  name      = "${var.name}-20-risk-signals"
  statement = local.sql["20"]
  stopped   = !var.pipeline_running
  flink     = local.flink

  depends_on = [module.tender_round_stats]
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

module "tool" {
  count     = local.agent_enabled ? 1 : 0
  source    = "./modules/flink_statement"
  name      = "${var.name}-50-tool"
  statement = local.sql["50"]
  flink     = local.flink

  depends_on = [module.mcp_connection]
}

module "agent" {
  count     = local.agent_enabled ? 1 : 0
  source    = "./modules/flink_statement"
  name      = "${var.name}-60-agent"
  statement = local.sql["60"]
  flink     = local.flink

  depends_on = [module.tool, module.model]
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
  replace_trigger = var.mcp_endpoint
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
