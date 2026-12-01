import json
import re
from pathlib import Path

import fastavro

import bid_generator as g
import flink

ROOT = Path(__file__).resolve().parent.parent
TF_VARS = {"round_seconds", "llm_model", "mcp_connection", "mcp_endpoint", "mcp_token",
           "context_connection", "context_endpoint", "context_key", "context_secret"}


def test_each_pipeline_file_is_one_statement_with_no_leftover_placeholders(monkeypatch):
    monkeypatch.setenv("MCP_ENDPOINT", "https://example.trycloudflare.com/mcp")
    monkeypatch.setenv("MCP_API_KEY", "secret-token")
    monkeypatch.setenv("CONTEXT_MCP_ENDPOINT", "https://mcp.us-east-2.aws.confluent.cloud/mcp/v1/context-engine/x")
    monkeypatch.setenv("CONTEXT_API_KEY", "GK")
    monkeypatch.setenv("CONTEXT_API_SECRET", "GS")
    values = flink.template_vars()
    files = sorted(flink.PIPELINE_DIR.glob("*.sql"))
    assert [f.name[:2] for f in files] == ["10", "19", "20", "30", "39", "40", "49", "50", "55", "56", "59", "60", "70",
                                           "75", "80", "85", "86", "90"]
    for f in files:
        stmts = flink.split_sql(flink.render(f.read_text(), values))
        assert len(stmts) == 1, f.name
        assert "${" not in stmts[0], f.name
        assert "$rowtime" in stmts[0] or "rowtime" not in f.read_text(), f.name


def test_templates_only_use_variables_terraform_provides():
    used = set()
    for f in flink.PIPELINE_DIR.glob("*.sql"):
        used |= set(re.findall(r"\$\{(\w+)\}", f.read_text()))
    assert used <= TF_VARS


def test_connection_secrets_are_masked_in_output():
    sql = "CREATE CONNECTION x WITH ('type' = 'mcp_server', 'token' = 'abc123', 'password' = 'pw9')"
    assert "abc123" not in flink.mask(sql) and "pw9" not in flink.mask(sql)


def test_agent_uses_both_tool_sets_and_the_lightning_table():
    agent = (flink.PIPELINE_DIR / "60_agent.sql").read_text()
    assert "USING TOOLS bidsentinel_tools, bidsentinel_context" in agent
    assert "vendor_risk_state" in agent and "queryData" in agent
    table = (flink.PIPELINE_DIR / "85_vendor_risk_table.sql").read_text()
    assert "PRIMARY KEY (`vendor_id`)" in table and "'kafka.cleanup-policy' = 'compact'" in table


def test_split_sql_ignores_semicolons_in_strings_and_comments():
    text = "-- a; comment\nSELECT 'a;b' AS x;\nSELECT `c;d`;"
    assert flink.split_sql(text) == ["SELECT 'a;b' AS x", "SELECT `c;d`"]


def test_agent_tools_match_the_mcp_server():
    import mcp_server
    allowed = re.search(r"'allowed_tools' = '([^']+)'", (flink.PIPELINE_DIR / "50_tool.sql").read_text()).group(1)
    served = {t.name for t in mcp_server.mcp._tool_manager.list_tools()}
    assert set(allowed.split(",")) == served


def test_agent_investigates_every_vendor_in_one_call():
    (stmt,) = flink.split_sql((flink.PIPELINE_DIR / "60_agent.sql").read_text())
    assert stmt.startswith("CREATE AGENT IF NOT EXISTS bid_investigator")
    assert "1. Call investigate_vendors once, with every vendor ID in the signal" in stmt
    assert "2. Call search_past_cases once" in stmt
    assert "call queryData once with topic_name vendor_risk_state" in stmt
    assert "WHERE vendor_id IN (''V-001'', ''V-002'')" in stmt
    assert "'max_iterations' = '10'" in stmt
    for contract in ("call send_alert exactly once", '"action": "PROCEED|CLARIFY|FREEZE_AWARD"', '"tools_used"',
                     "PROCEED (no credible concern)", "If auditors dismissed similar findings"):
        assert contract in stmt, contract
    prompt = stmt.split("USING PROMPT '", 1)[1].rsplit("'\nUSING TOOLS", 1)[0]
    assert "'" not in prompt.replace("''", "")  # every quote inside the prompt literal is doubled


def test_schema_files_parse_and_match_the_generator():
    for name in ("tender.avsc", "bid.avsc", "auditor_decision.avsc"):
        fastavro.parse_schema(json.loads((ROOT / "schemas" / name).read_text()))
    assert g.BID_SCHEMA == json.loads((ROOT / "schemas" / "bid.avsc").read_text())
