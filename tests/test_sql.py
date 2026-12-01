import json
import re
from pathlib import Path

import fastavro

import bid_generator as g
import flink

ROOT = Path(__file__).resolve().parent.parent
TF_VARS = {"round_seconds", "llm_model", "mcp_connection", "mcp_endpoint", "mcp_token"}


def test_each_pipeline_file_is_one_statement_with_no_leftover_placeholders(monkeypatch):
    monkeypatch.setenv("MCP_ENDPOINT", "https://example.trycloudflare.com/mcp")
    monkeypatch.setenv("MCP_API_KEY", "secret-token")
    values = flink.template_vars()
    files = sorted(flink.PIPELINE_DIR.glob("*.sql"))
    assert [f.name[:2] for f in files] == ["10", "20", "30", "39", "40", "50", "60", "70", "75", "80", "90"]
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


def test_connection_token_is_masked_in_output():
    sql = "CREATE CONNECTION x WITH ('type' = 'mcp_server', 'token' = 'abc123')"
    assert "abc123" not in flink.mask(sql)


def test_split_sql_ignores_semicolons_in_strings_and_comments():
    text = "-- a; comment\nSELECT 'a;b' AS x;\nSELECT `c;d`;"
    assert flink.split_sql(text) == ["SELECT 'a;b' AS x", "SELECT `c;d`"]


def test_agent_tools_match_the_mcp_server():
    import mcp_server
    allowed = re.search(r"'allowed_tools' = '([^']+)'", (flink.PIPELINE_DIR / "50_tool.sql").read_text()).group(1)
    served = {t.name for t in mcp_server.mcp._tool_manager.list_tools()}
    assert set(allowed.split(",")) == served


def test_schema_files_parse_and_match_the_generator():
    for name in ("tender.avsc", "bid.avsc", "auditor_decision.avsc"):
        fastavro.parse_schema(json.loads((ROOT / "schemas" / name).read_text()))
    assert g.BID_SCHEMA == json.loads((ROOT / "schemas" / "bid.avsc").read_text())
