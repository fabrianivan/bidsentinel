#!/usr/bin/env python3
"""Run Flink SQL on Confluent Cloud from the command line, through the Flink REST API.

    python tools/flink.py sql "SHOW MODELS;"                 # run one statement, print results
    python tools/flink.py pipeline                           # run sql/pipeline/*.sql in order (templated)
    python tools/flink.py pipeline --only 10,20              # just the rule statements
    python tools/flink.py pipeline --only 10,20,30           # rules + model (no agent yet)
    python tools/flink.py file sql/stretch/x.sql             # run every statement in a file, in order
    python tools/flink.py peek "SELECT * FROM risk_signals"  # read a streaming query for a while, then stop it
    python tools/flink.py list                               # statements created by this tool
    python tools/flink.py stop-all                           # delete every statement created by this tool

Needs these in .env (see .env.example): FLINK_REST, FLINK_API_KEY, FLINK_API_SECRET,
ORG_ID, ENV_ID, COMPUTE_POOL, FLINK_CATALOG, FLINK_DATABASE.
Pipeline templates also read ROUND_SECONDS, LLM_MODEL, MCP_CONNECTION, MCP_ENDPOINT and
MCP_API_KEY. Confluent redacts the connection token in stored statements ('token' = '******'),
and this tool masks it in its own output too.

    python tools/flink.py rotate-mcp                         # new tunnel URL: recreate connection + agent job
"""

from __future__ import annotations

import argparse
import os
import re
import sys
import time
import uuid
from pathlib import Path
from string import Template

import requests

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

PREFIX = "bidsentinel-"


def env(name: str) -> str:
    v = os.environ.get(name)
    if not v:
        sys.exit(f"Missing {name} in .env")
    return v


class Flink:
    def __init__(self) -> None:
        self.base = (f"{env('FLINK_REST').rstrip('/')}/sql/v1/organizations/{env('ORG_ID')}"
                     f"/environments/{env('ENV_ID')}/statements")
        self.s = requests.Session()
        self.s.auth = (env("FLINK_API_KEY"), env("FLINK_API_SECRET"))

    def create(self, sql: str, name: str | None = None, properties: dict | None = None) -> str:
        name = name or f"{PREFIX}{_slug(sql)}-{uuid.uuid4().hex[:6]}"
        spec_principal = os.environ.get("FLINK_PRINCIPAL")  # run as this service account (set by Terraform)
        body = {
            "name": name,
            "organization_id": env("ORG_ID"),
            "environment_id": env("ENV_ID"),
            "spec": {
                "statement": sql,
                "compute_pool_id": env("COMPUTE_POOL"),
                **({"principal": spec_principal} if spec_principal else {}),
                "properties": {"sql.current-catalog": env("FLINK_CATALOG"),
                               "sql.current-database": env("FLINK_DATABASE"),
                               **(properties or {})},
            },
        }
        r = self.s.post(self.base, json=body, timeout=30)
        if r.status_code >= 300:
            raise RuntimeError(f"create failed ({r.status_code}): {r.text[:500]}")
        return name

    def get(self, name: str) -> dict:
        r = self.s.get(f"{self.base}/{name}", timeout=30)
        r.raise_for_status()
        return r.json()

    def wait(self, name: str, until=("RUNNING", "COMPLETED", "FAILED", "STOPPED"), timeout: float = 180) -> dict:
        deadline = time.time() + timeout
        while True:
            st = self.get(name)
            phase = st.get("status", {}).get("phase")
            if phase in until or time.time() > deadline:
                return st
            time.sleep(2)

    def results(self, name: str, seconds: float = 0, max_rows: int = 200) -> tuple[list[str], list[list]]:
        st = self.get(name)
        cols = [c["name"] for c in (st.get("status", {}).get("traits", {}).get("schema", {}) or {}).get("columns", [])]
        rows: list[list] = []
        url = f"{self.base}/{name}/results"
        deadline = time.time() + seconds
        while url and len(rows) < max_rows:
            r = self.s.get(url, timeout=60)
            if r.status_code >= 300:
                raise RuntimeError(f"results failed ({r.status_code}): {r.text[:300]}")
            j = r.json()
            for item in j.get("results", {}).get("data", []) or []:
                op = item.get("op", 0)  # 0 insert, 1 update-before, 2 update-after, 3 delete
                if op in (0, 2):
                    rows.append(item.get("row", []))
            url = j.get("metadata", {}).get("next")
            if not url or (seconds and time.time() > deadline) or (not seconds and not j.get("results", {}).get("data")):
                if not seconds:
                    break
                if time.time() > deadline:
                    break
                time.sleep(1)
        return cols, rows

    def delete(self, name: str) -> None:
        self.s.delete(f"{self.base}/{name}", timeout=30)

    def list(self) -> list[dict]:
        out, url = [], self.base + "?page_size=100"
        while url:
            j = self.s.get(url, timeout=30).json()
            out += [s for s in j.get("data", []) if s["name"].startswith(PREFIX)]
            url = j.get("metadata", {}).get("next") or None
        return out


def _slug(sql: str) -> str:
    words = re.findall(r"[a-z0-9_]+", sql.lower())[:4]
    return "-".join(w.replace("_", "-") for w in words)[:40].strip("-") or "stmt"


def split_sql(text: str) -> list[str]:
    """Split on ';' outside quotes and comments; drop empty and comment-only chunks."""
    stmts, buf, i, q = [], [], 0, None
    while i < len(text):
        c = text[i]
        if q:
            buf.append(c)
            if c == q:
                if i + 1 < len(text) and text[i + 1] == q:  # doubled quote escape
                    buf.append(text[i + 1]); i += 1
                else:
                    q = None
        elif c in ("'", "`", '"'):
            q = c; buf.append(c)
        elif text.startswith("--", i):
            j = text.find("\n", i)
            i = len(text) if j == -1 else j
            continue
        elif c == ";":
            stmts.append("".join(buf).strip()); buf = []
        else:
            buf.append(c)
        i += 1
    stmts.append("".join(buf).strip())
    return [s for s in stmts if s]


def print_table(cols: list[str], rows: list[list], width: int = 60) -> None:
    def cell(v):
        s = "" if v is None else str(v)
        return s if len(s) <= width else s[: width - 1] + "…"
    if cols:
        print(" | ".join(cols))
        print("-" * min(160, sum(len(c) + 3 for c in cols)))
    for r in rows:
        print(" | ".join(cell(v) for v in r))
    print(f"({len(rows)} rows)")


def run_one(f: Flink, sql: str, peek_seconds: float = 0, properties: dict | None = None) -> dict:
    name = f.create(sql, properties=properties)  # Confluent stores connection tokens redacted
    st = f.wait(name)
    phase, detail = st["status"].get("phase"), st["status"].get("detail", "")
    first = mask(" ".join(sql.split()))[:90]
    print(f"[{phase}] {name}: {first}")
    if phase == "FAILED":
        print(f"    {detail}")
        return st
    is_query = sql.lstrip().upper().startswith(("SELECT", "SHOW", "DESCRIBE", "WITH", "EXPLAIN"))
    if is_query:
        cols, rows = f.results(name, seconds=peek_seconds)
        print_table(cols, rows)
        if phase == "RUNNING":
            f.delete(name)  # a peeked streaming SELECT should not keep running
    return st


PIPELINE_DIR = Path(__file__).resolve().parent.parent / "sql" / "pipeline"
def template_vars() -> dict:
    return {
        "round_seconds": os.environ.get("ROUND_SECONDS", "60"),
        "llm_model": os.environ.get("LLM_MODEL", "anthropic.claude-sonnet-4-6"),
        "mcp_connection": os.environ.get("MCP_CONNECTION", "bidsentinel-mcp"),
        "mcp_endpoint": os.environ.get("MCP_ENDPOINT", ""),
        "mcp_token": os.environ.get("MCP_API_KEY", ""),
        "context_connection": os.environ.get("CONTEXT_CONNECTION", "bidsentinel-context"),
        "context_endpoint": os.environ.get("CONTEXT_MCP_ENDPOINT", ""),
        "context_key": os.environ.get("CONTEXT_API_KEY", ""),
        "context_secret": os.environ.get("CONTEXT_API_SECRET", ""),
    }


def render(text: str, values: dict) -> str:
    """Fill ${var} placeholders (same syntax as Terraform templatefile); $rowtime is left alone."""
    return Template(text).safe_substitute(values)


def mask(sql: str) -> str:
    return re.sub(r"('(?:token|password)'\s*=\s*')[^']*(')", r"\1******\2", sql)


def run_pipeline_files(f: "Flink", prefixes: set[str] | None, skip: set[str]) -> None:
    values = template_vars()
    for path in sorted(PIPELINE_DIR.glob("*.sql")):
        prefix = path.name.split("_", 1)[0]
        if (prefixes and prefix not in prefixes) or prefix in skip:
            continue
        raw = path.read_text()
        if "${mcp_" in raw and not (values["mcp_endpoint"] and values["mcp_token"]):
            sys.exit(f"{path.name} needs MCP_ENDPOINT and MCP_API_KEY (or skip it with --skip)")
        if "${context_" in raw and not (values["context_endpoint"] and values["context_key"]):
            sys.exit(f"{path.name} needs CONTEXT_MCP_ENDPOINT and CONTEXT_API_KEY/SECRET (or skip it with --skip)")
        for stmt in split_sql(render(raw, values)):
            print(f"\n--- {path.name}")
            st = run_one(f, stmt)
            if st["status"].get("phase") == "FAILED":
                sys.exit(f"stopped at {path.name}; fix it and rerun with --only/--skip")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("sql"); a.add_argument("statement")
    b = sub.add_parser("file"); b.add_argument("path"); b.add_argument("--from-statement", type=int, default=1)
    c = sub.add_parser("peek"); c.add_argument("statement"); c.add_argument("--seconds", type=float, default=20)
    d = sub.add_parser("pipeline", help="run sql/pipeline/*.sql in order")
    d.add_argument("--only", help="comma-separated file prefixes to run, e.g. 10,20")
    d.add_argument("--skip", default="", help="comma-separated file prefixes to skip, e.g. 40,41")
    sub.add_parser("rotate-mcp", help="recreate the MCP connection at MCP_ENDPOINT and restart the agent job")
    sub.add_parser("list")
    sub.add_parser("stop-all")
    args = p.parse_args()
    f = Flink()

    if args.cmd == "sql":
        run_one(f, args.statement.rstrip().rstrip(";"))
    elif args.cmd == "peek":
        run_one(f, args.statement.rstrip().rstrip(";"), peek_seconds=args.seconds)
    elif args.cmd == "file":
        stmts = split_sql(open(args.path).read())
        for n, s in enumerate(stmts, 1):
            if n < args.from_statement:
                continue
            print(f"\n--- statement {n}/{len(stmts)}")
            st = run_one(f, s, peek_seconds=15)
            if st["status"].get("phase") == "FAILED":
                sys.exit(f"stopped at statement {n}; fix it and rerun with --from-statement {n}")
    elif args.cmd == "pipeline":
        only = {p.strip() for p in args.only.split(",")} if args.only else None
        skip = {p.strip() for p in args.skip.split(",") if p.strip()}
        run_pipeline_files(f, only, skip)
    elif args.cmd == "rotate-mcp":
        # 1. drop + recreate the connection at the new MCP_ENDPOINT
        run_pipeline_files(f, {"39", "40"}, set())
        # 2. replace the agent job so it picks up the new connection
        for s in f.list():
            if s["spec"]["statement"].lstrip().upper().startswith("INSERT INTO CASES") and \
                    s["status"].get("phase") in ("RUNNING", "PENDING", "STOPPED"):
                f.delete(s["name"])
                print("deleted old agent job", s["name"])
        run_pipeline_files(f, {"80"}, set())
    elif args.cmd == "list":
        for s in f.list():
            print(f"{s['status'].get('phase', '?'):<10} {s['name']:<60} {' '.join(s['spec']['statement'].split())[:70]}")
    elif args.cmd == "stop-all":
        for s in f.list():
            f.delete(s["name"])
            print("deleted", s["name"])


if __name__ == "__main__":
    main()
