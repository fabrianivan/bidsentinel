#!/usr/bin/env python3
"""Deploy the MCP tool server and the dashboard to Vercel as one Python function (api/index.py).

    python tools/deploy_vercel.py              # production deployment (run `vercel login` first)
    python tools/deploy_vercel.py --temporary  # temporary deployment, no Vercel account needed
    python tools/deploy_vercel.py --dry-run    # print the command with every value masked, run nothing

Runs `vercel deploy --prod --yes --regions cle1 -e KEY=VALUE ...` with only the runtime variables
the function needs, read from .env (Terraform writes it), plus FEEDBACK_LOOP=off. Values never
appear in this script's output, only variable names. Note that the values are visible in the
local process list while the deploy runs, as for any `vercel deploy -e`.

The URL is public, so the script refuses to deploy (exit 2) unless .env sets MCP_API_KEY and
DASHBOARD_ACTION_TOKEN (`terraform apply` writes both); --allow-unauthenticated overrides that.
"""

from __future__ import annotations

import argparse
import re
import shutil
import subprocess
import sys
import threading
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
REGION = "cle1"  # Cleveland, AWS us-east-2: next to the Confluent cluster

RUNTIME_VARS = (
    "BOOTSTRAP_SERVERS", "KAFKA_API_KEY", "KAFKA_API_SECRET",
    "SCHEMA_REGISTRY_URL", "SCHEMA_REGISTRY_API_KEY", "SCHEMA_REGISTRY_API_SECRET",
    "MCP_API_KEY", "SLACK_WEBHOOK_URL", "BIDSENTINEL_LOCALE",
    "LIGHTNING_SQL_ENDPOINT", "CONTEXT_API_KEY", "CONTEXT_API_SECRET", "ENV_ID", "KAFKA_CLUSTER_ID",
    "DASHBOARD_ACTION_TOKEN", "SIM_COMMANDS_TOPIC",
)
FIXED_VARS = {"FEEDBACK_LOOP": "off"}  # no background Kafka consumer in a serverless function
AUTH_VARS = {  # without them the public deployment is open to anyone who finds the URL
    "MCP_API_KEY": "anyone could call the agent's tools",
    "DASHBOARD_ACTION_TOKEN": "anyone could publish auditor decisions, which are kept forever and fed back to the agent",
}
MUST_IGNORE = (".env", ".env.*", "terraform", "*.tfstate*", "*.tfplan")  # lines of .vercelignore
URL = re.compile(r"https://[^\s\"'<>\[\]]+")


def read_env(path: Path) -> dict[str, str]:
    """The runtime variables that are present and non-empty in the .env file (nothing else)."""
    try:
        from dotenv import dotenv_values
        values = dotenv_values(path)
    except ImportError:  # pragma: no cover - python-dotenv is in requirements.txt
        values = {}
        for line in path.read_text().splitlines():
            key, sep, value = line.strip().removeprefix("export ").partition("=")
            if sep and not key.startswith("#"):
                values[key.strip()] = value.strip().strip("'\"")
    return {k: values[k] for k in RUNTIME_VARS if values.get(k) and values[k].strip()}


def build_command(env: dict[str, str], temporary: bool = False, vercel: str = "vercel") -> list[str]:
    cmd = [vercel, "deploy", "--prod", "--yes", "--regions", REGION]
    if temporary:
        cmd.append("--temporary")
    for key, value in {**env, **FIXED_VARS}.items():
        cmd += ["-e", f"{key}={value}"]
    return cmd


def masked(cmd: list[str]) -> str:
    """The command with every value from .env replaced by ***."""
    out, after_e = [], False
    for arg in cmd:
        if after_e:
            key, _, value = arg.partition("=")
            arg = f"{key}={value if key in FIXED_VARS else '***'}"
        out.append(arg)
        after_e = arg == "-e"
    return " ".join(out)


def scrub(text: str, secrets: list[str]) -> str:
    """Hide any value from .env that the Vercel CLI might echo back (error messages)."""
    for s in sorted(secrets, key=len, reverse=True):
        if len(s) >= 6:
            text = text.replace(s, "***")
    return text


def check_ignore_file() -> None:
    path = ROOT / ".vercelignore"
    lines = {line.strip() for line in path.read_text().splitlines()} if path.exists() else set()
    missing = [p for p in MUST_IGNORE if p not in lines]
    if missing:
        sys.exit(f".vercelignore must list {', '.join(missing)}: otherwise vercel would upload secrets. Not deploying.")


def run(cmd: list[str], secrets: list[str]) -> tuple[int, str, list[str]]:
    """Run the Vercel CLI, streaming its progress (stderr, scrubbed); return (code, stdout, aliases)."""
    proc = subprocess.Popen(cmd, cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    aliases: list[str] = []

    def pump() -> None:
        for line in proc.stderr:
            line = scrub(line, secrets)
            if "alias" in line.lower():
                aliases.extend(URL.findall(line))
            sys.stderr.write(line)
            sys.stderr.flush()

    reader = threading.Thread(target=pump, daemon=True)
    reader.start()
    stdout = proc.stdout.read()
    code = proc.wait()
    reader.join()
    return code, scrub(stdout, secrets), aliases


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--temporary", action="store_true", help="temporary deployment, no Vercel login needed")
    p.add_argument("--dry-run", action="store_true", help="print the masked command and exit")
    p.add_argument("--env-file", type=Path, default=ROOT / ".env", help="where the runtime values come from")
    p.add_argument("--allow-unauthenticated", action="store_true",
                   help="deploy even without MCP_API_KEY or DASHBOARD_ACTION_TOKEN (open tools and decisions)")
    args = p.parse_args(argv)

    if not args.env_file.exists():
        sys.exit(f"No {args.env_file}: run `terraform apply` (it writes .env) or fill it in from .env.example.")
    env = read_env(args.env_file)
    print(f"Runtime variables from {args.env_file.name} (values not shown): {', '.join(env) or 'none'}")
    print(f"Fixed: {', '.join(f'{k}={v}' for k, v in FIXED_VARS.items())}")
    unset = [k for k in RUNTIME_VARS if k not in env]
    if unset:
        print(f"Not set, so not passed: {', '.join(unset)}")
    open_doors = [k for k in AUTH_VARS if k not in env]
    if open_doors and not args.allow_unauthenticated:
        for key in open_doors:
            print(f"Not deploying: no {key} in {args.env_file.name}, so {AUTH_VARS[key]}.", file=sys.stderr)
        print("Run `terraform apply` (it writes both to .env), or pass --allow-unauthenticated to deploy anyway.",
              file=sys.stderr)
        return 2
    for key in open_doors:
        print(f"WARNING: no {key}, so {AUTH_VARS[key]} (--allow-unauthenticated).")

    vercel = shutil.which("vercel")
    cmd = build_command(env, temporary=args.temporary, vercel="vercel" if args.dry_run or not vercel else vercel)
    if args.dry_run:
        print(masked(cmd))
        return 0
    if not vercel:
        sys.exit("Vercel CLI not found: npm i -g vercel (then `vercel login`, unless you use --temporary).")
    check_ignore_file()
    print("Running: " + masked([Path(cmd[0]).name, *cmd[1:]]), flush=True)

    code, stdout, aliases = run(cmd, list(env.values()))
    urls = URL.findall(stdout)
    if code != 0:
        if stdout.strip():
            print(stdout.strip())
        print(f"vercel deploy failed (exit {code}).", file=sys.stderr)
        return code
    if not urls:
        print(stdout.strip() or "vercel printed no deployment URL; see `vercel ls`.")
        return 0
    deployment = urls[0].rstrip("/")
    print(f"\nDeployment URL: {deployment}")
    for extra in urls[1:]:
        print(f"Also printed by vercel: {extra}")
    stable = (aliases[0] if aliases else deployment).rstrip("/")
    print(f"Dashboard:      {stable}/")
    print(f"MCP endpoint:   {stable}/mcp   (set mcp_endpoint in terraform/terraform.tfvars, then make tf-apply)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
