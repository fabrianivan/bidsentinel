# BidSentinel task runner. `make help` lists the targets.
PY      ?= .venv/bin/python
TF      ?= terraform -chdir=terraform

.PHONY: help install test dry-run rup generator mcp deploy-vercel tunnel dashboard pipeline rotate-mcp statements \
        tf-init tf-plan tf-apply tf-pause tf-resume tf-destroy

help: ## List targets
	@grep -E '^[a-z-]+:.*## ' Makefile | awk 'BEGIN {FS = ":.*## "} {printf "  %-12s %s\n", $$1, $$2}'

install: ## Create .venv and install app + dev dependencies
	python3 -m venv .venv
	$(PY) -m pip install -r requirements.txt -r requirements-dev.txt

test: ## Run the unit tests (no cloud access)
	$(PY) -m pytest -q

dry-run: ## Print simulated events without Kafka, with a cartel injected
	$(PY) bid_generator.py --dry-run --inject cartel --duration 90

rup: ## Fetch public SIRUP RUP packages (data/rup_public_2026.json) to use as tenders
	$(PY) tools/load_rup.py --year 2026

generator: ## Stream tenders and bids to Kafka (control API on :8090 for the dashboard)
	$(PY) bid_generator.py --control-port 8090

mcp: ## Run the agent's MCP tool server on :8000
	$(PY) mcp_server.py

deploy-vercel: ## Deploy the MCP tools + dashboard to Vercel (region cle1; run `vercel login` first)
	$(PY) tools/deploy_vercel.py

tunnel: ## Expose the MCP server publicly (prints the https URL)
	cloudflared tunnel --url http://localhost:8000

dashboard: ## Live dashboard on http://127.0.0.1:8080
	$(PY) dashboard/app.py

pipeline: ## Without Terraform: run sql/pipeline/*.sql through the Flink REST API
	$(PY) tools/flink.py pipeline

rotate-mcp: ## Without Terraform: point the MCP connection at MCP_ENDPOINT, restart the agent job
	$(PY) tools/flink.py rotate-mcp

statements: ## List the Flink statements tools/flink.py created
	$(PY) tools/flink.py list

tf-init: ## terraform init
	$(TF) init

tf-plan: ## terraform plan
	$(TF) plan

tf-apply: ## Create/update everything (set mcp_endpoint in terraform/terraform.tfvars for the agent)
	$(TF) apply

tf-pause: ## Stop the long-running Flink jobs (stops CFU billing, keeps state)
	$(TF) apply -var pipeline_running=false

tf-resume: ## Resume the Flink jobs from where they stopped
	$(TF) apply -var pipeline_running=true

tf-destroy: ## Delete the whole environment
	$(TF) destroy
