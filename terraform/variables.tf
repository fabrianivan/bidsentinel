variable "confluent_cloud_api_key" {
  description = "Cloud API key (resource management). Null = read CONFLUENT_CLOUD_API_KEY."
  type        = string
  default     = null
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Cloud API secret. Null = read CONFLUENT_CLOUD_API_SECRET."
  type        = string
  default     = null
  sensitive   = true
}

variable "name" {
  description = "Prefix for every resource; also the environment's display name (= Flink catalog)."
  type        = string
  default     = "bidsentinel"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,30}$", var.name))
    error_message = "Use 3-31 lowercase letters, digits or hyphens, starting with a letter."
  }
}

variable "cloud" {
  description = "Cloud provider for Kafka and Flink: AWS, GCP or AZURE. Managed Claude models need AWS."
  type        = string
  default     = "AWS"

  validation {
    condition     = contains(["AWS", "GCP", "AZURE"], var.cloud)
    error_message = "cloud must be AWS, GCP or AZURE."
  }
}

variable "region" {
  description = "Cloud region. Must support Flink and Managed Model Inference (run SHOW MODELS to check)."
  type        = string
  default     = "us-east-2"
}

variable "kafka_cluster_type" {
  description = "basic (cheapest, fine for the demo) or standard."
  type        = string
  default     = "basic"

  validation {
    condition     = contains(["basic", "standard"], var.kafka_cluster_type)
    error_message = "kafka_cluster_type must be basic or standard."
  }
}

variable "stream_governance_package" {
  description = "Schema Registry package for the environment."
  type        = string
  default     = "ESSENTIALS"
}

variable "flink_max_cfu" {
  description = "Upper bound for the Flink compute pool (billing scales with actual use)."
  type        = number
  default     = 10
}

variable "llm_model" {
  description = "Managed model for the agent, without the 'system.' prefix (see SHOW MODELS)."
  type        = string
  default     = "anthropic.claude-sonnet-4-6"
}

variable "round_seconds" {
  description = "Tender round length. Must equal bid_generator.py --round-seconds."
  type        = number
  default     = 60

  validation {
    condition     = var.round_seconds >= 40 && var.round_seconds <= 3600
    error_message = "round_seconds must be 40-3600: the generator needs at least 40 s per round for normal traffic and scenarios."
  }
}

variable "mcp_endpoint" {
  description = <<-EOT
    Public URL of mcp_server.py, ending in /mcp (for example a cloudflared quick tunnel).
    Empty = stage 1: everything except the agent. Changing it later drops and recreates
    the MCP connection and restarts the agent job.
  EOT
  type        = string
  default     = ""

  validation {
    condition     = var.mcp_endpoint == "" || can(regex("^https://.+/mcp$", var.mcp_endpoint))
    error_message = "mcp_endpoint must be empty or an https URL ending in /mcp."
  }
}

variable "mcp_connection_name" {
  description = "Name of the Flink MCP connection (hyphens allowed, no underscores)."
  type        = string
  default     = "bidsentinel-mcp"
}

variable "pipeline_running" {
  description = "false = stop the long-running Flink jobs (stops CFU billing); true = resume them."
  type        = bool
  default     = true
}

variable "slack_webhook_url" {
  description = "Optional Slack incoming webhook for FREEZE_AWARD alerts (written to .env)."
  type        = string
  default     = ""
  sensitive   = true
}

variable "dotenv_path" {
  description = "Where to write the generated .env for the Python apps. Empty = do not write one."
  type        = string
  default     = "../.env"
}

variable "lightning_tables" {
  description = "Serve vendor_risk_state as a Lightning Table and give the agent the Real-Time Context Engine (AWS only)."
  type        = bool
  default     = true
}

variable "data_locale" {
  description = "Synthetic vendor world: en (fictional EMEA) or id (fictional Indonesian, for SIRUP tenders). Written to .env."
  type        = string
  default     = "en"

  validation {
    condition     = contains(["en", "id"], var.data_locale)
    error_message = "data_locale must be en or id."
  }
}

variable "rup_data_path" {
  description = "Public SIRUP RUP packages to use as tenders (tools/load_rup.py output, e.g. data/rup_public_2026.json). Empty = synthetic tenders."
  type        = string
  default     = ""
}
