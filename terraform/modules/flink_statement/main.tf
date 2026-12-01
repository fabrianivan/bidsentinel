# One Flink SQL statement on Confluent Cloud, with three lifecycle switches:
#   stopped                 stop/resume a long-running job (CTAS / INSERT) without losing its state
#   replace_trigger         any change to this value deletes and re-creates the statement
#   ignore_statement_drift  for statements holding secrets: Confluent stores them rewritten
#                           ('token' = '******', options reordered), so the text read back never
#                           matches the config. Without this, every apply would re-create them.

terraform {
  required_providers {
    confluent = {
      source = "confluentinc/confluent"
    }
  }
}

variable "name" {
  description = "Statement name (lowercase letters, digits, hyphens)."
  type        = string
}

variable "statement" {
  description = "One SQL statement."
  type        = string
}

variable "stopped" {
  description = "Stop (true) or run (false) the statement. Only meaningful for CTAS / INSERT."
  type        = bool
  default     = false
}

variable "replace_trigger" {
  description = "Changing this value forces the statement to be re-created."
  type        = string
  default     = ""
}

variable "ignore_statement_drift" {
  description = "Ignore differences between the configured and the stored statement text (use for secrets)."
  type        = bool
  default     = false
}

variable "flink" {
  description = "Where and as whom the statement runs."
  type = object({
    organization_id = string
    environment_id  = string
    compute_pool_id = string
    principal_id    = string
    rest_endpoint   = string
    api_key         = string
    api_secret      = string
    catalog         = string
    database        = string
  })
}

resource "terraform_data" "replace_trigger" {
  input = var.replace_trigger
}

# Statements created before ignore_statement_drift existed had no count.
moved {
  from = confluent_flink_statement.this
  to   = confluent_flink_statement.this[0]
}

resource "confluent_flink_statement" "this" {
  count = var.ignore_statement_drift ? 0 : 1

  organization {
    id = var.flink.organization_id
  }

  environment {
    id = var.flink.environment_id
  }

  compute_pool {
    id = var.flink.compute_pool_id
  }

  principal {
    id = var.flink.principal_id
  }

  rest_endpoint  = var.flink.rest_endpoint
  statement_name = var.name
  statement      = var.statement
  stopped        = var.stopped

  properties = {
    "sql.current-catalog"  = var.flink.catalog
    "sql.current-database" = var.flink.database
  }

  credentials {
    key    = var.flink.api_key
    secret = var.flink.api_secret
  }

  lifecycle {
    replace_triggered_by = [terraform_data.replace_trigger]
  }
}

resource "confluent_flink_statement" "redacted" {
  count = var.ignore_statement_drift ? 1 : 0

  organization {
    id = var.flink.organization_id
  }

  environment {
    id = var.flink.environment_id
  }

  compute_pool {
    id = var.flink.compute_pool_id
  }

  principal {
    id = var.flink.principal_id
  }

  rest_endpoint  = var.flink.rest_endpoint
  statement_name = var.name
  statement      = var.statement
  stopped        = var.stopped

  properties = {
    "sql.current-catalog"  = var.flink.catalog
    "sql.current-database" = var.flink.database
  }

  credentials {
    key    = var.flink.api_key
    secret = var.flink.api_secret
  }

  lifecycle {
    replace_triggered_by = [terraform_data.replace_trigger]
    ignore_changes       = [statement]
  }
}

output "name" {
  value = var.name
}
