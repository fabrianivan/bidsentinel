# ---------------------------------------------------------------------------
# Environment, Kafka, Schema Registry and Flink
# ---------------------------------------------------------------------------

data "confluent_organization" "this" {}

resource "confluent_environment" "this" {
  display_name = var.name

  stream_governance {
    package = var.stream_governance_package
  }
}

resource "confluent_kafka_cluster" "this" {
  display_name = "${var.name}-kafka"
  availability = "SINGLE_ZONE"
  cloud        = var.cloud
  region       = var.region

  dynamic "basic" {
    for_each = var.kafka_cluster_type == "basic" ? [1] : []
    content {}
  }

  dynamic "standard" {
    for_each = var.kafka_cluster_type == "standard" ? [1] : []
    content {}
  }

  environment {
    id = confluent_environment.this.id
  }
}

# Schema Registry is provisioned automatically with the environment's first cluster.
data "confluent_schema_registry_cluster" "this" {
  environment {
    id = confluent_environment.this.id
  }

  depends_on = [confluent_kafka_cluster.this]
}

data "confluent_flink_region" "this" {
  cloud  = var.cloud
  region = var.region
}

resource "confluent_flink_compute_pool" "this" {
  display_name = "${var.name}-flink"
  cloud        = var.cloud
  region       = var.region
  max_cfu      = var.flink_max_cfu

  environment {
    id = confluent_environment.this.id
  }
}

# Shared secret between the Flink MCP connection and mcp_server.py.
resource "random_password" "mcp_token" {
  length  = 40
  special = false
}

# Required in the X-Action-Token header to record auditor decisions once the dashboard
# runs on a public URL. The Simulate buttons stay open (throttled, capped by the generator).
resource "random_password" "dashboard_action_token" {
  length  = 24
  special = false
}
