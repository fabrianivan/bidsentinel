# ---------------------------------------------------------------------------
# Identities. Three service accounts, each with only the access it needs:
#   statements-runner  the principal Flink jobs run as (reads/writes topics, models)
#   flink-manager      owns the Flink API key; may submit statements *as* the runner
#   app                Kafka + Schema Registry access for the generator, dashboard, MCP server
# ---------------------------------------------------------------------------

resource "confluent_service_account" "statements_runner" {
  display_name = "${var.name}-statements-runner"
  description  = "BidSentinel: principal that runs the Flink statements"
}

resource "confluent_service_account" "flink_manager" {
  display_name = "${var.name}-flink-manager"
  description  = "BidSentinel: submits Flink statements (Terraform, tools/flink.py)"
}

resource "confluent_service_account" "app" {
  display_name = "${var.name}-app"
  description  = "BidSentinel: generator, dashboard and MCP server"
}

resource "confluent_role_binding" "statements_runner_environment_admin" {
  principal   = "User:${confluent_service_account.statements_runner.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.this.resource_name
}

resource "confluent_role_binding" "flink_manager_flink_admin" {
  principal   = "User:${confluent_service_account.flink_manager.id}"
  role_name   = "FlinkAdmin"
  crn_pattern = confluent_environment.this.resource_name
}

# Lets flink-manager submit statements that run as statements-runner.
resource "confluent_role_binding" "flink_manager_assigner" {
  principal   = "User:${confluent_service_account.flink_manager.id}"
  role_name   = "Assigner"
  crn_pattern = "${data.confluent_organization.this.resource_name}/service-account=${confluent_service_account.statements_runner.id}"
}

resource "confluent_role_binding" "app_cluster_admin" {
  principal   = "User:${confluent_service_account.app.id}"
  role_name   = "CloudClusterAdmin"
  crn_pattern = confluent_kafka_cluster.this.rbac_crn
}

resource "confluent_role_binding" "app_subjects_write" {
  principal   = "User:${confluent_service_account.app.id}"
  role_name   = "DeveloperWrite"
  crn_pattern = "${data.confluent_schema_registry_cluster.this.resource_name}/subject=*"
}

resource "confluent_role_binding" "app_subjects_read" {
  principal   = "User:${confluent_service_account.app.id}"
  role_name   = "DeveloperRead"
  crn_pattern = "${data.confluent_schema_registry_cluster.this.resource_name}/subject=*"
}

# Role bindings take a short while to propagate; creating keys and topics right away
# can fail with 403. One pause here avoids a flaky first apply.
resource "time_sleep" "rbac_propagation" {
  create_duration = "60s"

  depends_on = [
    confluent_role_binding.statements_runner_environment_admin,
    confluent_role_binding.flink_manager_flink_admin,
    confluent_role_binding.flink_manager_assigner,
    confluent_role_binding.app_cluster_admin,
    confluent_role_binding.app_subjects_write,
    confluent_role_binding.app_subjects_read,
  ]
}

resource "confluent_api_key" "app_kafka" {
  display_name = "${var.name}-app-kafka"
  description  = "Kafka API key for the BidSentinel apps"

  owner {
    id          = confluent_service_account.app.id
    api_version = confluent_service_account.app.api_version
    kind        = confluent_service_account.app.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.this.id
    api_version = confluent_kafka_cluster.this.api_version
    kind        = confluent_kafka_cluster.this.kind

    environment {
      id = confluent_environment.this.id
    }
  }

  depends_on = [time_sleep.rbac_propagation]
}

resource "confluent_api_key" "app_schema_registry" {
  display_name = "${var.name}-app-schema-registry"
  description  = "Schema Registry API key for the BidSentinel apps"

  owner {
    id          = confluent_service_account.app.id
    api_version = confluent_service_account.app.api_version
    kind        = confluent_service_account.app.kind
  }

  managed_resource {
    id          = data.confluent_schema_registry_cluster.this.id
    api_version = data.confluent_schema_registry_cluster.this.api_version
    kind        = data.confluent_schema_registry_cluster.this.kind

    environment {
      id = confluent_environment.this.id
    }
  }

  depends_on = [time_sleep.rbac_propagation]
}

resource "confluent_api_key" "flink" {
  display_name = "${var.name}-flink"
  description  = "Flink API key used by Terraform and tools/flink.py"

  owner {
    id          = confluent_service_account.flink_manager.id
    api_version = confluent_service_account.flink_manager.api_version
    kind        = confluent_service_account.flink_manager.kind
  }

  managed_resource {
    id          = data.confluent_flink_region.this.id
    api_version = data.confluent_flink_region.this.api_version
    kind        = data.confluent_flink_region.this.kind

    environment {
      id = confluent_environment.this.id
    }
  }

  depends_on = [time_sleep.rbac_propagation]
}

# Global API key for the Lightning Table: the agent's Real-Time Context Engine connection and
# the dashboard's Lightning query API both use it. Owned by the app service account, so it can
# read only what that account may read (the Kafka cluster and Schema Registry subjects).
resource "confluent_api_key" "app_global" {
  count        = local.lightning_enabled ? 1 : 0
  display_name = "${var.name}-app-global"
  description  = "Global API key for Lightning Table queries (Real-Time Context Engine, query API)"

  owner {
    id          = confluent_service_account.app.id
    api_version = confluent_service_account.app.api_version
    kind        = confluent_service_account.app.kind
  }

  managed_resource {
    id          = "global"
    api_version = "global/v1"
    kind        = "Global"
  }

  depends_on = [time_sleep.rbac_propagation]
}
