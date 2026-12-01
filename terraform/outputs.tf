output "environment_id" {
  value = confluent_environment.this.id
}

output "kafka_cluster_id" {
  value = confluent_kafka_cluster.this.id
}

output "kafka_bootstrap" {
  value = confluent_kafka_cluster.this.bootstrap_endpoint
}

output "schema_registry_url" {
  value = data.confluent_schema_registry_cluster.this.rest_endpoint
}

output "flink_compute_pool_id" {
  value = confluent_flink_compute_pool.this.id
}

output "flink_rest_endpoint" {
  value = data.confluent_flink_region.this.rest_endpoint
}

output "statements_runner_id" {
  value = confluent_service_account.statements_runner.id
}

output "console_url" {
  value = "https://confluent.cloud/environments/${confluent_environment.this.id}/clusters/${confluent_kafka_cluster.this.id}"
}

output "agent_enabled" {
  value = local.agent_enabled
}

output "next_step" {
  value = local.agent_enabled ? (
    "Agent stage is live. Start bid_generator.py and the dashboard, then inject a scenario."
    ) : (
    "Stage 1 done. Start mcp_server.py + a tunnel, then: terraform apply -var mcp_endpoint=https://<tunnel-host>/mcp"
  )
}

output "mcp_api_key" {
  description = "Bearer token mcp_server.py expects (also written to .env)."
  value       = random_password.mcp_token.result
  sensitive   = true
}
