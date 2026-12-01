# ---------------------------------------------------------------------------
# Topics and schemas. One partition each: Flink's watermark is the minimum across
# partitions, and idle partitions would hold back the window that closes each round.
# The Avro schemas in ../schemas are the single source of truth for the generator,
# the dashboard and Flink (which infers the `tenders` and `bids` tables from them).
# ---------------------------------------------------------------------------

locals {
  topics = {
    tenders           = { retention_ms = 7 * 24 * 3600 * 1000, schema = "tender.avsc" }
    bids              = { retention_ms = 7 * 24 * 3600 * 1000, schema = "bid.avsc" }
    auditor_decisions = { retention_ms = -1, schema = "auditor_decision.avsc" } # audit trail: keep forever
  }
}

resource "confluent_kafka_topic" "this" {
  for_each = local.topics

  kafka_cluster {
    id = confluent_kafka_cluster.this.id
  }

  topic_name       = each.key
  partitions_count = 1
  rest_endpoint    = confluent_kafka_cluster.this.rest_endpoint

  config = {
    "retention.ms" = tostring(each.value.retention_ms)
  }

  credentials {
    key    = confluent_api_key.app_kafka.id
    secret = confluent_api_key.app_kafka.secret
  }
}

resource "confluent_schema" "this" {
  for_each = local.topics

  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.this.id
  }

  rest_endpoint = data.confluent_schema_registry_cluster.this.rest_endpoint
  subject_name  = "${each.key}-value"
  format        = "AVRO"
  schema        = file("${path.module}/../schemas/${each.value.schema}")

  credentials {
    key    = confluent_api_key.app_schema_registry.id
    secret = confluent_api_key.app_schema_registry.secret
  }

  depends_on = [confluent_kafka_topic.this]
}
