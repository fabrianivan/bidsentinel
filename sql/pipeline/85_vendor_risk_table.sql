-- Streamhouse current state: one row per vendor, upsert on a compacted topic, served as a
-- Lightning Table (Terraform: confluent_rtce_topic) to the agent and the dashboard.
CREATE TABLE IF NOT EXISTS vendor_risk_state (
  `vendor_id` STRING NOT NULL,
  `vendor_name` STRING,
  `tenders_flagged` BIGINT,
  `freeze_findings` BIGINT,
  `clarify_findings` BIGINT,
  `max_risk_score` DOUBLE,
  `auditor_confirmed` BIGINT,
  `auditor_dismissed` BIGINT,
  `last_flagged_tender` STRING,
  `watch_status` STRING,
  PRIMARY KEY (`vendor_id`) NOT ENFORCED
)
DISTRIBUTED BY (`vendor_id`) INTO 1 BUCKETS
WITH (
  'changelog.mode' = 'upsert',
  'kafka.cleanup-policy' = 'compact'
);
