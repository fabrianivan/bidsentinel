-- One row per investigated tender. An explicit table (not CTAS) so the job that fills
-- it can be replaced, for example after an MCP endpoint change, without losing data.
CREATE TABLE IF NOT EXISTS cases (
  `signal_id` STRING,
  `tender_id` STRING,
  `flags` STRING,
  `vendor_ids` STRING,
  `status` STRING,
  `response` STRING
);
