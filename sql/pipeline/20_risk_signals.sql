-- Red-flag rules. Only tenders that raise at least one flag become a risk signal;
-- signal_summary is the plain-language prompt the agent receives.
-- Reads rounds from the latest offset: when Terraform rebuilds this table after a rule
-- change, old rounds are not replayed, so the agent never re-investigates (or re-alerts on)
-- tenders it has already judged. (tenders is read in full: the join needs every tender.)
-- read-uncommitted: see upstream rows immediately instead of waiting ~1 min for Flink's
-- transaction commit (at-least-once; a row can repeat after a rare job failure).
CREATE TABLE risk_signals AS
SELECT
  tender_id AS signal_id,
  tender_id,
  agency,
  title,
  category,
  owner_estimate,
  currency,
  n_bids,
  n_vendors,
  min_pct,
  max_pct,
  vendor_ids,
  flags,
  CONCAT(
    'Tender ', tender_id, ' "', title, '" (', agency, ', category ', category, ') has just closed. ',
    CAST(n_bids AS STRING), ' bids from ', CAST(n_vendors AS STRING), ' vendors: ', vendor_ids, '. ',
    'Owner estimate (budget ceiling): ', currency, ' ', CAST(CAST(owner_estimate AS BIGINT) AS STRING), '. ',
    'Lowest bid ', CAST(min_pct AS STRING), '% of the estimate, highest ', CAST(max_pct AS STRING), '%. ',
    'Distinct directors among bidders: ', CAST(n_directors AS STRING), '. ',
    'Distinct submitter IP addresses: ', CAST(n_ips AS STRING), '. ',
    'Bids in the final 15 seconds: ', CAST(late_bids AS STRING), '. ',
    'Bidders registered less than 30 days ago: ', CAST(new_vendors AS STRING), '. ',
    'Red flags raised by the rules: ', flags, '.'
  ) AS signal_summary
FROM (
  SELECT
    s.tender_id,
    t.agency,
    t.title,
    t.category,
    t.currency,
    s.owner_estimate,
    s.n_bids,
    s.n_vendors,
    s.n_directors,
    s.n_ips,
    s.late_bids,
    s.new_vendors,
    s.vendor_ids,
    ROUND(100 * s.min_bid / s.owner_estimate, 1) AS min_pct,
    ROUND(100 * s.max_bid / s.owner_estimate, 1) AS max_pct,
    CONCAT_WS(',',
      CASE WHEN s.n_directors < s.n_vendors THEN 'SHARED_DIRECTOR' END,
      CASE WHEN s.n_ips < s.n_vendors THEN 'SHARED_IP' END,
      CASE WHEN s.n_vendors >= 3 AND s.min_bid >= 0.97 * s.owner_estimate THEN 'ESTIMATE_HUGGING' END,
      CASE WHEN s.n_bids >= 3 AND 2 * s.late_bids > s.n_bids THEN 'LATE_BURST' END,
      CASE WHEN s.new_vendors > 0 THEN 'NEW_VENDOR' END,
      CASE WHEN s.min_bid < 0.6 * s.owner_estimate THEN 'ABNORMALLY_LOW_BID' END
    ) AS flags
  FROM tender_round_stats /*+ OPTIONS('scan.startup.mode' = 'latest-offset', 'kafka.consumer.isolation-level' = 'read-uncommitted') */ s
  JOIN `tenders` t ON s.tender_id = t.tender_id
)
WHERE flags <> '';
