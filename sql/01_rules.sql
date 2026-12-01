-- =============================================================================
-- BidSentinel, step 1: red-flag rules
--
-- Run in a Confluent Cloud Flink SQL workspace (same environment and cluster as
-- the topics), one statement at a time, after bid_generator.py has been running
-- for about a minute so the `tenders` and `bids` tables exist.
--
-- The TUMBLE interval must equal the generator's --round-seconds (default 60 s).
-- Rounds are aligned to the wall clock, like Flink's tumbling windows, so one
-- window holds exactly one round of tenders.
-- =============================================================================


-- 1. Per-tender statistics for each bidding round --------------------------------
CREATE TABLE tender_round_stats AS
SELECT
  window_start,
  window_end,
  tender_id,
  MAX(owner_estimate)                                          AS owner_estimate,
  COUNT(*)                                                     AS n_bids,
  COUNT(DISTINCT vendor_id)                                    AS n_vendors,
  COUNT(DISTINCT director_id)                                  AS n_directors,
  COUNT(DISTINCT submitter_ip)                                 AS n_ips,
  MIN(amount)                                                  AS min_bid,
  MAX(amount)                                                  AS max_bid,
  SUM(CASE WHEN seconds_before_close <= 15 THEN 1 ELSE 0 END)  AS late_bids,
  SUM(CASE WHEN vendor_age_days < 30 THEN 1 ELSE 0 END)        AS new_vendors,
  LISTAGG(vendor_id, ',')                                      AS vendor_ids
FROM TABLE(TUMBLE(TABLE `bids`, DESCRIPTOR($rowtime), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end, tender_id;


-- 2. Apply the rules; keep only tenders that raised at least one flag -------------
--    signal_summary is the plain-language prompt the agent receives.
CREATE TABLE risk_signals AS
SELECT
  tender_id AS signal_id,
  tender_id,
  agency,
  title,
  category,
  owner_estimate,
  n_bids,
  n_vendors,
  min_pct,
  max_pct,
  flags,
  CONCAT(
    'Tender ', tender_id, ' "', title, '" (', agency, ', category ', category, ') has just closed. ',
    CAST(n_bids AS STRING), ' bids from ', CAST(n_vendors AS STRING), ' vendors: ', vendor_ids, '. ',
    'Owner estimate: EUR ', CAST(CAST(owner_estimate AS BIGINT) AS STRING), '. ',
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
  FROM tender_round_stats s
  JOIN `tenders` t ON s.tender_id = t.tender_id
)
WHERE flags <> '';


-- 3. Check it: normal traffic raises nothing. Type `c` (cartel) or `o` (outlier)
--    in the generator and a row appears here about a minute later.
SELECT signal_id, flags, min_pct, max_pct, n_vendors FROM risk_signals;
