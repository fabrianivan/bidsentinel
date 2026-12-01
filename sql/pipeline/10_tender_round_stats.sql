-- Per-tender statistics for each bidding round. Rounds are aligned to the wall clock,
-- like tumbling windows, so one window holds exactly one round of tenders.
-- round_seconds must equal the generator's --round-seconds. SECOND(4) allows rounds over 99 s.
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
FROM TABLE(TUMBLE(TABLE `bids`, DESCRIPTOR($rowtime), INTERVAL '${round_seconds}' SECOND(4)))
GROUP BY window_start, window_end, tender_id;
