"""Python reference implementation of sql/pipeline/10 + 20, used to test the generator."""

from collections import defaultdict


def flag_tenders(bids: list[dict]) -> dict[str, list[str]]:
    by_tender = defaultdict(list)
    for b in bids:
        by_tender[b["tender_id"]].append(b)
    out = {}
    for tid, rows in by_tender.items():
        est = max(r["owner_estimate"] for r in rows)
        n_bids, n_vendors = len(rows), len({r["vendor_id"] for r in rows})
        n_directors, n_ips = len({r["director_id"] for r in rows}), len({r["submitter_ip"] for r in rows})
        min_bid = min(r["amount"] for r in rows)
        late = sum(r["seconds_before_close"] <= 15 for r in rows)
        new = sum(r["vendor_age_days"] < 30 for r in rows)
        out[tid] = [f for f, hit in (
            ("SHARED_DIRECTOR", n_directors < n_vendors),
            ("SHARED_IP", n_ips < n_vendors),
            ("ESTIMATE_HUGGING", n_vendors >= 3 and min_bid >= 0.97 * est),
            ("LATE_BURST", n_bids >= 3 and 2 * late > n_bids),
            ("NEW_VENDOR", new > 0),
            ("ABNORMALLY_LOW_BID", min_bid < 0.6 * est),
        ) if hit]
    return out
