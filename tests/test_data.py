from collections import Counter

import sentinel_data as d


def test_only_the_ring_shares_ips_directors_or_addresses():
    for attr in ("ip", "director_id", "address"):
        shared = {k for k, n in Counter(getattr(v, attr) for v in d.VENDORS.values()).items() if n > 1}
        owners = {v.vendor_id for v in d.VENDORS.values() if getattr(v, attr) in shared}
        assert owners <= {"V-901", "V-902", "V-903", "V-950"}, (attr, owners)


def test_every_category_has_enough_honest_vendors():
    for category, vendors in d.HONEST_VENDORS_BY_CATEGORY.items():
        assert len(vendors) >= 3, category


def test_ring_story_is_discoverable_through_the_registry():
    rel = d.related_vendors("V-903")
    assert rel["director"]["former_directorships"][0]["vendor_blacklisted"] is True
    assert {r["vendor_id"] for r in rel["related_vendors"]} >= {"V-901", "V-902", "V-950"}
    hist = d.bid_history("V-901")
    assert hist["most_frequent_co_bidders"][0]["vendor_id"] == "V-902"
    assert hist["average_bid_pct_of_estimate"] > 96


def test_benign_outlier_has_a_clean_record():
    assert d.related_vendors("V-012")["related_vendors"] == []
    assert not d.VENDORS["V-012"].blacklisted
    assert d.search_cases("ABNORMALLY_LOW_BID manufacturer")[0]["outcome"] == "NO_WRONGDOING"


def test_past_cases_match_the_cartel_flags():
    ids = [c["case_id"] for c in d.search_cases("SHARED_DIRECTOR ESTIMATE_HUGGING bid rotation")]
    assert "AC-2024-031" in ids


def test_indonesian_locale_keeps_the_same_story(monkeypatch):
    import importlib
    monkeypatch.setenv("BIDSENTINEL_LOCALE", "id")
    try:
        idd = importlib.reload(d)
        assert idd.CURRENCY == "IDR" and idd.VENDORS["V-901"].name.startswith("PT ")
        assert {r["vendor_id"] for r in idd.related_vendors("V-903")["related_vendors"]} >= {"V-901", "V-902", "V-950"}
        assert all("Westhaven" not in c["title"] + c["finding"] for c in idd.PAST_CASES)
    finally:
        monkeypatch.setenv("BIDSENTINEL_LOCALE", "en")
        importlib.reload(d)
