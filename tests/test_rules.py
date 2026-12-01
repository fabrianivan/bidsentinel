import time

import pytest

import bid_generator as g
from rules import flag_tenders

CARTEL = {"SHARED_DIRECTOR", "SHARED_IP", "ESTIMATE_HUGGING", "LATE_BURST", "NEW_VENDOR"}


def scheduled_bids(sim):
    return [e[4] for e in sim.events if e[2] == "bids"]


def tender_bid_on_by(sim, vendor_id, max_pct=1.0):
    """The scenario's tender: V-903 only bids in the cartel; V-012's 52% bid only in the outlier."""
    return next(b["tender_id"] for b in scheduled_bids(sim)
                if b["vendor_id"] == vendor_id and b["amount"] <= max_pct * b["owner_estimate"])


@pytest.fixture
def sim():
    return g.Simulator(g.DryRunSink(), round_s=60, tenders_per_round=5, seed=7, quiet=True)


def test_normal_traffic_raises_no_flags(sim):
    base = int(time.time() // 60) + 2
    for r in range(100):
        sim.schedule_round(base + r)
    flags = flag_tenders(scheduled_bids(sim))
    assert len(flags) == 500
    assert all(f == [] for f in flags.values())


def test_cartel_raises_all_collusion_flags(sim):
    sim.inject_cartel()
    assert set(flag_tenders(scheduled_bids(sim))[tender_bid_on_by(sim, "V-903")]) == CARTEL


def test_outlier_raises_only_abnormally_low_bid(sim):
    sim.inject_outlier()
    assert flag_tenders(scheduled_bids(sim))[tender_bid_on_by(sim, "V-012", max_pct=0.6)] == ["ABNORMALLY_LOW_BID"]


def test_every_bid_lands_inside_its_tenders_round(sim):
    sim.inject_cartel()
    sim.inject_outlier()
    tenders = {e[4]["tender_id"]: e[4] for e in sim.events if e[2] == "tenders"}
    for due, _, topic, _, value in sim.events:
        if topic == "bids":
            t = tenders[value["tender_id"]]
            assert t["opens_at"] <= due * 1000 < t["closes_at"]
