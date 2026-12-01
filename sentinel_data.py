"""Synthetic procurement world shared by bid_generator.py and mcp_server.py.

Everything comes from a fixed seed, so the generator (which publishes bids to Kafka)
and the MCP server (the "company registry" the agent queries) agree on the same
vendors, directors and bid history without sharing any files.

All agencies, companies and people here are fictional.
"""

from __future__ import annotations

import os
import random
from dataclasses import asdict, dataclass, field
from datetime import date, timedelta
from pathlib import Path

try:  # every process (generator, MCP server) must see the same BIDSENTINEL_LOCALE, so read .env here
    from dotenv import load_dotenv

    load_dotenv(Path(__file__).resolve().with_name(".env"))
except ImportError:  # pragma: no cover
    pass

SEED = 42
# "en" (default): fictional EMEA world. "id": fictional Indonesian vendors and people, for use
# with real public SIRUP tenders (tools/load_rup.py). Set the same value for every process.
LOCALE = os.environ.get("BIDSENTINEL_LOCALE", "en").lower()
CURRENCY = "IDR" if LOCALE == "id" else "EUR"

# category -> (agency, (min_estimate, max_estimate), name suffix, tender titles)
CATEGORIES: dict[str, tuple[str, tuple[int, int], str, list[str]]] = {
    "road_maintenance": (
        "Westhaven City Roads Department",
        (250_000, 900_000),
        "Civil Works",
        ["Resurfacing of Ring Road section", "Pothole repair framework", "Bridge deck rehabilitation",
         "Cycle lane construction", "Winter road gritting contract"],
    ),
    "medical_supplies": (
        "Northshire Health Authority",
        (40_000, 200_000),
        "Medical",
        ["Nitrile examination gloves", "Surgical masks framework", "Infusion sets supply",
         "Wound care consumables", "Sterile syringe supply"],
    ),
    "it_services": (
        "Lindmark Digital Services Agency",
        (80_000, 400_000),
        "Systems",
        ["Citizen portal maintenance", "Cloud migration support", "Helpdesk outsourcing",
         "Security operations monitoring", "Records digitisation"],
    ),
    "school_construction": (
        "Eastvale Education Board",
        (500_000, 2_000_000),
        "Builders",
        ["Primary school extension", "Sports hall construction", "Roof replacement programme",
         "Classroom modular units", "Energy retrofit of school buildings"],
    ),
    "office_supplies": (
        "Port of Lindmark Authority",
        (10_000, 60_000),
        "Supplies",
        ["Office paper and toner", "Ergonomic office chairs", "Stationery framework",
         "Printer fleet consumables", "Meeting room furniture"],
    ),
}
if LOCALE == "id":
    CATEGORIES = {
        "road_maintenance": ("Dinas Pekerjaan Umum dan Penataan Ruang – Kota Contoh", (4_000_000_000, 15_000_000_000),
                             "Konstruksi", ["Peningkatan Jalan Lingkar", "Rehabilitasi Jembatan", "Pemeliharaan Berkala Jalan"]),
        "medical_supplies": ("RSUD Kota Contoh", (600_000_000, 3_000_000_000), "Medika",
                             ["Pengadaan Alat Kesehatan", "Pengadaan Bahan Medis Habis Pakai", "Pengadaan Obat"]),
        "it_services": ("Dinas Komunikasi dan Informatika – Kota Contoh", (1_200_000_000, 6_000_000_000), "Teknologi",
                        ["Pengembangan Sistem Informasi", "Pemeliharaan Aplikasi Layanan", "Penguatan Jaringan"]),
        "school_construction": ("Dinas Pendidikan – Kota Contoh", (8_000_000_000, 30_000_000_000), "Bangunan",
                                ["Pembangunan Ruang Kelas Baru", "Rehabilitasi Gedung Sekolah", "Pembangunan Laboratorium"]),
        "office_supplies": ("Sekretariat Daerah – Kota Contoh", (150_000_000, 900_000_000), "Niaga",
                            ["Pengadaan Alat Tulis Kantor", "Pengadaan Perlengkapan Kantor", "Pengadaan Furnitur Kantor"]),
    }
    _PREFIXES = ["Karya", "Bangun", "Mitra", "Sinar", "Cipta", "Nusa", "Bumi", "Duta", "Graha", "Tunas", "Harapan",
                 "Mega", "Putra", "Surya", "Wijaya", "Anugerah", "Bina", "Cahaya", "Delta", "Eka", "Fajar",
                 "Gemilang", "Indah", "Jaya"]
    _LEGAL = ["Utama", "Mandiri", "Sejahtera", "Abadi", "Perkasa", "Lestari"]
    _FIRST = ["Andi", "Budi", "Citra", "Dewi", "Eko", "Fitri", "Gita", "Hadi", "Indra", "Joko", "Kartika", "Lestari",
              "Maya", "Nanda", "Oki", "Putri", "Rina", "Sari", "Teguh", "Umar", "Vina", "Wahyu", "Yanti", "Zaki"]
    _LAST = ["Santoso", "Wijaya", "Hidayat", "Saputra", "Kusuma", "Pratama", "Nugroho", "Siregar", "Lubis",
             "Hasibuan", "Halim", "Gunawan", "Setiawan", "Rahman", "Utomo", "Purnomo", "Susanto", "Tanjung",
             "Nasution", "Harahap", "Sitompul", "Situmorang", "Panjaitan", "Sembiring"]
    _TOWNS = ["Jakarta", "Bandung", "Surabaya", "Makassar"]
else:
    _TOWNS = ["Westhaven", "Lindmark", "Eastvale", "Northshire"]

CATEGORY_NAMES = list(CATEGORIES)


def _company(i: int, suffix: str) -> str:
    if LOCALE == "id":
        return f"{'CV' if i % 4 == 3 else 'PT'} {_PREFIXES[i]} {suffix} {_LEGAL[i % len(_LEGAL)]}"
    return f"{_PREFIXES[i]} {suffix} {_LEGAL[i % len(_LEGAL)]}"


def _address(n: int, i: int) -> str:
    if LOCALE == "id":
        return f"Jl. {_PREFIXES[(i * 5) % 24]} Raya No. {n}, {_TOWNS[i % 4]}"
    return f"{n} {_PREFIXES[(i * 5) % 24]} Street, {_TOWNS[i % 4]}"


if LOCALE != "id":
    _PREFIXES = ["Northwind", "Bluestone", "Harbor", "Oakridge", "Silverline", "Redfern", "Kestrel",
                 "Lakeside", "Granite", "Evergreen", "Pinecrest", "Riverton", "Ashford", "Brightmoor",
                 "Coldwater", "Dunmore", "Fairhaven", "Glenrock", "Highgate", "Ironbridge", "Juniper",
                 "Kingsley", "Larkspur", "Millbrook"]
    _LEGAL = ["Ltd", "BV", "GmbH", "SA", "AB", "Oy"]
    _FIRST = ["Anna", "Pieter", "Sofia", "Lukas", "Marta", "Henrik", "Elena", "Tomas", "Ingrid", "Rafael",
              "Clara", "Matteo", "Nadia", "Oskar", "Lea", "Viktor", "Irene", "Jakob", "Selma", "Dario",
              "Freya", "Bruno", "Alma", "Emil"]
    _LAST = ["Verhoeven", "Lindqvist", "Moreau", "Kowalski", "Brandt", "Rossi", "Novak", "Fischer",
             "Jansen", "Petrov", "Laine", "Duarte", "Haugen", "Keller", "Marchetti", "Sørensen",
             "Varga", "Weber", "Costa", "Nilsson", "Dubois", "Horvat", "Berg", "Schmidt"]


@dataclass
class Vendor:
    vendor_id: str
    name: str
    director_id: str
    director_name: str
    address: str
    ip: str
    registered_days_ago: int
    categories: list[str]
    blacklisted: bool = False
    blacklist_reason: str = ""
    notes: str = ""

    @property
    def registered_on(self) -> str:
        return (date.today() - timedelta(days=self.registered_days_ago)).isoformat()

    def profile(self) -> dict:
        d = asdict(self)
        d.pop("ip")  # the registry does not know submitter IPs; those only appear on bids
        d["registered_on"] = self.registered_on
        return d


@dataclass
class PastTender:
    tender_id: str
    category: str
    agency: str
    title: str
    awarded_on: str
    bids: list[tuple[str, float]]  # (vendor_id, bid as fraction of owner estimate)
    winner: str
    outcome_note: str = ""
    tags: list[str] = field(default_factory=list)


# Director D-0778 used to run a company that is now blacklisted. The agent can only
# find this through the registry tools, not from the bid stream.
FORMER_DIRECTORSHIPS: dict[str, list[dict]] = {
    "D-0778": [{"vendor_id": "V-950", "role": "managing director", "from": "2019-03-01", "to": "2025-02-14"}],
}


def _build_vendors() -> dict[str, Vendor]:
    rng = random.Random(SEED)
    vendors: dict[str, Vendor] = {}

    # 24 honest, long-established vendors, each with its own director, address and IP.
    for i in range(24):
        cats = sorted({CATEGORY_NAMES[i % 5], CATEGORY_NAMES[(i * 2 + 1) % 5]})
        suffix = CATEGORIES[cats[0]][2]
        vid = f"V-{i + 1:03d}"
        vendors[vid] = Vendor(
            vendor_id=vid,
            name=_company(i, suffix),
            director_id=f"D-{100 + i:04d}",
            director_name=f"{_FIRST[i]} {_LAST[(i * 7) % len(_LAST)]}",
            address=_address(rng.randint(1, 180), i),
            ip=f"{['192.0.2', '198.51.100', '203.0.113'][i % 3]}.{10 + i * 7}",
            registered_days_ago=rng.randint(400, 4000),
            categories=cats,
        )

    # Benign outlier: a manufacturer that sells direct, so its bids are genuinely low.
    vendors["V-012"].name = "PT Sinar Medika Manufaktur" if LOCALE == "id" else "Brightwell Medical Manufacturing BV"
    vendors["V-012"].categories = ["medical_supplies"]
    vendors["V-012"].registered_days_ago = 2900
    vendors["V-012"].notes = ("Manufacturer, not a reseller: produces nitrile gloves and masks in its own plant. "
                              "Delivered 14 public contracts on time since 2019; no complaints on file.")

    # Bid-rigging ring in road maintenance.
    if LOCALE == "id":
        names = ["PT Cahaya Jalan Perkasa", "PT Mitra Aspal Mandiri", "PT Puncak Infra Utama", "PT Graha Kontraktor Abadi"]
        d1, d2 = "Joko Simanjuntak", "Ratna Simanjuntak"
        ring_address, addr2, addr3 = "Jl. Tambang No. 48, Bandung", "Ruko Pelabuhan Blok C3, Bandung", "Jl. Gudang No. 7, Bandung"
    else:
        names = ["Apex Roadworks Ltd", "Meridian Paving Co Ltd", "Summit Infra Group Ltd", "Greyline Contracting Ltd"]
        d1, d2 = "Jonas Merle", "Petra Merle"
        ring_address, addr2, addr3 = "48 Quarry Lane, Westhaven", "Unit 3, 11 Harbour Road, Westhaven", "7 Mill Yard, Westhaven"
    vendors["V-901"] = Vendor("V-901", names[0], "D-0777", d1, ring_address,
                              "198.51.100.77", 2100, ["road_maintenance"])
    vendors["V-902"] = Vendor("V-902", names[1], "D-0777", d1,
                              addr2, "203.0.113.200", 1650, ["road_maintenance"])
    vendors["V-903"] = Vendor("V-903", names[2], "D-0778", d2, ring_address,
                              "203.0.113.200", 12, ["road_maintenance"],
                              notes="Registered 12 days ago. No completed public contracts.")
    vendors["V-950"] = Vendor("V-950", names[3], "D-0778", d2,
                              addr3, "198.51.100.90", 3300, ["road_maintenance"],
                              blacklisted=True,
                              blacklist_reason="Debarred 2025-02-14 for 3 years: coordinated bidding on road "
                                               "tenders (audit case AC-2024-031).")
    return vendors


def _build_past_tenders(vendors: dict[str, Vendor]) -> list[PastTender]:
    rng = random.Random(SEED + 1)
    honest_by_cat: dict[str, list[str]] = {c: [] for c in CATEGORY_NAMES}
    for v in vendors.values():
        if v.vendor_id.startswith("V-0"):
            for c in v.categories:
                honest_by_cat[c].append(v.vendor_id)

    past: list[PastTender] = []
    start = date.today() - timedelta(days=720)

    # Ordinary competitive history: lowest bid wins.
    for n in range(90):
        cat = CATEGORY_NAMES[n % 5]
        agency, _, _, titles = CATEGORIES[cat]
        bidders = rng.sample(honest_by_cat[cat], k=min(len(honest_by_cat[cat]), rng.randint(3, 5)))
        bids = [(b, round(rng.uniform(0.74, 0.94), 3)) for b in bidders]
        if cat == "medical_supplies" and "V-012" not in bidders and n % 3 == 0:
            bids.append(("V-012", round(rng.uniform(0.50, 0.60), 3)))
        winner = min(bids, key=lambda x: x[1])[0]
        past.append(PastTender(f"H-{n + 1:04d}", cat, agency, rng.choice(titles),
                               (start + timedelta(days=n * 8)).isoformat(), bids, winner))

    # The ring: the same firms bid together, every bid hugs the estimate, winners take turns.
    agency, _, _, titles = CATEGORIES["road_maintenance"]
    rota = ["V-901", "V-902", "V-950", "V-901", "V-902", "V-950", "V-901", "V-902", "V-901", "V-902"]
    for n, winner in enumerate(rota):
        members = ["V-901", "V-902"] + (["V-950"] if n < 7 else [])  # V-950 drops out once debarred
        bids = [(m, round(rng.uniform(0.975, 0.995), 3)) for m in members if m != winner]
        bids.append((winner, round(min(b for _, b in bids) - rng.uniform(0.004, 0.009), 3)))
        past.append(PastTender(f"R-{n + 1:04d}", "road_maintenance", agency, rng.choice(titles),
                               (start + timedelta(days=60 + n * 62)).isoformat(), bids, winner))
    past.sort(key=lambda t: t.awarded_on)
    return past


VENDORS: dict[str, Vendor] = _build_vendors()
PAST_TENDERS: list[PastTender] = _build_past_tenders(VENDORS)

HONEST_VENDORS_BY_CATEGORY: dict[str, list[Vendor]] = {
    c: [v for v in VENDORS.values() if v.vendor_id.startswith("V-0") and c in v.categories]
    for c in CATEGORY_NAMES
}
RING = [VENDORS["V-901"], VENDORS["V-902"], VENDORS["V-903"]]
BENIGN_OUTLIER = VENDORS["V-012"]

PAST_CASES: list[dict] = [
    {
        "case_id": "AC-2024-031",
        "title": "Road resurfacing cartel, Westhaven",
        "finding": "Three road contractors with overlapping directors bid 97-99% of the owner estimate on 10 "
                   "tenders and took turns winning. Award cancelled; Greyline Contracting debarred for 3 years.",
        "outcome": "COLLUSION_CONFIRMED",
        "tags": ["shared_director", "estimate_hugging", "bid_rotation", "road_maintenance", "cartel"],
    },
    {
        "case_id": "AC-2023-112",
        "title": "Shell cover bidder created before deadline",
        "finding": "A company registered 3 weeks before the deadline submitted a cover bid from the same IP "
                   "address as the eventual winner. Both firms shared a registered address.",
        "outcome": "COLLUSION_CONFIRMED",
        "tags": ["new_vendor", "shared_ip", "shared_address", "shell_company", "cover_bid"],
    },
    {
        "case_id": "AC-2022-044",
        "title": "Last-minute bid burst from one network",
        "finding": "All bids on a framework tender arrived in the final 2 minutes from two IP addresses. "
                   "Forensic review confirmed one person prepared every bid.",
        "outcome": "COLLUSION_CONFIRMED",
        "tags": ["late_burst", "shared_ip", "cartel"],
    },
    {
        "case_id": "AC-2025-007",
        "title": "Abnormally low glove bid, Northshire",
        "finding": "A bid at 52% of the estimate was queried. The bidder was the manufacturer selling direct and "
                   "provided a price breakdown. Award upheld; no wrongdoing.",
        "outcome": "NO_WRONGDOING",
        "tags": ["abnormally_low_bid", "medical_supplies", "manufacturer", "clarification"],
    },
    {
        "case_id": "AC-2025-019",
        "title": "Underpriced IT services bid failed to deliver",
        "finding": "A bid at 48% of the estimate was accepted without clarification; the supplier could not "
                   "staff the contract. Recommendation: always request a price breakdown for bids under 60%.",
        "outcome": "PROCESS_FAILURE",
        "tags": ["abnormally_low_bid", "it_services", "clarification"],
    },
]


if LOCALE == "id":
    _LOCAL = {"Westhaven": "Bandung", "Greyline Contracting": "PT Graha Kontraktor Abadi", "Northshire": "Kota Contoh",
              "glove": "alat kesehatan", "gloves": "alat kesehatan"}
    for _case in PAST_CASES:
        for _k in ("title", "finding"):
            for _old, _new in _LOCAL.items():
                _case[_k] = _case[_k].replace(_old, _new)
    VENDORS["V-012"].notes = ("Manufacturer, not a reseller: produces medical devices and consumables in its own plant. "
                              "Delivered 14 public contracts on time since 2019; no complaints on file.")


def related_vendors(vendor_id: str) -> dict:
    """Vendors sharing a director, registered address or bidding IP with vendor_id."""
    me = VENDORS[vendor_id]
    links = []
    for v in VENDORS.values():
        if v.vendor_id == vendor_id:
            continue
        reasons = []
        if v.director_id == me.director_id:
            reasons.append(f"same director ({me.director_name}, {me.director_id})")
        if v.address == me.address:
            reasons.append(f"same registered address ({me.address})")
        if v.ip == me.ip:
            reasons.append(f"has submitted bids from the same IP address ({me.ip})")
        if v.director_name.split()[-1] == me.director_name.split()[-1] and v.director_id != me.director_id \
                and v.vendor_id.startswith("V-9") and me.vendor_id.startswith("V-9"):
            reasons.append(f"directors share a family name ({v.director_name} / {me.director_name})")
        if reasons:
            links.append({"vendor_id": v.vendor_id, "name": v.name, "blacklisted": v.blacklisted,
                          "links": reasons})
    return {
        "vendor_id": vendor_id,
        "director": {"director_id": me.director_id, "name": me.director_name,
                     "former_directorships": [
                         {**d, "vendor_name": VENDORS[d["vendor_id"]].name,
                          "vendor_blacklisted": VENDORS[d["vendor_id"]].blacklisted,
                          "blacklist_reason": VENDORS[d["vendor_id"]].blacklist_reason}
                         for d in FORMER_DIRECTORSHIPS.get(me.director_id, [])]},
        "related_vendors": links,
    }


def bid_history(vendor_id: str, limit: int = 12) -> dict:
    """Past public tenders this vendor bid on, with co-bidders and winners."""
    rows = [t for t in PAST_TENDERS if any(b == vendor_id for b, _ in t.bids)]
    co_bid: dict[str, int] = {}
    for t in rows:
        for b, _ in t.bids:
            if b != vendor_id:
                co_bid[b] = co_bid.get(b, 0) + 1
    recent = rows[-limit:]
    my_ratios = [r for t in rows for b, r in t.bids if b == vendor_id]
    return {
        "vendor_id": vendor_id,
        "tenders_bid": len(rows),
        "tenders_won": sum(1 for t in rows if t.winner == vendor_id),
        "average_bid_pct_of_estimate": round(100 * sum(my_ratios) / len(my_ratios), 1) if my_ratios else None,
        "most_frequent_co_bidders": [
            {"vendor_id": v, "name": VENDORS[v].name, "times_bid_together": n}
            for v, n in sorted(co_bid.items(), key=lambda x: -x[1])[:5]
        ],
        "recent_tenders": [
            {"tender_id": t.tender_id, "awarded_on": t.awarded_on, "title": t.title, "winner": t.winner,
             "bids_pct_of_estimate": {b: round(r * 100, 1) for b, r in t.bids}}
            for t in recent
        ],
    }


def search_cases(query: str, limit: int = 3) -> list[dict]:
    terms = {w.strip(",.;:").lower().replace("-", "_") for w in query.replace("_", " ").split()} | {
        query.lower().replace(" ", "_")}
    scored = []
    for case in PAST_CASES:
        text = " ".join([case["title"], case["finding"], " ".join(case["tags"])]).lower().replace("-", "_")
        tag_words = {p for t in case["tags"] for p in t.split("_")} | set(case["tags"])
        score = sum(3 for t in terms if t in tag_words) + sum(1 for t in terms if len(t) > 3 and t in text)
        if score:
            scored.append((score, case))
    scored.sort(key=lambda x: -x[0])
    return [c for _, c in scored[:limit]]
