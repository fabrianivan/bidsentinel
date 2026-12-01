#!/usr/bin/env python3
"""Fetch public RUP packages from SIRUP, for BidSentinel to use as real tenders.

RUP (Rencana Umum Pengadaan, the annual procurement plan) is public information: LKPP
Decision 129/2025 requires it to be announced on SIRUP. This script reads only what SIRUP's
public "Cari Paket Penyedia" page shows anyone (package name, budget ceiling, agency,
procurement type, method, location), through the same JSON endpoint that page uses.
No login, no API key, no production systems.

Only packages procured competitively (Tender, Tender Cepat, Seleksi) are kept, since those
are the ones vendors bid on. SIRUP holds plans, not bids, so bids stay simulated.

    python tools/load_rup.py                        # 2026, up to 40 packages per category
    python tools/load_rup.py --year 2026 --per-category 60

Writes data/rup_public_<year>.json (git-ignored). Then run the generator with
RUP_DATA=data/rup_public_<year>.json (Terraform: rup_data_path) to open tenders from it.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from pathlib import Path

import requests

BASE = "https://sirup.inaproc.id/sirup"
COLUMNS = [None, "paket", "pagu", "jenisPengadaan", "isPDN", "isUMK", "metode", "pemilihan", "kldi",
           "satuanKerja", "lokasi", "id"]
COMPETITIVE = {"Tender", "Tender Cepat", "Seleksi"}

# BidSentinel category -> (search terms sent to SIRUP, regex the package name must match)
CATEGORIES = {
    "road_maintenance": (["jalan", "jembatan"], r"\b(jalan|jembatan)\b"),
    "medical_supplies": (["alat kesehatan", "obat", "bahan medis habis pakai"],
                         r"alat kesehatan|\balkes\b|\bobat|bahan medis|\bbmhp\b"),
    "it_services": (["sistem informasi", "aplikasi"], r"sistem informasi|aplikasi|perangkat lunak|jaringan"),
    "school_construction": (["ruang kelas", "gedung sekolah"], r"ruang kelas|gedung sekolah|\bsd\b|\bsmp\b|\bsma\b|\bsmk\b"),
    "office_supplies": (["alat tulis kantor", "perlengkapan kantor"], r"alat tulis|\batk\b|perlengkapan kantor"),
}
EXCLUDE = re.compile(r"perjalanan|honorarium|\bbelanja pegawai\b", re.I)


def search(session: requests.Session, year: int, term: str, length: int) -> list[dict]:
    params = {"tahunAnggaran": year, "jenisPengadaan": "", "metodePengadaan": "", "minPagu": "", "maxPagu": "",
              "bulan": "", "lokasi": "", "kldi": "", "pdn": "", "ukm": "", "draw": 1, "start": 0, "length": length,
              "search[value]": term, "search[regex]": "false",
              "order[0][column]": 2, "order[0][dir]": "desc"}  # largest budget ceilings first
    for i, c in enumerate(COLUMNS):
        params.update({f"columns[{i}][data]": c or "", f"columns[{i}][name]": "",
                       f"columns[{i}][searchable]": "true" if i else "false",
                       f"columns[{i}][orderable]": "true" if i else "false",
                       f"columns[{i}][search][value]": "", f"columns[{i}][search][regex]": "false"})
    r = session.get(f"{BASE}/caripaketctr/search", params=params, timeout=40,
                    headers={"X-Requested-With": "XMLHttpRequest", "Referer": f"{BASE}/caripaketctr/index"})
    r.raise_for_status()
    return r.json().get("data") or []


def to_tender(row: dict, category: str) -> dict:
    return {
        "rup_id": row["id"],
        "category": category,
        "title": " ".join(str(row["paket"]).split()),
        "agency": f"{row.get('satuanKerja', '').strip()} – {row.get('kldi', '').strip()}".strip(" –"),
        "owner_estimate": float(row["pagu"]),
        "currency": "IDR",
        "procurement_type": row.get("jenisPengadaan"),
        "method": row.get("metode"),
        "location": row.get("lokasi"),
        "source_url": f"{BASE}/rup/detailPaketPenyedia2020?idPaket={row['id']}",
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--year", type=int, default=2026)
    p.add_argument("--per-category", type=int, default=40)
    p.add_argument("--out", default=None)
    args = p.parse_args()

    session = requests.Session()
    session.headers["User-Agent"] = "BidSentinel/1.0 (hackathon demo; reads public RUP announcements)"
    session.get(f"{BASE}/caripaketctr/index", timeout=40)  # session cookie, as the browser does

    packages: dict[str, list[dict]] = {}
    for category, (terms, pattern) in CATEGORIES.items():
        seen, kept = set(), []
        for term in terms:
            for row in search(session, args.year, term, length=200):
                name = str(row.get("paket") or "")
                if (row.get("id") in seen or row.get("metode") not in COMPETITIVE or not row.get("pagu")
                        or EXCLUDE.search(name) or not re.search(pattern, name, re.I)):
                    continue
                seen.add(row["id"])
                kept.append(to_tender(row, category))
            time.sleep(1)  # be polite to a public government site
        kept.sort(key=lambda t: -t["owner_estimate"])
        packages[category] = kept[: args.per_category]
        print(f"{category:<20} {len(packages[category]):>3} packages", file=sys.stderr)

    out = Path(args.out or Path(__file__).resolve().parent.parent / "data" / f"rup_public_{args.year}.json")
    out.parent.mkdir(exist_ok=True)
    out.write_text(json.dumps({"source": f"{BASE}/caripaketctr/index", "year": args.year,
                               "fetched_at": time.strftime("%Y-%m-%dT%H:%M:%S"), "packages": packages},
                              ensure_ascii=False, indent=1))
    print(f"wrote {out}", file=sys.stderr)


if __name__ == "__main__":
    main()
