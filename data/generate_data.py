"""Generate the source data for the monthly spend report.

The generator uses a fixed seed, so every run produces the same files. It adds a
few data-quality problems on purpose (duplicates, mixed casing, unmapped cost
centers, a missing FX rate, blank amounts) so the cleansing and exception logic
has something to handle.

Outputs (data/raw/):
    spend_transactions.csv     one row per spend transaction, local currency
    cost_center_hierarchy.csv  cost center -> department -> division
    fx_rates.csv               monthly average rate to USD per currency
"""
from __future__ import annotations

import csv
import random
from datetime import date, timedelta
from pathlib import Path

SEED = 20261220
OUT_DIR = Path(__file__).resolve().parent / "raw"

MONTHS = [f"2026-{m:02d}" for m in range(1, 13)]

DIVISIONS = {
    "Commercial": ["Field Marketing", "Partner Programs", "Sales Operations"],
    "Product & Engineering": ["Platform Engineering", "Design", "Quality Assurance"],
    "Corporate Services": ["Finance", "People Operations", "Facilities"],
    "Customer Success": ["Support Operations", "Onboarding", "Customer Education"],
}
REGIONS = ["North America", "EMEA", "APAC", "Latin America"]
REGION_CURRENCY = {
    "North America": ["USD", "USD", "USD", "CAD"],
    "EMEA": ["EUR", "GBP", "EUR"],
    "APAC": ["JPY", "AUD", "JPY"],
    "Latin America": ["BRL", "MXN", "USD"],
}
CATEGORIES = {
    "Software & Cloud": (200, 25000),
    "Professional Services": (1000, 60000),
    "Travel": (80, 4500),
    "Events": (500, 40000),
    "Facilities & Supplies": (20, 3000),
    "Training": (100, 8000),
    "Marketing Programs": (500, 50000),
}
VENDORS = [f"Vendor {chr(65 + i)}{j}" for i in range(6) for j in range(1, 5)]
STATUSES = ["Posted"] * 88 + ["Pending"] * 7 + ["Reversed"] * 3 + ["Draft"] * 2

# Base rate to USD and a small monthly drift per currency.
FX_BASE = {"USD": 1.0, "EUR": 1.08, "GBP": 1.27, "CAD": 0.73, "JPY": 0.0067,
           "AUD": 0.66, "BRL": 0.18, "MXN": 0.055}


def month_days(month: str) -> tuple[date, int]:
    y, m = map(int, month.split("-"))
    start = date(y, m, 1)
    nxt = date(y + (m == 12), m % 12 + 1, 1)
    return start, (nxt - start).days


def messy(rng: random.Random, value: str) -> str:
    """Randomly add casing or whitespace noise, as legacy extracts often have."""
    r = rng.random()
    if r < 0.04:
        return value.lower()
    if r < 0.07:
        return f" {value} "
    if r < 0.09:
        return value.upper() if value != value.upper() else value.title()
    return value


def build_cost_centers(rng: random.Random) -> list[dict]:
    rows, n = [], 1000
    for division, departments in DIVISIONS.items():
        for dept in departments:
            for region in rng.sample(REGIONS, rng.randint(2, 3)):
                n += 10
                rows.append({
                    "cost_center_id": f"CC{n}",
                    "cost_center_name": f"{dept} - {region}",
                    "department": dept,
                    "division": division,
                    "region": region,
                    "active_flag": "Y",
                })
    # A few retired cost centers; spend booked to them is routed to exceptions.
    for row in rng.sample(rows, 3):
        row["active_flag"] = "N"
    return rows


def build_fx_rates(rng: random.Random) -> list[dict]:
    rows = []
    for i, month in enumerate(MONTHS):
        for ccy, base in FX_BASE.items():
            drift = 1 + 0.01 * ((i % 5) - 2) + rng.uniform(-0.005, 0.005)
            rate = 1.0 if ccy == "USD" else round(base * drift, 6)
            rows.append({"rate_month": month, "currency": ccy, "usd_rate": f"{rate:.6f}"})
    # Added issue: the BRL rate for one month is missing from the rate table.
    return [r for r in rows if not (r["rate_month"] == "2026-07" and r["currency"] == "BRL")]


def build_transactions(rng: random.Random, cost_centers: list[dict]) -> list[dict]:
    rows = []
    cc_currency = {c["cost_center_id"]: REGION_CURRENCY[c["region"]] for c in cost_centers}
    seq = 0
    for month in MONTHS:
        start, ndays = month_days(month)
        for _ in range(rng.randint(850, 1000)):
            seq += 1
            cc = rng.choice(cost_centers)["cost_center_id"]
            ccy = rng.choice(cc_currency[cc])
            category = rng.choice(list(CATEGORIES))
            lo, hi = CATEGORIES[category]
            amount = rng.uniform(lo, hi)
            if ccy == "JPY":
                amount *= 150  # yen amounts are large in local units
            if rng.random() < 0.03:
                amount = -amount * rng.uniform(0.1, 0.6)  # credit / refund
            status = rng.choice(STATUSES)
            rows.append({
                "transaction_id": f"TXN{seq:07d}",
                "posting_date": (start + timedelta(days=rng.randint(0, ndays - 1))).isoformat(),
                "cost_center_id": cc,
                "vendor": rng.choice(VENDORS),
                "spend_category": messy(rng, category),
                "currency": messy(rng, ccy),
                "amount_local": f"{amount:.2f}",
                "status": messy(rng, status),
            })

    # Added issues -------------------------------------------------------
    # 1. Exact duplicate rows (re-extracted records).
    for dup in rng.sample(rows, 40):
        rows.append(dict(dup))
    # 2. Transactions booked to cost centers that are not in the hierarchy.
    for row in rng.sample(rows, 25):
        row["cost_center_id"] = rng.choice(["CC9990", "CC9991", ""])
    # 3. Blank amounts.
    for row in rng.sample(rows, 12):
        row["amount_local"] = ""

    rng.shuffle(rows)
    return rows


def write_csv(path: Path, rows: list[dict]) -> None:
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main() -> None:
    rng = random.Random(SEED)
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    cost_centers = build_cost_centers(rng)
    fx = build_fx_rates(rng)
    txns = build_transactions(rng, cost_centers)
    write_csv(OUT_DIR / "cost_center_hierarchy.csv", cost_centers)
    write_csv(OUT_DIR / "fx_rates.csv", fx)
    write_csv(OUT_DIR / "spend_transactions.csv", txns)
    print(f"cost_center_hierarchy.csv: {len(cost_centers)} rows")
    print(f"fx_rates.csv: {len(fx)} rows")
    print(f"spend_transactions.csv: {len(txns)} rows")


if __name__ == "__main__":
    main()
