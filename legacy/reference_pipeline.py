"""Pandas stand-in for the legacy Alteryx workflow.

The original .yxmd isn't in the repo, so `legacy/workflow_spec.md` documents the
workflow tool by tool and this script reproduces its logic step by step in
pandas. Each function is commented with the Alteryx tool it stands in for.

It writes the "legacy" outputs that the migrated PySpark notebook is
reconciled against:

    outputs/legacy/monthly_spend_by_cost_center.csv   main report
    outputs/legacy/division_monthly_summary.csv       executive roll-up
    outputs/legacy/exceptions.csv                     rejected records + reason

Usage:
    python legacy/reference_pipeline.py
"""
from __future__ import annotations

import argparse
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
OUT_DIR = ROOT / "outputs" / "legacy"

REPORT_COLUMNS = [
    "posting_month", "division", "department", "cost_center_id", "cost_center_name",
    "region", "spend_category", "txn_count", "amount_usd", "credit_amount_usd",
]
SUMMARY_COLUMNS = [
    "posting_month", "division", "txn_count", "amount_usd", "credit_amount_usd",
    "cost_center_count",
]
EXCEPTION_COLUMNS = ["transaction_id", "posting_month", "cost_center_id", "currency",
                     "amount_local", "exception_reason"]
TWOPLACES = Decimal("0.01")


def _read(path: Path) -> pd.DataFrame:
    # Input Data tool: read everything as text, like a CSV input with no typing.
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def _clean_text(s: pd.Series) -> pd.Series:
    # Data Cleansing tool: trim whitespace.
    return s.str.strip()


def _round2(value: Decimal) -> Decimal:
    return value.quantize(TWOPLACES, rounding=ROUND_HALF_UP)


def load_inputs(raw_dir: Path = RAW_DIR) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    txns = _read(raw_dir / "spend_transactions.csv")
    cost_centers = _read(raw_dir / "cost_center_hierarchy.csv")
    fx = _read(raw_dir / "fx_rates.csv")
    return txns, cost_centers, fx


def cleanse_transactions(txns: pd.DataFrame) -> pd.DataFrame:
    df = txns.copy()
    # Data Cleansing: trim every text column.
    for col in df.columns:
        df[col] = _clean_text(df[col])
    # Formula: standardise codes and labels so joins and filters match.
    df["currency"] = df["currency"].str.upper()
    df["status"] = df["status"].str.upper()
    df["spend_category"] = df["spend_category"].str.title()
    # Formula: posting month from the posting date.
    df["posting_month"] = df["posting_date"].str.slice(0, 7)
    # Formula: typed amount (blank stays missing).
    df["amount_dec"] = df["amount_local"].map(lambda v: Decimal(v) if v != "" else None)
    return df


def dedupe(df: pd.DataFrame) -> pd.DataFrame:
    # Unique tool on transaction_id. Alteryx keeps the first record in stream
    # order, which is not guaranteed; here records are ordered deterministically
    # so re-runs give the same result.
    ordered = df.sort_values(list(df.columns[:8]) + ["amount_local"], kind="mergesort")
    return ordered.drop_duplicates(subset="transaction_id", keep="first")


def split_posted(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    # Filter tool: [status] = "POSTED" (after standardising).
    posted = df[df["status"] == "POSTED"]
    other = df[df["status"] != "POSTED"].assign(exception_reason="NOT_POSTED")
    return posted, other


def split_valid_amount(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    # Filter tool: !IsNull([amount_local])
    ok = df[df["amount_dec"].notna()]
    bad = df[df["amount_dec"].isna()].assign(exception_reason="MISSING_AMOUNT")
    return ok, bad


def join_cost_centers(df: pd.DataFrame, cost_centers: pd.DataFrame):
    cc = cost_centers.copy()
    for col in cc.columns:
        cc[col] = _clean_text(cc[col])
    cc["active_flag"] = cc["active_flag"].str.upper()
    # Join tool on cost_center_id: J output continues, L output is unmapped.
    merged = df.merge(cc, on="cost_center_id", how="left", indicator=True)
    unmapped = merged[merged["_merge"] == "left_only"].drop(columns="_merge")
    unmapped = unmapped.assign(exception_reason="UNMAPPED_COST_CENTER")
    joined = merged[merged["_merge"] == "both"].drop(columns="_merge")
    # Filter tool: [active_flag] = "Y"
    inactive = joined[joined["active_flag"] != "Y"].assign(exception_reason="INACTIVE_COST_CENTER")
    active = joined[joined["active_flag"] == "Y"]
    return active, unmapped, inactive


def join_fx(df: pd.DataFrame, fx: pd.DataFrame):
    rates = fx.copy()
    rates["currency"] = _clean_text(rates["currency"]).str.upper()
    rates["rate_month"] = _clean_text(rates["rate_month"])
    # Join tool on posting_month = rate_month and currency.
    merged = df.merge(
        rates, left_on=["posting_month", "currency"], right_on=["rate_month", "currency"],
        how="left", indicator=True,
    )
    missing = merged[merged["_merge"] == "left_only"].drop(columns="_merge")
    missing = missing.assign(exception_reason="MISSING_FX_RATE")
    joined = merged[merged["_merge"] == "both"].drop(columns="_merge")
    # Formula: [amount_usd] = Round([amount_local] * [usd_rate], 2)
    joined = joined.assign(
        amount_usd_dec=[
            _round2(a * Decimal(r)) for a, r in zip(joined["amount_dec"], joined["usd_rate"])
        ]
    )
    return joined, missing


def summarize_report(df: pd.DataFrame) -> pd.DataFrame:
    # Summarize tool: group by month, hierarchy, category; Count, Sum, Sum of credits.
    keys = ["posting_month", "division", "department", "cost_center_id", "cost_center_name",
            "region", "spend_category"]
    rows = []
    for key, grp in df.groupby(keys, sort=True):
        total = sum(grp["amount_usd_dec"], Decimal("0"))
        credits = sum((v for v in grp["amount_usd_dec"] if v < 0), Decimal("0"))
        rows.append(dict(zip(keys, key)) | {
            "txn_count": len(grp),
            "amount_usd": f"{total:.2f}",
            "credit_amount_usd": f"{credits:.2f}",
        })
    return pd.DataFrame(rows, columns=REPORT_COLUMNS)


def summarize_division(report: pd.DataFrame) -> pd.DataFrame:
    # Summarize tool on the report: division-level roll-up.
    rows = []
    for (month, division), grp in report.groupby(["posting_month", "division"], sort=True):
        rows.append({
            "posting_month": month,
            "division": division,
            "txn_count": int(grp["txn_count"].sum()),
            "amount_usd": f"{sum(map(Decimal, grp['amount_usd']), Decimal('0')):.2f}",
            "credit_amount_usd": f"{sum(map(Decimal, grp['credit_amount_usd']), Decimal('0')):.2f}",
            "cost_center_count": grp["cost_center_id"].nunique(),
        })
    return pd.DataFrame(rows, columns=SUMMARY_COLUMNS)


def build_exceptions(frames: list[pd.DataFrame]) -> pd.DataFrame:
    # Union tool: stack every rejected stream, then Sort.
    parts = [f[EXCEPTION_COLUMNS] for f in frames if len(f)]
    out = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=EXCEPTION_COLUMNS)
    return out.sort_values(["exception_reason", "transaction_id"], kind="mergesort").reset_index(drop=True)


def run(raw_dir: Path = RAW_DIR, out_dir: Path = OUT_DIR) -> dict[str, pd.DataFrame]:
    txns, cost_centers, fx = load_inputs(raw_dir)
    clean = dedupe(cleanse_transactions(txns))
    posted, not_posted = split_posted(clean)
    valid, missing_amount = split_valid_amount(posted)
    active, unmapped, inactive = join_cost_centers(valid, cost_centers)
    converted, missing_fx = join_fx(active, fx)
    report = summarize_report(converted)
    summary = summarize_division(report)
    exceptions = build_exceptions([not_posted, missing_amount, unmapped, inactive, missing_fx])

    out_dir.mkdir(parents=True, exist_ok=True)
    report.to_csv(out_dir / "monthly_spend_by_cost_center.csv", index=False)
    summary.to_csv(out_dir / "division_monthly_summary.csv", index=False)
    exceptions.to_csv(out_dir / "exceptions.csv", index=False)
    return {"report": report, "summary": summary, "exceptions": exceptions,
            "input_rows": len(txns), "deduped_rows": len(clean)}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw-dir", type=Path, default=RAW_DIR)
    parser.add_argument("--out-dir", type=Path, default=OUT_DIR)
    args = parser.parse_args()
    res = run(args.raw_dir, args.out_dir)
    print(f"input rows: {res['input_rows']}, after dedupe: {res['deduped_rows']}")
    print(f"report rows: {len(res['report'])}, division summary rows: {len(res['summary'])}")
    print("exceptions by reason:")
    print(res["exceptions"]["exception_reason"].value_counts().sort_index().to_string())


if __name__ == "__main__":
    main()
