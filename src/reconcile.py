"""Reconcile the legacy outputs against the migrated gold outputs.

Checks, for each output table:
    1. schema      same column names, same order
    2. row count   same number of rows
    3. keys        no key present on only one side
    4. values      every column equal on matched keys (money compared as decimals)
    5. totals      control totals by month (and by division for the report)

Usage:
    python -m src.reconcile            # writes outputs/reconciliation_report.md
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]

TABLES = {
    "monthly_spend_by_cost_center": {
        "keys": ["posting_month", "cost_center_id", "spend_category"],
        "money": ["amount_usd", "credit_amount_usd"],
        "ints": ["txn_count"],
        "control": ["posting_month", "division"],
    },
    "division_monthly_summary": {
        "keys": ["posting_month", "division"],
        "money": ["amount_usd", "credit_amount_usd"],
        "ints": ["txn_count", "cost_center_count"],
        "control": ["posting_month"],
    },
    "exceptions": {
        "keys": ["transaction_id", "exception_reason"],
        "money": [],
        "ints": [],
        "control": ["exception_reason"],
    },
}


def read_output(path: Path) -> pd.DataFrame:
    return pd.read_csv(path, dtype=str, keep_default_na=False)


@dataclass
class TableResult:
    table: str
    legacy_rows: int = 0
    migrated_rows: int = 0
    checks: dict[str, bool] = field(default_factory=dict)
    details: list[str] = field(default_factory=list)
    legacy_total: Decimal | None = None
    migrated_total: Decimal | None = None

    @property
    def passed(self) -> bool:
        return all(self.checks.values())


def _normalise(df: pd.DataFrame, spec: dict) -> pd.DataFrame:
    df = df.copy()
    for c in spec["money"]:
        df[c] = df[c].map(lambda v: Decimal(v) if v != "" else None)
    for c in spec["ints"]:
        df[c] = df[c].map(lambda v: int(v) if v != "" else None)
    return df


def compare_table(table: str, legacy: pd.DataFrame, migrated: pd.DataFrame) -> TableResult:
    spec = TABLES[table]
    res = TableResult(table, len(legacy), len(migrated))

    res.checks["schema"] = list(legacy.columns) == list(migrated.columns)
    if not res.checks["schema"]:
        res.details.append(f"columns differ: {list(legacy.columns)} vs {list(migrated.columns)}")
        return res

    res.checks["row_count"] = len(legacy) == len(migrated)

    left = _normalise(legacy, spec)
    right = _normalise(migrated, spec)
    keys = spec["keys"]
    res.checks["unique_keys"] = not left.duplicated(keys).any() and not right.duplicated(keys).any()

    merged = left.merge(right, on=keys, how="outer", suffixes=("_legacy", "_new"), indicator=True)
    only_legacy = int((merged["_merge"] == "left_only").sum())
    only_new = int((merged["_merge"] == "right_only").sum())
    res.checks["keys"] = only_legacy == 0 and only_new == 0
    if not res.checks["keys"]:
        res.details.append(f"keys only in legacy: {only_legacy}, only in migrated: {only_new}")

    both = merged[merged["_merge"] == "both"]
    mismatches = 0
    for col in legacy.columns:
        if col in keys:
            continue
        diff = both[f"{col}_legacy"] != both[f"{col}_new"]
        n = int(diff.sum())
        if n:
            mismatches += n
            res.details.append(f"{col}: {n} mismatched values")
    res.checks["values"] = mismatches == 0

    if spec["money"]:
        res.legacy_total = sum(map(Decimal, legacy["amount_usd"]), Decimal("0"))
        res.migrated_total = sum(map(Decimal, migrated["amount_usd"]), Decimal("0"))
        ctrl = spec["control"]
        a = left.groupby(ctrl)["amount_usd"].sum()
        b = right.groupby(ctrl)["amount_usd"].sum()
        res.checks["control_totals"] = a.equals(b.reindex(a.index)) and len(a) == len(b)
    else:
        a = legacy.groupby(spec["control"]).size()
        b = migrated.groupby(spec["control"]).size()
        res.checks["control_totals"] = a.equals(b.reindex(a.index)) and len(a) == len(b)
    return res


def reconcile(legacy_dir: Path, migrated_dir: Path) -> list[TableResult]:
    results = []
    for table in TABLES:
        legacy = read_output(Path(legacy_dir) / f"{table}.csv")
        migrated = read_output(Path(migrated_dir) / f"{table}.csv")
        results.append(compare_table(table, legacy, migrated))
    return results


def to_markdown(results: list[TableResult]) -> str:
    check_names = ["schema", "row_count", "unique_keys", "keys", "values", "control_totals"]
    lines = [
        "# Reconciliation report",
        "",
        "Legacy outputs: `outputs/legacy/` (pandas version of the Alteryx workflow).  ",
        "Migrated outputs: `outputs/fabric/` (PySpark bronze/silver/gold pipeline).",
        "",
        "| Table | Legacy rows | Migrated rows | " + " | ".join(check_names) + " | Result |",
        "|---|---:|---:|" + "---|" * len(check_names) + "---|",
    ]
    mark = lambda ok: "pass" if ok else "FAIL"  # noqa: E731
    for r in results:
        cells = [mark(r.checks[c]) if c in r.checks else "n/a" for c in check_names]
        lines.append(
            f"| {r.table} | {r.legacy_rows} | {r.migrated_rows} | " + " | ".join(cells)
            + f" | {'PASS' if r.passed else 'FAIL'} |"
        )
    lines.append("")
    for r in results:
        if r.legacy_total is not None:
            lines.append(
                f"- `{r.table}` total amount_usd: legacy {r.legacy_total}, "
                f"migrated {r.migrated_total}"
            )
        for d in r.details:
            lines.append(f"- `{r.table}`: {d}")
    lines.append("")
    overall = all(r.passed for r in results)
    lines.append(f"**Overall: {'PASS' if overall else 'FAIL'}**")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--legacy-dir", type=Path, default=ROOT / "outputs" / "legacy")
    parser.add_argument("--migrated-dir", type=Path, default=ROOT / "outputs" / "fabric")
    parser.add_argument("--report", type=Path, default=ROOT / "outputs" / "reconciliation_report.md")
    args = parser.parse_args()
    results = reconcile(args.legacy_dir, args.migrated_dir)
    md = to_markdown(results)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(md, encoding="utf-8")
    print(md)
    return 0 if all(r.passed for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
