"""Parity tests: the migrated PySpark outputs must match the legacy outputs."""
from __future__ import annotations

import pandas as pd
import pytest

from src.pipeline import EXCEPTION_COLUMNS, REPORT_COLUMNS, SUMMARY_COLUMNS
from src.reconcile import TABLES, compare_table, read_output, reconcile

pytestmark = pytest.mark.spark

EXPECTED_COLUMNS = {
    "monthly_spend_by_cost_center": REPORT_COLUMNS,
    "division_monthly_summary": SUMMARY_COLUMNS,
    "exceptions": EXCEPTION_COLUMNS,
}


def _load(directory, table):
    return read_output(directory / f"{table}.csv")


def test_reconciliation_passes_for_all_tables(legacy_dir, migrated):
    results = reconcile(legacy_dir, migrated["csv_dir"])
    failures = {r.table: r.details for r in results if not r.passed}
    assert not failures, failures


@pytest.mark.parametrize("table", list(TABLES))
def test_schema_matches(legacy_dir, migrated, table):
    legacy = _load(legacy_dir, table)
    new = _load(migrated["csv_dir"], table)
    assert list(legacy.columns) == EXPECTED_COLUMNS[table]
    assert list(new.columns) == EXPECTED_COLUMNS[table]


@pytest.mark.parametrize("table", list(TABLES))
def test_row_counts_match(legacy_dir, migrated, table):
    assert len(_load(legacy_dir, table)) == len(_load(migrated["csv_dir"], table))


@pytest.mark.parametrize("table", ["monthly_spend_by_cost_center", "division_monthly_summary"])
def test_totals_by_month_match(legacy_dir, migrated, table):
    def by_month(df):
        df = df.assign(amount=df["amount_usd"].astype(float), n=df["txn_count"].astype(int))
        return df.groupby("posting_month")[["amount", "n"]].sum().round(2)

    pd.testing.assert_frame_equal(by_month(_load(legacy_dir, table)),
                                  by_month(_load(migrated["csv_dir"], table)))


def test_exception_counts_by_reason_match(legacy_dir, migrated):
    a = _load(legacy_dir, "exceptions")["exception_reason"].value_counts().sort_index()
    b = _load(migrated["csv_dir"], "exceptions")["exception_reason"].value_counts().sort_index()
    pd.testing.assert_series_equal(a, b)


def test_every_input_row_is_accounted_for(raw_dir, migrated):
    """Row balance: deduplicated input = gold report transactions + exceptions."""
    tx = pd.read_csv(raw_dir / "spend_transactions.csv", dtype=str, keep_default_na=False)
    deduped = tx["transaction_id"].nunique()
    report = _load(migrated["csv_dir"], "monthly_spend_by_cost_center")
    exceptions = _load(migrated["csv_dir"], "exceptions")
    assert int(report["txn_count"].astype(int).sum()) + len(exceptions) == deduped
    assert migrated["gold"]["bronze_input_rows"] == len(tx)


def test_gold_tables_are_written_in_lakehouse(migrated, spark_and_format):
    spark, _ = spark_and_format
    for layer, table in [("bronze", "spend_transactions"), ("silver", "spend_transactions"),
                         ("silver", "spend_exceptions"), ("gold", "monthly_spend_by_cost_center"),
                         ("gold", "division_monthly_summary"), ("gold", "spend_exceptions")]:
        path = migrated["lakehouse"] / layer / table
        assert path.exists(), path
        assert spark.read.format(migrated["format"]).load(str(path)).count() > 0


def test_reconciliation_detects_a_changed_amount(legacy_dir, migrated):
    """The parity check must fail when the migrated output drifts."""
    legacy = _load(legacy_dir, "monthly_spend_by_cost_center")
    drifted = _load(migrated["csv_dir"], "monthly_spend_by_cost_center")
    drifted.loc[0, "amount_usd"] = str(float(drifted.loc[0, "amount_usd"]) + 1)
    result = compare_table("monthly_spend_by_cost_center", legacy, drifted)
    assert not result.passed
    assert result.checks["values"] is False


def test_reconciliation_detects_a_missing_row(legacy_dir, migrated):
    legacy = _load(legacy_dir, "exceptions")
    drifted = _load(migrated["csv_dir"], "exceptions").iloc[1:]
    result = compare_table("exceptions", legacy, drifted)
    assert not result.passed
    assert result.checks["row_count"] is False and result.checks["keys"] is False
