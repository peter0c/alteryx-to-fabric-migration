"""PySpark rebuild of the legacy Alteryx monthly-spend workflow.

The notebook in ``notebooks/`` calls these functions, and so do the tests, so
the code that is tested is exactly the code the notebook runs.

Layers (lakehouse medallion pattern):
    bronze  raw CSV extracts loaded as-is (all strings) with load metadata
    silver  cleansed, deduplicated, enriched transactions + exceptions table
    gold    report tables that replace the Alteryx outputs

Each transformation is annotated with the Alteryx tool it replaces.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

TXN_SCHEMA = T.StructType([
    T.StructField(c, T.StringType(), True)
    for c in ["transaction_id", "posting_date", "cost_center_id", "vendor",
              "spend_category", "currency", "amount_local", "status"]
])
CC_SCHEMA = T.StructType([
    T.StructField(c, T.StringType(), True)
    for c in ["cost_center_id", "cost_center_name", "department", "division",
              "region", "active_flag"]
])
FX_SCHEMA = T.StructType([
    T.StructField("rate_month", T.StringType(), True),
    T.StructField("currency", T.StringType(), True),
    T.StructField("usd_rate", T.StringType(), True),
])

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

AMOUNT = T.DecimalType(18, 2)
RATE = T.DecimalType(18, 6)


# ---------------------------------------------------------------------------
# Storage helpers
# ---------------------------------------------------------------------------
class LakehouseWriter:
    """Writes tables the way a Fabric lakehouse would, with a local fallback.

    Fabric:  ``df.write.format("delta").mode("overwrite").saveAsTable("silver_x")``
             writes a managed Delta table in the attached lakehouse.
    Local:   the same Delta format, saved to ``<root>/<layer>/<table>``.
             If Delta is unavailable, Parquet is used instead.
    """

    def __init__(self, spark: SparkSession, root: Path, storage_format: str = "delta",
                 use_catalog: bool = False):
        self.spark = spark
        self.root = Path(root)
        self.format = storage_format
        self.use_catalog = use_catalog

    def write(self, df: DataFrame, layer: str, table: str) -> str:
        name = f"{layer}_{table}"
        writer = df.write.format(self.format).mode("overwrite")
        if self.format == "delta":
            writer = writer.option("overwriteSchema", "true")
        if self.use_catalog:
            writer.saveAsTable(name)
            return name
        path = self.root / layer / table
        writer.save(str(path))
        return str(path)

    def read(self, layer: str, table: str) -> DataFrame:
        if self.use_catalog:
            return self.spark.read.table(f"{layer}_{table}")
        return self.spark.read.format(self.format).load(str(self.root / layer / table))


# ---------------------------------------------------------------------------
# Bronze
# ---------------------------------------------------------------------------
def read_raw_csv(spark: SparkSession, path: Path | str, schema: T.StructType) -> DataFrame:
    """Input Data tool. Everything is read as text, as in the legacy workflow."""
    # Fabric equivalent: spark.read.csv("Files/raw/<file>.csv", header=True, schema=...)
    return (
        spark.read.option("header", True)
        .option("mode", "FAILFAST")
        .schema(schema)
        .csv(str(path))
    )


def build_bronze(spark: SparkSession, raw_dir: Path, lake: LakehouseWriter) -> dict[str, DataFrame]:
    sources = {
        "spend_transactions": TXN_SCHEMA,
        "cost_center_hierarchy": CC_SCHEMA,
        "fx_rates": FX_SCHEMA,
    }
    out = {}
    for name, schema in sources.items():
        df = read_raw_csv(spark, Path(raw_dir) / f"{name}.csv", schema)
        df = df.withColumn("_source_file", F.lit(f"{name}.csv")).withColumn(
            "_loaded_at", F.current_timestamp()
        )
        lake.write(df, "bronze", name)
        out[name] = lake.read("bronze", name)
    return out


# ---------------------------------------------------------------------------
# Silver
# ---------------------------------------------------------------------------
def cleanse_transactions(txns: DataFrame) -> DataFrame:
    cols = TXN_SCHEMA.fieldNames()
    # Data Cleansing tool: trim whitespace on every text column.
    df = txns.select(*cols)
    for c in cols:
        df = df.withColumn(c, F.trim(F.col(c)))
    # Formula tools: standardise codes and labels.
    df = (
        df.withColumn("currency", F.upper("currency"))
        .withColumn("status", F.upper("status"))
        # Title-case the category the same way the legacy step does. All category
        # names here are separated by spaces, so Spark initcap matches.
        .withColumn("spend_category", F.initcap(F.lower("spend_category")))
        # Formula: posting month.
        .withColumn("posting_month", F.substring("posting_date", 1, 7))
        # Formula: typed amount; blanks become NULL.
        .withColumn(
            "amount_local",
            F.when(F.col("amount_local") == "", None).otherwise(F.col("amount_local")),
        )
        .withColumn("amount_dec", F.col("amount_local").cast(AMOUNT))
    )
    return df


def dedupe(df: DataFrame) -> DataFrame:
    # Unique tool on transaction_id. A window with a deterministic ordering makes
    # the kept record stable across runs (Alteryx keeps the first in stream order).
    order_cols = [F.col(c).asc_nulls_last() for c in TXN_SCHEMA.fieldNames()]
    w = Window.partitionBy("transaction_id").orderBy(*order_cols)
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def _exceptions(df: DataFrame, reason: str) -> DataFrame:
    return df.withColumn("exception_reason", F.lit(reason)).select(*EXCEPTION_COLUMNS)


def build_silver(bronze: dict[str, DataFrame], lake: LakehouseWriter) -> dict[str, DataFrame]:
    clean = dedupe(cleanse_transactions(bronze["spend_transactions"]))

    # Filter tool: keep posted transactions.
    posted = clean.filter(F.col("status") == "POSTED")
    not_posted = clean.filter(F.col("status") != "POSTED")

    # Filter tool: amount present.
    valid = posted.filter(F.col("amount_dec").isNotNull())
    missing_amount = posted.filter(F.col("amount_dec").isNull())

    # Join tool: cost center hierarchy.
    cc = bronze["cost_center_hierarchy"].select(*CC_SCHEMA.fieldNames())
    for c in CC_SCHEMA.fieldNames():
        cc = cc.withColumn(c, F.trim(F.col(c)))
    cc = cc.withColumn("active_flag", F.upper("active_flag"))
    joined = valid.join(cc, on="cost_center_id", how="left")
    unmapped = joined.filter(F.col("division").isNull())
    mapped = joined.filter(F.col("division").isNotNull())
    # Filter tool: active cost centers only.
    active = mapped.filter(F.col("active_flag") == "Y")
    inactive = mapped.filter(F.col("active_flag") != "Y")

    # Join tool: monthly FX rates.
    fx = (
        bronze["fx_rates"]
        .select(
            F.trim("rate_month").alias("posting_month"),
            F.upper(F.trim("currency")).alias("currency"),
            F.trim("usd_rate").cast(RATE).alias("usd_rate"),
        )
    )
    with_fx = active.join(fx, on=["posting_month", "currency"], how="left")
    missing_fx = with_fx.filter(F.col("usd_rate").isNull())
    converted = with_fx.filter(F.col("usd_rate").isNotNull())
    # Formula tool: amount in USD, rounded to cents (half up, same as legacy).
    converted = converted.withColumn(
        "amount_usd", F.round(F.col("amount_dec") * F.col("usd_rate"), 2).cast(AMOUNT)
    )

    exceptions = (
        _exceptions(not_posted, "NOT_POSTED")
        .unionByName(_exceptions(missing_amount, "MISSING_AMOUNT"))
        .unionByName(_exceptions(unmapped, "UNMAPPED_COST_CENTER"))
        .unionByName(_exceptions(inactive, "INACTIVE_COST_CENTER"))
        .unionByName(_exceptions(missing_fx, "MISSING_FX_RATE"))
    )  # Union tool

    silver_cols = [
        "transaction_id", "posting_date", "posting_month", "cost_center_id",
        "cost_center_name", "department", "division", "region", "vendor",
        "spend_category", "currency", "amount_dec", "usd_rate", "amount_usd",
    ]
    lake.write(converted.select(*silver_cols).withColumnRenamed("amount_dec", "amount_local_ccy"),
               "silver", "spend_transactions")
    lake.write(exceptions, "silver", "spend_exceptions")
    return {
        "transactions": lake.read("silver", "spend_transactions"),
        "exceptions": lake.read("silver", "spend_exceptions"),
        "deduped_count": clean.count(),
    }


# ---------------------------------------------------------------------------
# Gold
# ---------------------------------------------------------------------------
def build_gold(silver: dict[str, DataFrame], lake: LakehouseWriter) -> dict[str, DataFrame]:
    tx = silver["transactions"]
    keys = ["posting_month", "division", "department", "cost_center_id", "cost_center_name",
            "region", "spend_category"]
    # Summarize tool: Count, Sum, Sum of credits.
    report = (
        tx.groupBy(*keys)
        .agg(
            F.count("transaction_id").cast("long").alias("txn_count"),
            F.sum("amount_usd").cast(AMOUNT).alias("amount_usd"),
            F.coalesce(F.sum(F.when(F.col("amount_usd") < 0, F.col("amount_usd"))),
                       F.lit(0)).cast(AMOUNT).alias("credit_amount_usd"),
        )
        .select(*REPORT_COLUMNS)
    )
    lake.write(report, "gold", "monthly_spend_by_cost_center")
    report = lake.read("gold", "monthly_spend_by_cost_center")

    # Summarize tool on the report output: division roll-up.
    summary = (
        report.groupBy("posting_month", "division")
        .agg(
            F.sum("txn_count").cast("long").alias("txn_count"),
            F.sum("amount_usd").cast(AMOUNT).alias("amount_usd"),
            F.sum("credit_amount_usd").cast(AMOUNT).alias("credit_amount_usd"),
            F.countDistinct("cost_center_id").cast("long").alias("cost_center_count"),
        )
        .select(*SUMMARY_COLUMNS)
    )
    lake.write(summary, "gold", "division_monthly_summary")

    exceptions = silver["exceptions"].select(*EXCEPTION_COLUMNS)
    lake.write(exceptions, "gold", "spend_exceptions")
    return {
        "report": report,
        "summary": lake.read("gold", "division_monthly_summary"),
        "exceptions": lake.read("gold", "spend_exceptions"),
    }


def run_pipeline(spark: SparkSession, raw_dir: Path, lakehouse_dir: Path,
                 storage_format: str = "delta", use_catalog: bool = False) -> dict:
    """Run bronze -> silver -> gold and return the gold DataFrames."""
    lake = LakehouseWriter(spark, lakehouse_dir, storage_format, use_catalog)
    bronze = build_bronze(spark, raw_dir, lake)
    silver = build_silver(bronze, lake)
    gold = build_gold(silver, lake)
    gold["bronze_input_rows"] = bronze["spend_transactions"].count()
    gold["deduped_rows"] = silver["deduped_count"]
    gold["storage_format"] = storage_format
    return gold


def export_gold_csv(gold: dict[str, DataFrame], out_dir: Path) -> None:
    """Write gold tables as sorted CSV files for reconciliation and review.

    Output Data tool equivalent. CSV export is for comparison only; in Fabric the
    gold Delta tables are the deliverable (a semantic model or report reads them).
    """
    import pandas as pd

    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    specs = {
        "monthly_spend_by_cost_center": ("report", REPORT_COLUMNS[:-3]),
        "division_monthly_summary": ("summary", ["posting_month", "division"]),
        "exceptions": ("exceptions", ["exception_reason", "transaction_id"]),
    }
    for name, (key, sort_cols) in specs.items():
        pdf = gold[key].toPandas()
        for c in pdf.columns:
            if c.endswith("_usd") and c != "usd_rate":
                pdf[c] = pdf[c].map(lambda v: f"{v:.2f}")
        pdf = pdf.sort_values(sort_cols, kind="mergesort").reset_index(drop=True)
        pdf.to_csv(out_dir / f"{name}.csv", index=False)
