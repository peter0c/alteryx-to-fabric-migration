"""Spark session helper that works both in Microsoft Fabric and locally.

In a Fabric notebook the ``spark`` session already exists and Delta Lake is
built in, so the notebook simply reuses it. Locally (laptop or CI) this module
creates a small local session and tries to enable Delta Lake. If the Delta jars
cannot be loaded, it falls back to Parquet and says so.
"""
from __future__ import annotations

import os


def in_fabric() -> bool:
    """True when running inside a Microsoft Fabric notebook."""
    if os.environ.get("FABRIC_RUNTIME_VERSION") or os.environ.get("TRIDENT_RUNTIME_VERSION"):
        return True
    try:
        import notebookutils  # type: ignore  # noqa: F401  (Fabric-only module)
        return True
    except ImportError:
        return False


def get_spark(app_name: str = "alteryx-to-fabric-migration"):
    """Return ``(spark, storage_format)`` where storage_format is 'delta' or 'parquet'."""
    from pyspark.sql import SparkSession

    if in_fabric():
        # Fabric: reuse the attached session; lakehouse tables are Delta.
        return SparkSession.builder.getOrCreate(), "delta"

    builder = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[2]"))
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
    )
    try:
        from delta import configure_spark_with_delta_pip

        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog",
                    "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        spark.range(1).write.format("delta").mode("overwrite").save(
            os.path.join(os.environ.get("TMPDIR", "/tmp"), "_delta_probe")
        )
        storage_format = "delta"
    except Exception as exc:  # pragma: no cover - depends on local setup
        print(f"Delta Lake not available locally ({type(exc).__name__}); using Parquet.")
        spark = SparkSession.builder.master("local[2]").appName(app_name).getOrCreate()
        storage_format = "parquet"
    spark.sparkContext.setLogLevel("ERROR")
    return spark, storage_format
