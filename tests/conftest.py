"""Shared fixtures: generate data, run both pipelines once per test session."""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))


def pytest_configure(config):
    config.addinivalue_line("markers", "spark: tests that start a local Spark session")


@pytest.fixture(scope="session")
def raw_dir() -> Path:
    subprocess.run([sys.executable, str(ROOT / "data" / "generate_data.py")], check=True,
                   capture_output=True)
    return ROOT / "data" / "raw"


@pytest.fixture(scope="session")
def legacy_dir(raw_dir, tmp_path_factory) -> Path:
    from legacy.reference_pipeline import run

    out = tmp_path_factory.mktemp("legacy")
    run(raw_dir, out)
    return out


@pytest.fixture(scope="session")
def spark_and_format():
    from src.spark_session import get_spark

    spark, fmt = get_spark("parity-tests")
    yield spark, fmt
    spark.stop()


@pytest.fixture(scope="session")
def migrated(raw_dir, spark_and_format, tmp_path_factory):
    from src.pipeline import export_gold_csv, run_pipeline

    spark, fmt = spark_and_format
    base = tmp_path_factory.mktemp("migrated")
    gold = run_pipeline(spark, raw_dir, base / "lakehouse", fmt)
    export_gold_csv(gold, base / "csv")
    return {"gold": gold, "csv_dir": base / "csv", "lakehouse": base / "lakehouse", "format": fmt}
