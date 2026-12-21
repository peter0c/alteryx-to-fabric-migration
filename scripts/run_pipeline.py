"""Run the PySpark migration pipeline locally and export gold tables to CSV.

Usage:
    python scripts/run_pipeline.py
    python scripts/run_pipeline.py --raw-dir data/raw --out-dir outputs/fabric
"""
from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from src.pipeline import export_gold_csv, run_pipeline  # noqa: E402
from src.spark_session import get_spark  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw-dir", type=Path, default=ROOT / "data" / "raw")
    parser.add_argument("--lakehouse-dir", type=Path, default=ROOT / "outputs" / "lakehouse")
    parser.add_argument("--out-dir", type=Path, default=ROOT / "outputs" / "fabric")
    args = parser.parse_args()

    t0 = time.perf_counter()
    spark, fmt = get_spark()
    gold = run_pipeline(spark, args.raw_dir, args.lakehouse_dir, fmt)
    export_gold_csv(gold, args.out_dir)
    elapsed = time.perf_counter() - t0

    print(f"storage format: {fmt}")
    print(f"bronze input rows: {gold['bronze_input_rows']}, after dedupe: {gold['deduped_rows']}")
    print(f"gold report rows: {gold['report'].count()}")
    print(f"gold division summary rows: {gold['summary'].count()}")
    print(f"gold exception rows: {gold['exceptions'].count()}")
    print(f"elapsed seconds (local, including Spark startup): {elapsed:.1f}")
    spark.stop()


if __name__ == "__main__":
    main()
