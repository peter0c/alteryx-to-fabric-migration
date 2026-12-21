import hashlib
import subprocess
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]


def _hashes(d: Path) -> dict[str, str]:
    return {p.name: hashlib.md5(p.read_bytes()).hexdigest() for p in sorted(d.glob("*.csv"))}


def test_generator_is_deterministic(raw_dir):
    before = _hashes(raw_dir)
    subprocess.run([sys.executable, str(ROOT / "data" / "generate_data.py")], check=True,
                   capture_output=True)
    assert _hashes(raw_dir) == before
    assert set(before) == {"spend_transactions.csv", "cost_center_hierarchy.csv", "fx_rates.csv"}


def test_planted_data_quality_issues_exist(raw_dir):
    tx = pd.read_csv(raw_dir / "spend_transactions.csv", dtype=str, keep_default_na=False)
    fx = pd.read_csv(raw_dir / "fx_rates.csv", dtype=str, keep_default_na=False)
    assert tx.duplicated().sum() > 0, "expected exact duplicate rows"
    assert (tx["amount_local"] == "").sum() > 0, "expected blank amounts"
    assert (tx["currency"] != tx["currency"].str.strip().str.upper()).sum() > 0
    assert not ((fx["rate_month"] == "2026-07") & (fx["currency"] == "BRL")).any()
