"""Labeled matching benchmark for ReconWorks.

Generates synthetic card transactions and vendor-payment ledger rows where the
correct pairs are known, runs stages 1-8 of the pipeline in a temporary project,
and reports match precision, recall and stage timings.

The data is synthetic. It includes:
- vendor spellings that differ between the two sides (store numbers, processor
  prefixes, "INC"/".COM" suffixes), some covered by alias rules and some not
- payments posted 0-3 days after the transaction
- transactions with no payment and payments with no transaction
- recurring charges (same vendor and amount on different days) as decoys

Usage:
    python scripts/benchmark_matching.py --rows 1000 5000 20000 --out benchmark.json
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import sqlite3
import sys
import tempfile
import time
from datetime import date, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from reconworks.config import load_config  # noqa: E402
from reconworks.ingest import ingest_all  # noqa: E402
from reconworks.mapping import map_all  # noqa: E402
from reconworks.cleaning import clean_all  # noqa: E402
from reconworks.normalization import normalize_all  # noqa: E402
from reconworks.modeling import model_all  # noqa: E402
from reconworks.qa_stage import qa_all  # noqa: E402
from reconworks.matching import match_all  # noqa: E402
from reconworks.exceptions import exceptions_all  # noqa: E402

# (canonical ledger name, card-statement spellings, has alias rule)
VENDORS = [
    ("Amazon", ["AMZN Mktp US*{c}", "AMAZON.COM*{c}"], True),
    ("Uber", ["UBER *TRIP {c}", "UBER TRIP HELP.UBER.COM"], True),
    ("Starbucks", ["STARBUCKS #{c}", "STARBUCKS STORE {c}"], True),
    ("Delta Air Lines", ["DELTA AIR {c}", "DELTA AIR LINES"], True),
    ("Lyft", ["LYFT *RIDE {c}", "LYFT"], True),
    ("Staples", ["STAPLES {c}", "STAPLES INC"], False),
    ("Office Depot", ["OFFICE DEPOT #{c}", "OFFICE DEPOT"], False),
    ("Home Depot", ["THE HOME DEPOT #{c}", "HOME DEPOT {c}"], False),
    ("Walmart", ["WALMART #{c}", "WALMART.COM"], False),
    ("Target", ["TARGET {c}", "TARGET.COM"], False),
]
ALIASES = [
    ("AMZN|AMAZON", "Amazon"),
    ("UBER", "Uber"),
    ("STARBUCKS", "Starbucks"),
    ("DELTA AIR", "Delta Air Lines"),
    ("LYFT", "Lyft"),
]
LAGS = [0, 0, 0, 1, 1, 2, 3]  # days between card posting and ledger entry


def generate(project: Path, n: int, seed: int = 7) -> set[tuple[str, str]]:
    rng = random.Random(seed)
    raw = project / "data" / "raw"
    ref = project / "data" / "reference"
    raw.mkdir(parents=True, exist_ok=True)
    ref.mkdir(parents=True, exist_ok=True)

    with open(ref / "vendor_aliases.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["pattern", "canonical_vendor"])
        w.writerows(ALIASES)
    with open(ref / "policy_rules.csv", "w", newline="") as f:
        csv.writer(f).writerow(["flag_code", "field", "op", "value", "severity", "message", "applies_to"])

    base = date(2026, 1, 1)
    truth: set[tuple[str, str]] = set()
    tx_rows, pay_rows = [], []
    recurring = []  # (vendor index, amount) pairs reused to create decoys

    for i in range(n):
        if recurring and rng.random() < 0.10:
            vi, amount = rng.choice(recurring)
        else:
            vi, amount = rng.randrange(len(VENDORS)), rng.randrange(100, 50000)
            if rng.random() < 0.2:
                recurring.append((vi, amount))
        canonical, spellings, _ = VENDORS[vi]
        d = base + timedelta(days=rng.randrange(90))
        merchant = rng.choice(spellings).format(c=rng.randrange(1000, 9999))
        tx_rows.append([f"T{i}", d.isoformat(), merchant, f"${amount / 100:,.2f}"])
        if rng.random() < 0.90:
            pd_ = d + timedelta(days=rng.choice(LAGS))
            pay_rows.append([f"P{i}", pd_.isoformat(), canonical, f"{amount / 100:.2f}"])
            truth.add((f"T{i}", f"P{i}"))

    for j in range(max(n // 20, 1)):  # ledger entries with no card transaction
        canonical = rng.choice(VENDORS)[0]
        d = base + timedelta(days=rng.randrange(90))
        pay_rows.append([f"X{j}", d.isoformat(), canonical, f"{rng.randrange(100, 50000) / 100:.2f}"])

    rng.shuffle(pay_rows)
    with open(raw / "transactions_bench.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["txn_ref", "post_date", "merchant", "amount"])
        w.writerows(tx_rows)
    with open(raw / "vendor_payments_bench.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["pay_ref", "entry_date", "payee", "amount"])
        w.writerows(pay_rows)

    config = (REPO_ROOT / "config.toml").read_text(encoding="utf-8")
    config = config.replace("transactions*.csv", "transactions_bench.csv")
    config = config.replace("vendor_payments*.csv", "vendor_payments_bench.csv")
    (project / "config.toml").write_text(config, encoding="utf-8")
    return truth


def evaluate(db_path: Path, truth: set[tuple[str, str]]) -> dict:
    conn = sqlite3.connect(db_path)
    rows = conn.execute(
        """
        SELECT nt.txn_ref, np.pay_ref
        FROM matches m
        JOIN fact_transactions ft ON ft.txn_id = m.txn_id AND ft.batch_id = m.batch_id
        JOIN fact_vendor_payments fp ON fp.pay_id = m.pay_id AND fp.batch_id = m.batch_id
        JOIN norm_transactions nt ON nt.batch_id = ft.batch_id AND nt.source_row_number = ft.source_row_number
        JOIN norm_vendor_payments np ON np.batch_id = fp.batch_id AND np.source_row_number = fp.source_row_number
        """
    ).fetchall()
    exceptions = dict(conn.execute("SELECT exception_code, COUNT(*) FROM exceptions GROUP BY 1").fetchall())
    conn.close()
    got = {(a, b) for a, b in rows}
    correct = len(got & truth)
    return {
        "true_pairs": len(truth),
        "matched_pairs": len(got),
        "correct_pairs": correct,
        "precision": round(correct / len(got), 4) if got else 0.0,
        "recall": round(correct / len(truth), 4) if truth else 0.0,
        "exceptions_by_code": exceptions,
    }


def run(n: int, seed: int) -> dict:
    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp)
        truth = generate(project, n, seed)
        cfg = load_config(project / "config.toml")
        timings = {}
        stages = [
            ("ingest", lambda: ingest_all(repo_root=project, cfg=cfg)),
            ("map", lambda: map_all(repo_root=project, cfg=cfg)),
            ("clean", lambda: clean_all(repo_root=project, cfg=cfg)),
            ("normalize", lambda: normalize_all(repo_root=project, cfg=cfg)),
            ("model", lambda: model_all(repo_root=project, cfg=cfg)),
            ("qa", lambda: qa_all(repo_root=project, cfg=cfg)),
            ("match", lambda: match_all(repo_root=project, cfg=cfg)),
            ("exceptions", lambda: exceptions_all(repo_root=project, cfg=cfg)),
        ]
        for name, fn in stages:
            t0 = time.perf_counter()
            fn()
            timings[name] = round(time.perf_counter() - t0, 3)
        result = evaluate(project / cfg.database_path, truth)
        result.update({"rows_per_side": n, "seed": seed, "seconds": timings})
        return result


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rows", type=int, nargs="+", default=[1000, 5000])
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--out", type=Path, help="Write results as JSON to this file")
    ap.add_argument("--min-precision", type=float, default=0.0, help="Exit with an error if precision is lower")
    ap.add_argument("--min-recall", type=float, default=0.0, help="Exit with an error if recall is lower")
    args = ap.parse_args()

    results = []
    for n in args.rows:
        r = run(n, args.seed)
        results.append(r)
        print(
            f"{n:>7} rows | precision {r['precision']:.4f} | recall {r['recall']:.4f} | "
            f"match {r['seconds']['match']:.2f}s | total {sum(r['seconds'].values()):.2f}s"
        )
    if args.out:
        args.out.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    failed = [r for r in results if r["precision"] < args.min_precision or r["recall"] < args.min_recall]
    if failed:
        sys.exit(f"Benchmark below threshold (precision >= {args.min_precision}, recall >= {args.min_recall})")


if __name__ == "__main__":
    main()
