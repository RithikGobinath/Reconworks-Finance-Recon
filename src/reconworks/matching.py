from __future__ import annotations

from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from typing import Dict, Optional, Tuple

import pandas as pd
from rapidfuzz import fuzz

from .config import ProjectConfig
from .db import (
    connect,
    latest_batch_id,
    create_match_candidates_table,
    create_matches_table,
    create_matching_runs_table,
    delete_where_batch,
    insert_matching_run,
)
from .util import utc_now_iso, ensure_dir

def _to_dt(s: pd.Series) -> pd.Series:
    # Expect ISO date YYYY-MM-DD
    return pd.to_datetime(s, errors="coerce")

def _vendor_similarity(a: str, b: str) -> float:
    a = (a or "").strip()
    b = (b or "").strip()
    if not a or not b:
        return 0.0
    if a.lower() == b.lower():
        return 1.0
    # token_set_ratio is robust to extra tokens in one string
    return float(fuzz.token_set_ratio(a, b)) / 100.0

def _score(vendor_sim: float, date_diff_days: int, date_window_days: int, amount_diff_cents: int, amount_tolerance_cents: int,
           w_vendor: float, w_date: float, w_amount: float, date_similarity_floor: float = 0.5) -> float:
    """Weighted similarity score in [0, 1].

    Candidates have already passed blocking (date window and amount tolerance), so a
    date inside the window keeps at least ``date_similarity_floor`` of the date weight.
    Without the floor, a payment with the exact vendor and amount that posts 2-3 days
    after the transaction could never reach a typical ``min_score``.
    """
    floor = min(max(float(date_similarity_floor), 0.0), 1.0)
    if date_window_days <= 0:
        date_sim = 1.0 if date_diff_days == 0 else 0.0
    else:
        frac = min(abs(date_diff_days) / float(date_window_days), 1.0)
        date_sim = 1.0 - (1.0 - floor) * frac

    if amount_tolerance_cents <= 0:
        amount_sim = 1.0 if amount_diff_cents == 0 else 0.0
    else:
        amount_sim = max(0.0, 1.0 - (abs(amount_diff_cents) / float(amount_tolerance_cents)))

    score = (w_vendor * vendor_sim) + (w_date * date_sim) + (w_amount * amount_sim)
    return float(round(score, 6))


def _match_type(vendor_sim: float, date_diff_days: int, amount_diff_cents: int) -> str:
    if vendor_sim >= 0.999 and date_diff_days == 0 and amount_diff_cents == 0:
        return "exact"
    if vendor_sim >= 0.999 and amount_diff_cents == 0:
        # Same vendor and amount, posted on a different day inside the date window.
        return "date_window"
    if vendor_sim >= 0.90 and amount_diff_cents == 0:
        return "vendor_fuzzy"
    return "weak"


CANDIDATE_COLUMNS = ["batch_id", "txn_id", "pay_id", "vendor_sim", "date_diff_days", "amount_diff_cents", "score"]


def _prepare(df: pd.DataFrame, id_col: str) -> pd.DataFrame:
    out = df[[id_col, "vendor_canonical", "date", "amount_cents"]].copy()
    out["date_dt"] = _to_dt(out["date"])
    out["amount_cents"] = pd.to_numeric(out["amount_cents"], errors="coerce")
    out = out.dropna(subset=["date_dt", "amount_cents"])
    out["amount_cents"] = out["amount_cents"].astype("int64")
    out["vendor_canonical"] = out["vendor_canonical"].fillna("").astype(str)
    return out


def build_candidates(
    batch_id: str,
    fact_transactions: pd.DataFrame,
    fact_vendor_payments: pd.DataFrame,
    date_window_days: int,
    amount_tolerance_cents: int,
    w_vendor: float,
    w_date: float,
    w_amount: float,
    date_similarity_floor: float = 0.5,
) -> pd.DataFrame:
    """Return every transaction/payment pair that passes blocking, with its score.

    Blocking is done with joins instead of a row-by-row scan: pairs are joined on the
    amount (or on amount buckets when a tolerance is set) and then filtered by the date
    window, so work grows with the number of plausible pairs, not with
    transactions x payments.
    """
    if fact_transactions.empty or fact_vendor_payments.empty:
        return pd.DataFrame(columns=CANDIDATE_COLUMNS)

    tx = _prepare(fact_transactions, "txn_id")
    pay = _prepare(fact_vendor_payments, "pay_id")
    if tx.empty or pay.empty:
        return pd.DataFrame(columns=CANDIDATE_COLUMNS)

    tol = max(int(amount_tolerance_cents), 0)
    if tol == 0:
        pairs = tx.merge(pay, on="amount_cents", suffixes=("_t", "_p"))
        pairs["amount_cents_t"] = pairs["amount_cents"]
        pairs["amount_cents_p"] = pairs["amount_cents"]
    else:
        width = tol + 1
        tx = tx.assign(_bucket=tx["amount_cents"] // width)
        pay = pay.assign(_bucket=pay["amount_cents"] // width)
        pay_near = pd.concat([pay.assign(_bucket=pay["_bucket"] + k) for k in (-1, 0, 1)], ignore_index=True)
        pairs = tx.merge(pay_near, on="_bucket", suffixes=("_t", "_p"))
        pairs = pairs[(pairs["amount_cents_p"] - pairs["amount_cents_t"]).abs() <= tol]

    if pairs.empty:
        return pd.DataFrame(columns=CANDIDATE_COLUMNS)

    pairs = pairs.copy()
    pairs["date_diff_days"] = (pairs["date_dt_p"] - pairs["date_dt_t"]).dt.days.astype("int64")
    if date_window_days > 0:
        pairs = pairs[pairs["date_diff_days"].abs() <= int(date_window_days)]
    if pairs.empty:
        return pd.DataFrame(columns=CANDIDATE_COLUMNS)

    pairs["amount_diff_cents"] = (pairs["amount_cents_p"] - pairs["amount_cents_t"]).astype("int64")
    pairs["vendor_sim"] = [
        _vendor_similarity(a, b)
        for a, b in zip(pairs["vendor_canonical_t"].tolist(), pairs["vendor_canonical_p"].tolist())
    ]
    pairs["score"] = [
        _score(vs, dd, date_window_days, ad, tol, w_vendor, w_date, w_amount, date_similarity_floor)
        for vs, dd, ad in zip(pairs["vendor_sim"].tolist(), pairs["date_diff_days"].tolist(), pairs["amount_diff_cents"].tolist())
    ]
    pairs["batch_id"] = batch_id
    return pairs[CANDIDATE_COLUMNS].reset_index(drop=True)


def choose_matches(
    candidates: pd.DataFrame,
    min_score: float,
) -> pd.DataFrame:
    """Greedy one-to-one assignment: highest score first, each record used once."""
    cols = ["batch_id","txn_id","pay_id","match_score","match_type","vendor_sim","date_diff_days","amount_diff_cents","matched_at_utc"]
    if candidates.empty:
        return pd.DataFrame(columns=cols)

    cand = candidates[candidates["score"].astype(float) >= float(min_score)].copy()
    if cand.empty:
        return pd.DataFrame(columns=cols)
    cand["_abs_days"] = cand["date_diff_days"].astype(int).abs()
    # Deterministic order: score, vendor similarity, closer date, then ids for ties.
    cand = cand.sort_values(
        ["score", "vendor_sim", "_abs_days", "txn_id", "pay_id"],
        ascending=[False, False, True, True, True],
        kind="mergesort",
    )

    used_txn = set()
    used_pay = set()
    chosen = []
    matched_at = utc_now_iso()

    for r in cand.itertuples(index=False):
        if r.txn_id in used_txn or r.pay_id in used_pay:
            continue
        used_txn.add(r.txn_id)
        used_pay.add(r.pay_id)
        vendor_sim = float(r.vendor_sim)
        date_diff = int(r.date_diff_days)
        amount_diff = int(r.amount_diff_cents)
        chosen.append({
            "batch_id": r.batch_id,
            "txn_id": r.txn_id,
            "pay_id": r.pay_id,
            "match_score": float(r.score),
            "match_type": _match_type(vendor_sim, date_diff, amount_diff),
            "vendor_sim": vendor_sim,
            "date_diff_days": date_diff,
            "amount_diff_cents": amount_diff,
            "matched_at_utc": matched_at,
        })

    return pd.DataFrame(chosen, columns=cols)


def match_all(repo_root: Path, cfg: ProjectConfig, batch_id: Optional[str] = None, export_csv: bool = False) -> Dict[str, int]:
    out_dir = repo_root / cfg.output_dir
    ensure_dir(out_dir / "csv")
    ensure_dir(out_dir / "sqlite")

    conn = connect(repo_root / cfg.database_path)
    create_match_candidates_table(conn)
    create_matches_table(conn)
    create_matching_runs_table(conn)

    b = batch_id or latest_batch_id(conn)
    if not b:
        conn.close()
        return {"matches": 0, "unmatched_transactions": 0, "unmatched_vendor_payments": 0}

    ft = pd.read_sql_query("SELECT * FROM fact_transactions WHERE batch_id=?", conn, params=(b,))
    fp = pd.read_sql_query("SELECT * FROM fact_vendor_payments WHERE batch_id=?", conn, params=(b,))

    mcfg = cfg.matching
    candidates = build_candidates(
        batch_id=b,
        fact_transactions=ft,
        fact_vendor_payments=fp,
        date_window_days=mcfg.date_window_days,
        amount_tolerance_cents=mcfg.amount_tolerance_cents,
        w_vendor=mcfg.vendor_weight,
        w_date=mcfg.date_weight,
        w_amount=mcfg.amount_weight,
        date_similarity_floor=mcfg.date_similarity_floor,
    )
    matches = choose_matches(candidates, min_score=mcfg.min_score)

    matched_txn = set(matches["txn_id"].tolist()) if not matches.empty else set()
    matched_pay = set(matches["pay_id"].tolist()) if not matches.empty else set()
    unmatched_tx = ft[~ft["txn_id"].isin(matched_txn)].copy() if not ft.empty else ft
    unmatched_pay = fp[~fp["pay_id"].isin(matched_pay)].copy() if not fp.empty else fp

    # Idempotent per batch
    delete_where_batch(conn, "match_candidates", b)
    delete_where_batch(conn, "matches", b)
    delete_where_batch(conn, "matching_runs", b)

    if not candidates.empty:
        candidates.to_sql("match_candidates", conn, if_exists="append", index=False)
    if not matches.empty:
        matches.to_sql("matches", conn, if_exists="append", index=False)

    insert_matching_run(conn, {
        "matched_at_utc": utc_now_iso(),
        "batch_id": b,
        "date_window_days": mcfg.date_window_days,
        "amount_tolerance_cents": mcfg.amount_tolerance_cents,
        "min_score": mcfg.min_score,
        "match_count": int(len(matches)),
        "unmatched_tx_count": int(len(unmatched_tx)),
        "unmatched_pay_count": int(len(unmatched_pay)),
    })

    if export_csv:
        candidates.to_csv(out_dir / "csv" / "match_candidates.csv", index=False)
        matches.to_csv(out_dir / "csv" / "matches.csv", index=False)
        unmatched_tx.to_csv(out_dir / "csv" / "unmatched_transactions.csv", index=False)
        unmatched_pay.to_csv(out_dir / "csv" / "unmatched_vendor_payments.csv", index=False)

    conn.close()
    return {
        "matches": int(len(matches)),
        "unmatched_transactions": int(len(unmatched_tx)),
        "unmatched_vendor_payments": int(len(unmatched_pay)),
        "candidates": int(len(candidates)),
    }
