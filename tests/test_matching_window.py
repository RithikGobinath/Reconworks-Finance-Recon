import random

import pandas as pd

from reconworks.config import MatchingConfig
from reconworks.matching import _score, _vendor_similarity, build_candidates, choose_matches

DEFAULTS = MatchingConfig()


def _frames(lag_days: int):
    ft = pd.DataFrame([{"txn_id": "t1", "vendor_canonical": "Amazon", "date": "2026-01-05", "amount_cents": 4827}])
    paid = (pd.Timestamp("2026-01-05") + pd.Timedelta(days=lag_days)).date().isoformat()
    fp = pd.DataFrame([{"pay_id": "p1", "vendor_canonical": "Amazon", "date": paid, "amount_cents": 4827}])
    return ft, fp


def _match(ft, fp, cfg=DEFAULTS, tolerance=None):
    cand = build_candidates(
        batch_id="b1",
        fact_transactions=ft,
        fact_vendor_payments=fp,
        date_window_days=cfg.date_window_days,
        amount_tolerance_cents=cfg.amount_tolerance_cents if tolerance is None else tolerance,
        w_vendor=cfg.vendor_weight,
        w_date=cfg.date_weight,
        w_amount=cfg.amount_weight,
        date_similarity_floor=cfg.date_similarity_floor,
    )
    return cand, choose_matches(cand, min_score=cfg.min_score)


def test_exact_vendor_and_amount_match_anywhere_in_the_date_window():
    # Regression: with the old scoring a 2-3 day posting lag scored 0.80/0.70 and never matched.
    for lag in range(0, DEFAULTS.date_window_days + 1):
        _, matches = _match(*_frames(lag))
        assert len(matches) == 1, f"lag {lag} days was not matched"


def test_same_vendor_and_amount_on_a_later_day_is_labeled_date_window():
    _, matches = _match(*_frames(3))
    assert matches.iloc[0]["match_type"] == "date_window"


def test_edge_of_window_is_flagged_for_review_but_closer_dates_are_not():
    _, edge = _match(*_frames(DEFAULTS.date_window_days))
    _, near = _match(*_frames(1))
    assert edge.iloc[0]["match_score"] < DEFAULTS.low_confidence_threshold
    assert near.iloc[0]["match_score"] >= DEFAULTS.low_confidence_threshold


def test_outside_window_is_not_a_candidate():
    cand, matches = _match(*_frames(DEFAULTS.date_window_days + 1))
    assert cand.empty and matches.empty


def test_greedy_assignment_is_one_to_one():
    ft = pd.DataFrame([
        {"txn_id": "t1", "vendor_canonical": "Uber", "date": "2026-01-05", "amount_cents": 1790},
        {"txn_id": "t2", "vendor_canonical": "Uber", "date": "2026-01-06", "amount_cents": 1790},
    ])
    fp = pd.DataFrame([
        {"pay_id": "p1", "vendor_canonical": "Uber", "date": "2026-01-05", "amount_cents": 1790},
        {"pay_id": "p2", "vendor_canonical": "Uber", "date": "2026-01-06", "amount_cents": 1790},
    ])
    _, matches = _match(ft, fp)
    assert set(zip(matches["txn_id"], matches["pay_id"])) == {("t1", "p1"), ("t2", "p2")}


def _brute_force(ft, fp, window, tol, cfg=DEFAULTS):
    rows = set()
    for t in ft.itertuples():
        for p in fp.itertuples():
            dd = (pd.Timestamp(p.date) - pd.Timestamp(t.date)).days
            ad = p.amount_cents - t.amount_cents
            if window > 0 and abs(dd) > window:
                continue
            if abs(ad) > tol:
                continue
            vs = _vendor_similarity(t.vendor_canonical, p.vendor_canonical)
            s = _score(vs, dd, window, ad, tol, cfg.vendor_weight, cfg.date_weight, cfg.amount_weight, cfg.date_similarity_floor)
            rows.add((t.txn_id, p.pay_id, dd, ad, s))
    return rows


def test_join_based_candidates_equal_brute_force():
    rng = random.Random(11)
    vendors = ["Amazon", "Uber", "Starbucks", "Staples Inc", "Staples"]

    def frame(prefix, n):
        return pd.DataFrame([
            {
                f"{prefix}_id": f"{prefix}{i}",
                "vendor_canonical": rng.choice(vendors),
                "date": (pd.Timestamp("2026-01-01") + pd.Timedelta(days=rng.randrange(20))).date().isoformat(),
                "amount_cents": rng.randrange(1000, 1060),
            }
            for i in range(n)
        ])

    ft = frame("txn", 60)
    fp = frame("pay", 60)
    for window, tol in [(3, 0), (3, 5), (0, 0), (2, 20)]:
        cand = build_candidates(
            "b1", ft, fp, window, tol, DEFAULTS.vendor_weight, DEFAULTS.date_weight, DEFAULTS.amount_weight,
            DEFAULTS.date_similarity_floor,
        )
        got = {
            (r.txn_id, r.pay_id, int(r.date_diff_days), int(r.amount_diff_cents), float(r.score))
            for r in cand.itertuples()
        }
        assert got == _brute_force(ft, fp, window, tol), f"mismatch for window={window}, tolerance={tol}"
