from pathlib import Path

import pandas as pd

from reconworks.config import load_config
from reconworks.exceptions import build_exceptions

REPO_ROOT = Path(__file__).resolve().parents[1]


def _flags():
    return pd.DataFrame([
        {"record_type": "transactions", "record_id": "t1", "flag_code": "WEEKEND_TRANSACTION", "severity": "info", "message": "weekend"},
        {"record_type": "transactions", "record_id": "t2", "flag_code": "DUPLICATE_LIKELY", "severity": "warning", "message": "dup"},
    ])


def _empty_facts():
    return (
        pd.DataFrame(columns=["txn_id", "vendor_canonical", "vendor_id", "date", "amount_cents"]),
        pd.DataFrame(columns=["pay_id", "vendor_canonical", "vendor_id", "date", "amount_cents"]),
        pd.DataFrame(columns=["txn_id", "pay_id", "match_score"]),
    )


def test_info_flags_stay_out_of_the_review_queue_by_default():
    ft, fp, matches = _empty_facts()
    exc = build_exceptions("b1", _flags(), ft, fp, matches, low_conf_threshold=0.9)
    assert exc["exception_code"].tolist() == ["DUPLICATE_LIKELY"]


def test_info_flags_can_be_included():
    ft, fp, matches = _empty_facts()
    exc = build_exceptions("b1", _flags(), ft, fp, matches, low_conf_threshold=0.9, include_info_flags=True)
    assert sorted(exc["exception_code"]) == ["DUPLICATE_LIKELY", "WEEKEND_TRANSACTION"]


def test_repo_config_loads_matching_and_exception_settings():
    cfg = load_config(REPO_ROOT / "config.toml")
    m = cfg.matching
    assert m.min_score <= m.vendor_weight + m.date_weight * m.date_similarity_floor + m.amount_weight
    assert cfg.exceptions.include_info_flags is False
