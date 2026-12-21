from __future__ import annotations

from pathlib import Path
import pandas as pd
from .util import ensure_dir

def write_sample_raw(repo_root: Path) -> None:
    raw_dir = repo_root / "data" / "raw"
    ref_dir = repo_root / "data" / "reference"
    ensure_dir(raw_dir)
    ensure_dir(ref_dir)

    tx = pd.DataFrame([
        {"Transaction ID": "T1001", "Post Date": "2025-12-02", "Transaction Date": "2025-12-01", "Merchant": "AMZN Mktp US*2H3K21", "Amount": "48.27", "Currency": "USD", "Card Last4": "1234", "Memo": "Laptop stand"},
        {"Transaction ID": "T1002", "Post Date": "2025-12-03", "Transaction Date": "2025-12-03", "Merchant": "UBER TRIP HELP.UBER.COM", "Amount": "17.90", "Currency": "USD", "Card Last4": "1234", "Memo": "Client visit"},
        {"Transaction ID": "T1003", "Post Date": "2025-12-05", "Transaction Date": "2025-12-05", "Merchant": "STARBUCKS #04921 MADISON", "Amount": "6.45", "Currency": "USD", "Card Last4": "5678", "Memo": ""},
        # Ledger entry posted 3 days later: matched, flagged as low confidence for review.
        {"Transaction ID": "T1004", "Post Date": "2025-12-08", "Transaction Date": "2025-12-06", "Merchant": "STAPLES 00123", "Amount": "$129.99", "Currency": "USD", "Card Last4": "1234", "Memo": "Printer toner"},
        # Weekend charge: informational QA flag, kept out of the review queue by default.
        {"Transaction ID": "T1005", "Post Date": "2025-12-13", "Transaction Date": "2025-12-13", "Merchant": "DELTA AIR 0062312345", "Amount": "612.40", "Currency": "USD", "Card Last4": "5678", "Memo": "Conference flight"},
        # No ledger entry: shows up as an unmatched transaction.
        {"Transaction ID": "T1006", "Post Date": "2025-12-15", "Transaction Date": "2025-12-15", "Merchant": "LYFT *RIDE TUE 8PM", "Amount": "23.10", "Currency": "USD", "Card Last4": "1234", "Memo": ""},
    ])
    tx.to_csv(raw_dir / "transactions_sample.csv", index=False)

    vp = pd.DataFrame([
        {"Entry ID": "L9001", "Entry Date": "2025-12-02", "Payee": "Amazon", "Amount": "48.27", "Category": "Office Supplies", "Account": "6100", "Cost Center": "IT", "Reference": "", "Description": "Amazon purchase"},
        {"Entry ID": "L9002", "Entry Date": "2025-12-03", "Payee": "Uber", "Amount": "17.90", "Category": "Travel", "Account": "6200", "Cost Center": "Sales", "Reference": "", "Description": "Ride to client"},
        {"Entry ID": "L9003", "Entry Date": "2025-12-05", "Payee": "Starbucks", "Amount": "6.45", "Category": "Meals", "Account": "6300", "Cost Center": "Sales", "Reference": "", "Description": "Coffee"},
        {"Entry ID": "L9004", "Entry Date": "2025-12-11", "Payee": "Staples", "Amount": "129.99", "Category": "Office Supplies", "Account": "6100", "Cost Center": "Ops", "Reference": "", "Description": "Toner"},
        {"Entry ID": "L9005", "Entry Date": "2025-12-15", "Payee": "Delta Air Lines", "Amount": "612.40", "Category": "Travel", "Account": "6200", "Cost Center": "Sales", "Reference": "", "Description": "Conference travel"},
        # No card transaction: shows up as an unmatched vendor payment.
        {"Entry ID": "L9006", "Entry Date": "2025-12-16", "Payee": "Adobe", "Amount": "59.99", "Category": "Software", "Account": "6400", "Cost Center": "IT", "Reference": "", "Description": "Monthly subscription"},
    ])
    vp.to_csv(raw_dir / "vendor_payments_sample.csv", index=False)

    vendor_aliases = pd.DataFrame([
        {"pattern": "AMZN|AMAZON", "canonical_vendor": "Amazon"},
        {"pattern": "UBER", "canonical_vendor": "Uber"},
        {"pattern": "STARBUCKS", "canonical_vendor": "Starbucks"},
        {"pattern": "DELTA AIR", "canonical_vendor": "Delta Air Lines"},
        {"pattern": "LYFT", "canonical_vendor": "Lyft"},
    ])
    vendor_aliases.to_csv(ref_dir / "vendor_aliases.csv", index=False)
