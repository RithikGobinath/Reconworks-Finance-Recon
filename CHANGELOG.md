# Changelog
All notable changes to this project will be documented in this file.

This format is based on **Keep a Changelog**, and this project follows **Semantic Versioning**.

## [Unreleased]

## [1.1.0] - 2026-12-21
### Added
- `scripts/benchmark_matching.py`: labeled synthetic benchmark reporting precision, recall and stage timings; results in `docs/benchmarks/`.
- `[exceptions] include_info_flags` setting; `[matching] date_similarity_floor` setting.
- CI runs every stage end to end on the sample data and gates on benchmark precision and recall.
- Sample data now shows a late-posted match, a weekend charge and unmatched items on both sides.
- Tests for date-window matching, one-to-one assignment, join-based candidates vs. brute force, and the review queue.

### Changed
- Candidate search joins on amount and filters by date instead of comparing every transaction with every payment (≈100× faster matching at 20,000 rows).
- Default `min_score` is 0.80, and in-window dates keep half of the date weight.
- Informational QA flags no longer go into the exceptions review list by default.
- Sample policy rule is now "review transactions over $500" (warning) instead of "over $20" (info).
- Same-vendor, same-amount matches on a different day inside the window are labeled `date_window`.
- Date parsing is cached per distinct value.

### Fixed
- Exact vendor and amount matches posted 2–3 days apart were never matched (recall ≈70% → ≈99% on the benchmark).
- Python 3.10 support: falls back to `tomli` when `tomllib` is unavailable.
- `openpyxl` and `tomli` are declared in `pyproject.toml`.
- Generated files (`__pycache__`, `out/`) and scratch `check_*.py` scripts removed from the repository.

## [1.0.0] - 2026-01-02
### Added
- Initial portfolio release:
  - Stage 1–10 pipeline (ingest → Excel dashboard)
  - Matching engine + exceptions queue
  - Power Query publisher (`publish-pq`) for folder-refresh workflows
  - Documentation + sample data generator
