"""Known gaps (see reports/data_quality.md)."""
EXCLUDED_TAPE_DAYS = {"2026-07-01", "2026-07-06", "2026-07-08"}  # business dates (ET); source T&S incomplete
TAPE_START = "2025-11-01"  # ignore pre-launch October 2025 test trades
