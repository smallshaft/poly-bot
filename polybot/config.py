"""Central configuration. Paths, endpoints, and safety settings.

API keys are read ONLY from environment variables (POLYMARKET_KEY_ID,
POLYMARKET_SECRET_KEY). They are never stored in this module, never logged,
and never printed. Use `has_us_api_keys()` to check presence.
"""
from __future__ import annotations

import os
from pathlib import Path

# ---------------------------------------------------------------- paths
REPO_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.environ.get("POLYBOT_DATA_DIR", REPO_ROOT / "data"))

# Two venues, always kept separate on disk and labeled in every table.
VENUE_US = "polymarket_us"        # CFTC-regulated Polymarket US (DCM)
VENUE_INTL = "polymarket_intl"    # international Polymarket (Gamma/CLOB/Data) - RESEARCH ONLY
VENUE_KALSHI = "kalshi"

RAW_DIR = DATA_DIR / "raw"            # untouched source data (gzip-wrapped bytes)
CLEAN_DIR = DATA_DIR / "clean"        # derived, cleaned tables (parquet)
RECORDER_DIR = DATA_DIR / "recorder"  # live order book snapshots (sqlite, then parquet)
STATE_DIR = DATA_DIR / "state"        # checkpoints for resumable collectors
LOG_DIR = DATA_DIR / "logs"


def raw_dir(venue: str, *parts: str) -> Path:
    p = RAW_DIR.joinpath(venue, *parts)
    p.mkdir(parents=True, exist_ok=True)
    return p


def clean_dir(venue: str, *parts: str) -> Path:
    p = CLEAN_DIR.joinpath(venue, *parts)
    p.mkdir(parents=True, exist_ok=True)
    return p


# ---------------------------------------------------------------- endpoints
US_GATEWAY = "https://gateway.polymarket.us"       # public, no auth
US_API = "https://api.polymarket.us"               # authenticated
US_WS_MARKETS = "wss://api.polymarket.us/v1/ws/markets"
US_REPORTS = "https://www.polymarketexchange.com/files"  # public T&S + daily market reports

INTL_GAMMA = "https://gamma-api.polymarket.com"
INTL_CLOB = "https://clob.polymarket.com"
INTL_DATA = "https://data-api.polymarket.com/v2"

KALSHI_API = "https://api.elections.kalshi.com/trade-api/v2"

USER_AGENT = "polybot-research/0.1"

# Documented public limit is 20 req/s/IP on the gateway; stay well under it.
US_GATEWAY_RPS = 12.0
INTL_RPS = 8.0


# ---------------------------------------------------------------- keys (env only)
def has_us_api_keys() -> bool:
    return bool(os.environ.get("POLYMARKET_KEY_ID")) and bool(os.environ.get("POLYMARKET_SECRET_KEY"))


def _us_api_keys() -> tuple[str, str]:
    """Internal: return (key_id, secret). Never log the return value."""
    kid = os.environ.get("POLYMARKET_KEY_ID")
    sec = os.environ.get("POLYMARKET_SECRET_KEY")
    if not kid or not sec:
        raise RuntimeError("POLYMARKET_KEY_ID / POLYMARKET_SECRET_KEY not set in environment")
    return kid, sec
