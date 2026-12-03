"""Kalshi public market data, for cross-venue research only (strategy family 2).

Pulls settled, non-combo markets (raw pages, gzip JSONL) and, for markets we
later match to Polymarket US contracts, 1-minute candlesticks with bid/ask OHLC.
"""
from __future__ import annotations

import gzip
import json
import logging
import time

from .. import config
from ..http import Client

log = logging.getLogger(__name__)


def collect_settled(max_pages: int | None = None, min_close_ts: int | None = None) -> dict:
    out = config.raw_dir(config.VENUE_KALSHI, "markets")
    state_f = config.STATE_DIR / "kalshi_settled_cursor.json"
    state_f.parent.mkdir(parents=True, exist_ok=True)
    st = json.loads(state_f.read_text()) if state_f.exists() else {"cursor": None, "done": False}
    if st.get("done"):
        return {"done": True, "pages": 0}
    c = Client(config.KALSHI_API, 8.0)
    pages = n = 0
    shard = out / f"settled_{time.strftime('%Y%m%dT%H%M%S')}.jsonl.gz"
    with gzip.open(shard, "at", compresslevel=6) as g:
        while True:
            params = {"limit": 1000, "status": "settled", "mve_filter": "exclude"}
            if min_close_ts:
                params["min_close_ts"] = min_close_ts
            if st["cursor"]:
                params["cursor"] = st["cursor"]
            d = c.get("/markets", params)
            ms = d.get("markets") or []
            g.write(json.dumps({"fetched_at": time.time(), "venue": config.VENUE_KALSHI, "body": d}) + "\n")
            pages += 1
            n += len(ms)
            st["cursor"] = d.get("cursor") or None
            if not ms or not st["cursor"]:
                st["done"] = True
            state_f.write_text(json.dumps(st))
            if pages % 50 == 0:
                log.info("kalshi settled pages=%d markets=%d", pages, n)
            if st["done"] or (max_pages and pages >= max_pages):
                break
    return {"pages": pages, "markets": n, "done": st["done"]}


def candlesticks(series_ticker: str, ticker: str, start_ts: int, end_ts: int, period_min: int = 1) -> dict:
    """Bid/ask/price OHLC candles for one market (used once markets are matched cross-venue)."""
    c = Client(config.KALSHI_API, 8.0)
    return c.get(f"/series/{series_ticker}/markets/{ticker}/candlesticks",
                 {"start_ts": start_ts, "end_ts": end_ts, "period_interval": period_min})
