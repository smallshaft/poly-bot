"""International Polymarket (Gamma / CLOB). RESEARCH ONLY - not tradable from the US venue.

Everything lands under data/raw/polymarket_intl/ and every cleaned row carries
venue='polymarket_intl' so it can never be confused with Polymarket US data.

Caveats recorded for later phases:
- CLOB prices-history is a mid/last-style price series, NOT executable quotes.
  Any backtest on it must add a modeled spread; it is weaker evidence than US tape.
- Intl fee schedules differ from US. Intl results are used to form/kill hypotheses,
  never as proof of a US edge.
"""
from __future__ import annotations

import gzip
import json
import logging
import time
from datetime import datetime, timezone

import pandas as pd

from .. import config
from ..http import Client

log = logging.getLogger(__name__)


def collect_markets(max_pages: int | None = None) -> dict:
    """Page all CLOSED intl markets via /markets/keyset; raw pages to gzip JSONL (resumable via cursor)."""
    out = config.raw_dir(config.VENUE_INTL, "markets")
    state_f = config.STATE_DIR / "intl_markets_cursor.json"
    state_f.parent.mkdir(parents=True, exist_ok=True)
    st = json.loads(state_f.read_text()) if state_f.exists() else {"cursor": None, "done": False}
    if st.get("done"):
        log.info("intl markets already complete; delete %s to re-run", state_f)
        return {"pages": 0, "done": True}
    c = Client(config.INTL_GAMMA, config.INTL_RPS)
    pages = n = 0
    shard = out / f"pages_{time.strftime('%Y%m%dT%H%M%S')}.jsonl.gz"
    with gzip.open(shard, "at", compresslevel=6) as g:
        while True:
            params = {"limit": 500, "closed": "true"}
            if st["cursor"]:
                params["next_cursor"] = st["cursor"]
            d = c.get("/markets/keyset", params)
            ms = d.get("markets") or []
            g.write(json.dumps({"fetched_at": time.time(), "venue": config.VENUE_INTL, "body": d}) + "\n")
            pages += 1
            n += len(ms)
            st["cursor"] = d.get("next_cursor")
            if not ms or not st["cursor"]:
                st["done"] = True
            state_f.write_text(json.dumps(st))
            if pages % 50 == 0:
                g.flush()
                log.info("intl markets pages=%d markets=%d", pages, n)
            if st["done"] or (max_pages and pages >= max_pages):
                break
    return {"pages": pages, "markets": n, "done": st["done"]}


def collect_price_history(min_volume: float = 50_000, days: int = 14, limit: int | None = None) -> dict:
    """For resolved binary intl markets with volume >= min_volume, pull hourly price history for the
    final `days` days before close (API caps a window at ~14 days) and 1-minute history for the last 24h.
    Needs the cleaned intl markets table (build-clean --what intl_markets)."""
    mk = config.clean_dir(config.VENUE_INTL) / "markets.parquet"
    if not mk.exists():
        raise SystemExit("run `build-clean --what intl_markets` first")
    df = pd.read_parquet(mk)
    df = df[(df.volume >= min_volume) & df.resolved & df.yes_token.notna() & df.close_ts.notna()]
    df = df.sort_values("close_ts", ascending=False)
    if limit:
        df = df.head(limit)
    out = config.raw_dir(config.VENUE_INTL, "prices_history")
    done_f = config.STATE_DIR / "intl_prices_done.txt"
    done = set(done_f.read_text().split()) if done_f.exists() else set()
    c = Client(config.INTL_CLOB, config.INTL_RPS)
    shard = out / f"hist_{time.strftime('%Y%m%dT%H%M%S')}.jsonl.gz"
    n = 0
    with gzip.open(shard, "at", compresslevel=6) as g, open(done_f, "a") as dfh:
        for r in df.itertuples():
            if r.market_id in done:
                continue
            end = int(r.close_ts)
            res = {}
            for label, start, fid in (("hourly", end - days * 86400 + 60, 60), ("minute", end - 86400, 1)):
                try:
                    res[label] = c.get("/prices-history", {"market": r.yes_token, "startTs": start, "endTs": end, "fidelity": fid})
                except Exception as e:  # noqa: BLE001
                    res[label] = {"error": str(e)}
            g.write(json.dumps({"venue": config.VENUE_INTL, "market_id": r.market_id, "token": r.yes_token,
                                "close_ts": end, "fetched_at": time.time(), **res}) + "\n")
            dfh.write(r.market_id + "\n")
            n += 1
            if n % 200 == 0:
                g.flush(); dfh.flush()
                log.info("intl price history: %d markets", n)
    return {"markets": n, "candidates": len(df)}


def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat()
