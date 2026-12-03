"""Convert finished (past-UTC-day) recorder SQLite files to parquet. SQLite file is kept as raw."""
from __future__ import annotations

import sqlite3
from datetime import datetime, timezone

import pandas as pd

from .. import config


def compact_all() -> dict:
    src = config.RECORDER_DIR / config.VENUE_US
    dst = config.clean_dir(config.VENUE_US, "books")
    today = datetime.now(timezone.utc).strftime("%Y%m%d")
    done = {}
    for f in sorted(src.glob("books_*.sqlite")):
        day = f.stem.split("_")[1]
        out = dst / f"{day}.parquet"
        if day >= today or out.exists():
            continue
        with sqlite3.connect(f) as c:
            df = pd.read_sql("SELECT venue, slug, ts_req_ms, ts_resp_ms, transact_time, state, best_bid, best_bid_qty, "
                             "best_ask, best_ask_qty, bid_levels, ask_levels, bids_json, asks_json, last_trade_px, "
                             "shares_traded, open_interest FROM book_snapshots", c)
        df["ts"] = pd.to_datetime(df.ts_resp_ms, unit="ms", utc=True)
        df.to_parquet(out, index=False, compression="zstd")
        done[day] = len(df)
    return done
