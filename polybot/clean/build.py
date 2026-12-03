"""Build cleaned parquet tables from raw data. Raw is never modified.

Outputs (all carry a `venue` column):
  clean/polymarket_us/trades/YYYYMMDD.parquet   ts (UTC), symbol, price, qty
  clean/polymarket_us/daily.parquet             Daily Market Report, all days
  clean/polymarket_us/markets.parquet           market metadata, latest per id
  clean/polymarket_us/resolutions.parquet       final outcome per resolved market
  clean/polymarket_intl/markets.parquet
  clean/polymarket_intl/prices.parquet
  clean/kalshi/markets.parquet
"""
from __future__ import annotations

import glob
import gzip
import json
import logging
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from .. import config

log = logging.getLogger(__name__)


def _snake(s: str) -> str:
    return s.strip().lower().replace(" ", "_").replace("/", "_")


# ------------------------------------------------------------------ US trades
def us_trades(force: bool = False) -> dict:
    """Stream each T&S file in ~64MB blocks -> one parquet per day (bounded memory)."""
    src = config.raw_dir(config.VENUE_US, "time_and_sales")
    dst = config.clean_dir(config.VENUE_US, "trades")
    n_files = n_rows = n_bad = 0
    schema = pa.schema([("ts", pa.timestamp("ns", tz="UTC")), ("symbol", pa.string()),
                        ("price", pa.float64()), ("qty", pa.float64()), ("venue", pa.string())])
    for f in sorted(src.glob("*-time-and-sales.csv.gz")):
        out = dst / f"{f.name[:8]}.parquet"
        if out.exists() and not force and out.stat().st_mtime > f.stat().st_mtime:
            continue
        tmp = out.with_suffix(".part")
        rows = 0
        with gzip.open(f, "rb") as fh:
            try:
                reader = pacsv.open_csv(fh, read_options=pacsv.ReadOptions(block_size=64 << 20),
                                        convert_options=pacsv.ConvertOptions(column_types={
                                            "Transaction Time": pa.string(), "Symbol": pa.string(),
                                            "Last Price": pa.float64(), "Last Quantity": pa.float64()}))
            except pa.ArrowInvalid:
                continue  # empty file
            with pq.ParquetWriter(tmp, schema, compression="zstd") as w:
                for batch in reader:
                    df = batch.to_pandas()
                    df.columns = ["ts_raw", "symbol", "price", "qty"]
                    # timestamps carry an ET offset and nanoseconds; normalise to UTC
                    df["ts"] = pd.to_datetime(df.ts_raw, utc=True, format="ISO8601")
                    bad = (df.price <= 0) | (df.price >= 1) | (df.qty <= 0) | df.ts.isna() | df.symbol.isna()
                    n_bad += int(bad.sum())
                    df = df.loc[~bad, ["ts", "symbol", "price", "qty"]]
                    df["venue"] = config.VENUE_US
                    w.write_table(pa.Table.from_pandas(df, schema=schema, preserve_index=False))
                    rows += len(df)
        tmp.replace(out)
        n_files += 1
        n_rows += rows
        log.info("us trades %s rows=%d", f.name[:8], rows)
    return {"files": n_files, "rows": n_rows, "dropped_invalid": n_bad}


# ------------------------------------------------------------------ US daily report
DMR_KEEP = ["business_date", "symbol", "maturity_date", "maturity_time", "strike_price", "description",
            "open_interest", "trade_volume", "block_volume", "low_bid_price", "high_bid_price",
            "low_offer_price", "high_offer_price", "low_trade_price", "high_trade_price", "settlement_price"]


def us_daily() -> dict:
    """Stream every Daily Market Report into one parquet (bounded memory)."""
    src = config.raw_dir(config.VENUE_US, "daily_market_report")
    out = config.clean_dir(config.VENUE_US) / "daily.parquet"
    tmp = out.with_suffix(".part")
    str_cols = {"business_date", "symbol", "maturity_date", "maturity_time", "strike_price", "description"}
    schema = pa.schema([(c, pa.string() if c in str_cols else pa.float64()) for c in DMR_KEEP] + [("venue", pa.string())])
    rows = 0
    with pq.ParquetWriter(tmp, schema, compression="zstd") as w:
        for f in sorted(src.glob("*-daily-market-report.csv.gz")):
            with gzip.open(f, "rb") as fh:
                try:
                    reader = pacsv.open_csv(fh, read_options=pacsv.ReadOptions(block_size=64 << 20),
                                            convert_options=pacsv.ConvertOptions(column_types={
                                                "Business Date": pa.string(), "Maturity Date": pa.string(),
                                                "Maturity Time": pa.string(), "Strike Price": pa.string(),
                                                "Description": pa.string(), "Symbol": pa.string()}))
                except pa.ArrowInvalid:
                    continue
                for batch in reader:
                    df = batch.to_pandas()
                    df.columns = [_snake(c) for c in df.columns]
                    df = df[DMR_KEEP].copy()
                    for c in DMR_KEEP:
                        if c not in str_cols:
                            df[c] = pd.to_numeric(df[c], errors="coerce")
                    df["venue"] = config.VENUE_US
                    w.write_table(pa.Table.from_pandas(df, schema=schema, preserve_index=False))
                    rows += len(df)
    tmp.replace(out)
    return {"rows": rows}


# ------------------------------------------------------------------ US markets + resolutions
US_MARKET_COLS = ["id", "slug", "category", "question", "title", "status", "active", "closed", "archived", "hidden",
                  "marketType", "sportsMarketType", "eventSubcategory", "startDate", "endDate", "gameStartTime",
                  "createdAt", "updatedAt", "feeCoefficient", "orderPriceMinTickSize", "minimumTradeQty",
                  "outcomes", "outcomePrices"]


def _us_market_row(m: dict, fetched_at: float) -> dict:
    r = {k: m.get(k) for k in US_MARKET_COLS}
    for k in ("outcomes", "outcomePrices"):
        if isinstance(r[k], (list, dict)):
            r[k] = json.dumps(r[k])
    long_side = next((s for s in m.get("marketSides") or [] if s.get("long")), None)
    r["long_side_price"] = long_side.get("price") if long_side else None
    r["long_side_desc"] = long_side.get("description") if long_side else None
    r["tags"] = json.dumps([t.get("slug") for t in m.get("tags") or [] if isinstance(t, dict)])
    r["fetched_at"] = fetched_at
    return r


def us_markets() -> dict:
    src = config.raw_dir(config.VENUE_US, "markets")
    rows = []
    for f in sorted(src.glob("pages_*.jsonl.gz")):
        with gzip.open(f, "rt") as fh:
            for line in fh:
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue  # truncated last line of a live shard
                for m in rec["body"].get("markets", []):
                    rows.append(_us_market_row(m, rec["fetched_at"]))
    if not rows:
        return {"rows": 0}
    df = pd.DataFrame(rows).sort_values("fetched_at").drop_duplicates("id", keep="last")
    for c in ("feeCoefficient", "orderPriceMinTickSize", "minimumTradeQty"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    for c in ("startDate", "endDate", "gameStartTime", "createdAt", "updatedAt"):
        df[c] = pd.to_datetime(df[c], utc=True, errors="coerce", format="ISO8601")
    df["prefix"] = df.slug.str.split("-").str[0]
    df["venue"] = config.VENUE_US
    out = config.clean_dir(config.VENUE_US)
    df.to_parquet(out / "markets.parquet", index=False, compression="zstd")
    # resolutions: resolved markets whose long side settled at a clean 0 or 1 (or 0.5 for voids)
    res = df[df.status == "MARKET_STATUS_RESOLVED"].copy()
    res["outcome"] = pd.to_numeric(res.long_side_price, errors="coerce")
    res = res[res.outcome.isin([0.0, 0.5, 1.0])]
    res[["venue", "id", "slug", "category", "prefix", "outcome", "endDate", "gameStartTime", "updatedAt"]] \
        .to_parquet(out / "resolutions.parquet", index=False)
    return {"markets": len(df), "resolved_clean": len(res), "by_status": df.status.value_counts().to_dict()}


# ------------------------------------------------------------------ intl
def intl_markets() -> dict:
    src = config.raw_dir(config.VENUE_INTL, "markets")
    rows = []
    for f in sorted(src.glob("pages_*.jsonl.gz")):
        with gzip.open(f, "rt") as fh:
            for line in fh:
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                for m in rec["body"].get("markets") or []:
                    try:
                        prices = json.loads(m.get("outcomePrices") or "[]")
                        outcomes = json.loads(m.get("outcomes") or "[]")
                        toks = json.loads(m.get("clobTokenIds") or "[]")
                    except (TypeError, json.JSONDecodeError):
                        prices, outcomes, toks = [], [], []
                    ev = (m.get("events") or [{}])[0]
                    rows.append({
                        "market_id": str(m.get("id")), "slug": m.get("slug"), "question": m.get("question"),
                        "event_slug": ev.get("slug"), "category": m.get("category") or ev.get("category"),
                        "outcomes": json.dumps(outcomes), "outcome_prices": json.dumps(prices),
                        "yes_token": toks[0] if toks else None,
                        "volume": float(m.get("volumeNum") or m.get("volume") or 0),
                        "start_date": m.get("startDate"), "end_date": m.get("endDate"),
                        "closed_time": m.get("closedTime"), "neg_risk": bool(m.get("negRisk")),
                        "uma_status": m.get("umaResolutionStatus"), "fee_type": m.get("feeType"),
                        "binary_yes_no": outcomes == ["Yes", "No"],
                        "yes_price_final": float(prices[0]) if prices else np.nan,
                    })
    if not rows:
        return {"rows": 0}
    df = pd.DataFrame(rows).drop_duplicates("market_id", keep="last")
    df["close_ts"] = pd.to_datetime(df.closed_time, utc=True, errors="coerce", format="mixed").astype("int64") // 10**9
    df.loc[df.closed_time.isna(), "close_ts"] = np.nan
    df["resolved"] = df.yes_price_final.isin([0.0, 1.0]) & (df.uma_status.fillna("resolved") == "resolved")
    df["venue"] = config.VENUE_INTL
    df.to_parquet(config.clean_dir(config.VENUE_INTL) / "markets.parquet", index=False, compression="zstd")
    return {"markets": len(df), "resolved": int(df.resolved.sum())}


def intl_prices() -> dict:
    src = config.raw_dir(config.VENUE_INTL, "prices_history")
    rows = []
    for f in sorted(src.glob("hist_*.jsonl.gz")):
        with gzip.open(f, "rt") as fh:
            for line in fh:
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                for label in ("hourly", "minute"):
                    for p in (rec.get(label) or {}).get("history", []) or []:
                        rows.append((rec["market_id"], label, int(p["t"]), float(p["p"])))
    if not rows:
        return {"rows": 0}
    df = pd.DataFrame(rows, columns=["market_id", "fidelity", "t", "p"]).drop_duplicates()
    df["ts"] = pd.to_datetime(df.t, unit="s", utc=True)
    df["venue"] = config.VENUE_INTL
    df.to_parquet(config.clean_dir(config.VENUE_INTL) / "prices.parquet", index=False, compression="zstd")
    return {"rows": len(df), "markets": df.market_id.nunique()}


def kalshi_markets() -> dict:
    src = config.raw_dir(config.VENUE_KALSHI, "markets")
    rows = []
    for f in sorted(src.glob("settled_*.jsonl.gz")):
        with gzip.open(f, "rt") as fh:
            for line in fh:
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                for m in rec["body"].get("markets") or []:
                    rows.append({k: m.get(k) for k in ("ticker", "event_ticker", "title", "yes_sub_title", "market_type",
                                                       "open_time", "close_time", "settlement_ts", "result",
                                                       "volume_fp", "last_price_dollars", "rules_primary")})
    if not rows:
        return {"rows": 0}
    df = pd.DataFrame(rows).drop_duplicates("ticker", keep="last")
    df["venue"] = config.VENUE_KALSHI
    df.to_parquet(config.clean_dir(config.VENUE_KALSHI) / "markets.parquet", index=False, compression="zstd")
    return {"markets": len(df)}


def us_resolutions_dmr() -> dict:
    """Final settlement per US symbol from the Daily Market Report (DuckDB, out-of-core).
    A symbol counts as resolved when its last reported settlement is exactly 0, 0.5 or 1, it has
    zero open interest on that last report, and the last report date is on/after maturity."""
    import duckdb

    d = config.clean_dir(config.VENUE_US) / "daily.parquet"
    out = config.clean_dir(config.VENUE_US) / "resolutions_dmr.parquet"
    c = duckdb.connect()
    c.execute("SET memory_limit='3GB'; SET threads=2; SET preserve_insertion_order=false")
    c.execute(f"""COPY (
        WITH g AS (
          SELECT symbol,
                 arg_max(settlement_price, business_date) AS final_settlement,
                 arg_max(open_interest, business_date) AS final_oi,
                 max(business_date) AS last_report_date, min(business_date) AS first_report_date,
                 max(maturity_date) AS maturity_date, sum(trade_volume) AS total_volume_contracts,
                 any_value(description) AS description
          FROM '{d}' GROUP BY symbol)
        SELECT 'polymarket_us' AS venue, *, lower(split_part(symbol, '-', 1)) AS prefix,
               lower(split_part(symbol, '-', 1)) IN ('crossd', 'caoc') AS is_combo
        FROM g
        WHERE final_settlement IN (0, 0.5, 1) AND final_oi = 0 AND last_report_date >= maturity_date
    ) TO '{out}' (FORMAT parquet, COMPRESSION zstd)""")
    return dict(zip(["resolved", "with_volume", "singles_with_volume"], c.sql(
        f"SELECT count(*), count(*) FILTER (total_volume_contracts>0), "
        f"count(*) FILTER (total_volume_contracts>0 AND NOT is_combo) FROM '{out}'").fetchall()[0]))


def run(what: str = "all") -> dict:
    steps = {"us_daily": us_daily, "us_resolutions_dmr": us_resolutions_dmr, "us_markets": us_markets, "us_trades": us_trades,
             "intl_markets": intl_markets, "intl_prices": intl_prices, "kalshi": kalshi_markets}
    out = {}
    for k, fn in steps.items():
        if what in (k, "all"):
            out[k] = fn()
            log.info("%s: %s", k, out[k])
    return out
