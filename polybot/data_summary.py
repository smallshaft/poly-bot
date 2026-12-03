"""Phase 1 data inventory -> reports/data_summary.md (DuckDB, bounded memory)."""
from __future__ import annotations

import glob
import sqlite3
from datetime import datetime, timezone

import duckdb

from . import config
from .taxonomy import PREFIX_FAMILY


def _fam_case() -> str:
    whens = " ".join(f"WHEN '{p}' THEN '{f}/{t}'" for p, (f, t) in PREFIX_FAMILY.items())
    return f"CASE lower(split_part(symbol,'-',1)) {whens} ELSE 'other' END"


def build() -> str:
    c = duckdb.connect()
    c.execute("SET memory_limit='3GB'; SET threads=2; SET preserve_insertion_order=false")
    us = config.CLEAN_DIR / config.VENUE_US
    L = [f"# Data inventory\n\nGenerated {datetime.now(timezone.utc):%Y-%m-%d %H:%M} UTC.\n"]

    trades = str(us / "trades" / "*.parquet")
    if glob.glob(trades):
        L.append("## Polymarket US trades (Time & Sales)\n")
        r = c.sql(f"SELECT count(*), min(ts), max(ts), sum(qty*price) FROM '{trades}'").fetchall()[0]
        L.append(f"{r[0]:,} trades, {r[1]} to {r[2]}, ${r[3]:,.0f} notional (qty x price).\n")
        L.append("| month | trades | notional $ | symbols |\n|---|---|---|---|")
        for m, n, v, s in c.sql(f"""SELECT strftime(ts,'%Y-%m') m, count(*), sum(qty*price), count(DISTINCT symbol)
                                    FROM '{trades}' GROUP BY 1 ORDER BY 1""").fetchall():
            L.append(f"| {m} | {n:,} | {v:,.0f} | {s:,} |")
        L.append("\n| family | trades | notional $ | symbols |\n|---|---|---|---|")
        for f, n, v, s in c.sql(f"""SELECT {_fam_case()} f, count(*), sum(qty*price), count(DISTINCT symbol)
                                    FROM '{trades}' GROUP BY 1 ORDER BY 3 DESC LIMIT 25""").fetchall():
            L.append(f"| {f} | {n:,} | {v:,.0f} | {s:,} |")

    daily = us / "daily.parquet"
    if glob.glob(trades) and daily.exists():
        # integrity: tape volume vs exchange-reported daily volume (business date = ET session ending 5pm ET)
        L.append("\n### Integrity check: tape qty vs Daily Market Report volume, by month\n")
        L.append("| month | tape contracts | DMR contracts | ratio |\n|---|---|---|---|")
        q = f"""WITH t AS (SELECT strftime(ts AT TIME ZONE 'America/New_York' + INTERVAL 7 HOUR, '%Y-%m') m, sum(qty) q
                          FROM '{trades}' GROUP BY 1),
                     d AS (SELECT substr(business_date,1,7) m, sum(trade_volume) q FROM '{daily}' GROUP BY 1)
                SELECT d.m, t.q, d.q FROM d LEFT JOIN t USING (m) ORDER BY 1"""
        for m, tq, dq in c.sql(q).fetchall():
            L.append(f"| {m} | {tq or 0:,.0f} | {dq or 0:,.0f} | {(tq or 0) / dq if dq else float('nan'):.3f} |")

    res = us / "resolutions_dmr.parquet"
    if res.exists():
        L.append("\n## Polymarket US resolutions (from Daily Market Report)\n")
        L.append("| family | resolved contracts w/ volume | YES rate | voids (0.5) |\n|---|---|---|---|")
        for f, n, y, v in c.sql(f"""SELECT {_fam_case()} f, count(*), avg(CASE WHEN final_settlement=1 THEN 1.0
                 WHEN final_settlement=0 THEN 0.0 END), count(*) FILTER (final_settlement=0.5)
                 FROM '{res}' WHERE total_volume_contracts>0 GROUP BY 1 ORDER BY 2 DESC LIMIT 25""").fetchall():
            L.append(f"| {f} | {n:,} | {y:.3f} | {v:,} |")

    mk = us / "markets.parquet"
    if mk.exists():
        r = c.sql(f"SELECT count(*), count(*) FILTER (status='MARKET_STATUS_RESOLVED') FROM '{mk}'").fetchall()[0]
        L.append(f"\n## Polymarket US market metadata (gateway)\n\n{r[0]:,} markets, {r[1]:,} resolved.\n")

    rec = sorted(glob.glob(str(config.RECORDER_DIR / config.VENUE_US / "books_*.sqlite")))
    if rec:
        L.append("\n## Order book recorder\n\n| day | snapshots | markets | first | last |\n|---|---|---|---|---|")
        for f in rec:
            with sqlite3.connect(f) as s:
                n, k, a, b = s.execute("SELECT count(*), count(DISTINCT slug), min(ts_resp_ms), max(ts_resp_ms) FROM book_snapshots").fetchone()
            fmt = lambda x: datetime.fromtimestamp(x / 1000, timezone.utc).strftime("%H:%M") if x else "-"
            L.append(f"| {f[-15:-7]} | {n:,} | {k:,} | {fmt(a)} | {fmt(b)} |")

    for venue, name in ((config.VENUE_INTL, "International Polymarket (research only)"), (config.VENUE_KALSHI, "Kalshi")):
        p = config.CLEAN_DIR / venue / "markets.parquet"
        if p.exists():
            n = c.sql(f"SELECT count(*) FROM '{p}'").fetchall()[0][0]
            L.append(f"\n## {name}\n\n{n:,} closed/settled markets.")
    out = config.REPO_ROOT / "reports" / "data_summary.md"
    out.parent.mkdir(exist_ok=True)
    out.write_text("\n".join(L) + "\n")
    return str(out)


if __name__ == "__main__":
    print(build())
