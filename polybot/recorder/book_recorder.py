"""Background order book recorder for Polymarket US (public gateway, no keys).

Every minute it snapshots the full L2 book (best bid/ask + depth) for a
priority set of active markets and writes them to a per-UTC-day SQLite file:

    data/recorder/polymarket_us/books_YYYYMMDD.sqlite

Why a priority set: there are ~60k open markets and the public gateway allows
~20 req/s/IP, so one-minute depth on everything is impossible over REST. We pick
the top N (default 400) by yesterday's traded volume (from the exchange's Daily
Market Report) plus a boost for markets starting/ending within 24h. Separately,
every universe refresh (~15 min) stores top-of-book for ALL open markets from the
list endpoint, so we get coarse fill-ability data on the long tail too.

Every row keeps the untouched JSON response (zlib) next to parsed columns.
Timestamps: ts_req_ms is taken BEFORE the request is sent; ts_resp_ms after.
Backtests must treat a snapshot as known only at ts_resp_ms.
"""
from __future__ import annotations

import csv
import gzip
import io
import json
import logging
import math
import signal
import sqlite3
import threading
import time
import zlib
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from .. import config
from ..http import HTTPError, us_gateway

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS book_snapshots (
    venue TEXT NOT NULL,
    slug TEXT NOT NULL,
    ts_req_ms INTEGER NOT NULL,
    ts_resp_ms INTEGER NOT NULL,
    transact_time TEXT,
    state TEXT,
    best_bid REAL, best_bid_qty REAL,
    best_ask REAL, best_ask_qty REAL,
    bid_levels INTEGER, ask_levels INTEGER,
    bids_json TEXT,   -- [[px, qty], ...] best first, up to MAX_LEVELS
    asks_json TEXT,
    last_trade_px REAL, shares_traded REAL, open_interest REAL,
    raw_zlib BLOB     -- untouched response body
);
CREATE INDEX IF NOT EXISTS ix_book_slug_ts ON book_snapshots(slug, ts_resp_ms);
CREATE TABLE IF NOT EXISTS universe_tob (
    venue TEXT NOT NULL, slug TEXT NOT NULL, ts_ms INTEGER NOT NULL,
    status TEXT, best_bid REAL, best_ask REAL
);
CREATE INDEX IF NOT EXISTS ix_uni_slug_ts ON universe_tob(slug, ts_ms);
CREATE TABLE IF NOT EXISTS markets_seen (
    venue TEXT NOT NULL, slug TEXT PRIMARY KEY, market_id TEXT, category TEXT,
    question TEXT, end_date TEXT, game_start_time TEXT, market_type TEXT,
    fee_coefficient REAL, tick REAL, first_seen_ms INTEGER, last_seen_ms INTEGER, meta_json TEXT
);
CREATE TABLE IF NOT EXISTS cycles (
    ts_start_ms INTEGER, ts_end_ms INTEGER, n_target INTEGER, n_ok INTEGER, n_err INTEGER
);
"""

MAX_LEVELS = 20


def _px(x) -> float | None:
    if x is None:
        return None
    if isinstance(x, dict):
        x = x.get("value")
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _now_ms() -> int:
    return int(time.time() * 1000)


def _iso_to_ts(s: str | None) -> float | None:
    if not s:
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


class DayDB:
    """One SQLite file per UTC day; reopened on rollover."""

    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.day = None
        self.conn: sqlite3.Connection | None = None
        self.lock = threading.Lock()

    def get(self) -> sqlite3.Connection:
        day = datetime.now(timezone.utc).strftime("%Y%m%d")
        if day != self.day:
            if self.conn:
                self.conn.close()
            self.conn = sqlite3.connect(self.root / f"books_{day}.sqlite", check_same_thread=False)
            self.conn.execute("PRAGMA journal_mode=WAL")
            self.conn.execute("PRAGMA synchronous=NORMAL")
            self.conn.executescript(SCHEMA)
            self.day = day
        return self.conn


def parse_book(slug: str, body: dict, ts_req: int, ts_resp: int) -> tuple:
    md = body.get("marketData", {}) or {}
    bids = [[_px(l.get("px")), float(l.get("qty") or 0)] for l in md.get("bids", []) or []]
    asks = [[_px(l.get("px")), float(l.get("qty") or 0)] for l in md.get("offers", []) or []]
    bids.sort(key=lambda x: -x[0])
    asks.sort(key=lambda x: x[0])
    st = md.get("stats", {}) or {}

    def f(k):
        try:
            return float(st.get(k)) if st.get(k) is not None else None
        except (TypeError, ValueError):
            return None

    return (
        config.VENUE_US, slug, ts_req, ts_resp, md.get("transactTime"), md.get("state"),
        bids[0][0] if bids else None, bids[0][1] if bids else None,
        asks[0][0] if asks else None, asks[0][1] if asks else None,
        len(bids), len(asks),
        json.dumps(bids[:MAX_LEVELS]), json.dumps(asks[:MAX_LEVELS]),
        _px(st.get("lastTradePx")), f("sharesTraded"), f("openInterest"),
        zlib.compress(json.dumps(body, separators=(",", ":")).encode(), 6),
    )


def latest_volume_by_symbol() -> dict[str, float]:
    """Yesterday's traded volume per symbol from the newest Daily Market Report we have (or fetch)."""
    from ..collectors import us_reports

    d = config.raw_dir(config.VENUE_US, "daily_market_report")
    files = sorted(d.glob("*-daily-market-report.csv.gz"))
    if not files or files[-1].name[:8] < (datetime.now(timezone.utc).strftime("%Y%m%d")):
        try:
            man = us_reports.manifest("daily_market_report")
            us_reports._download("daily_market_report", max(man, key=lambda x: x["filename"]), d)
            files = sorted(d.glob("*-daily-market-report.csv.gz"))
        except Exception as e:  # noqa: BLE001
            log.warning("could not refresh DMR: %s", e)
    if not files:
        return {}
    vols: dict[str, float] = {}
    with gzip.open(files[-1], "rt", newline="") as fh:
        for row in csv.DictReader(fh):
            try:
                vols[row["Symbol"]] = vols.get(row["Symbol"], 0.0) + float(row["Trade Volume"] or 0)
            except (KeyError, ValueError):
                continue
    log.info("loaded volumes for %d symbols from %s", len(vols), files[-1].name)
    return vols


class Recorder:
    def __init__(self, n_markets: int = 400, interval_s: int = 60, universe_every_s: int = 900, workers: int = 8):
        self.n = n_markets
        self.interval = interval_s
        self.universe_every = universe_every_s
        self.gw = us_gateway()
        self.db = DayDB(config.RECORDER_DIR / config.VENUE_US)
        self.pool = ThreadPoolExecutor(workers)
        self.targets: list[str] = []
        self.targets_lock = threading.Lock()
        self.stop = threading.Event()
        self.volumes: dict[str, float] = {}
        self.volumes_day: str | None = None
        self.last_tob: dict[str, tuple] = {}
        self.status_f = config.RECORDER_DIR / "status.json"

    # ------------------------------------------------------------ universe
    def refresh_universe(self) -> None:
        today = datetime.now(timezone.utc).strftime("%Y%m%d")
        if self.volumes_day != today:
            self.volumes = latest_volume_by_symbol()
            self.volumes_day = today
        now = time.time()
        ts = _now_ms()
        rows, tob_rows, scored = [], [], []
        offset = 0
        while not self.stop.is_set():
            d = self.gw.get("/v1/markets", {"limit": 500, "offset": offset, "closed": "false", "active": "true",
                                            "orderBy": "id", "orderDirection": "asc"})
            ms = d.get("markets", [])
            if not ms:
                break
            offset += 500
            for m in ms:
                slug = m["slug"]
                bb, ba = _px(m.get("bestBidQuote")), _px(m.get("bestAskQuote"))
                key = (m.get("status"), bb, ba)
                if self.last_tob.get(slug) != key:
                    tob_rows.append((config.VENUE_US, slug, ts, m.get("status"), bb, ba))
                    self.last_tob[slug] = key
                rows.append((config.VENUE_US, slug, str(m.get("id")), m.get("category"), m.get("question"),
                             m.get("endDate"), m.get("gameStartTime"), m.get("marketType"),
                             _px(m.get("feeCoefficient")), _px(m.get("orderPriceMinTickSize")), ts, ts,
                             json.dumps({k: m.get(k) for k in ("eventSubcategory", "sportsMarketType", "title", "subtitle", "status")})))
                if m.get("status") != "MARKET_STATUS_OPEN" or (bb is None and ba is None):
                    continue
                score = math.log1p(self.volumes.get(slug, 0.0))
                for t in (_iso_to_ts(m.get("gameStartTime")), _iso_to_ts(m.get("endDate"))):
                    if t and 0 <= t - now <= 6 * 3600:
                        score += 5
                    elif t and 0 <= t - now <= 24 * 3600:
                        score += 2
                if score > 0:
                    scored.append((score, slug))
        scored.sort(reverse=True)
        with self.db.lock:
            c = self.db.get()
            c.executemany("""INSERT INTO markets_seen VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(slug) DO UPDATE SET last_seen_ms=excluded.last_seen_ms, end_date=excluded.end_date,
                game_start_time=excluded.game_start_time, meta_json=excluded.meta_json""", rows)
            c.executemany("INSERT INTO universe_tob VALUES (?,?,?,?,?,?)", tob_rows)
            c.commit()
        with self.targets_lock:
            self.targets = [s for _, s in scored[: self.n]]
        log.info("universe: %d open markets, %d changed TOB rows, %d targets", len(rows), len(tob_rows), len(self.targets))

    def _universe_loop(self) -> None:
        while not self.stop.is_set():
            try:
                self.refresh_universe()
            except Exception as e:  # noqa: BLE001
                log.exception("universe refresh failed: %s", e)
            self.stop.wait(self.universe_every)

    # ------------------------------------------------------------ snapshots
    def _fetch(self, slug: str):
        ts_req = _now_ms()
        try:
            body = self.gw.get(f"/v1/markets/{slug}/book", retries=3)
        except HTTPError as e:
            return ("err", slug, str(e.status))
        except Exception as e:  # noqa: BLE001
            return ("err", slug, type(e).__name__)
        return ("ok", parse_book(slug, body, ts_req, _now_ms()))

    def snapshot_once(self) -> dict:
        with self.targets_lock:
            targets = list(self.targets)
        t0 = _now_ms()
        results = list(self.pool.map(self._fetch, targets))
        ok = [r[1] for r in results if r[0] == "ok"]
        n_err = len(results) - len(ok)
        with self.db.lock:
            c = self.db.get()
            c.executemany(f"INSERT INTO book_snapshots VALUES ({','.join('?' * 18)})", ok)
            c.execute("INSERT INTO cycles VALUES (?,?,?,?,?)", (t0, _now_ms(), len(targets), len(ok), n_err))
            c.commit()
        st = {"last_cycle_utc": datetime.now(timezone.utc).isoformat(), "targets": len(targets), "ok": len(ok),
              "errors": n_err, "cycle_seconds": round((_now_ms() - t0) / 1000, 1), "db_day": self.db.day}
        self.status_f.write_text(json.dumps(st))
        return st

    def run(self) -> None:
        signal.signal(signal.SIGTERM, lambda *_: self.stop.set())
        threading.Thread(target=self._universe_loop, daemon=True, name="universe").start()
        while not self.targets and not self.stop.is_set():
            self.stop.wait(2)
        while not self.stop.is_set():
            start = time.time()
            try:
                st = self.snapshot_once()
                log.info("cycle %s", st)
            except Exception as e:  # noqa: BLE001
                log.exception("cycle failed: %s", e)
            # align to the next interval boundary
            self.stop.wait(max(1.0, self.interval - (time.time() - start)))
        self.pool.shutdown(wait=False)
