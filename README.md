# poly-bot: Polymarket US research + paper trading

Goal: find out honestly whether there is a repeatable, profitable edge on Polymarket US.
Default assumption: there isn't, until out-of-sample data says otherwise.

**No real-money orders, ever, from this code.** There is no order-placement code in the repo.
`polybot/live/live_trading.py` is a guarded stub that refuses to construct unless an env flag,
a config file, and three hard limits are all set, and even then `submit()` raises.

## Setup

```bash
pip install -r requirements.txt
```

API keys (only needed later for the authenticated WebSocket in Phase 5; Phase 1 needs none) come from
environment variables only: `POLYMARKET_KEY_ID`, `POLYMARKET_SECRET_KEY`. Never put them in files.
Data goes to `./data` (git-ignored); override with `POLYBOT_DATA_DIR`.

## Data sources (kept separate, every table has a `venue` column)

| venue | source | what | notes |
|---|---|---|---|
| `polymarket_us` | polymarketexchange.com Time & Sales | every executed trade since Oct 2025 (time, symbol, price, qty) | no side/aggressor; ~40 GB raw CSV |
| `polymarket_us` | polymarketexchange.com Daily Market Report | per-contract EOD: OI, volume, low/high bid & offer, settlement price | |
| `polymarket_us` | gateway.polymarket.us `/v1/markets` | market metadata, status, resolution (long-side price) | ~3.2M markets, paged by id |
| `polymarket_us` | gateway `/v1/markets/{slug}/book` via recorder | 1-minute L2 order book snapshots | **the only real fill-ability data** |
| `polymarket_intl` | Gamma `/markets/keyset`, CLOB `/prices-history` | closed markets, price paths | research only, not tradable from US; prices are not executable quotes |
| `kalshi` | Kalshi trade API | settled markets (+ candles on demand) | for cross-venue research |

Raw files are stored byte-for-byte (gzip-wrapped) under `data/raw/<venue>/`. Cleaned tables are
rebuilt from raw into `data/clean/<venue>/` and never edited by hand.

## Phase 1: data

```bash
# one-off / daily history pulls (all resumable, safe to re-run)
python -m polybot.cli collect-us-reports            # T&S + daily reports (skips files already current)
python -m polybot.cli collect-us-markets            # all US market metadata (checkpointed)
python -m polybot.cli collect-intl-markets          # all closed intl markets
python -m polybot.cli collect-kalshi
python -m polybot.cli build-clean --what all        # raw -> parquet
python -m polybot.cli collect-intl-prices --min-volume 50000   # needs intl markets cleaned first
python -m polybot.cli build-clean --what intl_prices

# the order book recorder: start it once and leave it running
nohup scripts/run_recorder.sh > /dev/null 2>&1 &
python -m polybot.cli recorder-status
python -m polybot.cli compact-books                 # past days -> parquet
```

### Recorder details
- Public gateway, no keys. ~12 req/s budget (documented limit 20/s/IP).
- Every 15 min: lists all ~60k open markets, stores top-of-book changes for all of them (`universe_tob`).
- Every 60 s: full L2 book (20 levels/side) for the top 400 markets by yesterday's volume, boosted
  if they start/end within 24h. Raw JSON kept (zlib) beside parsed columns.
- One SQLite per UTC day in `data/recorder/polymarket_us/`. `ts_req_ms` is taken before the request,
  `ts_resp_ms` after; backtests must treat a snapshot as known only at `ts_resp_ms`.
- **It must run on an always-on machine.** A cloud dev container gets reclaimed when idle and the
  recorder (and its data) goes with it. Copy the repo to a laptop that stays on, a home server, or a
  $5/month VPS and run `scripts/run_recorder.sh` there. Disk: roughly 0.5 GB/day before compaction.

## Phase 2+: not built yet
Backtest engine, strategy search, holdout, paper trading. See RESULTS.md for status.

## Tests
```bash
python -m pytest -q tests
```
