# Known data-quality issues

## Polymarket US Time & Sales: incomplete source files
Tape volume vs the exchange's own Daily Market Report matches to within 0.1% on every month except these
business days, where the published T&S file is short (our downloads match the published byte size, so the gap
is at the source):

| business date | tape contracts / DMR contracts |
|---|---|
| 2026-07-01 | 0.54 |
| 2026-07-06 | 0.68 |
| 2026-07-08 | 0.71 |

Backtests that rely on the tape must exclude these days (`polybot.data_quality.EXCLUDED_TAPE_DAYS`).
October 2025 shows ratio 1.27 on ~1.9k contracts (pre-launch test trades); ignore Oct 2025.

## Other caveats
- T&S has no side/aggressor flag, so we can't tell taker buys from taker sells. Fill-ability must come from the
  recorder's books, or be modeled conservatively from the DMR's daily bid/offer ranges.
- Combos (`crossd`, `caoc`) are about 22M of the 24M symbols. Single-contract research excludes them.
- Fee schedule changed over time (latest effective 2026-11-25). Backtests apply the CURRENT schedule to all history,
  because the question is whether we could profit going forward.
