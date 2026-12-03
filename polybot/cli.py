"""Command line entry point:  python -m polybot.cli <command> [options]"""
from __future__ import annotations

import argparse
import json
import logging
import sys

from . import config


def _setup_logging(name: str) -> None:
    config.LOG_DIR.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=[logging.StreamHandler(sys.stdout), logging.FileHandler(config.LOG_DIR / f"{name}.log")],
    )


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="polybot")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("collect-us-reports", help="Download Polymarket US Time&Sales + Daily Market Reports (raw)")
    p.add_argument("--kind", choices=["time_and_sales", "daily_market_report", "both"], default="both")
    p.add_argument("--since", help="YYYYMMDD; only files on/after this date")

    p = sub.add_parser("collect-us-markets", help="Page all Polymarket US market metadata (raw, resumable)")
    p.add_argument("--max-pages", type=int)
    p.add_argument("--restart", action="store_true", help="ignore checkpoint and start from offset 0")

    p = sub.add_parser("collect-intl-markets", help="Page all closed international Polymarket markets (Gamma keyset)")
    p.add_argument("--max-pages", type=int)

    p = sub.add_parser("collect-intl-prices", help="International CLOB price history for resolved markets")
    p.add_argument("--min-volume", type=float, default=50_000)
    p.add_argument("--days", type=int, default=14, help="days of history before close (14-day API window)")
    p.add_argument("--limit", type=int, help="max markets")

    p = sub.add_parser("collect-kalshi", help="Kalshi settled markets (for cross-venue research)")
    p.add_argument("--max-pages", type=int)

    p = sub.add_parser("record-books", help="Run the 1-minute order book recorder (foreground)")
    p.add_argument("--n-markets", type=int, default=400)
    p.add_argument("--interval", type=int, default=60)

    sub.add_parser("recorder-status", help="Print recorder status.json")

    p = sub.add_parser("compact-books", help="Convert finished recorder day files to parquet")

    p = sub.add_parser("build-clean", help="Build cleaned parquet tables from raw")
    p.add_argument("--what", choices=["us_trades", "us_daily", "us_resolutions_dmr", "us_markets", "intl_markets", "intl_prices", "kalshi", "all"], default="all")

    a = ap.parse_args(argv)
    _setup_logging(a.cmd)

    if a.cmd == "collect-us-reports":
        from .collectors import us_reports
        kinds = ["daily_market_report", "time_and_sales"] if a.kind == "both" else [a.kind]
        for k in kinds:
            print(k, us_reports.collect(k, since=a.since))
    elif a.cmd == "collect-us-markets":
        from .collectors import us_markets
        if a.restart:
            us_markets.reset_checkpoint()
        print(us_markets.collect(max_pages=a.max_pages))
    elif a.cmd == "collect-intl-markets":
        from .collectors import intl
        print(intl.collect_markets(max_pages=a.max_pages))
    elif a.cmd == "collect-intl-prices":
        from .collectors import intl
        print(intl.collect_price_history(min_volume=a.min_volume, days=a.days, limit=a.limit))
    elif a.cmd == "collect-kalshi":
        from .collectors import kalshi
        print(kalshi.collect_settled(max_pages=a.max_pages))
    elif a.cmd == "record-books":
        from .recorder.book_recorder import Recorder
        Recorder(n_markets=a.n_markets, interval_s=a.interval).run()
    elif a.cmd == "recorder-status":
        f = config.RECORDER_DIR / "status.json"
        print(f.read_text() if f.exists() else "recorder has not written status yet")
    elif a.cmd == "compact-books":
        from .recorder import compact
        print(json.dumps(compact.compact_all(), indent=1))
    elif a.cmd == "build-clean":
        from .clean import build
        print(json.dumps(build.run(a.what), indent=1, default=str))


if __name__ == "__main__":
    main()
