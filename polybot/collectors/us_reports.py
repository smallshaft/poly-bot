"""Polymarket US public exchange reports (polymarketexchange.com).

- Time & Sales: every executed trade (time, symbol, price, qty). No side/aggressor.
- Daily Market Report: per-contract EOD summary incl. bid/offer ranges, OI, settlement price.

These are the most complete public history for Polymarket US. Files are saved
byte-for-byte (gzip-wrapped) under data/raw/polymarket_us/{time_and_sales,daily_market_report}/.
A JSON sidecar records the source eTag so changed files get re-pulled.
"""
from __future__ import annotations

import gzip
import json
import logging
import shutil
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import requests

from .. import config

log = logging.getLogger(__name__)

REPORTS = {
    "time_and_sales": "time-and-sales",
    "daily_market_report": "daily-market-report",
}


def manifest(kind: str) -> list[dict]:
    url = f"{config.US_REPORTS}/{REPORTS[kind]}/manifest.json"
    r = requests.get(url, timeout=60, headers={"User-Agent": config.USER_AGENT})
    r.raise_for_status()
    return r.json()["files"]


def _download(kind: str, f: dict, out_dir: Path) -> tuple[str, str]:
    name = f["filename"]
    dest = out_dir / f"{name}.gz"
    meta = out_dir / f"{name}.meta.json"
    if dest.exists() and meta.exists():
        old = json.loads(meta.read_text())
        if old.get("eTag") == f.get("eTag"):
            return name, "skip"
    url = f"{config.US_REPORTS}/{REPORTS[kind]}/{name}"
    tmp = dest.with_suffix(".gz.part")
    for attempt in range(5):
        try:
            with requests.get(url, stream=True, timeout=120, headers={"User-Agent": config.USER_AGENT}) as r:
                r.raise_for_status()
                n = 0
                with gzip.open(tmp, "wb", compresslevel=4) as g:
                    for chunk in r.iter_content(1 << 20):
                        g.write(chunk)
                        n += len(chunk)
            if f.get("size") and n != f["size"]:
                raise IOError(f"size mismatch {n} != {f['size']}")
            tmp.replace(dest)
            meta.write_text(json.dumps({**f, "bytes": n, "source_url": url, "venue": config.VENUE_US}))
            return name, "ok"
        except Exception as e:  # noqa: BLE001
            log.warning("download %s attempt %d failed: %s", name, attempt, e)
    return name, "FAILED"


def collect(kind: str, since: str | None = None, workers: int = 3) -> dict:
    """Download every report file of `kind` (optionally only filenames >= since YYYYMMDD)."""
    out_dir = config.raw_dir(config.VENUE_US, kind)
    files = manifest(kind)
    (out_dir / "_manifest.json").write_text(json.dumps(files))
    if since:
        files = [f for f in files if f["filename"][:8] >= since]
    stats: dict[str, int] = {}
    with ThreadPoolExecutor(workers) as ex:
        futs = [ex.submit(_download, kind, f, out_dir) for f in files]
        for fut in as_completed(futs):
            name, st = fut.result()
            stats[st] = stats.get(st, 0) + 1
            if st != "skip":
                log.info("%s %s %s", kind, name, st)
    return stats


def free_space_gb(path: Path) -> float:
    return shutil.disk_usage(path).free / 1e9
