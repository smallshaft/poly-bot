"""Polymarket US market metadata + resolutions from the public gateway.

Pages through /v1/markets ordered by id ascending (offset paging; the API
returns short pages when hidden markets are filtered, so only an EMPTY page
means the end). Each page is stored raw as one gzip JSON line. Resumable.
"""
from __future__ import annotations

import gzip
import json
import logging
import time

from .. import config
from ..http import us_gateway

log = logging.getLogger(__name__)
PAGE = 500


def collect(max_pages: int | None = None) -> dict:
    out_dir = config.raw_dir(config.VENUE_US, "markets")
    state_f = config.STATE_DIR / "us_markets_offset.json"
    state_f.parent.mkdir(parents=True, exist_ok=True)
    offset = json.loads(state_f.read_text())["offset"] if state_f.exists() else 0
    gw = us_gateway()
    pages = 0
    shard = out_dir / f"pages_{time.strftime('%Y%m%dT%H%M%S')}.jsonl.gz"
    with gzip.open(shard, "at", compresslevel=6) as g:
        while True:
            params = {"limit": PAGE, "offset": offset, "orderBy": "id", "orderDirection": "asc", "includeHidden": "true"}
            d = gw.get("/v1/markets", params)
            ms = d.get("markets", [])
            if not ms:
                break
            g.write(json.dumps({"fetched_at": time.time(), "venue": config.VENUE_US, "params": params, "body": d}) + "\n")
            offset += PAGE
            pages += 1
            state_f.write_text(json.dumps({"offset": offset}))
            if pages % 100 == 0:
                g.flush()
                log.info("us markets offset=%d last_id=%s", offset, ms[-1]["id"])
            if max_pages and pages >= max_pages:
                break
    return {"pages": pages, "offset": offset}


def reset_checkpoint() -> None:
    f = config.STATE_DIR / "us_markets_offset.json"
    if f.exists():
        f.unlink()
