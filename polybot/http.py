"""Rate-limited HTTP with retries. Never logs headers (they may carry auth)."""
from __future__ import annotations

import base64
import logging
import threading
import time
from typing import Any

import requests

from . import config

log = logging.getLogger(__name__)


class RateLimiter:
    """Simple thread-safe token bucket."""

    def __init__(self, rps: float, burst: int | None = None):
        self.rps = rps
        self.capacity = burst or max(1, int(rps))
        self.tokens = float(self.capacity)
        self.t = time.monotonic()
        self.lock = threading.Lock()

    def acquire(self) -> None:
        while True:
            with self.lock:
                now = time.monotonic()
                self.tokens = min(self.capacity, self.tokens + (now - self.t) * self.rps)
                self.t = now
                if self.tokens >= 1:
                    self.tokens -= 1
                    return
                wait = (1 - self.tokens) / self.rps
            time.sleep(wait)


class Client:
    def __init__(self, base: str, rps: float, timeout: float = 60.0, auth: bool = False):
        self.base = base.rstrip("/")
        self.limiter = RateLimiter(rps)
        self.timeout = timeout
        self.auth = auth
        self.s = requests.Session()
        self.s.headers["User-Agent"] = config.USER_AGENT
        self._signer = None
        if auth:
            self._signer = _UsSigner()

    def get(self, path: str, params: dict | None = None, retries: int = 6, raw: bool = False) -> Any:
        url = path if path.startswith("http") else f"{self.base}{path}"
        last_err: Exception | None = None
        for attempt in range(retries):
            self.limiter.acquire()
            headers = self._signer.headers("GET", requests.utils.urlparse(url).path) if self._signer else None
            try:
                r = self.s.get(url, params=params, timeout=self.timeout, headers=headers)
            except requests.RequestException as e:  # network error
                last_err = e
                time.sleep(min(30, 2 ** attempt))
                continue
            if r.status_code == 429 or r.status_code >= 500:
                last_err = RuntimeError(f"HTTP {r.status_code} on {path}")
                time.sleep(min(60, 2 ** attempt))
                continue
            if r.status_code >= 400:
                raise HTTPError(r.status_code, r.text[:300], path)
            if raw:
                return r
            if not r.content:
                last_err = RuntimeError(f"empty body on {path}")
                time.sleep(min(30, 2 ** attempt))
                continue
            try:
                return r.json()
            except ValueError as e:
                last_err = e
                time.sleep(min(30, 2 ** attempt))
        raise RuntimeError(f"GET {path} failed after {retries} attempts: {last_err}")


class HTTPError(Exception):
    def __init__(self, status: int, body: str, path: str):
        super().__init__(f"HTTP {status} on {path}: {body}")
        self.status = status


class _UsSigner:
    """Ed25519 request signing for api.polymarket.us. Keys from env only."""

    def __init__(self):
        from cryptography.hazmat.primitives.asymmetric import ed25519

        kid, sec = config._us_api_keys()
        self._kid = kid
        self._pk = ed25519.Ed25519PrivateKey.from_private_bytes(base64.b64decode(sec)[:32])

    def headers(self, method: str, path: str) -> dict:
        ts = str(int(time.time() * 1000))
        sig = base64.b64encode(self._pk.sign(f"{ts}{method}{path}".encode())).decode()
        return {"X-PM-Access-Key": self._kid, "X-PM-Timestamp": ts, "X-PM-Signature": sig}

    def __repr__(self) -> str:  # never leak key material via repr
        return "<_UsSigner redacted>"


def us_gateway() -> Client:
    return Client(config.US_GATEWAY, config.US_GATEWAY_RPS)
