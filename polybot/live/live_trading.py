"""LIVE TRADING STUB - DISABLED. DO NOT ENABLE WITHOUT THE OWNER'S EXPLICIT DECISION.

This module exists so the shape of a live path is defined and guarded, not so
it can be used. It refuses to construct unless ALL of these are true:

  1. env POLYBOT_LIVE_TRADING == "I_UNDERSTAND_THIS_USES_REAL_MONEY"
  2. config file config/live.json exists with "enabled": true
  3. that file sets every hard limit (max_position_per_market_usd,
     max_daily_loss_usd, max_total_exposure_usd) to a positive number
  4. API keys are present in env (never read from files)

Even then `submit()` raises NotImplementedError: there is intentionally no
order-placement code in this repository. Wiring it up is a manual step for the
owner after reviewing paper results.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

from .. import config

LIVE_ENV_FLAG = "POLYBOT_LIVE_TRADING"
LIVE_ENV_VALUE = "I_UNDERSTAND_THIS_USES_REAL_MONEY"
LIVE_CONFIG = config.REPO_ROOT / "config" / "live.json"
REQUIRED_LIMITS = ("max_position_per_market_usd", "max_daily_loss_usd", "max_total_exposure_usd")


class LiveTradingDisabled(RuntimeError):
    pass


@dataclass(frozen=True)
class HardLimits:
    max_position_per_market_usd: float
    max_daily_loss_usd: float
    max_total_exposure_usd: float


def load_limits(path: Path = LIVE_CONFIG) -> HardLimits:
    if os.environ.get(LIVE_ENV_FLAG) != LIVE_ENV_VALUE:
        raise LiveTradingDisabled(f"{LIVE_ENV_FLAG} not set to the required value; live trading is off")
    if not path.exists():
        raise LiveTradingDisabled(f"{path} missing; live trading is off")
    cfg = json.loads(path.read_text())
    if cfg.get("enabled") is not True:
        raise LiveTradingDisabled("live.json enabled != true; live trading is off")
    vals = {}
    for k in REQUIRED_LIMITS:
        v = cfg.get(k)
        if not isinstance(v, (int, float)) or v <= 0:
            raise LiveTradingDisabled(f"hard limit {k} missing or not positive")
        vals[k] = float(v)
    if not config.has_us_api_keys():
        raise LiveTradingDisabled("API keys not present in environment")
    return HardLimits(**vals)


class RiskGate:
    """Pre-trade checks that any future live path must pass. Pure logic, unit-tested."""

    def __init__(self, limits: HardLimits):
        self.limits = limits
        self.position_usd: dict[str, float] = {}
        self.realized_pnl_today = 0.0

    def check(self, market: str, add_usd: float) -> None:
        new_pos = self.position_usd.get(market, 0.0) + add_usd
        if abs(new_pos) > self.limits.max_position_per_market_usd:
            raise LiveTradingDisabled(f"per-market limit breached for {market}")
        total = sum(abs(v) for k, v in self.position_usd.items() if k != market) + abs(new_pos)
        if total > self.limits.max_total_exposure_usd:
            raise LiveTradingDisabled("total exposure limit breached")
        if -self.realized_pnl_today >= self.limits.max_daily_loss_usd:
            raise LiveTradingDisabled("daily loss limit hit; trading halted for the day")


class LiveTrader:
    def __init__(self):
        self.limits = load_limits()  # raises unless every guard passes
        self.gate = RiskGate(self.limits)

    def submit(self, *_args, **_kwargs):
        raise NotImplementedError("No live order code exists in this repo by design. Owner must add it manually.")
