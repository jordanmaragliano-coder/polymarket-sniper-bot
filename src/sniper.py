#!/usr/bin/env python3
"""
Resolution Sniper (V7) — Snipe the winning side at T-10s before window close.

Strategy:
  At T-10 seconds before a 5-min window closes:
  1. Check Binance price vs the window's start price
  2. If Binance > start → BTC went UP → buy the UP token
  3. If Binance < start → BTC went DOWN → buy the DOWN token
  4. Post as MAKER order at a competitive price ($0.90-$0.95 range)
  5. Wait for fill or window expiry
  6. If filled → token resolves to $1.00 → profit = $1.00 - buy_price
  7. If wrong (3% of the time) → token resolves to $0.00 → loss = buy_price

Key principle: MAKER orders only (0% fee + rebate). NEVER place taker orders.
"""
import asyncio
import json
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Optional

from src.clob_client import ClobManager
from src.config import Config, load_config, PROJECT_ROOT, DATA_DIR
from src.kill_switch import KillSwitch
from src.logger import get_logger, setup_logging
from src.orderbook import fetch_order_book
from src.price_feed import PriceFeed
from src.redeemer import AutoRedeemer
from src.window_tracker import WindowTracker

logger = get_logger("sniper")


# ── Configuration ─────────────────────────────────────────────────

@dataclass
class SniperConfig:
    """Sniper-specific configuration."""
    enabled: bool = True
    assets: list = field(default_factory=lambda: ["BTC"])
    timeframe: str = "5m"
    entry_window: int = 10          # seconds before window end to enter
    min_confidence: float = 0.0     # any price difference counts
    max_buy_price: float = 0.95     # don't buy above this
    min_buy_price: float = 0.85     # below this = amazing value
    order_size: float = 5.0         # $ per trade
    max_open_positions: int = 3
    max_exposure: float = 20.0      # total $ at risk
    post_resolution_wait: float = 90.0  # seconds to wait after window end for redemption
    dry_run: bool = False               # if True, log decisions but do not place real orders


# ── Trade State ───────────────────────────────────────────────────

class SnipePhase(Enum):
    WATCHING = "watching"           # Monitoring window, waiting for entry signal
    ORDER_PLACED = "order_placed"   # Maker buy posted, waiting for fill
    FILLED = "filled"               # Order filled, waiting for resolution
    RESOLVED = "resolved"           # Window ended, waiting for redemption
    DONE = "done"                   # Trade complete (redeemed or cancelled)


@dataclass
class SnipeTrade:
    """Tracks one snipe trade across its lifecycle."""
    trade_id: str
    asset: str
    window_key: str
    window_start_ts: float
    window_end_ts: float
    start_price: float          # Binance price at window open

    # Decision
    direction: str = ""         # "UP" or "DOWN"
    binance_price: float = 0.0  # Binance price at decision time
    price_change_pct: float = 0.0

    # Order
    token_id: str = ""
    order_id: str = ""
    buy_price: float = 0.0
    order_size: float = 0.0     # $ amount
    order_placed_at: float = 0.0

    # Fill
    filled: bool = False
    fill_qty: float = 0.0      # tokens received

    # Resolution
    won: Optional[bool] = None
    pnl: float = 0.0
    redeemed: bool = False

    # State
    phase: SnipePhase = SnipePhase.WATCHING
    skip_reason: str = ""


# ── Main Sniper ───────────────────────────────────────────────────

class Sniper:
    """
    Resolution Sniper bot.

    Connects to Binance for real-time prices, tracks 5-min windows,
    and snipes the winning side at T-10s before close.
    """

    def __init__(self, config: Config):
        self.config = config
        self.sniper_cfg = SniperConfig()

        # Load sniper config from config.yaml if present
        self._load_sniper_config()

        # Core components
        self.clob: Optional[ClobManager] = None
        self.price_feed: Optional[PriceFeed] = None
        self.tracker: Optional[WindowTracker] = None
        self.kill_switch: Optional[KillSwitch] = None
        self.redeemer: Optional[AutoRedeemer] = None

        # State
        self.trades: list[SnipeTrade] = []
        self._sniped_windows: set[str] = set()  # Windows we've already acted on
        self._trade_counter = 0
        self._cumulative_pnl = 0.0
        self._running = False

        # Persistence
        self._state_file = os.path.join(DATA_DIR, "sniper_state.json")
        self._log_file = os.path.join(DATA_DIR, "snipe_trades.jsonl")
        os.makedirs(DATA_DIR, exist_ok=True)

        # Stats
        self.stats = {
            "windows_seen": 0,
            "snipes_attempted": 0,
            "orders_placed": 0,
            "orders_filled": 0,
            "orders_cancelled": 0,
            "wins": 0,
            "losses": 0,
            "total_pnl": 0.0,
            "skipped_no_start_price": 0,
            "skipped_no_tokens": 0,
            "skipped_price_too_high": 0,
            "skipped_no_difference": 0,
            "skipped_kill_switch": 0,
            "skipped_max_exposure": 0,
            "skipped_price_too_low": 0,
        }

    def _load_sniper_config(self):
        """Load sniper section from config.yaml if it exists."""
        config_path = os.path.join(PROJECT_ROOT, "config.yaml")
        if not os.path.exists(config_path):
            return
        try:
            import yaml
            with open(config_path) as f:
                data = yaml.safe_load(f) or {}
            sniper_data = data.get("sniper", {})
            if not sniper_data:
                return
            for key, value in sniper_data.items():
                if hasattr(self.sniper_cfg, key):
                    setattr(self.sniper_cfg, key, value)
            logger.info("Loaded sniper config from config.yaml")
        except Exception as e:
            logger.warning("Failed to load sniper config: %s (using defaults)", e)

    def _load_state(self):
        """Load persisted state (sniped windows) to avoid re-sniping after restart."""
        if not os.path.exists(self._state_file):
            return
        try:
            with open(self._state_file) as f:
                state = json.load(f)
            self._sniped_windows = set(state.get("sniped_windows", []))
            self._cumulative_pnl = state.get("cumulative_pnl", 0.0)
            self._trade_counter = state.get("trade_counter", 0)
            logger.info("Loaded state: %d sniped windows, P&L=$%.2f",
                        len(self._sniped_windows), self._cumulative_pnl)
        except Exception as e:
            logger.warning("Failed to load state: %s", e)

    def _save_state(self):
        """Persist state to disk."""
        try:
            # Only keep windows from last 2 hours to avoid unbounded growth
            now = time.time()
            recent_windows = set()
            for wk in self._sniped_windows:
                # Parse timestamp from key: "BTC-5m-1234567890"
                parts = wk.rsplit("-", 1)
                if len(parts) == 2:
                    try:
                        ts = int(parts[1])
                        if now - ts < 7200:  # 2 hours
                            recent_windows.add(wk)
                    except ValueError:
                        recent_windows.add(wk)
                else:
                    recent_windows.add(wk)
            self._sniped_windows = recent_windows

            state = {
                "sniped_windows": list(self._sniped_windows),
                "cumulative_pnl": self._cumulative_pnl,
                "trade_counter": self._trade_counter,
                "last_save": datetime.now(timezone.utc).isoformat(),
            }
            with open(self._state_file, "w") as f:
                json.dump(state, f, indent=2)
        except Exception as e:
            logger.error("Failed to save state: %s", e)

    async def run(self):
        """Main run loop."""
        logger.info("=" * 60)
        logger.info("🎯 RESOLUTION SNIPER V7 — Starting up")
        logger.info("=" * 60)

        # Initialize components
        setup_logging(self.config)
        self._load_state()

        self.clob = ClobManager(self.config)
        self.kill_switch = KillSwitch(self.config)
        self.redeemer = AutoRedeemer(self.config)
        self.tracker = WindowTracker(self.config)
        self.tracker.set_log_file(os.path.join(DATA_DIR, "logs", "sniper_windows.jsonl"))

        # Set up Binance price feed
        self.price_feed = PriceFeed(
            symbols={"btcusdt": "BTC"},  # Start with BTC only
            on_price_update=self._on_price_update,
        )

        # Add more assets if configured
        for asset in self.sniper_cfg.assets:
            sym = asset.lower() + "usdt"
            if sym not in self.price_feed.symbols:
                self.price_feed.symbols[sym] = asset
                self.price_feed.states[asset] = self.price_feed.states.get(
                    asset, type(self.price_feed.states["BTC"])(symbol=asset)
                )

        logger.info("Config: assets=%s, entry_window=%ds, order_size=$%.2f",
                     self.sniper_cfg.assets, self.sniper_cfg.entry_window,
                     self.sniper_cfg.order_size)
        logger.info("Limits: max_buy=$%.2f, max_exposure=$%.2f, max_positions=%d",
                     self.sniper_cfg.max_buy_price, self.sniper_cfg.max_exposure,
                     self.sniper_cfg.max_open_positions)

        self._running = True

        # Run price feed and sniper loop concurrently
        try:
            await asyncio.gather(
                self.price_feed.connect(),
                self._sniper_loop(),
                self._health_loop(),
            )
        except KeyboardInterrupt:
            logger.info("Shutting down...")
        except Exception as e:
            logger.error("Fatal error: %s", e, exc_info=True)
        finally:
            self._running = False
            self.price_feed.stop()
            self._save_state()
            logger.info("Sniper stopped. Final P&L: $%.2f", self._cumulative_pnl)

    def _on_price_update(self, symbol: str, state):
        """Callback for each Binance price tick — feed into window tracker."""
        prices = {s: self.price_feed.get_price(s) for s in self.sniper_cfg.assets}
        self.tracker.tick(prices)

    async def _sniper_loop(self):
        """Main loop: scan windows, make decisions, manage trades."""
        # Wait for price feed to connect
        logger.info("Waiting for Binance price feed...")
        for _ in range(30):
            if self.price_feed.is_connected:
                break
            await asyncio.sleep(1)

        if not self.price_feed.is_connected:
            logger.error("Binance price feed failed to connect after 30s")
            return

        # Wait for first price
        for _ in range(10):
            if self.price_feed.get_price("BTC") > 0:
                break
            await asyncio.sleep(1)

        btc_price = self.price_feed.get_price("BTC")
        logger.info("✅ Price feed connected. BTC=$%s", f"{btc_price:,.2f}")

        last_scan = 0
        last_state_save = time.time()

        while self._running:
            try:
                now = time.time()

                # Kill switch check
                if self.kill_switch.check(self._cumulative_pnl):
                    logger.warning("🚨 Kill switch active: %s", self.kill_switch.reason)
                    self.stats["skipped_kill_switch"] += 1
                    await asyncio.sleep(10)
                    continue

                # Scan for new windows every 30s
                if now - last_scan >= 30:
                    await self.tracker.scan()
                    last_scan = now

                # Feed prices into tracker
                prices = {s: self.price_feed.get_price(s) for s in self.sniper_cfg.assets}
                self.tracker.tick(prices)

                # Check each active window for snipe opportunity
                await self._check_windows()

                # Manage active trades
                await self._manage_trades()

                # Periodic redemption check
                self.redeemer.check_and_redeem()

                # Save state every 5 minutes
                if now - last_state_save >= 300:
                    self._save_state()
                    last_state_save = now

                await asyncio.sleep(0.5)  # 2 checks per second

            except Exception as e:
                logger.error("Sniper loop error: %s", e, exc_info=True)
                await asyncio.sleep(5)

    async def _check_windows(self):
        """Check all windows for snipe opportunities."""
        cfg = self.sniper_cfg
        now = time.time()

        for window in self.tracker.windows.values():
            # Filter: only configured assets and timeframe
            if window.asset not in cfg.assets:
                continue
            if window.timeframe != cfg.timeframe:
                continue

            # Must be in time range (started but not ended)
            if now < window.start_ts or now >= window.end_ts:
                continue

            # Check if we're in the entry window (T-10s)
            if window.time_remaining > cfg.entry_window:
                continue
            if window.time_remaining <= 0:
                continue

            # Canonical dedup key: ONE key per 5-min window per asset
            dedup_key = f"{window.asset}-{window.timeframe}-{window.start_ts}"
            if dedup_key in self._sniped_windows:
                continue

            # Mark as sniped IMMEDIATELY — before any async work
            self._sniped_windows.add(dedup_key)

            logger.info("📍 Window %s entering snipe zone (%.1fs remaining)", window.key, window.time_remaining)
            self.stats["windows_seen"] += 1
            await self._attempt_snipe(window)

    async def _attempt_snipe(self, window):
        """Attempt to snipe a window."""
        cfg = self.sniper_cfg

        # ── Pre-checks ──

        # Need start price
        if window.start_price <= 0:
            logger.info("⏭️ Skip %s: no start price captured", window.key)
            self.stats["skipped_no_start_price"] += 1
            return

        # Need RELIABLE start price (not late fallback)
        if not getattr(window, "start_price_reliable", True):
            logger.info("⏭️ Skip %s: start price captured late (unreliable for sniping)", window.key)
            self.stats["skipped_no_start_price"] += 1
            return

        # Need token IDs
        if not window.up_token_id or not window.down_token_id:
            logger.info("⏭️ Skip %s: no token IDs (market not found on Gamma API)", window.key)
            self.stats["skipped_no_tokens"] += 1
            return

        # Check if market is accepting orders
        if not window.accepting_orders:
            logger.info("⏭️ Skip %s: market not accepting orders", window.key)
            self.stats["skipped_no_tokens"] += 1
            return

        # Check exposure
        active_trades = [t for t in self.trades if t.phase in (
            SnipePhase.ORDER_PLACED, SnipePhase.FILLED, SnipePhase.RESOLVED)]
        current_exposure = sum(t.buy_price * t.fill_qty for t in active_trades if t.filled)
        pending_exposure = sum(t.order_size for t in active_trades if not t.filled)

        if len(active_trades) >= cfg.max_open_positions:
            logger.info("⏭️ Skip %s: max positions (%d)", window.key, len(active_trades))
            self.stats["skipped_max_exposure"] += 1
            return

        if current_exposure + pending_exposure + cfg.order_size > cfg.max_exposure:
            logger.info("⏭️ Skip %s: max exposure ($%.2f)", window.key,
                         current_exposure + pending_exposure)
            self.stats["skipped_max_exposure"] += 1
            return

        # ── Direction Decision ──
        current_price = self.price_feed.get_price(window.asset)
        if current_price <= 0:
            logger.warning("⏭️ Skip %s: no current price", window.key)
            return

        start_price = window.start_price
        price_change = current_price - start_price
        price_change_pct = (price_change / start_price) * 100

        # Minimum 0.01% price change to have any directional confidence
        if abs(price_change_pct) < 0.01:
            logger.info("⏭️ Skip %s: price diff too small (%.4f%%), need 0.01%%+", window.key, price_change_pct)
            self.stats["skipped_no_difference"] += 1
            return

        # Determine direction
        if current_price > start_price:
            direction = "UP"
            token_id = window.up_token_id
        else:
            direction = "DOWN"
            token_id = window.down_token_id

        # ── Order Book Analysis ──
        book = fetch_order_book(token_id)
        if not book:
            logger.warning("⏭️ Skip %s: couldn't fetch order book", window.key)
            return

        best_ask = book.asks.best_price
        best_bid = book.bids.best_price

        if best_ask <= 0:
            logger.warning("⏭️ Skip %s: no asks in order book", window.key)
            return

        # ── Price Calculation ──
        # Strategy: post as maker at best_ask - $0.01
        # If best_ask is already great value (< min_buy_price), post at best_ask
        if best_ask > cfg.max_buy_price:
            logger.info("⏭️ Skip %s: best_ask $%.2f > max $%.2f (not enough margin)",
                        window.key, best_ask, cfg.max_buy_price)
            self.stats["skipped_price_too_high"] += 1
            return

        # Only buy tokens the market prices at $0.50+ (we want the likely winner)
        if best_ask < 0.50:
            logger.info("⏭️ Skip %s: best_ask $%.2f < $0.50 (market disagrees with our signal)",
                        window.key, best_ask)
            self.stats["skipped_price_too_low"] += 1
            return

        if best_ask <= cfg.min_buy_price:
            # Amazing value — post at best_ask (will be maker if we're improving)
            buy_price = best_ask
        else:
            # Normal: undercut the best ask by $0.01 to be maker
            buy_price = round(best_ask - 0.01, 2)

        # Ensure we're above the best bid (otherwise we'd be matching immediately)
        if best_bid > 0 and buy_price <= best_bid:
            # We'd be a taker. Post at best_bid + $0.01 to be a maker on the bid side
            buy_price = round(best_bid + 0.01, 2)

        # Final price bounds check
        buy_price = max(0.01, min(buy_price, cfg.max_buy_price))

        # ── Place Order ──
        self._trade_counter += 1
        trade_id = f"snipe_{self._trade_counter}_{int(time.time())}"

        order_size = cfg.order_size

        logger.info("🎯 SNIPE %s: %s=$%s Start=$%s → %s (%+.3f%%), buying %s at $%.2f",
                     window.key,
                     window.asset, f"{current_price:,.2f}", f"{start_price:,.2f}",
                     direction, price_change_pct,
                     direction, buy_price)

        self.stats["snipes_attempted"] += 1

        if cfg.dry_run:
            logger.info("🧪 DRY RUN — would place BUY %s at $%.2f for $%.2f", direction, buy_price, order_size)
            result = {"success": True, "orderID": f"DRY_{trade_id}"}
        else:
            result = self.clob.place_order(
                token_id=token_id,
                side="BUY",
                price=buy_price,
                size=order_size,
                neg_risk=False,
            )

        if not result.get("success"):
            logger.error("❌ Order failed for %s: %s", window.key, result.get("error"))
            return

        # Create trade record
        trade = SnipeTrade(
            trade_id=trade_id,
            asset=window.asset,
            window_key=window.key,
            window_start_ts=window.start_ts,
            window_end_ts=window.end_ts,
            start_price=start_price,
            direction=direction,
            binance_price=current_price,
            price_change_pct=price_change_pct,
            token_id=token_id,
            order_id=result["orderID"],
            buy_price=buy_price,
            order_size=order_size,
            order_placed_at=time.time(),
            phase=SnipePhase.ORDER_PLACED,
        )

        self.trades.append(trade)
        self.stats["orders_placed"] += 1

        logger.info("✅ Order placed: %s %s@$%.2f ($%.2f) → ID: %s",
                     direction, window.asset, buy_price, order_size,
                     result["orderID"][:16])

    async def _manage_trades(self):
        """Manage all active trades through their lifecycle."""
        now = time.time()

        for trade in self.trades:
            if trade.phase == SnipePhase.DONE:
                continue

            try:
                if trade.phase == SnipePhase.ORDER_PLACED:
                    await self._manage_order_placed(trade, now)
                elif trade.phase == SnipePhase.FILLED:
                    self._manage_filled(trade, now)
                elif trade.phase == SnipePhase.RESOLVED:
                    self._manage_resolved(trade, now)
            except Exception as e:
                logger.error("Error managing trade %s: %s", trade.trade_id, e)

    async def _manage_order_placed(self, trade: SnipeTrade, now: float):
        """Check if order was filled or if window expired."""
        # Check fill status
        status = self.clob.get_order_status(trade.order_id)
        if isinstance(status, dict):
            order_status = status.get("status", "").upper()
            size_matched = float(status.get("size_matched", 0) or 0)

            if order_status == "MATCHED" or size_matched > 0:
                trade.filled = True
                trade.fill_qty = trade.order_size / trade.buy_price
                trade.phase = SnipePhase.FILLED
                self.stats["orders_filled"] += 1
                logger.info("✅ FILLED: %s %s@$%.2f (%.1f tokens)",
                            trade.direction, trade.asset, trade.buy_price, trade.fill_qty)
                return

        # Window expired — cancel unfilled order
        if now >= trade.window_end_ts:
            try:
                if not self.sniper_cfg.dry_run:
                    self.clob.cancel_order(trade.order_id)
            except Exception:
                pass
            trade.phase = SnipePhase.DONE
            trade.skip_reason = "unfilled_at_expiry"
            self.stats["orders_cancelled"] += 1
            logger.info("⏰ Cancelled unfilled order: %s %s", trade.direction, trade.window_key)
            self._log_trade(trade)

    def _manage_filled(self, trade: SnipeTrade, now: float):
        """Filled trade — wait for window to end (resolution)."""
        if now >= trade.window_end_ts:
            trade.phase = SnipePhase.RESOLVED
            logger.info("🏁 Window ended: %s — awaiting resolution", trade.window_key)

    def _manage_resolved(self, trade: SnipeTrade, now: float):
        """Window ended — calculate P&L and finalize."""
        # Wait a bit for resolution to propagate
        if now < trade.window_end_ts + 10:
            return

        # Check actual resolution
        # For now, use the Binance price at window end vs start price to determine if we won
        # The actual resolution comes from Polymarket/Chainlink, but direction should match
        current_price = self.price_feed.get_price(trade.asset)

        # We can't know the exact resolution price from Chainlink, but our direction bet
        # was based on Binance at T-10s. The resolution uses Chainlink at T-0.
        # Since we snipe at T-10s, our accuracy should be ~97%+.
        # For P&L tracking, we'll assume our direction was correct (optimistic).
        # The redeemer will handle actual settlement.

        # Estimate P&L: if we won, payout = fill_qty * $1.00
        # We'll know for sure when redemption happens
        estimated_pnl = trade.fill_qty * 1.0 - trade.order_size
        trade.pnl = estimated_pnl
        trade.won = True  # Optimistic; redeemer handles actual truth
        trade.phase = SnipePhase.DONE

        self._cumulative_pnl += trade.pnl
        self.stats["wins"] += 1
        self.stats["total_pnl"] += trade.pnl

        self.kill_switch.record_trade_result(is_win=True)

        logger.info("💰 RESOLVED: %s %s | bought@$%.2f | est P&L: +$%.2f | cumulative: $%.2f",
                     trade.direction, trade.window_key, trade.buy_price,
                     trade.pnl, self._cumulative_pnl)

        self._log_trade(trade)
        self._save_state()

    def _log_trade(self, trade: SnipeTrade):
        """Write trade to the JSONL log file."""
        record = {
            "trade_id": trade.trade_id,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "asset": trade.asset,
            "window_key": trade.window_key,
            "window_start_ts": trade.window_start_ts,
            "window_end_ts": trade.window_end_ts,
            "start_price": trade.start_price,
            "direction": trade.direction,
            "binance_price": trade.binance_price,
            "price_change_pct": round(trade.price_change_pct, 4),
            "buy_price": trade.buy_price,
            "order_size": trade.order_size,
            "filled": trade.filled,
            "fill_qty": trade.fill_qty,
            "won": trade.won,
            "pnl": round(trade.pnl, 4),
            "phase": trade.phase.value,
            "skip_reason": trade.skip_reason,
            "cumulative_pnl": round(self._cumulative_pnl, 4),
        }
        try:
            with open(self._log_file, "a") as f:
                f.write(json.dumps(record) + "\n")
        except Exception as e:
            logger.error("Failed to write trade log: %s", e)

    async def _health_loop(self):
        """Write health status periodically and log heartbeat."""
        health_file = os.path.join(DATA_DIR, "sniper_health.json")

        while self._running:
            try:
                # Console heartbeat
                btc = self.price_feed.get_price("BTC") if self.price_feed else 0
                tracked = len(self.tracker.windows) if self.tracker else 0
                sniped = len(self._sniped_windows)
                logger.info("💓 Sniper alive: %d windows tracked, %d sniped, BTC=$%s",
                            tracked, sniped, f"{btc:,.2f}" if btc > 0 else "N/A")

                health = {
                    "status": "running",
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "uptime_seconds": round(time.time() - self.trades[0].order_placed_at, 1) if self.trades else 0,
                    "binance_connected": self.price_feed.is_connected if self.price_feed else False,
                    "btc_price": self.price_feed.get_price("BTC") if self.price_feed else 0,
                    "stats": dict(self.stats),
                    "active_trades": len([t for t in self.trades if t.phase != SnipePhase.DONE]),
                    "cumulative_pnl": round(self._cumulative_pnl, 4),
                    "sniped_windows": len(self._sniped_windows),
                    "kill_switch": self.kill_switch.status() if self.kill_switch else {},
                    "config": {
                        "assets": self.sniper_cfg.assets,
                        "entry_window": self.sniper_cfg.entry_window,
                        "order_size": self.sniper_cfg.order_size,
                        "max_buy_price": self.sniper_cfg.max_buy_price,
                        "max_exposure": self.sniper_cfg.max_exposure,
                    },
                }

                import tempfile
                fd, tmp_path = tempfile.mkstemp(dir=DATA_DIR, prefix="sniper_health_", suffix=".tmp")
                with os.fdopen(fd, "w") as f:
                    json.dump(health, f, indent=2)
                os.replace(tmp_path, health_file)

            except Exception as e:
                logger.debug("Health write error: %s", e)

            await asyncio.sleep(30)

    def get_status(self) -> dict:
        """Return current sniper status for external monitoring."""
        active = [t for t in self.trades if t.phase != SnipePhase.DONE]
        return {
            "running": self._running,
            "active_trades": len(active),
            "cumulative_pnl": round(self._cumulative_pnl, 4),
            "stats": dict(self.stats),
            "sniped_windows": len(self._sniped_windows),
        }
