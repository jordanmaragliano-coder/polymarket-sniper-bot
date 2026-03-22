# 🎯 Polymarket Sniper Bot

A high-frequency resolution sniper for [Polymarket](https://polymarket.com) crypto markets. Places maker orders on the likely winning outcome seconds before a 5-minute window closes — capturing near-certain resolution payouts at discounted prices.

## How It Works

```
Binance Price Feed (WebSocket)
        │
        ▼
  Direction Detection ──► Is BTC up or down vs. 5 min ago?
        │
        ▼
  Window Tracker ──► T-10s before close? Ready to fire.
        │
        ▼
  Order Placement ──► Maker limit order on the winning side
        │
        ▼
  Auto-Redemption ──► Collect winnings after resolution
```

1. **Real-time price streaming** — Connects to Binance via WebSocket for sub-second BTC price updates
2. **Direction detection** — Determines whether the asset moved up or down during the current 5-minute window
3. **Precision timing** — Enters positions only in the final seconds before window close, when direction is nearly locked in
4. **Maker orders** — Uses limit orders (not market) to avoid taker fees and get better fills
5. **Auto-redemption** — Automatically redeems winning positions after resolution

## Performance

- **97% directional accuracy** in backtesting across 1,000+ windows
- **First live trade:** +$2.69 profit on a $5.00 position
- The edge comes from timing — by T-10s, the 5-minute candle direction is almost always decided

## Requirements

- Python 3.9+
- Polymarket account with API access (CLOB)
- Funded wallet on Polygon (USDC)
- VPS recommended (low latency to Polymarket's infrastructure)

## Quick Start

### 1. Clone the repo
```bash
git clone https://github.com/jordanmaragliano-coder/polymarket-sniper-bot.git
cd polymarket-sniper-bot
```

### 2. Set up virtual environment
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 3. Configure credentials
```bash
cp .env.example .env
# Edit .env with your wallet credentials and Builder API keys
# Get Builder API keys from: Polymarket → Settings → API Keys → Create
```

### 4. Edit configuration
```bash
# Edit config.yaml — key settings:
#   sniper.dry_run: true     ← start with this!
#   sniper.order_size: 5.0   ← USDC per trade
#   sniper.assets: [BTC]     ← which assets to snipe
```

### 5. Run
```bash
python -m src.run_sniper
```

## Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| `sniper.assets` | `[BTC]` | Assets to trade (BTC, ETH, SOL supported) |
| `sniper.timeframe` | `5m` | Resolution window timeframe |
| `sniper.entry_window` | `10` | Seconds before close to enter |
| `sniper.order_size` | `5.0` | USDC per trade |
| `sniper.max_buy_price` | `0.95` | Maximum price to pay for a contract |
| `sniper.min_buy_price` | `0.85` | Skip if price is too low (uncertain outcome) |
| `sniper.max_exposure` | `20.0` | Max total exposure across all positions |
| `sniper.max_open_positions` | `3` | Maximum concurrent positions |
| `sniper.dry_run` | `true` | Paper trade mode (no real orders) |

## Architecture

```
src/
├── run_sniper.py       # Entry point
├── sniper.py           # Core sniper logic & orchestration
├── price_feed.py       # Binance WebSocket price streaming
├── window_tracker.py   # 5-min window timing & state
├── clob_client.py      # Polymarket CLOB API wrapper
├── orderbook.py        # Order book fetching & analysis
├── redeemer.py         # Auto-redemption of winning positions
├── kill_switch.py      # Safety: drawdown & loss limits
├── rate_limiter.py     # API rate limiting
├── health.py           # Health status reporting
├── config.py           # Configuration loader
└── logger.py           # Structured logging
```

## Safety Features

- **Kill switch** — Automatically stops trading if drawdown exceeds threshold or too many consecutive losses
- **Dry run mode** — Test the full pipeline without placing real orders
- **Rate limiting** — Respects Polymarket API limits to avoid bans
- **Max exposure caps** — Never exceeds configured position limits
- **Maker-only orders** — Limit orders only, no market orders

## ⚠️ Risks & Disclaimers

- **This is experimental software.** Use at your own risk.
- **You can lose money.** The 97% accuracy means ~3% of trades will lose.
- **Market conditions change.** Past performance does not guarantee future results.
- **Smart contract risk.** Polymarket operates on Polygon — bridge/contract risks apply.
- **API changes.** Polymarket may change their API or market structure at any time.
- **Not financial advice.** This is a tool for research and experimentation.

**Always start with `dry_run: true` and small position sizes.**

## License

MIT

---

*Built for speed. Trade responsibly.* 🎯
