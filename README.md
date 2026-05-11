# 🔔 Crypto Futures Arbitrage Scanner

Real-time spread detection across **5 major exchanges** simultaneously — built for new/low-cap perpetual futures where price inefficiencies are most common.

## What It Does

Monitors perpetual futures markets on **Binance, Bybit, OKX, Gate.io, and MEXC** in real-time via WebSocket connections. When the same coin trades at significantly different prices across exchanges, the bot instantly prints an alert with full spread data, funding rates, and order book liquidity.

**New and low-cap coins are the primary target** — that's where 98% of real spread opportunities appear, before arbitrageurs close the gap.

## Example Output

```
🔔 --- SPREAD ALERT: NEWCOIN ---
Spread: 3.42%
Price BINANCE: $0.08423 | Funding: 0.0210%
L2 Liquidity BINANCE (Bid/Ask): $18400 / $21000
Price OKX: $0.08134 | Funding: -0.0050%
L2 Liquidity OKX (Bid/Ask): $9200 / $11500
```

## Features

- **5 exchanges in parallel** — Binance, Bybit, OKX, Gate.io, MEXC
- **WebSocket-based** — real-time prices, no polling delay
- **Smart filtering** — ignores fake spreads from TradFi indices (e.g. HK50)
- **Funding rate display** — helps evaluate whether the spread is tradeable
- **Order book liquidity** — shows bid/ask depth so you know if the trade is executable
- **Alert cooldown** — 70 second cooldown per coin to avoid spam
- **Auto master list** — fetches all coins listed on at least 2 exchanges on startup

## How It Works

```
Startup
  └── Fetch all instruments from 5 exchanges via REST
  └── Build master list of coins listed on 2+ exchanges
  
Runtime (parallel WebSocket streams)
  ├── Binance  → ticker + funding + order book
  ├── Bybit    → ticker + funding + order book  
  ├── OKX      → ticker + funding rate
  ├── Gate.io  → ticker + funding + order book
  └── MEXC     → ticker (REST polling fallback)

Monitor loop (every 0.5s)
  └── For every coin with 2+ prices:
        └── Check all exchange pairs for spread > threshold
              └── Alert if spread is between 2% and 30%
```

## Installation

```bash
pip install websockets httpx aiohttp
python arbi.py
```

## Configuration

Edit these values at the top of `arbi.py`:

```python
THRESHOLD_PERCENT = 2.0   # Minimum spread to trigger alert (%)
MAX_SPREAD_LIMIT  = 30.0  # Maximum spread (filters out index bugs)
```

## Requirements

- Python 3.10+
- No API keys needed — uses public WebSocket endpoints only
- Works on Windows, Mac, Linux

## Use Cases

- Manual arbitrage opportunity scouting
- Market inefficiency research
- New coin listing monitoring
- Funding rate divergence tracking

---

Built with Python, asyncio, and websockets.
