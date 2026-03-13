# CoinDCX Algo Platform v4 — Local Deployment Guide

## Quick Start (2 terminals)

### Terminal 1 — Backend API
```bash
cd ~/Documents/coindcx_algo/coindcx_v2_pkg
source ../.venv/bin/activate
python3 scripts/deploy_local.py --server
```

### Terminal 2 — Frontend
```bash
cd ~/Documents/coindcx_algo/coindcx_v2_pkg
python3 -m http.server 8080 --directory frontend
```

**Open:** http://127.0.0.1:8080  
**Login:** demo@coindcx.com / demo1234

---

## API Keys Setup (for Live Trading)

Edit the `.env` file in the project root:
```
COINDCX_API_KEY=your_actual_api_key
COINDCX_SECRET_KEY=your_actual_secret_key
```

Get keys from: https://coindcx.com/api-dashboard  
The backend auto-loads `.env` on startup.

---

## What's New in v4

### 1. Fixed Order Placement (HMAC signing)
- Root cause: JSON was serialised twice with different formatting
- Fix: Sign and send the **exact same bytes** — no double encoding
- Auth: timestamp added to body first, then single `json.dumps` call signs + sends

### 2. Accurate Live Prices
- Primary: CoinDCX `/exchange/ticker` (direct INR prices)
- Fallback: Binance USDT × live INR/USD rate from `USDTINR`
- JS fallback prices updated to accurate 2025/2026 values (BTC ~₹67L)

### 3. Quantity AND Amount Orders
- Trading Terminal now has **BY QUANTITY / BY AMOUNT (₹)** toggle
- Live price preview updates as you type
- Order summary shows: qty, price, total INR, estimated fee

### 4. Live Wallet / Balance
- `GET /api/v1/wallet/live` now calls `get_live_wallet()` which:
  - Fetches real balances from CoinDCX `/exchange/v1/users/balances`
  - Maps `currency_short_name` + `balance` + `locked_balance`
  - Enriches with live prices for portfolio value

### 5. Simple Strategies (⚡ tab in sidebar)
Five no-code trigger strategies:
| Strategy | Trigger |
|----------|---------|
| Price Drop Buy | Buy when price drops X% from session open |
| Price Rise Sell | Sell when price rises X% |
| DCA Auto-Buy | Buy fixed ₹ amount every N minutes |
| RSI Oversold Entry | Buy when RSI(14) < threshold |
| Trailing Stop Loss | Sell when price drops X% from high watermark |

Each strategy has:
- Configurable params (token, %, amount, mode)
- Quick Test button (one paper trade)
- Activate / Stop controls
- Live status display with current values
- Auto-stops after firing (except DCA which repeats)

---

## Endpoints Reference

| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | `/api/v1/wallet/trade` | Place order (qty or amount_inr) |
| GET | `/api/v1/wallet/live` | Real CoinDCX balance |
| GET | `/api/v1/market/prices` | All live token prices |
| GET | `/api/v1/strategies/simple` | 5 simple strategy definitions |
| GET | `/api/v1/orders/{id}/status` | Poll order status |
| GET | `/api/v1/strategies/{id}/pnl` | P&L attribution |

### Trade payload (v4):
```json
{
  "symbol": "BTC",
  "side": "BUY",
  "mode": "paper",
  "order_input_type": "amount",
  "amount_inr": 1000,
  "strategy_id": "my-strategy"
}
```
Or quantity-based:
```json
{
  "symbol": "BTC",
  "side": "BUY", 
  "mode": "live",
  "order_input_type": "quantity",
  "quantity": 0.001
}
```
