# Port-5059 — Institutional P3 3-Asset Live Multi-Broker Engine (Port 5059)

Production 24/7 trading daemon (`hostinger_port5059_live.py`) and full-control `live_journal_multibroker.html` command desk running **Port 5059 Champion `👑 P3_FULL_20YR_NO_HALFCUT`** (`Gold XAUTUSD` + `Bitcoin BTCUSD` + `Ethereum ETHUSD` — **100% Independent 3-Pair**) on dedicated **Port `5059`** with **zero third-party Python dependencies** (100% Python 3 Standard Library).

---

## Strategy Architecture (`👑 P3 — Full 20-Yr + 5-Rule Liquidity · NO Half-Cut`)

1. **Gold (`XAUTUSD`) — `PORT 5059 P3`:**
   - `5-Rule Consolidation Liquidity Box Sniper` (`2nd-Spring` re-entry) + `17:ATLAS` `00:00 UTC` HTF S/R & `30m` PA + `4:OWEN` Causal Macro (`DXY`, `US10Y`, `CL=F`, `SI=F`) + `16-Agent / L2_JUDAS_4H_SWEEP / 24H Asia-NY Peak`.
   - Fee-inclusive `$5.00` risk cap (`$0.01` tick), `NO Half-Cut` (`100%` runner hold), `fee_be_pts` Stall/Breathing lock, `15m` retest-proof floor, Friday `20:50 UTC` Weekend Lock.
2. **Bitcoin (`BTCUSD`) — `PORT 5059 P3`:**
   - `5-Rule Liquidity Box` + `17:ATLAS` HTF S/R & `30m` PA + `4:OWEN` (`NQ=F` + live `ETH` breadth + `DXY` + `US10Y`) + `24H_BTC_TREND_PB_KZ` & `MERGE_1` (`14/15/22 UTC` fade mute).
   - Exact `$0.50` Delta tick rounding, `NO Half-Cut` (`100%` runner), **`PROGRESSIVE_STALL_LOCK`** (`14m+`, `50%–55%` MFE passive SL), Adaptive Trail.
3. **Ethereum (`ETHUSD`) — `PORT 5059 P3`:**
   - `5-Rule Liquidity Box` + `17:ATLAS` HTF S/R & `30m` PA + `4:OWEN` (`52%` Live Delta `BTCUSD` Lead-Lag + `28% NQ=F` - `20% DXY`) + `MERGE_1` (`10/22 UTC` muted).
   - Exact `$0.05` Delta tick rounding, `NO Half-Cut` (`100%` runner), **`GAP_BRIDGE_LOCK`** (`10m+`, `48%–56%` MFE passive SL), Adaptive Trail.

---

## Per-Delta-Account `50x` / `100x` Leverage & Multi-Broker Control Desk

- **Public View (Logged Out):** Displays **ONLY** your **Default `DELTA` Account** (live 1s prices, KPIs, equity curve, open positions, IST calendar, and trade ledger).
- **Admin View (After Password Login):**
  - **Independent Leverage Per Delta Account (`50x`, `100x`, `25x`, `75x`, `200x`, or Custom + Per-Pair Override):** Run `50x` on Delta Account #1 and `100x` on Delta Account #2 simultaneously — each account syncs directly to Delta Exchange India via `POST /v2/products/{id}/orders/leverage` and scales its `85%` Cross-Margin Capacity Guard automatically.
  - Supports unlimited **Delta Exchange (`DELTA`)**, **PickMyTrade Tradovate (`PICKMYTRADE`)**, **Universal Webhook (`WEBHOOK`)**, **MetaTrader 5 (`MT5_API`)**, and **Direct Tradovate (`TRADOVATE_API`)** accounts.

---

## Strict VPS Port & Repository Isolation

- Dedicated Folder: `/var/www/agents_team_5059`
- Dedicated Systemd Service: `agents_team_5059.service`
- Dedicated TCP Port: **`5059` ONLY**
- **Ports `5050`, `5055`, `5056`, `5057`, and `5058` (and all other GitHub repos / services) remain 100% untouched.**

---

## 1-Minute Hostinger VPS Deployment

SSH into your Hostinger VPS and run:

```bash
mkdir -p /var/www && cd /var/www
git clone https://github.com/imranalam89/Port-5059.git agents_team_5059
cd /var/www/agents_team_5059
cp .env.example .env
nano .env   # Set ADMIN_PASSWORD (and optional DELTA_API_KEY / SECRET, or add via Web Admin UI)
chmod +x setup_hostinger_5059.sh
./setup_hostinger_5059.sh
```

### Live Endpoints
- **Live Journal & Multi-Account Admin Desk:** `http://YOUR_VPS_IP:5059/`
- **Unified 3-Asset Backtest Master Report:** `http://YOUR_VPS_IP:5059/backtest`
- **16-Agent + ATLAS + OWEN Architecture:** `http://YOUR_VPS_IP:5059/agents`

### Service Management
```bash
systemctl status agents_team_5059
journalctl -u agents_team_5059 -f
cd /var/www/agents_team_5059 && git pull && systemctl restart agents_team_5059
```
