# Port 5059 — Live VPS Execution Rulebook & Forensic Audit Specification

**Strategy ID**: `P3_FULL_20YR_NO_HALFCUT` (`👑 Port 5059 Champion — Full 20-Yr + 5-Rule Liquidity Engine, NO Half-Cut`)  
**Execution Mode**: **100% Independent 3-Pair Multi-Asset Engine** (`XAUTUSD`, `BTCUSD`, `ETHUSD` — max `1` open position per symbol, `0` cross-pair coupling)  
**Verified Window**: `2026-10-08 00:00 UTC` → `2026-11-28 14:21 UTC` (`52/52` Active Calendar Days, `2,22,869` 1m Bars across 3 pairs)  
**Isolation Status**: Standalone inside `port 5059/` — **zero** modifications to existing VPS ports (`5050/5055/5056/5057/5058`) or existing GitHub repositories.

---

## 1. Post-Audit Verified Backtest Performance (`$100` Shared Account, `$5.00` Fixed Risk)

| Portfolio / Asset | Trades | Win Rate | Profit Factor | Gross P&L | Delta Fees | Net P&L | IS (`Oct 8–Nov 17`) | OOS (`Nov 18–Nov 28`) | Max DD | Worst Any Trade | Forensic Journal Errors |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **Unified 3-Asset (`P3`)** | **450** | **74.44%** | **3.13** | **+\$1,422.42** | **-\$274.07** | **+\$1,148.35** (`$100` → `$1,248.35`) | **+\$587.51** | **+\$560.84** | **-7.03%** (`-\$35.38`) | **-\$5.21** | **0 / 450** |
| **Gold (`XAUTUSD` `P3`)** | 165 | 70.91% | 2.57 | +\$469.75 | -\$108.78 | **+\$360.97** | +\$137.37 | +\$223.60 | -7.89% (`-\$27.29`) | -\$5.01 | **0 / 165** |
| **Bitcoin (`BTCUSD` `P3`)** | 133 | 77.44% | 4.32 | +\$580.78 | -\$90.95 | **+\$489.83** | +\$276.31 | +\$213.52 | -8.98% (`-\$22.02`) | -\$5.21 | **0 / 133** |
| **Ethereum (`ETHUSD` `P3`)** | 152 | 75.66% | 2.84 | +\$371.89 | -\$74.34 | **+\$297.55** | +\$173.83 | +\$123.72 | -6.62% (`-\$28.02`) | -\$5.11 | **0 / 152** |
| *Baseline (`P0` Live Parity)* | *444* | *74.32%* | *2.78* | — | — | *+\$961.25* | *+\$509.74* | *+\$451.51* | *-8.63%* | *-\$5.21* | — |

- **Alpha Over `P0` Baseline**: **+\$187.10** extra net profit (`+19.5%`), higher Profit Factor (`2.78` → `3.13`), and `-1.60` percentage points lower portfolio Max Drawdown (`-8.63%` → `-7.03%`).
- **50x Cross-Margin Stress Test**: Peak simultaneous margin across all 3 pairs = **\$132.04**, Peak Margin Utilization = **89.46% of live equity**, Margin Breaches = **0**.

---

## 2. Six Live-vs-Backtest Bugs Uncovered & Patched

Before approving `Port 5059` for VPS deployment, we ran causal truncation tests (`bar 35,000` future deletion) and Delta Exchange order-rejection checks against `hostinger_delta_unified_live.py`. Causality was **100% zero-lookahead** (`0` diffs when future bars were deleted), and **6 real execution discrepancies** were identified and fixed across all 3 engines:

1. **Delta Exchange Contract Tick-Size Rejections (`invalid_tick_size` on `/v2/orders`)**
   - *Finding*: `BTCUSD` trades strictly on **`$0.50`** ticks (`100.0%` of Delta bars), `ETHUSD` trades strictly on **`$0.05`** ticks (`100.0%` of Delta bars), and `XAUTUSD` trades on **`$0.01`** ticks. Previously, `round(px, 2)` produced unaligned stop/TP prices (e.g., `BTC 82533.75`, `ETH 2558.49`) that Delta's live `/v2/orders` endpoint rejects.
   - *Fix*: Enforced `_rtick_btc(px) = round(round(px * 2.0) / 2.0, 2)` and `_rtick_eth(px) = round(round(px * 20.0) / 20.0, 2)` on **every** initial SL, front-run Maker TP, Breakeven lock, Stall/Gap lock, S/R floor, Adaptive Chandelier trail, and scale-up SL. Post-fix journal verification confirms **100.0% tick alignment (`0` violations across `450` trades)**.
2. **1m Gap-Open Stop-Loss Slippage Realism**
   - *Finding*: Previously, when a 1m candle opened beyond `cur_sl` (`2` Gold trades), the backtest filled at `cur_sl` instead of `open`. On Delta Exchange, a resting Stop-Market triggered on a gap open fills at the market `open` (worse price).
   - *Fix*: Patched passive stop fills across Gold, BTC, and ETH to `min(cur_sl, open)` for Longs and `max(cur_sl, open)` for Shorts (`0` optimistic gap fills in the journal).
3. **Gold Fee-Inclusive `$5.00` Risk Cap (`0.01%/side` Round-Trip Fee)**
   - *Finding*: BTC and ETH included round-trip taker fees inside lot sizing, whereas Gold `_size_lots` divided `$5.00` by raw `sl_dist` alone, causing `44` Gold stop-outs to lose `-\$5.45` to `-\$6.01` once `~$0.80/oz` round-trip fees were charged.
   - *Fix*: Updated Gold `_size_lots` to `eff_sl = max(sl_dist, 0.50) + (2.0 * 0.0001 * entry_px)` and enforced `fee_be_pts` (`~0.82–0.90 pts`) as the minimum floor on Gold `SMART_STALL_LOCK` and `BREATHING_LOCK`. Worst Gold loss across all `165` trades is now **`-\$5.01`** (`0` trades worse than `-\$5.35`).
4. **Gold `SCALEUP_COMPRESSED_SL` Premature `cur_sl` Mutation & `safe_be` Guard**
   - *Finding*: Gold mutated `cur_sl = cand_new_sl` before checking whether `add_l >= 1`, and lacked the `safe_be` guard ensuring the compressed SL sits above blended average entry + round-trip fees. Also aligned `SCRATCH_AND_FLIP` to require `stage == 0` matching BTC/ETH.
   - *Fix*: Applied the exact `safe_be` + `add_l >= 1` guard across all 3 assets.
5. **`50x` Cross-Margin Capacity Guard (`85%` Equity Cap)**
   - *Finding*: On Day 1 (`$100` balance) or if 2–3 tight-SL trades open simultaneously, raw `$5.00`-risk lots could request excessive notional margin.
   - *Fix*: Added `max_margin_lots = int((max(live_eq, 50.0) * 50.0 * 0.85) / (entry_px * LOT_MULT))` into `_size_lots` (Gold), `_size_btc_lots` (BTC), and `_size_eth_lots` (ETH), matching `hostinger_delta_unified_live.py` (`0` margin breaches).
6. **Live-Tail Signal & Session Mute Parity (`Nov 25/26 → Live`)**
   - *Finding*: Certain `24H` L2 continuation/sweep setups and IS-derived session mutes (`14/15/22 UTC` on BTC, `10/22 UTC` on ETH) were applied to precomputed rows cleanly; we unified the exact causal live-tail signal builders across all 3 scripts so live candle-by-candle VPS execution produces identical triggers.

---

## 3. Exact Contract Specifications, Sizing & Margin Rules (Delta Exchange)

| Parameter | Gold (`XAUTUSD`) | Bitcoin (`BTCUSD`) | Ethereum (`ETHUSD`) |
| :--- | :--- | :--- | :--- |
| **Contract Multiplier (`LOT_MULT`)** | `0.001` troy oz / lot | `0.001` BTC / lot | `0.01` ETH / lot |
| **Exact Tick Size (`TICK_SIZE`)** | **`$0.01`** | **`$0.50`** | **`$0.05`** |
| **Entry Market / IOC Fee** | `0.01%` (`0.0001`) | `0.05%` (`0.0005` Taker) | `0.05%` (`0.0005` Taker) |
| **Stop / Market Exit Fee** | `0.01%` (`0.0001`) | `0.05%` (`0.0005` Taker) | `0.05%` (`0.0005` Taker) |
| **Resting Limit TP Exit Fee** | `0.01%` (`0.0001`) | `0.02%` (`0.0002` Maker `post_only`) | `0.02%` (`0.0002` Maker `post_only`) |
| **Min SL Floor in Sizing** | `max(sl_dist, $0.50)` | `max(sl_dist, $45.00)` | `max(sl_dist, $2.50)` |
| **Max Risk Per Trade** | **`$5.00`** (fee-inclusive) | **`$5.00`** (fee-inclusive) | **`$5.00`** (fee-inclusive) |
| **Leverage & Margin Cap** | `50x` (`<= 85%` of `max(eq, $50)`) | `50x` (`<= 85%` of `max(eq, $50)`) | `50x` (`<= 85%` of `max(eq, $50)`) |

### Exact Live Lot-Sizing Formula
For any signal at `entry_px` with raw stop distance `sl_dist` and current account equity `live_eq`:
```python
fee_pts = entry_px * (ENTRY_FEE_RATE + TAKER_EXIT_FEE_RATE)   # 0.0002*px Gold; 0.0010*px BTC/ETH
eff_sl_pts = max(sl_dist, MIN_SL_PTS) + fee_pts
risk_lots = int(5.00 / (eff_sl_pts * LOT_MULT))
max_margin_lots = int((max(live_eq, 50.0) * 50.0 * 0.85) / max(entry_px * LOT_MULT, 1e-9))
lots = max(1, min(risk_lots, max_margin_lots, MAX_LOT_CAP))
```
*(where `MAX_LOT_CAP = 5000` for `XAUTUSD`/`ETHUSD` and `2000` for `BTCUSD`).*

---

## 4. Exact Live VPS Data Feeds & Causal Polling Architecture

To guarantee **zero lookahead** and **zero API-outage lockups** on the VPS:

1. **Delta 1-Minute Closed Candle Poller (`Primary Signal Clock`)**
   - Cold-start primer: fetch `8,000` historical `1m` candles per symbol (`XAUTUSD`, `BTCUSD`, `ETHUSD`) via `GET /v2/history/candles?resolution=1m` so `EMA200`, `Daily/Weekly/Monthly` 00:00 UTC structural pivots, and `5-Rule Liquidity Boxes` (`20–360m`) are warm from minute 1.
   - Live loop: poll at `:01.5s` past every UTC minute; only process a bar once its `timestamp < current_utc_minute` (strictly closed `1m` bar; `5m`, `15m`, `30m`, `1H`, `4H`, `1D` resamples only finalize when the last `1m` constituent bar closes — e.g., `:04`, `:14`, `:29`, `:59`).
2. **Delta L2 MBP-20 Orderbook Poller (`1-Second Order Flow Stream`)**
   - Poll `GET /v2/l2orderbook/{symbol}?depth=20` every `1.0s` (or WebSocket `l2_orderbook`), computing `l2_imb_top5`, `l2_imb_all`, `bid_wall_ratio`, `ask_wall_ratio`, and `spread_bps`, aggregated over each closed `1m` candle.
   - *Fail-Safe*: If L2 snapshot age `> 10s`, fall back to neutral `imb = 0.0` (blocks L2-only sweeps cleanly without crashing).
3. **`4:OWEN` Cross-Asset Macro & Lead-Lag Poller (`30-Second Background Thread`)**
   - Polls `5m` bars (`DXY`, `EURUSD=X`, `JPY=X`, `CL=F`, `ZN=F`, `^TNX`, `SI=F`, `NQ=F`) plus live Delta `BTCUSD` & `ETHUSD` 1m closes (zero external latency on BTC↔ETH lead-lag!).
   - **Strict Completion Lag**: External `5m` bars are shifted by their exact completion timestamp (`bar_open + 5m`) before `merge_asof(..., direction="backward")`.
   - **Staleness Neutralizer**: If an external Yahoo/TV feed is delayed `> 30 minutes` (or closed over weekends), its component Z-score decays cleanly to `0.0` (never freezes or permanently vetoes weekend crypto/gold setups).

---

## 5. Exact Entry Signal Hierarchy & Filters (`100% Independent Per Symbol`)

On every newly closed `1m` bar `i` (when `position[symbol]` is flat), evaluate candidates in strict priority order:

### A. Session & Dead-Zone Gates
- **`XAUTUSD` (Gold)**:
  - Block CME/globex daily rollover maintenance window (`21:00–21:59 UTC`) and Friday late session (`Friday >= 20:45 UTC`) + Saturday dead hours before `Sunday 22:00 UTC` if spread widens `> 0.08%`.
- **`BTCUSD`**:
  - Mute counter-trend fade setups (`1:DAVID`, `7:NINA`, `L2_ABSORPTION_WALL_BOUNCE`) during `14:00, 15:00, 22:00 UTC`; momentum/breakout (`10:OMAR`) and `17:ATLAS` / `LIQ_BOX` remain active.
- **`ETHUSD`**:
  - Mute `10:00 UTC` and `22:00 UTC` Desk fade entries; `17:ATLAS` and `LIQ_BOX` remain subject to structural gates.

### B. `4:OWEN` Causal Macro Veto (`P2/P3`)
- **Gold**: Composite score from `-DXY`, `-US10Y / +ZN`, Dual-Regime `CL=F` (inflation vs USD-squeeze), and `SI=F` (Silver confirmation). Vetoes Longs if `owen_score <= -1.45` (unless `safe_haven_override` is active) and Shorts if `owen_score >= +1.45`.
- **BTC**: Composite score from `NQ=F` (`35%`), live `ETH/BTC` breadth (`30%`), `-DXY` (`20%`), `-US10Y` (`15%`). Vetoes Longs if `owen_score <= -1.65` and Shorts if `owen_score >= +1.65`.
- **ETH**: Composite score from live **Delta `BTCUSD` 5m/15m impulse** (`52%`), `NQ=F` (`28%`), `-DXY` (`20%`). Vetoes Longs if `owen_score <= -1.45` (or live BTC 5m crash `z <= -2.1`) and Shorts if `owen_score >= +1.45` (or live BTC 5m squeeze `z >= +2.1`).

### C. `17:ATLAS` HTF S/R Wall Veto & Front-Run Target
- Tracks causal `00:00 UTC` Previous Day High/Low (`PDH/PDL`), Weekly High/Low (`PWH/PWL`), Monthly High/Low, and major psychological round numbers (`$50/$100` Gold, `$1,000` BTC, `$50/$100` ETH).
- **Entry Wall Veto**: Rejects fresh breakout/momentum Longs directly underneath an unbroken HTF resistance wall (`dist < 0.45 * ATR`) and Shorts directly above an unbroken HTF support floor (`dist < 0.45 * ATR`).
- **Daily Candle Bias**: Completed `00:00 UTC` Daily Hammer (`+1`) or Shooting Star (`-1`) boosts aligned holds and tightens counter-bias stops.

### D. 3-Tier Signal Priority (When Flat)
1. **Priority 1 — `5:LEO × 7:NINA` 5-Rule Consolidation Liquidity Box (`LIQ_BOX_SNIPER` + Gold `2nd-Spring`)**:
   - *Rule 1 (Box)*: Tight `20–360m` consolidation (`>= 4` touches, width constrained vs `ATR14`).
   - *Rule 2 (Fakeout/Spring)*: Sweep beyond box boundary (`high > box_hi` or `low < box_lo`) that closes back inside with L2 absorption/exhaustion; on Gold, if a 1st spring fails within `90m` without breaking macro structure, arm **`2ND_SPRING_REENTRY`** on re-reclaim (`1.15x` target allowance).
   - *Rule 3 (SL)*: Opposite side of sweep wick + volatility buffer (`tick-rounded`).
   - *Rule 4 (Target)*: Outer `1H–4H` opposing stop-loss liquidity pool (`>= 2.2R`, front-run by `_front_run`).
2. **Priority 2 — `17:ATLAS` `30m` Price-Action Structural Trigger**:
   - Fires on closed `:29` / `:59` `30m` Pin-Bar / Engulfing / Inside-Bar Fakey right off an active HTF `PDH/PDL/PWH` or `1H/4H` S/R zone when `4:OWEN` is non-hostile.
3. **Priority 3 — `16-Agent + Frozen 1:DAVID 45-Twin k-NN + 24H L2 Order-Flow Master`**:
   - Evaluates the frozen `unified_frozen_models.json` (`XAUTUSD L=440/S=781`, `BTCUSD L=201/S=189`, `ETHUSD L=296/S=315`) + verified L2 setups (`L2_JUDAS_4H_SWEEP`, `L2_DELTA_SWEEP_TRAP`, `L2_ABSORPTION_WALL_BOUNCE`, `10:OMAR`, `24H_TREND_PB_L2`, `24H_BTC_TREND_PB_KZ`).

---

## 6. Exact Live Trade Lifecycle & Exit Engine (`👑 P3 — NO Half-Cut`)

`Port 5059` holds **100% of lots (`0%` half-cut)** and manages risk through a dual-loop architecture on the VPS:

### Loop 1 — Exchange-Side Resting Orders (`0ms` Intrabar Execution on Delta Servers)
1. **Resting Stop-Market (`reduce_only=True`, `stop_order_type="stop_loss_order"`)**:
   - Placed immediately upon entry fill at `cur_sl` (strictly rounded via `_rtick`).
   - Whenever `cur_sl` ratchets monotonically tighter (`new_sl > cur_sl` for Long, `new_sl < cur_sl` for Short), update the exchange stop via `PUT /v2/orders` **only if** `new_sl < last_trade_px - 2*TICK` (Long) or `new_sl > last_trade_px + 2*TICK` (Short); if price has already crossed `new_sl`, fire an immediate `reduce_only` IOC Market close.
   - **Never loosen `cur_sl`** (except during a verified `SCALEUP_COMPRESSED_SL` where `new_sl` is mathematically above `blended_entry + round_trip_fees`).
2. **Resting Maker Outer-Liquidity Limit TP (`post_only=True, reduce_only=True`)**:
   - Placed at `_front_run(outer_htf_target)` (strictly tick-rounded) so fills earn `0.02%` Maker fee (`BTCUSD`/`ETHUSD`) and front-run round-number order clusters (`$4,992` before `$5,000`, `$99,920` before `$100,000`).

### Loop 2 — Closed 1-Minute Candle Lifecycle Progression (`Exact Backtest Parity`)
Evaluated once per closed `1m` candle `j` (`held = j - entry_idx` minutes):

1. **Stage 0 Early Loss-Savers (Before Breakeven Lock)**:
   - `SCRATCH_AND_FLIP`: Opposite high-conviction setup fires while `stage == 0` and open P&L is small → market close at `close[j]`.
   - `INSTANT_PRE_SL_CUT` / `FAST_REVERSAL_SAVE`: Deep adverse `>= 0.72–0.82 * sl_dist` body expansion + hostile L2 delta impulse against position in the first `3–12m` → cut before full SL hit.
   - `TOXIC_COIL_SCRATCH` / `SCRATCH_DEAD_SIDEWAYS` / `STALE_NON_PROFIT_EXIT`: Trade goes nowhere (`MFE < 0.35R`) after `25–55m` with flat range / decaying impulse → scratch near flat.
2. **Stage 1 Fee-Positive Early Locks (`SMART_STALL_LOCK` & `BREATHING_LOCK`)**:
   - Once `peak_pts` reaches `0.55R–0.75R` and momentum stalls, ratchet `cur_sl` to `entry_px ± max(lock_pts, fee_be_pts)` (guaranteed net green after round-trip Delta fees).
3. **Stage 2 Breakeven & Progressive Exhaustion Locks (`0.85R–1.35R` Zone)**:
   - `BREAKEVEN_LOCK` / `LIQ_BOX_RETEST_PROOF_BE` (`15m` retest cushion on Liquidity Box breakouts so normal breakout-retests aren't wicked out prematurely).
   - **`PROGRESSIVE_STALL_LOCK` (`BTCUSD`)**: If `0.85R <= peak_r < 1.35R`, `held >= 14m`, and no new high/low for `>= 8m` while momentum cools, step **passive `cur_sl`** up to **`50%` of `peak_pts`** (`55%` after `22m`), giving legitimate retests breathing room while banking half the open gain if price rolls over.
   - **`GAP_BRIDGE_LOCK` (`ETHUSD`)**: Bridges the `0.80R–1.35R` dead zone after `held >= 10m` (`6m` stale MFE) by stepping **passive `cur_sl`** to **`48%` (`56%` at `18m+`) of `peak_pts`**.
4. **Stage 4 Structural Ratchet & `100%` Full-Hold Runner (`>= 1.35R` Zone)**:
   - **`SR_FLIP_FLOOR` & `LIQ_BREAK_RETEST_FLOOR`**: Each time price breaks and closes `2+` consecutive `5m` bars beyond a box boundary or `1H` pivot and `held >= 15m`, ratchet `cur_sl` behind the retested structure (`level ∓ 0.18 * ATR`).
   - **`FULL_HOLD_ADAPTIVE_TRAIL`**: Ratchets `cur_sl` along structural `5m` swing lows/highs (`65% → 78% → 86%` MFE floor as runner expands past `2R`, `3.5R`, `5R+`, widened slightly when `4:OWEN` macro score is strongly aligned `>= +1.2`).
   - **`SCALEUP_COMPRESSED_SL` (`$5`-Capped Add-On)**: Only when `cur_sl` is already locked safely above `entry + fees` (`safe_be == True`) and a fresh `5m` continuation breakout confirms with aligned `OWEN`, add `add_l` lots using **only freed risk** so worst-case combined risk stays `$0.00` (breakeven-plus), never risking a cent of original equity.
   - **`FRIDAY_WEEKEND_PROFIT_LOCK` (`XAUTUSD` Only)**: Friday `>= 20:50 UTC`, close open Gold positions at market prior to weekend CME halt.

---

## 7. Pre-Deployment VPS Checklist (Ready for New GitHub Repo)

- [x] **100% Independent 3-Pair State Machine**: `XAUTUSD`, `BTCUSD`, `ETHUSD` each manage their own isolated slot, order IDs (`sl_order_id`, `tp_order_id`), and state persistence (`port5059_live_state.json`).
- [x] **Exact Tick Rounding Helpers**: `_rtick_gold ($0.01)`, `_rtick_btc ($0.50)`, `_rtick_eth ($0.05)` verified with `0` violations across all `450` backtest trades.
- [x] **Zero Cross-Contamination**: Uses dedicated port **`5059`**, dedicated systemd unit (`port5059-institutional.service`), dedicated state directory, and dedicated Delta `client_order_id` prefix (`p5059_`).
- [x] **All 4 Port 5059 HTML Reports & CSV/JSON/Parquet Artifacts Updated & Verified (`0` runtime JS errors, `0` trade audit errors)**.
