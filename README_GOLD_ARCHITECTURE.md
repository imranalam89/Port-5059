# PORT 5059 — Gold (`XAUTUSD`) 20-Year Institutional Trading Architecture

> **100% Standalone Workspace (`port 5059/`)** — Zero modifications to GitHub, VPS, or any live production bot files.

## 1. The Four Institutional Pillars

1. **`17:ATLAS` Higher-Timeframe Structure & `30m` Price Action**
   - Maps strictly causal **Monthly (`PMH/PML`), Weekly (`PWH/PWL`), 5-Day High/Low, and Confirmed Daily Fractal Swing Pivots** (updating strictly at COMEX `22:00 UTC` Daily close).
   - **Unbroken Daily Hammer / Shooting-Star Memory (`1–3` days)**: Blocks counter-trend scalps within `\$12` of an unbroken Daily reversal wick and prioritizes trend-aligned entries.
   - **Psychological Round-Number Front-Running**: Blocks buying within `\$1.50` under `\$X,X00` walls and front-runs `\$50 / \$100` barriers by `\$1.60` on resting Take-Profits.
   - **`30m` Base-Launch Engulfing Sniper**: Captures multi-hour `\$50–\$100+` directional trends off `30m EMA20` bases.

2. **`4:OWEN` Intermarket Macro Correlation Matrix (`+5m` Causal Shift, Zero Lookahead)**
   - **Effective 24h US Dollar**: Official `DXY` (`5m`) when fresh (`\le 20m`), seamless fallback to `-0.75 * EURUSD + 0.25 * USDJPY` in Asian/early-London hours.
   - **Effective 24h US 10Y Real-Yield Proxy**: Inverted `ZN=F` 10-Year Treasury Note futures blended with `^TNX` cash yields.
   - **`USOil` (`CL=F`) Dual-Regime Engine**:
     - *Inflationary Co-Rise*: `USD` rising + `USOil` rising together (without safe-haven Gold bid) reinforces hawkish/yield headwinds against Gold.
     - *Geopolitical Crisis Override*: `USOil >= +1.85 SD` shock + `Gold >= +\$12/hr` surge overrides Dollar strength and hard-vetoes Gold Shorts.
   - **`Silver` (`SI=F`)**: Precious-metals twin inflow confirmation.

3. **`5:LEO × 7:NINA` 5-Rule Consolidation Liquidity-Hunt & Opposite-Pool Sniper**
   - **Rule 1 (Multi-Touch Box & Untouched Magnet)**: Identifies tight `75m–135m` consolidation boxes (`\$5.50–\$19.50` height) with `\ge 2` distinct, untouched Equal Highs (`BSL` Short SLs) or Equal Lows (`SSL` Long SLs) on the target side.
   - **Rule 2 ("Side-1 Swept First" Anti-Trap Entry & Buffered SL)**: Never enters on an unswept edge; waits for Side-1 stops to be hunted first + L2/Delta reclaim inside the box, placing SL buffered outside the sweep wick (`\$5` fixed risk = larger lot size and `\ge 2.25R` inside the box alone).
   - **Rule 3 ("Double-Sweep" 2nd-Spring Re-Entry)**: Arms one 25-minute surgical re-entry if whales execute a deeper 2nd liquidity poke and immediately reclaim the box with heavy L2/Delta absorption.
   - **Rule 4 (Zone-Aware Consolidation Patience & Toxic-Coil Scratch)**: Suppresses early 6-minute stall-locks while price is still oscillating `< 76%` across the box, locks retest-proof Breakeven at `76%` box progress, and scratches early only if the coil turns toxic below the `50%` midpoint with opposing flow.
   - **Rule 5 (Smart Liquidity-Touch Action)**: Banks fast profit if price rejects at the stop cluster, or holds a retest-proof runner when triggered stops ignite a fast stop-cascade.

4. **Dynamic Position Lifecycle (`\$5`-Capped Scale-Up, No Winner Timer, Adaptive Hybrid)**
   - Profitable trends never exit on an arbitrary clock (only before Friday `20:50 UTC` close).
   - Compresses SL under fresh `30m ATLAS` or `LIQ_BOX` structure and scales up using only freed `\$5.00` risk budget.
   - Compares **Without Half-Cut (`0%`)**, **With `50%` Half-Cut**, and **Adaptive Hybrid**.
