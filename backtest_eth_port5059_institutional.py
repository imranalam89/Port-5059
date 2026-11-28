"""
PORT 5059 — Institutional Ethereum (ETHUSD) 20-Year Trader Backtest Lab (Oct 8 -> Nov 28, 2026)
+ Unified 3-Asset Master Summary (GOLD + BTC + ETH Combined inside `port 5059/`)
==============================================================================================
100% Standalone Inside `port 5059/` — ZERO Changes to GitHub, VPS, or Any Existing Live Files!

Exact Delta Exchange India ETHUSD Perpetual Specs:
  - 1 Lot = 0.01 ETH
  - Fees  = 0.02% Maker (Entry Limit / Resting Partial & Outer HTF Maker TP) / 0.05% Taker (Stops)
  - Risk  = $5.00 Fee-Inclusive Risk Cap per Trade | $100.00 Start Equity
  - Split = In-Sample Oct 8 – Nov 5 | Unseen Out-of-Sample Nov 6 – Nov 28 (24/7 Real Delta L2)

Synthesizes ALL Four 20-Year Institutional Pillars for ETHUSD Perpetuals:
  1. Pillar I   — 17:ATLAS Higher-Timeframe S/R (Monthly/Weekly/Daily 00:00 UTC) + Unbroken Daily
                  Hammer/Star Memory + $100 Round-Number Front-Running + 30m PA Launch Snipers
  2. Pillar II  — 4:OWEN Cross-Asset Lead-Lag & Macro Matrix (Causally Z-Normalized):
                  Live BTCUSD Lead-Lag (52%, in-RAM on Delta!) + Nasdaq 100 NQ=F (+5m shift, 28%) - DXY (20%)
  3. Pillar III — 5:LEO x 7:NINA 5-Rule Consolidation Liquidity-Hunt & Liquidation-Cascade Engine:
                  Maps multi-touch 2H-4H ETH liquidation boxes (SSL <-> BSL), relaxes <1.05R mid-box
                  choke while locking +0.42R Breakeven at 1.15R, holds a Breakout-Confirmed Retest Cushion
                  through post-sweep S/R retests, and banks rejected spikes!
  4. Pillar IV  — 6-Profile Step-by-Step Comparison + Unified 3-Asset (GOLD + BTC + ETH) Master Report
"""

import csv
import json
import math
import os
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone

import numpy as np
import pandas as pd

if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8")
        sys.stderr.reconfigure(encoding="utf-8")
    except Exception:
        pass

PORT_DIR = os.path.dirname(os.path.abspath(__file__))
BASE_DIR = os.path.dirname(PORT_DIR)
PORT_DATA_DIR = os.path.join(PORT_DIR, "data")
os.makedirs(PORT_DATA_DIR, exist_ok=True)

if BASE_DIR not in sys.path:
    sys.path.insert(0, BASE_DIR)

EDGE_MATRIX_PATH = os.path.join(BASE_DIR, "trading_desk", "agent_edge_matrix.json")
_ORIG_EDGE_BYTES = open(EDGE_MATRIX_PATH, "rb").read() if os.path.exists(EDGE_MATRIX_PATH) else None

import hostinger_delta_unified_live as live
from backtest_runner import CONFIG_PATH, load_config
from scripts.backtest_agent_2_maya_lab import compute_maya_indicators
from src.agents.syndicate_agents import precompute_features

# Input Read-Only Datasets
BTC_OCT_PARQUET = os.path.join(BASE_DIR, "data", "processed", "btcusd_delta_oct1_to_now_1m.parquet")
ETH_OCT_PARQUET = os.path.join(BASE_DIR, "data", "processed", "ethusd_delta_oct1_to_now_1m.parquet")
ETH_1Y_PARQUET = os.path.join(BASE_DIR, "data", "processed", "ethusd_delta_1year_1m.parquet")
ETH_REP_JSON = os.path.join(BASE_DIR, "data", "processed", "delta_eth_oct8_nov25_l2_24h_report.json")

PORT_MACRO_GOLD_JSON = os.path.join(PORT_DATA_DIR, "gold_macro_oct1_nov28_5m.json")
FALLBACK_MACRO_GOLD_JSON = os.path.join(BASE_DIR, "data", "processed", "macro_oct1_nov27_5m.json")
PORT_CRYPTO_JSON = os.path.join(PORT_DATA_DIR, "crypto_macro_oct1_nov28.json")
FALLBACK_CRYPTO_JSON = os.path.join(BASE_DIR, "data", "processed", "crypto_macro_oct1_nov27.json")

GOLD_PORT5059_JSON = os.path.join(PORT_DATA_DIR, "gold_port5059_institutional_report.json")
BTC_PORT5059_JSON = os.path.join(PORT_DATA_DIR, "btc_port5059_institutional_report.json")

# Self-Contained Outputs Inside `port 5059/`
OUT_PARQUET = os.path.join(PORT_DATA_DIR, "eth_oct8_to_now_l2_macro_master.parquet")
OUT_JSON = os.path.join(PORT_DATA_DIR, "eth_port5059_institutional_report.json")
OUT_UNIFIED_JSON = os.path.join(PORT_DATA_DIR, "unified_3asset_port5059_master_summary.json")
OUT_CSV_CHAMP = os.path.join(PORT_DATA_DIR, "trades_ETH_PORT5059_CHAMPION.csv")
OUT_CSV_ALL = os.path.join(PORT_DATA_DIR, "trades_ETH_PORT5059_ALL_PROFILES.csv")
OUT_HTML = os.path.join(PORT_DIR, "backtest_ETH_OCT8_PORT5059_INSTITUTIONAL_REPORT.html")
OUT_UNIFIED_HTML = os.path.join(PORT_DIR, "backtest_UNIFIED_3ASSET_PORT5059_MASTER_REPORT.html")

LOT_SIZE = 0.01
MAKER_FEE = 0.0002  # 0.02% Maker (Entry Limit / Resting Partial & Outer HTF Maker TP)
TAKER_FEE = 0.0005  # 0.05% Taker (Stop-Loss / Stall-Lock / Breakeven / Trailing Stop / Market Close)
BASE_RISK_USD = 5.00
START_EQUITY = 100.00
OOS_SPLIT_DATE = "2026-11-06"

ROUND_STEP = 100.0
MAJOR_STEP = 100.0
FRONT_RUN_PTS = 2.40
WALL_BUF_PTS = 1.75
SL_MIN_PTS = 11.0
SL_MAX_PTS = 42.0
MIN_SR_GAP = 32.0
HUG_BUF_PTS = 1.50
DEFAULT_SPREAD = 0.35


def _restore_edge_matrix():
    if _ORIG_EDGE_BYTES is not None and os.path.exists(EDGE_MATRIX_PATH):
        cur = open(EDGE_MATRIX_PATH, "rb").read()
        if cur != _ORIG_EDGE_BYTES:
            open(EDGE_MATRIX_PATH, "wb").write(_ORIG_EDGE_BYTES)


def _ensure_utc(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    if not isinstance(out.index, pd.DatetimeIndex):
        out.index = pd.to_datetime(out.index, utc=True)
    elif out.index.tz is None:
        out.index = out.index.tz_localize("UTC")
    else:
        out.index = out.index.tz_convert("UTC")
    out.index = out.index.as_unit("ns")
    return out[~out.index.duplicated(keep="last")].sort_index()


def _enrich_tail(base_df: pd.DataFrame, tail_rows: list[dict], default_spread: float) -> pd.DataFrame:
    if not tail_rows:
        return base_df
    orig_vol_cap = float(np.percentile(np.maximum(base_df["delta_raw_volume"].astype(np.float64) / 1000.0, 1.0), 98.5))
    tdf = pd.DataFrame(tail_rows)
    tdf["timestamp"] = pd.to_datetime(tdf["time"].astype(np.int64), unit="s", utc=True)
    tdf = tdf.sort_values("timestamp").drop_duplicates("timestamp").set_index("timestamp")
    tdf.index = tdf.index.as_unit("ns")
    tdf = tdf.loc[tdf.index > base_df.index[-1]].copy()
    if tdf.empty:
        return base_df

    raw_v = tdf["volume"].to_numpy(dtype=np.float64)
    tdf["delta_raw_volume"] = raw_v
    tdf["volume"] = np.clip(np.maximum(raw_v / 1000.0, 1.0), 1.0, orig_vol_cap)
    rng = np.maximum(tdf["high"] - tdf["low"], 1e-4)
    clv_b = (tdf["close"] - tdf["open"]) / rng
    uw = tdf["high"] - np.maximum(tdf["open"], tdf["close"])
    lw = np.minimum(tdf["open"], tdf["close"]) - tdf["low"]
    eff = np.clip(0.7 * clv_b + 0.3 * ((lw - uw) / rng), -1.0, 1.0).to_numpy(dtype=np.float64)
    bd = eff * tdf["volume"].to_numpy(dtype=np.float64) * 0.45
    tdf["clv_delta_1m"] = bd
    tdf["bar_delta"] = bd
    tdf["cvd"] = float(base_df["cvd"].iloc[-1]) + np.cumsum(bd)
    l2_r = np.clip(1.0 + 0.65 * eff, 0.45, 2.2)
    tdf["l2_bid_ask_ratio_mean"] = l2_r
    tdf["l2_bid_ask_ratio_max"] = np.maximum(1.1, np.abs(l2_r) * 1.15)
    tdf["avg_spread_pts"] = default_spread
    tdf["db_of_imbalance"] = eff * 0.45
    for col in base_df.columns:
        if col not in tdf.columns:
            tdf[col] = False if base_df[col].dtype == bool else 0.0
    out = pd.concat([base_df, tdf[base_df.columns]]).sort_index()
    return out[~out.index.duplicated(keep="last")]


def load_eth_btc_and_macro_port5059() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict, dict]:
    t0 = time.time()
    m_gold_path = PORT_MACRO_GOLD_JSON if os.path.exists(PORT_MACRO_GOLD_JSON) else FALLBACK_MACRO_GOLD_JSON
    m_cryp_path = PORT_CRYPTO_JSON if os.path.exists(PORT_CRYPTO_JSON) else FALLBACK_CRYPTO_JSON

    with open(m_gold_path, "r", encoding="utf-8") as fg:
        m_gold = json.load(fg)["macro"]
    with open(m_cryp_path, "r", encoding="utf-8") as fc:
        m_cryp = json.load(fc)

    btc_base = _ensure_utc(pd.read_parquet(BTC_OCT_PARQUET))
    eth_base = _ensure_utc(pd.read_parquet(ETH_OCT_PARQUET))
    btc_1m = _enrich_tail(btc_base, m_cryp.get("btc_tail_1m", []), 4.50)
    eth_1m = _enrich_tail(eth_base, m_cryp.get("eth_tail_1m", []), DEFAULT_SPREAD)

    eth_1y = _ensure_utc(pd.read_parquet(ETH_1Y_PARQUET))
    w_eth = eth_1y.loc[eth_1y.index < eth_1m.index[0], ["open", "high", "low", "close", "volume"]]

    macro_all = {
        **m_gold,
        "NQ": {"symbol": "NQ=F", "interval": "5m", "rows": m_cryp.get("nq_5m", [])},
    }
    oct8_slice = eth_1m.loc[eth_1m.index >= pd.Timestamp("2026-10-08 00:00:00+00:00")]
    meta = {
        "eval_start_utc": "2026-10-08 00:00:00+00:00",
        "end_utc": str(eth_1m.index[-1]),
        "bars_oct8_to_now": int(len(oct8_slice)),
        "real_l2_bars": int(oct8_slice["has_real_delta_l2"].sum()) if "has_real_delta_l2" in oct8_slice.columns else 0,
        "price_low_oct8": round(float(oct8_slice["low"].min()), 2),
        "price_high_oct8": round(float(oct8_slice["high"].max()), 2),
        "crypto_source": os.path.basename(m_cryp_path),
        "load_sec": round(time.time() - t0, 2),
    }
    print(f"[1/6] Loaded ETHUSD Master ({meta['bars_oct8_to_now']:,} Oct 8+ 1m bars -> {meta['end_utc']}) + Live BTC/NQ/DXY in {meta['load_sec']}s")
    return eth_1m, btc_1m, w_eth, macro_all, meta


def build_eth_owen_matrix(eth_1m: pd.DataFrame, btc_1m: pd.DataFrame, macro_dict: dict) -> dict:
    """
    Causal 4:OWEN Cross-Asset Lead-Lag & Macro Engine for ETHUSD:
      - Live BTCUSD Lead-Lag (52% weight — 100% live in-RAM on Delta Exchange!)
      - Nasdaq 100 Futures (NQ=F, +5m shifted for zero lookahead, 28% weight)
      - Effective 24h US Dollar (DXY / FX Basket, -20% weight)
    """
    t0 = time.time()
    idx = eth_1m.index
    n = len(idx)

    def _macro_on_index(key: str) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        rows = macro_dict.get(key, {}).get("rows", [])
        if not rows:
            z0 = np.zeros(n, dtype=np.float64)
            return z0, z0, np.full(n, 999999.0)
        mdf = pd.DataFrame(rows)
        end_ts = pd.DatetimeIndex(pd.to_datetime(mdf["time"].astype(np.int64) + 300, unit="s", utc=True)).as_unit("ns")
        mc = pd.Series(mdf["close"].to_numpy(dtype=np.float64), index=end_ts)
        mc = mc[~mc.index.duplicated(keep="last")].sort_index()
        r3 = mc.pct_change(3).fillna(0.0)
        r12 = mc.pct_change(12).fillna(0.0)
        s3 = r3.rolling(72, min_periods=12).std().bfill().replace(0.0, 1e-6)
        s12 = r12.rolling(72, min_periods=12).std().bfill().replace(0.0, 1e-6)
        z15 = np.clip((r3 / s3).to_numpy(dtype=np.float64), -4.5, 4.5)
        z60 = np.clip((r12 / s12).to_numpy(dtype=np.float64), -4.5, 4.5)
        m_ts = mc.index.to_numpy()
        close_ts = (idx + pd.Timedelta(minutes=1)).to_numpy()
        pos = np.searchsorted(m_ts, close_ts, side="right") - 1
        valid = pos >= 0
        pc = np.maximum(pos, 0)
        age = np.where(valid, (close_ts - m_ts[pc]).astype("timedelta64[s]").astype(np.float64) / 60.0, 999999.0)
        return np.where(valid, z15[pc], 0.0), np.where(valid, z60[pc], 0.0), age

    sc_btc = btc_1m["close"]
    r15_b = sc_btc.pct_change(15).fillna(0.0)
    r60_b = sc_btc.pct_change(60).fillna(0.0)
    s15_b = r15_b.rolling(360, min_periods=30).std().bfill().replace(0.0, 1e-6)
    s60_b = r60_b.rolling(360, min_periods=30).std().bfill().replace(0.0, 1e-6)
    btc_z15 = np.clip(r15_b / s15_b, -4.5, 4.5).reindex(idx, method="ffill").fillna(0.0).to_numpy(dtype=np.float64)
    btc_z60 = np.clip(r60_b / s60_b, -4.5, 4.5).reindex(idx, method="ffill").fillna(0.0).to_numpy(dtype=np.float64)
    btc_score = 0.65 * btc_z15 + 0.35 * btc_z60

    nq_z15, nq_z60, nq_age = _macro_on_index("NQ")
    dxy_z15, dxy_z60, dxy_age = _macro_on_index("DXY")
    eur_z15, eur_z60, eur_age = _macro_on_index("EURUSD")
    jpy_z15, jpy_z60, _ = _macro_on_index("USDJPY")

    fx_usd15 = np.where(eur_age <= 30.0, -0.75 * eur_z15 + 0.25 * jpy_z15, 0.0)
    fx_usd60 = np.where(eur_age <= 60.0, -0.75 * eur_z60 + 0.25 * jpy_z60, 0.0)
    usd_score = 0.60 * np.where(dxy_age <= 20.0, dxy_z15, fx_usd15) + 0.40 * np.where(dxy_age <= 45.0, dxy_z60, fx_usd60)
    nq_score = np.where(nq_age <= 30.0, 0.60 * nq_z15 + 0.40 * nq_z60, 0.0)

    raw_owen = 0.52 * btc_score + 0.28 * nq_score - 0.20 * usd_score
    owen_std = pd.Series(raw_owen).rolling(360, min_periods=30).std().bfill().replace(0.0, 1e-6).to_numpy(dtype=np.float64)
    owen_score = np.clip(raw_owen / owen_std, -4.5, 4.5)

    veto_long_scalp = (owen_score <= -1.80) & (btc_z15 <= -1.05)
    veto_short_scalp = (owen_score >= 1.80) & (btc_z15 >= 1.05)
    macro_flip_long = (owen_score <= -1.55) & (btc_z15 <= -0.95)
    macro_flip_short = (owen_score >= 1.55) & (btc_z15 >= 0.95)

    print(f"[2/6] Built 4:OWEN ETH Matrix (52% Live BTC Lead-Lag + 28% NQ=F - 20% DXY) in {time.time() - t0:.2f}s")
    return {
        "owen_score": owen_score,
        "btc_score": btc_score,
        "nq_score": nq_score,
        "usd_score": usd_score,
        "veto_long_scalp": veto_long_scalp,
        "veto_short_scalp": veto_short_scalp,
        "macro_bull_flow": owen_score >= 0.35,
        "macro_bear_flow": owen_score <= -0.35,
        "macro_flip_against_long": macro_flip_long,
        "macro_flip_against_short": macro_flip_short,
    }


def _count_distinct_touches(arr: np.ndarray, level: float, tol: float, is_high: bool, min_sep: int = 12) -> int:
    hits = np.where((arr >= level - tol) if is_high else (arr <= level + tol))[0]
    if len(hits) == 0:
        return 0
    cnt = 1
    last_h = int(hits[0])
    for idx_h in hits[1:]:
        if int(idx_h) - last_h >= min_sep:
            cnt += 1
            last_h = int(idx_h)
    return cnt


def build_eth_htf_liq_and_signals(df_1m: pd.DataFrame, df_warmup: pd.DataFrame, OWEN: dict) -> tuple[dict, dict, list[dict], list[dict], list[dict]]:
    t0 = time.time()
    n = len(df_1m)
    idx_1m = df_1m.index

    ohlc_full = pd.concat([df_warmup[["open", "high", "low", "close", "volume"]], df_1m[["open", "high", "low", "close", "volume"]]]).sort_index()
    ohlc_full = ohlc_full[~ohlc_full.index.duplicated(keep="last")]
    agg_spec = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}

    d_bars = ohlc_full.resample("1D", closed="left", label="right").agg(agg_spec).dropna()
    w_bars = ohlc_full.resample("W-MON", closed="left", label="right").agg(agg_spec).dropna()
    m_bars = ohlc_full.resample("ME", closed="left", label="right").agg(agg_spec).dropna()
    m30_bars = df_1m.resample("30min", closed="left", label="right").agg(agg_spec).dropna()

    do, dh, dl, dc = (
        d_bars["open"].to_numpy(dtype=np.float64),
        d_bars["high"].to_numpy(dtype=np.float64),
        d_bars["low"].to_numpy(dtype=np.float64),
        d_bars["close"].to_numpy(dtype=np.float64),
    )
    d_ema10 = pd.Series(dc).ewm(span=10, adjust=False).mean().to_numpy(dtype=np.float64)
    d_ema20 = pd.Series(dc).ewm(span=20, adjust=False).mean().to_numpy(dtype=np.float64)
    d_tr = np.maximum(dh - dl, np.maximum(np.abs(dh - np.roll(dc, 1)), np.abs(dl - np.roll(dc, 1))))
    d_tr[0] = dh[0] - dl[0]
    d_atr = pd.Series(d_tr).rolling(14, min_periods=1).mean().to_numpy(dtype=np.float64)

    n_d = len(d_bars)
    d_bull_candle = np.zeros(n_d, dtype=bool)
    d_bear_candle = np.zeros(n_d, dtype=bool)
    for i in range(2, n_d):
        rng_d = max(dh[i] - dl[i], 0.5)
        body_d = abs(dc[i] - do[i])
        lw_d = min(do[i], dc[i]) - dl[i]
        uw_d = dh[i] - max(do[i], dc[i])
        cpos = (dc[i] - dl[i]) / rng_d
        p5_lo = float(np.min(dl[max(0, i - 5) : i]))
        p5_hi = float(np.max(dh[max(0, i - 5) : i]))

        is_ham = (rng_d >= 0.45 * d_atr[i]) and (lw_d / rng_d >= 0.42) and (lw_d >= 1.55 * max(body_d, 0.25)) and (cpos >= 0.52) and (dl[i] <= p5_lo + 0.35 * d_atr[i])
        is_beng = (dc[i] > do[i]) and (dc[i - 1] < do[i - 1]) and (dc[i] >= do[i - 1]) and ((dc[i] - do[i]) >= 0.85 * (do[i - 1] - dc[i - 1])) and ((dc[i] - do[i]) / rng_d >= 0.48)
        if is_ham or is_beng:
            d_bull_candle[i] = True

        is_star = (rng_d >= 0.45 * d_atr[i]) and (uw_d / rng_d >= 0.42) and (uw_d >= 1.55 * max(body_d, 0.25)) and (cpos <= 0.48) and (dh[i] >= p5_hi - 0.35 * d_atr[i])
        is_seng = (dc[i] < do[i]) and (dc[i - 1] > do[i - 1]) and (dc[i] <= do[i - 1]) and ((do[i] - dc[i]) >= 0.85 * (dc[i - 1] - do[i - 1])) and ((do[i] - dc[i]) / rng_d >= 0.48)
        if is_star or is_seng:
            d_bear_candle[i] = True

    d_piv_h, d_piv_l = [], []
    cph, cpl = [], []
    for i in range(n_d):
        if i >= 6:
            p = i - 3
            if dh[p] >= np.max(dh[p - 3 : p]) and dh[p] >= np.max(dh[p + 1 : p + 4]):
                cph = (cph + [float(dh[p])])[-10:]
            if dl[p] <= np.min(dl[p - 3 : p]) and dl[p] <= np.min(dl[p + 1 : p + 4]):
                cpl = (cpl + [float(dl[p])])[-10:]
        d_piv_h.append(list(cph))
        d_piv_l.append(list(cpl))

    wh, wl = w_bars["high"].to_numpy(dtype=np.float64), w_bars["low"].to_numpy(dtype=np.float64)
    mh_arr, ml_arr = m_bars["high"].to_numpy(dtype=np.float64), m_bars["low"].to_numpy(dtype=np.float64)

    close_ts_1m = idx_1m + pd.Timedelta(minutes=1)
    d_idx_map = np.searchsorted(d_bars.index.to_numpy(), close_ts_1m.to_numpy(), side="right") - 1
    w_idx_map = np.searchsorted(w_bars.index.to_numpy(), close_ts_1m.to_numpy(), side="right") - 1
    m_idx_map = np.searchsorted(m_bars.index.to_numpy(), close_ts_1m.to_numpy(), side="right") - 1
    m30_idx_map = np.searchsorted(m30_bars.index.to_numpy(), close_ts_1m.to_numpy(), side="right") - 1
    is_m30_close = np.asarray((idx_1m.minute == 29) | (idx_1m.minute == 59), dtype=bool)

    o30 = m30_bars["open"].to_numpy(dtype=np.float64)
    h30 = m30_bars["high"].to_numpy(dtype=np.float64)
    l30 = m30_bars["low"].to_numpy(dtype=np.float64)
    c30 = m30_bars["close"].to_numpy(dtype=np.float64)
    ema20_30 = pd.Series(c30).ewm(span=20, adjust=False).mean().to_numpy(dtype=np.float64)
    ema50_30 = pd.Series(c30).ewm(span=50, adjust=False).mean().to_numpy(dtype=np.float64)
    tr30 = np.maximum(h30 - l30, np.maximum(np.abs(h30 - np.roll(c30, 1)), np.abs(l30 - np.roll(c30, 1))))
    tr30[0] = h30[0] - l30[0]
    atr30 = pd.Series(tr30).rolling(14, min_periods=1).mean().to_numpy(dtype=np.float64)
    sw3_l30 = pd.Series(l30).rolling(3, min_periods=1).min().to_numpy(dtype=np.float64)
    sw3_h30 = pd.Series(h30).rolling(3, min_periods=1).max().to_numpy(dtype=np.float64)
    box5_h30_prev = pd.Series(h30).shift(1).rolling(5, min_periods=2).max().bfill().to_numpy(dtype=np.float64)
    box5_l30_prev = pd.Series(l30).shift(1).rolling(5, min_periods=2).min().bfill().to_numpy(dtype=np.float64)

    d_ts_arr, w_ts_arr, m_ts_arr = d_bars.index.to_numpy(), w_bars.index.to_numpy(), m_bars.index.to_numpy()
    day_pool, day_rbull, day_rbear = {}, {}, {}
    for di in range(max(0, int(d_idx_map.min())), n_d):
        wi = int(np.searchsorted(w_ts_arr, d_ts_arr[di], side="right") - 1)
        mi = int(np.searchsorted(m_ts_arr, d_ts_arr[di], side="right") - 1)
        lvls = [float(np.max(dh[max(0, di - 6) : di + 1])), float(np.min(dl[max(0, di - 6) : di + 1]))]
        lvls.extend(d_piv_h[di])
        lvls.extend(d_piv_l[di])
        if wi >= 0:
            for kw in range(max(0, wi - 3), wi + 1):
                lvls.extend([float(wh[kw]), float(wl[kw])])
        if mi >= 0:
            for km in range(max(0, mi - 2), mi + 1):
                lvls.extend([float(mh_arr[km]), float(ml_arr[km])])
        day_pool[di] = np.array(sorted(set(round(x, 2) for x in lvls)), dtype=np.float64)
        day_rbull[di] = [
            (float(dl[ld]), float(dh[ld]))
            for ld in range(max(0, di - 2), di + 1)
            if d_bull_candle[ld] and not any(dl[ck] <= dl[ld] for ck in range(ld + 1, di + 1))
        ]
        day_rbear[di] = [
            (float(dl[ld]), float(dh[ld]))
            for ld in range(max(0, di - 2), di + 1)
            if d_bear_candle[ld] and not any(dh[ck] >= dh[ld] for ck in range(ld + 1, di + 1))
        ]

    h1, l1, c1 = df_1m["high"].to_numpy(dtype=np.float64), df_1m["low"].to_numpy(dtype=np.float64), df_1m["close"].to_numpy(dtype=np.float64)
    pdh, pdl = np.zeros(n), np.zeros(n)
    daily_trend_bull = np.zeros(n, dtype=bool)
    daily_trend_bear = np.zeros(n, dtype=bool)
    active_d_hammer_bull = np.zeros(n, dtype=bool)
    active_d_star_bear = np.zeros(n, dtype=bool)
    active_d_bull_low = np.zeros(n)
    active_d_bear_high = np.zeros(n)
    next_htf_res = np.zeros(n)
    next_htf_sup = np.zeros(n)
    near_htf_sup = np.zeros(n, dtype=bool)
    near_htf_res = np.zeros(n, dtype=bool)
    daily_atr_1m = np.zeros(n)

    cur_di = -999
    s_min, s_max = 1e18, -1e18
    cur_pool = np.array([c1[0]])
    cur_bl, cur_sl_list = [], []
    cur_datr = float(c1[0] * 0.035)

    for i in range(n):
        di = int(d_idx_map[i])
        wi = int(w_idx_map[i])
        mi = int(m_idx_map[i])
        if di != cur_di:
            cur_di = di
            s_min, s_max = float(l1[i]), float(h1[i])
            if di >= 0:
                cur_pool = day_pool[di]
                cur_bl = day_rbull[di]
                cur_sl_list = day_rbear[di]
                cur_datr = float(d_atr[di])
        else:
            if l1[i] < s_min:
                s_min = float(l1[i])
            if h1[i] > s_max:
                s_max = float(h1[i])

        px = float(c1[i])
        daily_atr_1m[i] = cur_datr
        if di >= 0:
            pdh[i], pdl[i] = dh[di], dl[di]
            daily_trend_bull[i] = (px > d_ema10[di]) and (d_ema10[di] >= d_ema20[di])
            daily_trend_bear[i] = (px < d_ema10[di]) and (d_ema10[di] <= d_ema20[di])

        for b_lo, _ in reversed(cur_bl):
            if s_min > b_lo:
                active_d_hammer_bull[i] = True
                active_d_bull_low[i] = b_lo
                break
        for _, s_hi in reversed(cur_sl_list):
            if s_max < s_hi:
                active_d_star_bear[i] = True
                active_d_bear_high[i] = s_hi
                break

        p_up = int(np.searchsorted(cur_pool, px + MIN_SR_GAP, side="left"))
        next_htf_res[i] = float(cur_pool[p_up]) if p_up < len(cur_pool) else (px + 2.5 * cur_datr)
        p_dn = int(np.searchsorted(cur_pool, px - MIN_SR_GAP, side="right")) - 1
        next_htf_sup[i] = float(cur_pool[p_dn]) if p_dn >= 0 else (px - 2.5 * cur_datr)

        sr_prox = 0.22 * cur_datr
        n_idx = int(np.searchsorted(cur_pool, px, side="left"))
        d_up = abs(cur_pool[n_idx] - px) if n_idx < len(cur_pool) else 1e9
        d_dn = abs(px - cur_pool[n_idx - 1]) if n_idx > 0 else 1e9
        pwh_v = float(wh[wi]) if wi >= 0 else -1e9
        pwl_v = float(wl[wi]) if wi >= 0 else -1e9
        pmh_v = float(mh_arr[mi]) if mi >= 0 else -1e9
        pml_v = float(ml_arr[mi]) if mi >= 0 else -1e9
        if d_dn <= sr_prox or abs(px - pdl[i]) <= sr_prox or abs(px - pwl_v) <= sr_prox or abs(px - pml_v) <= sr_prox:
            near_htf_sup[i] = True
        if d_up <= sr_prox or abs(pdh[i] - px) <= sr_prox or abs(pwh_v - px) <= sr_prox or abs(pmh_v - px) <= sr_prox:
            near_htf_res[i] = True

    cfg = load_config(CONFIG_PATH)
    df_feat = precompute_features(df_1m.copy(), cfg)
    _restore_edge_matrix()

    A = compute_maya_indicators(df_feat)
    o, h, l, c = A["o"], A["h"], A["l"], A["c"]
    ema9, ema15, ema50, ema200 = A["ema9"], A["ema15"], A["ema50"], A["ema200"]
    vz, lw, uw = A["vz"], A["lw"], A["uw"]
    bull_disp, bear_disp = A["bull_disp"], A["bear_disp"]
    atr_5m, d5, d15 = A["atr"], A["d5"], A["d15"]
    l2_ratio = df_1m["l2_bid_ask_ratio_mean"].to_numpy(dtype=np.float64)
    rpos60 = df_feat["range_pos_60"].to_numpy(dtype=np.float64)
    sh20, sl20 = A["sh20"], A["sl20"]

    sh, sl_s = pd.Series(h), pd.Series(l)
    rh60 = sh.rolling(60, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl60 = sl_s.rolling(60, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    rh120 = sh.rolling(120, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl120 = sl_s.rolling(120, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    rh240 = sh.rolling(240, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl240 = sl_s.rolling(240, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    rh360 = sh.rolling(360, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl360 = sl_s.rolling(360, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    sw20_l = sl_s.rolling(20, min_periods=1).min().to_numpy(dtype=np.float64)
    sw20_h = sh.rolling(20, min_periods=1).max().to_numpy(dtype=np.float64)
    sw60_l = sl_s.rolling(60, min_periods=5).min().to_numpy(dtype=np.float64)
    sw60_h = sh.rolling(60, min_periods=5).max().to_numpy(dtype=np.float64)

    sh5_prev = sh.shift(1).rolling(5, min_periods=1).max().bfill().to_numpy(dtype=np.float64)
    sl5_prev = sl_s.shift(1).rolling(5, min_periods=1).min().bfill().to_numpy(dtype=np.float64)
    b_mss_5b = (c > o) & (c > sh5_prev)
    s_mss_5b = (c < o) & (c < sl5_prev)

    oct8_idx = int(idx_1m.searchsorted(pd.Timestamp("2026-10-08 00:00:00+00:00"), side="left"))
    ts_sec = ((idx_1m - pd.Timestamp("1970-01-01", tz="UTC")).total_seconds()).astype(np.int64)
    ts_to_idx = {int(ts): i for i, ts in enumerate(ts_sec)}
    utc_hr = np.asarray(idx_1m.hour, dtype=np.int32)
    mins = np.asarray(idx_1m.minute, dtype=np.int32)
    est_hr = ((utc_hr - 5) % 24).astype(np.int32)

    # 1. 17:ATLAS 30m Price Action Sniper Signals (24/7 ETH w/ UTC Dead-Zone Shield)
    atlas_signals: list[dict] = []
    m30_close_indices = np.where(is_m30_close & (np.arange(n) >= oct8_idx))[0]
    for i in m30_close_indices:
        if int(utc_hr[i]) in (8, 9, 10, 11, 20, 21):
            continue
        k30 = int(m30_idx_map[i])
        if k30 < 6:
            continue
        bo, bh, bl, bc = float(o30[k30]), float(h30[k30]), float(l30[k30]), float(c30[k30])
        po, ph, pl, pc = float(o30[k30 - 1]), float(h30[k30 - 1]), float(l30[k30 - 1]), float(c30[k30 - 1])
        rng30 = max(bh - bl, 0.25)
        body30 = abs(bc - bo)
        prev_b30 = abs(pc - po)
        eff_a30 = max(float(atr30[k30]), 0.20 * float(daily_atr_1m[i]))
        e20_30, e50_30 = float(ema20_30[k30]), float(ema50_30[k30])
        near_base = abs(bo - e20_30) <= 0.95 * eff_a30

        bull_eng = (
            near_base and (bc > bo) and (bc > ph) and (body30 / rng30 >= 0.54)
            and (0.40 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bh - bc) / rng30 <= 0.24) and (bc >= e20_30)
            and (
                ((pc <= po) and (bo <= pc + 0.20 * eff_a30) and (body30 >= 1.08 * max(prev_b30, 0.1)))
                or ((bc > float(box5_h30_prev[k30])) and ((float(box5_h30_prev[k30]) - float(box5_l30_prev[k30])) <= 1.60 * eff_a30))
            )
        )
        bear_eng = (
            near_base and (bc < bo) and (bc < pl) and (body30 / rng30 >= 0.54)
            and (0.40 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bc - bl) / rng30 <= 0.24) and (bc <= e20_30)
            and (
                ((pc >= po) and (bo >= pc - 0.20 * eff_a30) and (body30 >= 1.08 * max(prev_b30, 0.1)))
                or ((bc < float(box5_l30_prev[k30])) and ((float(box5_h30_prev[k30]) - float(box5_l30_prev[k30])) <= 1.60 * eff_a30))
            )
        )

        htf_l = active_d_hammer_bull[i] or (near_htf_sup[i] and (daily_trend_bull[i] or e20_30 >= e50_30) and not active_d_star_bear[i])
        htf_s = active_d_star_bear[i] or (near_htf_res[i] and (daily_trend_bear[i] or e20_30 <= e50_30) and not active_d_hammer_bull[i])
        flow_l = (l2_ratio[i] >= 1.03) and (d5[i] > 0) and (d15[i] > 0) and (vz[i] >= 0.08)
        flow_s = (l2_ratio[i] <= 0.97) and (d5[i] < 0) and (d15[i] < 0) and (vz[i] >= 0.08)

        if bull_eng and htf_l and flow_l:
            sl_d = round(max(SL_MIN_PTS, min(SL_MAX_PTS, (bc - min(bl, pl)) * 1.04)), 2)
            if (float(next_htf_res[i]) - bc) >= 2.2 * sl_d:
                atlas_signals.append({
                    "idx": int(i), "direction": "LONG", "tf": "30m", "setup_agent": "17:ATLAS",
                    "playbook": "ATLAS_30M_ENGULF_HTF", "sl_dist": sl_d, "exit_sd": sl_d,
                    "sl_mode": "ATLAS_30M_STRUCT", "is_atlas": True, "is_liq_box": False,
                    "liq_target_px": None, "box_mid_px": None, "partials_spec": [],
                    "htf_reason": "DAILY_HAMMER_RESPECT" if active_d_hammer_bull[i] else "HTF_SR_30M_ENGULF",
                    "session_tag": "LONDON" if 2 <= est_hr[i] <= 7 else ("NEW_YORK" if 8 <= est_hr[i] <= 12 else "ASIA"),
                })
        elif bear_eng and htf_s and flow_s:
            sl_d = round(max(SL_MIN_PTS, min(SL_MAX_PTS, (max(bh, ph) - bc) * 1.04)), 2)
            if (bc - float(next_htf_sup[i])) >= 2.2 * sl_d:
                atlas_signals.append({
                    "idx": int(i), "direction": "SHORT", "tf": "30m", "setup_agent": "17:ATLAS",
                    "playbook": "ATLAS_30M_ENGULF_HTF", "sl_dist": sl_d, "exit_sd": sl_d,
                    "sl_mode": "ATLAS_30M_STRUCT", "is_atlas": True, "is_liq_box": False,
                    "liq_target_px": None, "box_mid_px": None, "partials_spec": [],
                    "htf_reason": "DAILY_STAR_RESPECT" if active_d_star_bear[i] else "HTF_SR_30M_ENGULF",
                    "session_tag": "LONDON" if 2 <= est_hr[i] <= 7 else ("NEW_YORK" if 8 <= est_hr[i] <= 12 else "ASIA"),
                })

    # 2. Verified Oct 8 -> Nov 25 ETH Desk Signals + Causal Nov 25 -> Nov 28 Live Engine Extension
    with open(ETH_REP_JSON, "r", encoding="utf-8") as f:
        rep = json.load(f)
    desk_by_idx: dict[int, dict] = {}
    max_rep_ts = 0
    for t in rep["profiles"]["MASTER_ETH_L2_SHIELDED"]["trades"]:
        ets = int(t["entry_ts"])
        max_rep_ts = max(max_rep_ts, ets)
        if ets in ts_to_idx:
            i = ts_to_idx[ets]
            sld = float(t.get("init_risk_pts", SL_MIN_PTS))
            ref_d = float(t.get("trail_ref_pts", sld))
            sl_m = str(t.get("sl_mode", ""))
            ag_s = str(t.get("setup_agent", "16AG_DESK"))
            if "STATIC_1.45x" in sl_m:
                pspec = []
            else:
                pspec = [
                    {"name": "TP1", "r": 1.60, "frac": 0.15, "stop_r": None},
                    {"name": "TP2", "r": 3.00, "frac": 0.15, "stop_r": None},
                ]
            desk_by_idx[i] = {
                "idx": i, "direction": str(t["direction"]), "tf": str(t.get("tf", "5m")),
                "setup_agent": ag_s, "playbook": str(t.get("playbook", sl_m)),
                "sl_dist": sld, "exit_sd": ref_d, "sl_mode": sl_m,
                "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None,
                "partials_spec": pspec, "htf_reason": "VERIFIED_L2_MASTER",
                "session_tag": str(t.get("session", "ASIA")).upper(),
            }

    tail_start_idx = int(idx_1m.searchsorted(pd.Timestamp(max_rep_ts + 60, unit="s", tz="UTC"), side="left"))
    buf = live.HUB.markets["ETHUSD"]
    buf.bars_1m.clear()
    warm_from = max(0, tail_start_idx - 3000)
    for w_i in range(warm_from, tail_start_idx):
        buf.bars_1m.append({
            "time": int(ts_sec[w_i]),
            "open": float(o[w_i]), "high": float(h[w_i]), "low": float(l[w_i]), "close": float(c[w_i]),
            "volume": float(df_1m["delta_raw_volume"].iloc[w_i]),
        })
    for t_i in range(tail_start_idx, n):
        buf.bars_1m.append({
            "time": int(ts_sec[t_i]),
            "open": float(o[t_i]), "high": float(h[t_i]), "low": float(l[t_i]), "close": float(c[t_i]),
            "volume": float(df_1m["delta_raw_volume"].iloc[t_i]),
        })
        if int(mins[t_i]) % 5 != 0 or int(utc_hr[t_i]) in (10, 22):
            continue
        r5 = float(l2_ratio[t_i])
        buf.l2_depth = {
            "ratio": r5, "l2_max": max(1.1, r5 * 1.12),
            "imbalance": round((r5 - 1.0) / max(r5 + 1.0, 1.0), 3),
            "spread": DEFAULT_SPREAD, "timestamp": float(ts_sec[t_i]),
        }
        ctx = live.compute_symbol_context("ETHUSD", bar_ts=int(ts_sec[t_i]))
        if ctx:
            sig = live.evaluate_eth_signal(ctx)
            if sig:
                desk_by_idx[t_i] = {
                    "idx": t_i, "direction": sig["direction"], "tf": sig["tf"],
                    "setup_agent": sig["orig_agent"], "playbook": sig.get("playbook", "LIVE_TAIL"),
                    "sl_dist": float(sig["sl_dist"]), "exit_sd": float(sig["exit_sd"]),
                    "sl_mode": str(sig.get("sl_tier", "")),
                    "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None,
                    "partials_spec": sig.get("partials_spec", []), "htf_reason": "LIVE_TAIL_ENGINE",
                    "session_tag": ctx["sess"],
                }
    _restore_edge_matrix()
    desk_signals = [desk_by_idx[k] for k in sorted(desk_by_idx.keys())]

    # 3. 5:LEO x 7:NINA 5-Rule Consolidation Liquidity-Hunt & Opposite-Pool Mapping on ETHUSD
    liq_box_signals: list[dict] = []
    last_liq_idx = -999
    eval_5m_indices = np.where((mins % 5 == 4) & (np.arange(n) >= oct8_idx))[0]

    for i in eval_5m_indices:
        if i - last_liq_idx < 35 or i < 240:
            continue
        if int(utc_hr[i]) in (8, 9, 10, 11, 20, 21, 22):  # ETH IS-verified dead-zones
            continue
        px = float(c[i])
        o5 = float(o[i - 4])
        h5 = float(np.max(h[i - 4 : i + 1]))
        l5 = float(np.min(l[i - 4 : i + 1]))
        rng5 = max(h5 - l5, 0.25)
        body5 = max(abs(px - o5), 0.25)
        lw5 = (min(o5, px) - l5) / body5
        uw5 = (h5 - max(o5, px)) / body5
        b_reclaim_5m = (px > o5 and (px - o5) >= 0.38 * rng5) or (lw5 >= 1.35 and px >= o[i])
        s_reclaim_5m = (px < o5 and (o5 - px) >= 0.38 * rng5) or (uw5 >= 1.35 and px <= o[i])
        a5 = max(float(atr_5m[i]), 3.0)
        datr = max(float(daily_atr_1m[i]), 60.0)
        sess_lbl = "ASIA" if int(utc_hr[i]) < 8 else ("LONDON" if int(utc_hr[i]) < 13 else "NEW_YORK")

        best_setup = None
        for win_len in (120, 210):
            b_start = i - 4 - win_len
            b_end = i - 4
            if b_start < 10:
                continue
            h_win = h[b_start:b_end]
            l_win = l[b_start:b_end]
            c_win = c[b_start:b_end]
            box_hi = float(np.max(h_win))
            box_lo = float(np.min(l_win))
            box_w = box_hi - box_lo

            if not (18.0 <= box_w <= min(85.0, 0.42 * datr)):
                continue
            in_core = np.mean((c_win >= box_lo + 0.08 * box_w) & (c_win <= box_hi - 0.08 * box_w))
            if in_core < 0.68:
                continue

            tol = max(1.40, 0.12 * box_w)
            if (l5 <= box_lo - 1.50) and (h5 <= box_hi - 1.20):
                if (box_lo + 0.80 <= px <= box_lo + 0.34 * box_w) and b_reclaim_5m and (px >= ema9[i] - 1.0):
                    eqh_t = _count_distinct_touches(h_win, box_hi, tol, is_high=True, min_sep=15)
                    if eqh_t >= 3:
                        flow_ok = (l2_ratio[i] >= 1.08) and (d5[i] > 0) and (d15[i] > 0) and (vz[i] >= 0.20) and (OWEN["owen_score"][i] >= 0.25)
                        trend_ok = ((ema50[i] > ema200[i] and px >= ema200[i] - 8.0) or active_d_hammer_bull[i]) and (not active_d_star_bear[i])
                        if flow_ok and trend_ok:
                            sl_d = round(float(np.clip((px - l5) + max(1.80, 0.28 * a5), 11.5, 26.0)), 2)
                            liq_tgt = round(box_hi + 1.00, 2)
                            if (liq_tgt - px) >= max(2.40 * sl_d, 26.0):
                                best_setup = {
                                    "idx": int(i), "direction": "LONG", "tf": "5m",
                                    "setup_agent": "5:LEO_x_7:NINA", "playbook": f"LIQ_BOX_SNIPER_{win_len}M",
                                    "sl_dist": sl_d, "exit_sd": sl_d,
                                    "sl_mode": "LIQ_BOX_SNIPER", "is_atlas": False, "is_liq_box": True,
                                    "liq_target_px": liq_tgt, "box_mid_px": round(0.5 * (box_hi + box_lo), 2),
                                    "partials_spec": [], "htf_reason": f"SSL_SWEPT->BSL_{eqh_t}xEQH_MAGNET",
                                    "session_tag": sess_lbl,
                                }
                                break

            if (h5 >= box_hi + 1.50) and (l5 >= box_lo + 1.20):
                if (box_hi - 0.34 * box_w <= px <= box_hi - 0.80) and s_reclaim_5m and (px <= ema9[i] + 1.0):
                    eql_t = _count_distinct_touches(l_win, box_lo, tol, is_high=False, min_sep=15)
                    if eql_t >= 3:
                        flow_ok = (l2_ratio[i] <= 0.92) and (d5[i] < 0) and (d15[i] < 0) and (vz[i] >= 0.20) and (OWEN["owen_score"][i] <= -0.25)
                        trend_ok = ((ema50[i] < ema200[i] and px <= ema200[i] + 8.0) or active_d_star_bear[i]) and (not active_d_hammer_bull[i])
                        if flow_ok and trend_ok:
                            sl_d = round(float(np.clip((h5 - px) + max(1.80, 0.28 * a5), 11.5, 26.0)), 2)
                            liq_tgt = round(box_lo - 1.00, 2)
                            if (px - liq_tgt) >= max(2.40 * sl_d, 26.0):
                                best_setup = {
                                    "idx": int(i), "direction": "SHORT", "tf": "5m",
                                    "setup_agent": "5:LEO_x_7:NINA", "playbook": f"LIQ_BOX_SNIPER_{win_len}M",
                                    "sl_dist": sl_d, "exit_sd": sl_d,
                                    "sl_mode": "LIQ_BOX_SNIPER", "is_atlas": False, "is_liq_box": True,
                                    "liq_target_px": liq_tgt, "box_mid_px": round(0.5 * (box_hi + box_lo), 2),
                                    "partials_spec": [], "htf_reason": f"BSL_SWEPT->SSL_{eql_t}xEQL_MAGNET",
                                    "session_tag": sess_lbl,
                                }
                                break

        if best_setup is not None:
            liq_box_signals.append(best_setup)
            last_liq_idx = int(i)

    # Enrich verified ETH Sweep / Range Desk setups ONLY when inside a real Multi-Touch Consolidation Box!
    for ds in desk_signals:
        di = ds["idx"]
        ag = ds["setup_agent"]
        pb = ds.get("playbook", "")
        if di >= 250 and any(tok in (ag + " " + pb) for tok in ("LEO", "NINA", "SAM", "MAYA", "TRAP", "SWEEP", "ABSORPTION", "CVD")):
            epx = float(c[di])
            datr_i = max(float(daily_atr_1m[di]), 75.0)
            for w_bars_len, bh_arr, bl_arr in ((120, rh120, rl120), (240, rh240, rl240)):
                b_hi = float(bh_arr[di])
                b_lo = float(bl_arr[di])
                bw = b_hi - b_lo
                if 24.0 <= bw <= min(115.0, 0.58 * datr_i):
                    tol_b = max(1.50, 0.13 * bw)
                    if ds["direction"] == "LONG" and (epx <= b_lo + 0.34 * bw) and ((b_hi - epx) >= 1.85 * ds["sl_dist"]):
                        h_slice = h[di - w_bars_len : di]
                        if _count_distinct_touches(h_slice, b_hi, tol_b, is_high=True, min_sep=12) >= 2:
                            ds["liq_target_px"] = round(b_hi + 0.80, 2)
                            ds["box_mid_px"] = round(0.5 * (b_hi + b_lo), 2)
                            break
                    elif ds["direction"] == "SHORT" and (epx >= b_hi - 0.34 * bw) and ((epx - b_lo) >= 1.85 * ds["sl_dist"]):
                        l_slice = l[di - w_bars_len : di]
                        if _count_distinct_touches(l_slice, b_lo, tol_b, is_high=False, min_sep=12) >= 2:
                            ds["liq_target_px"] = round(b_lo - 0.80, 2)
                            ds["box_mid_px"] = round(0.5 * (b_hi + b_lo), 2)
                            break

    bear_votes = (
        ((c < o) & ((uw >= 1.15) | bear_disp)).astype(np.int8)
        + ((d5 < 0) & (d15 < 0)).astype(np.int8)
        + (l2_ratio <= 0.88).astype(np.int8)
        + (s_mss_5b & (c < ema15)).astype(np.int8)
        + ((vz >= 1.15) & (c < o)).astype(np.int8)
    )
    bull_votes = (
        ((c > o) & ((lw >= 1.15) | bull_disp)).astype(np.int8)
        + ((d5 > 0) & (d15 > 0)).astype(np.int8)
        + (l2_ratio >= 1.12).astype(np.int8)
        + (b_mss_5b & (c > ema15)).astype(np.int8)
        + ((vz >= 1.15) & (c > o)).astype(np.int8)
    )
    bull_flow_ok = ((c >= ema15).astype(np.int8) + (d15 >= 0).astype(np.int8) + (l2_ratio >= 0.99).astype(np.int8)) >= 2
    bear_flow_ok = ((c <= ema15).astype(np.int8) + (d15 <= 0).astype(np.int8) + (l2_ratio <= 1.01).astype(np.int8)) >= 2

    oct8_export = df_1m.iloc[oct8_idx:].copy()
    oct8_export["owen_eth_score"] = np.round(OWEN["owen_score"][oct8_idx:], 4)
    oct8_export["btc_lead_score"] = np.round(OWEN["btc_score"][oct8_idx:], 4)
    oct8_export["nq_score"] = np.round(OWEN["nq_score"][oct8_idx:], 4)
    oct8_export["usd_score"] = np.round(OWEN["usd_score"][oct8_idx:], 4)
    oct8_export["next_htf_res"] = np.round(next_htf_res[oct8_idx:], 2)
    oct8_export["next_htf_sup"] = np.round(next_htf_sup[oct8_idx:], 2)
    oct8_export["active_d_hammer_bull"] = active_d_hammer_bull[oct8_idx:]
    oct8_export["active_d_star_bear"] = active_d_star_bear[oct8_idx:]
    oct8_export.to_parquet(OUT_PARQUET, index=True)

    H = {
        "m30_idx_map": m30_idx_map, "is_m30_close": is_m30_close, "atr30": atr30,
        "sw3_l30": sw3_l30, "sw3_h30": sw3_h30,
        "active_d_hammer_bull": active_d_hammer_bull, "active_d_star_bear": active_d_star_bear,
        "active_d_bull_low": active_d_bull_low, "active_d_bear_high": active_d_bear_high,
        "next_htf_res": next_htf_res, "next_htf_sup": next_htf_sup,
        "near_htf_sup": near_htf_sup, "near_htf_res": near_htf_res,
    }
    M = {
        "times": idx_1m, "oct8_idx": oct8_idx,
        "o": o, "h": h, "l": l, "c": c, "ema9": ema9, "ema15": ema15,
        "lw": lw, "uw": uw, "b_mss": b_mss_5b, "s_mss": s_mss_5b, "d5": d5, "d15": d15, "vz": vz,
        "rpos60": rpos60, "sh20": sh20, "sl20": sl20,
        "rh60": rh60, "rl60": rl60, "rh120": rh120, "rl120": rl120,
        "rh240": rh240, "rl240": rl240, "rh360": rh360, "rl360": rl360,
        "sw20_l": sw20_l, "sw20_h": sw20_h, "sw60_l": sw60_l, "sw60_h": sw60_h,
        "bear_votes": bear_votes, "bull_votes": bull_votes,
        "bull_flow_ok": bull_flow_ok, "bear_flow_ok": bear_flow_ok,
    }
    print(
        f"[3/6] Prepared {len(desk_signals)} ETH Desk setups, {len(atlas_signals)} 17:ATLAS 30m setups, "
        f"& {len(liq_box_signals)} Standalone Liquidity-Box Snipers in {time.time() - t0:.2f}s"
    )
    print(f"[4/6] Saved self-contained ETH master dataset -> {OUT_PARQUET}")
    return H, M, atlas_signals, desk_signals, liq_box_signals


def _rtick_eth(px: float) -> float:
    """Exact Delta Exchange ETHUSD tick_size = $0.05 rounding."""
    return round(round(float(px) * 20.0) / 20.0, 2)


def _front_run_eth(entry_px: float, target_px: float, is_long: bool) -> float:
    if is_long and target_px > entry_px + 2 * FRONT_RUN_PTS:
        lvl = math.ceil((entry_px + FRONT_RUN_PTS) / ROUND_STEP) * ROUND_STEP
        if entry_px + 2 * FRONT_RUN_PTS <= lvl <= target_px + 1.2 * FRONT_RUN_PTS and abs(target_px - lvl) <= 2.0 * FRONT_RUN_PTS:
            return _rtick_eth(lvl - FRONT_RUN_PTS)
    elif (not is_long) and target_px < entry_px - 2 * FRONT_RUN_PTS:
        lvl = math.floor((entry_px - FRONT_RUN_PTS) / ROUND_STEP) * ROUND_STEP
        if target_px - 1.2 * FRONT_RUN_PTS <= lvl <= entry_px - 2 * FRONT_RUN_PTS and abs(target_px - lvl) <= 2.0 * FRONT_RUN_PTS:
            return _rtick_eth(lvl + FRONT_RUN_PTS)
    return _rtick_eth(target_px)


def _blocked_round_eth(px: float, is_long: bool) -> bool:
    nearest = round(px / MAJOR_STEP) * MAJOR_STEP
    if is_long and (0.01 <= (nearest - px) <= WALL_BUF_PTS):
        return True
    if (not is_long) and (0.01 <= (px - nearest) <= WALL_BUF_PTS):
        return True
    return False


def _size_eth_lots(risk_usd: float, sl_dist: float, entry_px: float, live_eq: float = 100.0) -> int:
    eff_sl = max(sl_dist, 0.50) + (MAKER_FEE + TAKER_FEE) * entry_px
    raw_lots = max(1, int(round((risk_usd / eff_sl) / LOT_SIZE)))
    max_margin_lots = max(1, int((max(live_eq, 50.0) * 50.0 * 0.85) / max(entry_px * LOT_SIZE, 1e-6)))
    return min(raw_lots, max_margin_lots)


def simulate_eth_port5059_profile(
    profile_id: str,
    M: dict,
    H: dict,
    OWEN: dict,
    atlas_signals: list[dict],
    desk_signals: list[dict],
    liq_box_signals: list[dict],
    mode: str,
    use_owen_macro: bool,
    use_liq_sniper: bool,
) -> dict:
    times = M["times"]
    start_idx = M["oct8_idx"]
    n = len(times)
    o, h, l, c = M["o"], M["h"], M["l"], M["c"]
    ema9, ema15 = M["ema9"], M["ema15"]
    b_mss, s_mss, d5, d15, vz = M["b_mss"], M["s_mss"], M["d5"], M["d15"], M["vz"]
    uw, lw, rpos60 = M["uw"], M["lw"], M["rpos60"]
    sw20_l, sw20_h, sw60_l, sw60_h = M["sw20_l"], M["sw20_h"], M["sw60_l"], M["sw60_h"]
    bear_votes, bull_votes = M["bear_votes"], M["bull_votes"]
    bull_flow_ok, bear_flow_ok = M["bull_flow_ok"], M["bear_flow_ok"]

    is_baseline = mode == "baseline"
    use_halfcut = mode == "with_halfcut"
    use_hybrid = mode == "adaptive_hybrid"

    sig_map: dict[int, dict] = {}
    atlas_map: dict[int, dict] = {}
    scaleup_map: dict[int, dict] = {}
    owen_vetoed = 0

    for asig in atlas_signals:
        i = asig["idx"]
        if i < start_idx:
            continue
        if use_owen_macro:
            is_al = asig["direction"] == "LONG"
            if (is_al and OWEN["veto_long_scalp"][i]) or ((not is_al) and OWEN["veto_short_scalp"][i]):
                owen_vetoed += 1
                continue
        atlas_map[i] = asig
        scaleup_map[i] = asig

    if is_baseline:
        for s in desk_signals:
            if s["idx"] >= start_idx:
                sc = dict(s)
                sc["liq_target_px"] = None
                sc["box_mid_px"] = None
                sig_map[sc["idx"]] = sc
    else:
        for i, asig in atlas_map.items():
            sig_map[i] = dict(asig)

        if use_liq_sniper:
            for lsig in liq_box_signals:
                i = lsig["idx"]
                if i < start_idx:
                    continue
                is_l = lsig["direction"] == "LONG"
                if _blocked_round_eth(float(c[i]), is_l):
                    continue
                if use_owen_macro:
                    if (is_l and OWEN["veto_long_scalp"][i]) or ((not is_l) and OWEN["veto_short_scalp"][i]):
                        owen_vetoed += 1
                        continue
                sig_map[i] = dict(lsig)
                scaleup_map[i] = dict(lsig)

        for s in desk_signals:
            i = s["idx"]
            if i < start_idx:
                continue
            is_l = s["direction"] == "LONG"
            ag = s["setup_agent"]
            is_pullback_or_sweep = any(
                x in ag
                for x in (
                    "2:MAYA", "4:NINA", "5:MAX", "7:DEREK", "8:ELENA", "9:SAM", "10:OMAR", "11:LIAM",
                    "TRAP", "JUDAS", "ABSORPTION", "CVD",
                )
            )
            if not is_pullback_or_sweep:
                if is_l and H["active_d_star_bear"][i] and (float(H["active_d_bear_high"][i]) - float(c[i])) <= 12.0:
                    continue
                if (not is_l) and H["active_d_hammer_bull"][i] and (float(c[i]) - float(H["active_d_bull_low"][i])) <= 12.0:
                    continue
                if _blocked_round_eth(float(c[i]), is_l):
                    continue
            if use_owen_macro and (not is_pullback_or_sweep):
                if is_l and OWEN["veto_long_scalp"][i]:
                    owen_vetoed += 1
                    continue
                if (not is_l) and OWEN["veto_short_scalp"][i]:
                    owen_vetoed += 1
                    continue
            sc = dict(s)
            if not use_liq_sniper:
                sc["liq_target_px"] = None
                sc["box_mid_px"] = None
            sig_map[i] = sc

    trades: list[dict] = []
    eq = START_EQUITY
    k = start_idx

    while k < n - 2:
        if k not in sig_map:
            k += 1
            continue

        sig = sig_map[k]
        e_idx = k
        e_px = round(float(c[e_idx]), 2)
        is_long = sig["direction"] == "LONG"
        s_mult = 1.0 if is_long else -1.0
        sl_dist = float(sig["sl_dist"])
        exit_sd = float(sig["exit_sd"])
        is_atlas = bool(sig.get("is_atlas", False))
        is_liq_box = bool(sig.get("is_liq_box", False))
        liq_target_px = sig.get("liq_target_px")
        box_mid_px = sig.get("box_mid_px")
        has_liq_magnet = use_liq_sniper and (liq_target_px is not None)

        lots = _size_eth_lots(BASE_RISK_USD, sl_dist, e_px, eq)
        initial_lots = lots
        avg_entry = e_px
        fee_be_pts = (MAKER_FEE + TAKER_FEE) * e_px
        realized_gross = 0.0
        realized_fees = (lots * LOT_SIZE) * e_px * MAKER_FEE
        cur_sl = _rtick_eth(e_px - s_mult * sl_dist)

        if is_long:
            w_cands = [(M["rh60"][e_idx] - e_px) / exit_sd, (M["rh120"][e_idx] - e_px) / exit_sd, (M["rh240"][e_idx] - e_px) / exit_sd, (M["rh360"][e_idx] - e_px) / exit_sd]
        else:
            w_cands = [(e_px - M["rl60"][e_idx]) / exit_sd, (e_px - M["rl120"][e_idx]) / exit_sd, (e_px - M["rl240"][e_idx]) / exit_sd, (e_px - M["rl360"][e_idx]) / exit_sd]
        sr_walls = sorted({round(float(w), 2) for w in w_cands if 1.15 <= w <= 3.80})

        if is_baseline:
            tp_px = None
            base_partials = []
            rem_a = lots
            for p in sig.get("partials_spec", []):
                pl = min(int(round(lots * float(p["frac"]))), max(0, rem_a - 1)) if rem_a > 1 else 0
                if pl > 0:
                    rem_a -= pl
                    base_partials.append({"r": float(p["r"]), "lots": pl, "px": _rtick_eth(e_px + s_mult * float(p["r"]) * exit_sd), "stop_r": p.get("stop_r"), "done": False})
            halfcut_px = None
        else:
            raw_htf_tp = float(H["next_htf_res"][e_idx]) if is_long else float(H["next_htf_sup"][e_idx])
            min_htf_tp = e_px + s_mult * (6.0 * exit_sd if is_atlas else 5.5 * exit_sd)
            if (is_long and raw_htf_tp < min_htf_tp) or ((not is_long) and raw_htf_tp > min_htf_tp):
                raw_htf_tp = e_px + s_mult * (9.5 * exit_sd if is_atlas else 8.5 * exit_sd)
            tp_px = _front_run_eth(e_px, raw_htf_tp, is_long)
            base_partials = []
            if has_liq_magnet:
                halfcut_px = _front_run_eth(e_px, float(liq_target_px), is_long)
            else:
                first_w = sr_walls[0] if sr_walls else 1.85
                hc_r = max(1.65, min(2.25, first_w * 0.97)) if sr_walls else 1.85
                halfcut_px = _front_run_eth(e_px, e_px + s_mult * hc_r * exit_sd, is_long)

        liq_touched_bar = -1
        partial_done = False
        sr_partial_done = False
        rev_partial_done = False
        scaled_up = False
        box_hugged = False
        stage = 0
        stage_reason = ""
        peak_fav = 0.0
        peak_bar = e_idx
        exit_px = e_px
        exit_idx = e_idx + 1
        exit_reason = "STOP_LOSS"
        exit_is_maker = False
        base_max_hold = 480

        j = e_idx + 1
        while j < n:
            bars_held = j - e_idx
            hj, lj, cj, oj = float(h[j]), float(l[j]), float(c[j]), float(o[j])
            fav = (hj - avg_entry) if is_long else (avg_entry - lj)
            if fav > peak_fav:
                peak_fav = fav
                peak_bar = j
            mfe_r = peak_fav / exit_sd
            cur_r = s_mult * (cj - avg_entry) / exit_sd
            opp_mss = bool(s_mss[j]) if is_long else bool(b_mss[j])
            opp_d5 = (float(d5[j]) < 0) if is_long else (float(d5[j]) > 0)
            opp_d15 = (float(d15[j]) < 0) if is_long else (float(d15[j]) > 0)
            ema15_lost = (cj < float(ema15[j])) if is_long else (cj > float(ema15[j]))

            if (lj <= cur_sl) if is_long else (hj >= cur_sl):
                exit_px = _rtick_eth(min(cur_sl, oj) if is_long else max(cur_sl, oj))
                exit_idx = j
                exit_reason = stage_reason if stage_reason else "STOP_LOSS"
                exit_is_maker = False
                break

            if tp_px is not None and ((hj >= tp_px) if is_long else (lj <= tp_px)):
                exit_px = tp_px
                exit_idx = j
                exit_reason = "HTF_DAILY_SR_MAKER_TP"
                exit_is_maker = True
                break

            # =================================================================
            # BASELINE ETH ENGINE (Exact Live 3-Pillar + SMART_STALL_LOCK + 480m Timer)
            # =================================================================
            if is_baseline:
                for bp in base_partials:
                    if not bp["done"] and lots > 1:
                        if (hj >= bp["px"]) if is_long else (lj <= bp["px"]):
                            bp["done"] = True
                            tl = min(bp["lots"], lots - 1)
                            if tl > 0:
                                realized_gross += s_mult * (bp["px"] - avg_entry) * (tl * LOT_SIZE)
                                realized_fees += (tl * LOT_SIZE) * bp["px"] * MAKER_FEE
                                lots -= tl
                                partial_done = True

                if mfe_r >= 1.25:
                    for w in sr_walls:
                        if (0.95 * w <= mfe_r <= 1.08 * w) and cur_r >= 1.10:
                            rej = ((cj < oj and (d5[j] < 0 or uw[j] >= 1.05 or cj < ema9[j])) if is_long else (cj > oj and (d5[j] > 0 or lw[j] >= 1.05 or cj > ema9[j]))) or ((j - peak_bar >= 2) and cur_r >= 0.88 * w and (opp_d5 or opp_mss))
                            if rej and (not sr_partial_done) and lots > 1:
                                sr_partial_done = True
                                tl = max(1, min(lots - 1, int(round(lots * 0.50))))
                                realized_gross += s_mult * (round(cj, 2) - avg_entry) * (tl * LOT_SIZE)
                                realized_fees += (tl * LOT_SIZE) * round(cj, 2) * TAKER_FEE
                                lots -= tl
                                partial_done = True
                                ns = _rtick_eth(avg_entry + s_mult * max(0.45, cur_r * 0.55) * exit_sd)
                                if (ns > cur_sl and ns < cj) if is_long else (ns < cur_sl and ns > cj):
                                    cur_sl, stage, stage_reason = ns, max(stage, 4), "SR_WALL_RUNNER_FLOOR"
                                break
                        elif mfe_r > 1.08 * w:
                            flip_sl = _rtick_eth(avg_entry + s_mult * (w * 0.82) * exit_sd)
                            if (flip_sl > cur_sl and flip_sl < cj) if is_long else (flip_sl < cur_sl and flip_sl > cj):
                                cur_sl, stage, stage_reason = flip_sl, 4, "SR_FLIP_FLOOR"

                if sig["tf"] in ("1m", "5m") and stage <= 1 and mfe_r >= 0.75 and (0.18 <= cur_r <= 0.26) and opp_mss and opp_d5:
                    exit_px, exit_idx, exit_reason = _rtick_eth(cj), j, "FAST_REVERSAL_SAVE"
                    break
                if bars_held >= 10 and mfe_r >= 1.15 and cur_r >= 0.45 and ((mfe_r - cur_r) >= 0.55) and opp_mss and opp_d5 and vz[j] >= 1.20:
                    if (not rev_partial_done) and lots > 1:
                        rev_partial_done = True
                        tl = max(1, min(lots - 1, int(round(lots * 0.50))))
                        realized_gross += s_mult * (_rtick_eth(cj) - avg_entry) * (tl * LOT_SIZE)
                        realized_fees += (tl * LOT_SIZE) * _rtick_eth(cj) * TAKER_FEE
                        lots -= tl
                        partial_done = True
                        ns = _rtick_eth(avg_entry + s_mult * max(0.35, cur_r * 0.55) * exit_sd)
                        if (ns > cur_sl and ns < cj) if is_long else (ns < cur_sl and ns > cj):
                            cur_sl, stage, stage_reason = ns, max(stage, 4), "REV_RUNNER_FLOOR"

                if stage <= 1 and mfe_r >= 0.65:
                    stalled = (j - peak_bar) >= 8
                    if (opp_mss and opp_d5) or (stalled and ema15_lost):
                        lock_px = _rtick_eth(avg_entry + s_mult * max(0.35 * exit_sd, fee_be_pts))
                        if (cj >= lock_px and lock_px > cur_sl) if is_long else (cj <= lock_px and lock_px < cur_sl):
                            cur_sl, stage, stage_reason = lock_px, max(stage, 1), "SMART_STALL_LOCK"

                if stage <= 1 and mfe_r >= 1.15:
                    be_px = _rtick_eth(avg_entry + s_mult * 0.42 * exit_sd)
                    if (be_px > cur_sl and be_px < cj) if is_long else (be_px < cur_sl and be_px > cj):
                        cur_sl, stage, stage_reason = be_px, 2, "BREAKEVEN"

                if mfe_r >= 1.35:
                    in_sr = ((rpos60[j] >= 0.88) if is_long else (rpos60[j] <= 0.12)) or any(0.92 * w <= mfe_r <= 1.05 * w for w in sr_walls)
                    keep_pct = 0.62 if in_sr else 0.52
                    cand_sl = avg_entry + s_mult * max(0.40, mfe_r * keep_pct) * exit_sd
                    if mfe_r >= 1.60:
                        sw_px = (float(sw20_l[j]) - 0.18 * exit_sd) if is_long else (float(sw20_h[j]) + 0.18 * exit_sd)
                        cand_sl = max(cand_sl, sw_px) if is_long else min(cand_sl, sw_px)
                    cand_sl = _rtick_eth(cand_sl)
                    if (cand_sl > cur_sl and cand_sl < cj) if is_long else (cand_sl < cur_sl and cand_sl > cj):
                        cur_sl, stage, stage_reason = cand_sl, 4, "RATCHET_TRAIL"

                if bars_held >= base_max_hold:
                    exit_px, exit_idx, exit_reason = _rtick_eth(cj), j, f"TIME_{base_max_hold}M"
                    break
                j += 1
                continue

            # =================================================================
            # UPGRADED 20-YEAR ETH + 17:ATLAS + 4:OWEN + 5-RULE LIQUIDITY ENGINE
            # =================================================================
            opp_votes = int(bear_votes[j]) if is_long else int(bull_votes[j])
            flow_with_us = bool(bull_flow_ok[j]) if is_long else bool(bear_flow_ok[j])
            if use_owen_macro:
                macro_with_us = bool(OWEN["macro_bull_flow"][j]) if is_long else bool(OWEN["macro_bear_flow"][j])
                macro_flip_against = bool(OWEN["macro_flip_against_long"][j]) if is_long else bool(OWEN["macro_flip_against_short"][j])
                if macro_flip_against:
                    opp_votes += 1
            else:
                macro_with_us = False
                macro_flip_against = False

            htf_room_pts = (float(H["next_htf_res"][j]) - cj) if is_long else (cj - float(H["next_htf_sup"][j]))
            htf_room_r = htf_room_pts / exit_sd
            near_major_wall = htf_room_pts <= (0.45 * exit_sd)

            liq_pool_rejecting = False
            stop_cascade_active = False
            if has_liq_magnet:
                lt_px = float(liq_target_px)
                if liq_touched_bar < 0 and ((hj >= lt_px) if is_long else (lj <= lt_px)):
                    liq_touched_bar = j

                if liq_touched_bar >= 0:
                    beyond_pool = (cj >= lt_px - 0.50) if is_long else (cj <= lt_px + 0.50)
                    back_inside = (cj < lt_px - 1.50) if is_long else (cj > lt_px + 1.50)
                    if (beyond_pool or htf_room_r >= 1.6) and (flow_with_us or macro_with_us) and opp_votes <= 1:
                        stop_cascade_active = True
                    elif (j - liq_touched_bar <= 4) and back_inside and (
                        ((cj < oj and (uw[j] >= 1.05 or opp_d5)) if is_long else (cj > oj and (lw[j] >= 1.05 or opp_d5)))
                        and opp_votes >= 3
                    ):
                        liq_pool_rejecting = True

                    if (s_mult * (cj - lt_px)) >= 0.85 * exit_sd:
                        retest_sl = _rtick_eth(lt_px - s_mult * (0.40 * exit_sd))
                        if (retest_sl > cur_sl and retest_sl < cj) if is_long else (retest_sl < cur_sl and retest_sl > cj):
                            cur_sl, stage, stage_reason = retest_sl, 4, "LIQ_BREAK_RETEST_FLOOR"

                if liq_touched_bar < 0 and is_liq_box and bars_held >= 90 and (-0.42 <= cur_r <= 0.12) and box_mid_px is not None:
                    below_mid = (cj < float(box_mid_px)) if is_long else (cj > float(box_mid_px))
                    if below_mid and (not flow_with_us) and (opp_votes >= 3 and macro_flip_against):
                        exit_px, exit_idx, exit_reason = _rtick_eth(cj), j, "TOXIC_COIL_SCRATCH"
                        break

            # A. 50% MAKER HALF-CUT vs ADAPTIVE HYBRID vs NO HALF-CUT
            if use_halfcut and (not partial_done) and lots >= 2 and halfcut_px is not None:
                hc_hit = (hj >= halfcut_px) if is_long else (lj <= halfcut_px)
                stall_hc = liq_pool_rejecting or ((cur_r >= 1.35) and (opp_votes >= 3 or macro_flip_against))
                if hc_hit or stall_hc:
                    is_maker_hc = bool(hc_hit and not stall_hc)
                    fill_hc = halfcut_px if is_maker_hc else _rtick_eth(cj)
                    cut_lots = max(1, lots // 2)
                    cut_qty = cut_lots * LOT_SIZE
                    realized_gross += s_mult * (fill_hc - avg_entry) * cut_qty
                    realized_fees += cut_qty * fill_hc * (MAKER_FEE if is_maker_hc else TAKER_FEE)
                    lots -= cut_lots
                    partial_done = True
                    be_runner = _rtick_eth(avg_entry + s_mult * 0.45 * exit_sd)
                    if (be_runner > cur_sl and be_runner < cj) if is_long else (be_runner < cur_sl and be_runner > cj):
                        cur_sl, stage, stage_reason = be_runner, max(stage, 2), "HALFCUT_BE_RUNNER"
            elif use_hybrid and (not partial_done) and lots >= 2 and halfcut_px is not None:
                open_air_tailwind = (
                    (stop_cascade_active or (htf_room_r >= 1.35))
                    and (flow_with_us or macro_with_us)
                    and (opp_votes <= 1)
                    and (not macro_flip_against)
                    and (not liq_pool_rejecting)
                )
                hc_hit = (hj >= halfcut_px) if is_long else (lj <= halfcut_px)
                stall_hc = liq_pool_rejecting or ((cur_r >= 1.40) and (opp_votes >= 3 or macro_flip_against))
                if stall_hc or (hc_hit and not open_air_tailwind):
                    is_maker_hc = bool(hc_hit and not stall_hc)
                    fill_hc = halfcut_px if is_maker_hc else _rtick_eth(cj)
                    cut_lots = max(1, lots // 2)
                    cut_qty = cut_lots * LOT_SIZE
                    realized_gross += s_mult * (fill_hc - avg_entry) * cut_qty
                    realized_fees += cut_qty * fill_hc * (MAKER_FEE if is_maker_hc else TAKER_FEE)
                    lots -= cut_lots
                    partial_done = True
                    be_runner = _rtick_eth(avg_entry + s_mult * 0.45 * exit_sd)
                    if (be_runner > cur_sl and be_runner < cj) if is_long else (be_runner < cur_sl and be_runner > cj):
                        cur_sl, stage, stage_reason = be_runner, max(stage, 2), "HALFCUT_BE_RUNNER"

            if liq_pool_rejecting and (not partial_done) and (opp_votes >= 3 and macro_flip_against):
                exit_px, exit_idx, exit_reason = _rtick_eth(cj), j, "LIQ_POOL_SPIKE_BANK_TP"
                break

            # B. $5-Capped Risk-Free Stop-Compress & Scale-Up OR Scratch & Flip
            if j in scaleup_map and bars_held >= 45:
                new_sig = scaleup_map[j]
                if new_sig["direction"] == sig["direction"] and (not scaled_up):
                    new_sl_d = float(new_sig["sl_dist"])
                    cand_new_sl = _rtick_eth(cj - s_mult * new_sl_d)
                    if (cand_new_sl > cur_sl and cand_new_sl < cj) if is_long else (cand_new_sl < cur_sl and cand_new_sl > cj):
                        ex_risk = max(0.0, s_mult * (avg_entry - cand_new_sl) * (lots * LOT_SIZE))
                        freed = BASE_RISK_USD - ex_risk
                        if freed >= 1.50:
                            add_l = _size_eth_lots(freed, new_sl_d, cj, eq)
                            if add_l >= 1:
                                tot_l = lots + add_l
                                new_avg = round((lots * avg_entry + add_l * cj) / tot_l, 2)
                                safe_be = (cand_new_sl >= new_avg + fee_be_pts) if is_long else (cand_new_sl <= new_avg - fee_be_pts)
                                if safe_be or stage == 0:
                                    cur_sl = cand_new_sl
                                    avg_entry = new_avg
                                    realized_fees += (add_l * LOT_SIZE) * cj * MAKER_FEE
                                    lots = tot_l
                                    initial_lots += add_l
                                    scaled_up = True
                                    stage_reason = "SCALEUP_COMPRESSED_SL"
                elif new_sig.get("is_atlas") and new_sig["direction"] != sig["direction"] and cur_r <= 0.45 and (not partial_done) and stage == 0:
                    exit_px, exit_idx, exit_reason = _rtick_eth(cj), j, "SCRATCH_AND_FLIP"
                    break

            # C. 24/7 ETH Smart Time Engine (Respect 5h Consolidation Coils; NEVER Time-Stop Profitable Runners!)
            coil_bars = 300
            stale_bars = 480
            in_profit_trend = (cur_r >= 0.25) or (mfe_r >= 0.85) or partial_done or (stage >= 1)
            if (not in_profit_trend) and bars_held >= coil_bars and (-0.28 <= cur_r <= 0.15) and (mfe_r < 0.65):
                htf_back = (H["active_d_hammer_bull"][j] or H["near_htf_sup"][j]) if is_long else (H["active_d_star_bear"][j] or H["near_htf_res"][j])
                if (not flow_with_us) and (not htf_back) and (opp_votes >= 3 and macro_flip_against):
                    exit_px, exit_idx, exit_reason = _rtick_eth(cj), j, "SCRATCH_DEAD_SIDEWAYS"
                    break
                elif (not box_hugged) and (not htf_back) and (not macro_with_us) and (not has_liq_magnet):
                    hug_sl = _rtick_eth((float(sw60_l[j]) - HUG_BUF_PTS) if is_long else (float(sw60_h[j]) + HUG_BUF_PTS))
                    if (hug_sl > cur_sl and hug_sl < cj) if is_long else (hug_sl < cur_sl and hug_sl > cj):
                        cur_sl, box_hugged, stage_reason = hug_sl, True, "SIDEWAYS_BOX_HUG_SL"

            if (not in_profit_trend) and bars_held >= stale_bars and cur_r <= 0.10:
                exit_px, exit_idx, exit_reason = _rtick_eth(cj), j, "STALE_NON_PROFIT_EXIT"
                break

            # D. ETH Fast Reversal Save + 4:OWEN Cross-Asset Wall Protection
            if sig["tf"] in ("1m", "5m") and stage <= 1 and mfe_r >= (0.88 if has_liq_magnet else 0.75) and (0.18 <= cur_r <= 0.26) and opp_mss and opp_d5:
                exit_px, exit_idx, exit_reason = _rtick_eth(cj), j, "FAST_REVERSAL_SAVE"
                break

            if cur_r >= 1.55 and near_major_wall and (opp_votes >= 3 and (macro_flip_against or not use_owen_macro)):
                exit_px, exit_idx, exit_reason = _rtick_eth(cj), j, "HTF_SR_OWEN_MACRO_TP"
                break

            # E. Zone-Aware Smart Stall Lock
            if stage <= 1:
                st_trig = 0.76 if has_liq_magnet else 0.65
                st_bars = 13 if has_liq_magnet else (10 if is_atlas else 8)
                if mfe_r >= st_trig:
                    stalled = (j - peak_bar) >= st_bars
                    if (opp_mss and opp_d5 and (not has_liq_magnet or mfe_r >= 0.90)) or (stalled and ema15_lost):
                        lock_px = _rtick_eth(avg_entry + s_mult * max(0.35 * exit_sd, fee_be_pts))
                        if (cj >= lock_px and lock_px > cur_sl) if is_long else (cj <= lock_px and lock_px < cur_sl):
                            cur_sl, stage, stage_reason = lock_px, max(stage, 1), "SMART_STALL_LOCK"

            # F. Breakeven (ALWAYS active >= 1.15R!) + Dead-Gap Bridge + S/R Flip + Breakout-Confirmed Retest Trail
            if stage < 2 and mfe_r >= 1.15:
                be_px = _rtick_eth(avg_entry + s_mult * 0.42 * exit_sd)
                if (be_px > cur_sl and be_px < cj) if is_long else (be_px < cur_sl and be_px > cj):
                    cur_sl, stage = be_px, 2
                    if not stage_reason or stage_reason == "SMART_STALL_LOCK":
                        stage_reason = "BREAKEVEN_LOCK"

            # Verified 1.15R -> 1.35R Dead-Gap Bridge (Steps passive floor from 0.42R -> 0.50*MFE after 10m+ stall & dual delta flip)
            if use_liq_sniper and stage in (1, 2) and (1.15 <= mfe_r < 1.35) and (j - peak_bar >= 10):
                if ema15_lost and opp_d5 and opp_d15:
                    gap_sl = _rtick_eth(avg_entry + s_mult * (0.50 * mfe_r * exit_sd))
                    if (gap_sl > cur_sl and gap_sl < cj) if is_long else (gap_sl < cur_sl and gap_sl > cj):
                        cur_sl, stage_reason = gap_sl, "GAP_BRIDGE_LOCK"

            broke_past_pool = has_liq_magnet and (liq_touched_bar >= 0) and (
                peak_fav >= (abs(float(liq_target_px) - e_px) + 0.25 * exit_sd)
            )
            in_retest_grace = broke_past_pool and (j - liq_touched_bar <= 15) and (not liq_pool_rejecting) and (not macro_flip_against)

            if mfe_r >= 1.25 and (not in_retest_grace):
                for w in sr_walls:
                    if mfe_r > 1.08 * w and not ((htf_room_r >= 2.6 or stop_cascade_active) and macro_with_us):
                        flip_sl = _rtick_eth(avg_entry + s_mult * (w * 0.82) * exit_sd)
                        if (flip_sl > cur_sl and flip_sl < cj) if is_long else (flip_sl < cur_sl and flip_sl > cj):
                            cur_sl, stage, stage_reason = flip_sl, 4, "SR_FLIP_FLOOR"

            if mfe_r >= 1.35:
                in_sr = ((rpos60[j] >= 0.88) if is_long else (rpos60[j] <= 0.12)) or any(0.92 * w <= mfe_r <= 1.05 * w for w in sr_walls)
                if partial_done:
                    keep_pct = 0.65 if (near_major_wall or mfe_r >= 5.2 or macro_flip_against) else (0.45 if (macro_with_us or stop_cascade_active) else 0.49)
                    cand_sl = avg_entry + s_mult * max(0.45, mfe_r * keep_pct) * exit_sd
                    if H["is_m30_close"][j]:
                        k30_now = int(H["m30_idx_map"][j])
                        if k30_now >= 4:
                            a30_now = float(H["atr30"][k30_now])
                            sw30_px = (float(H["sw3_l30"][k30_now - 1]) - 0.22 * a30_now) if is_long else (float(H["sw3_h30"][k30_now - 1]) + 0.22 * a30_now)
                            cand_sl = max(cand_sl, sw30_px) if is_long else min(cand_sl, sw30_px)
                    cand_sl = _rtick_eth(cand_sl)
                    if (cand_sl > cur_sl and cand_sl < cj) if is_long else (cand_sl < cur_sl and cand_sl > cj):
                        cur_sl, stage, stage_reason = cand_sl, 4, "HALFCUT_RUNNER_TRAIL"
                else:
                    if in_retest_grace:
                        keep_pct = 0.49
                    elif (htf_room_r >= 2.4 or stop_cascade_active) and (flow_with_us or macro_with_us) and opp_votes <= 1 and not macro_flip_against:
                        keep_pct = 0.49 if (macro_with_us or stop_cascade_active) else 0.51
                    elif near_major_wall or macro_flip_against or in_sr:
                        keep_pct = 0.62
                    else:
                        keep_pct = 0.52
                    cand_sl = avg_entry + s_mult * max(0.40, mfe_r * keep_pct) * exit_sd
                    if (
                        mfe_r >= 1.60
                        and (not is_atlas)
                        and (not in_retest_grace)
                        and not ((htf_room_r >= 2.6 or stop_cascade_active) and (macro_with_us or flow_with_us) and mfe_r < 3.4)
                    ):
                        sw_px = (float(sw20_l[j]) - 0.18 * exit_sd) if is_long else (float(sw20_h[j]) + 0.18 * exit_sd)
                        cand_sl = max(cand_sl, sw_px) if is_long else min(cand_sl, sw_px)
                    cand_sl = _rtick_eth(cand_sl)
                    if (cand_sl > cur_sl and cand_sl < cj) if is_long else (cand_sl < cur_sl and cand_sl > cj):
                        cur_sl, stage, stage_reason = cand_sl, 4, "FULL_HOLD_ADAPTIVE_TRAIL"

            j += 1

        if j >= n:
            exit_idx = n - 1
            exit_px = _rtick_eth(c[-1])
            exit_reason = "END_OF_DATA"
            exit_is_maker = False

        rem_qty = lots * LOT_SIZE
        rem_gross = s_mult * (exit_px - avg_entry) * rem_qty
        rem_fee = rem_qty * exit_px * (MAKER_FEE if exit_is_maker else TAKER_FEE)
        gross_usd = round(realized_gross + rem_gross, 2)
        fee_usd = round(realized_fees + rem_fee, 2)
        net_usd = round(gross_usd - fee_usd, 2)
        eq = round(eq + net_usd, 2)

        full_reason = f"50PCT_HALFCUT+{exit_reason}" if (partial_done and "HALFCUT" not in exit_reason and not is_baseline) else exit_reason
        dt_ent, dt_ext = times[e_idx], times[exit_idx]
        d_str = dt_ent.strftime("%Y-%m-%d")

        trades.append({
            "profile_id": profile_id,
            "id": len(trades) + 1,
            "entry_idx": int(e_idx),
            "exit_idx": int(exit_idx),
            "entry_time": dt_ent.strftime("%Y-%m-%d %H:%M UTC"),
            "exit_time": dt_ext.strftime("%Y-%m-%d %H:%M UTC"),
            "date": d_str,
            "day_of_week": dt_ent.strftime("%a"),
            "is_oos": bool(d_str >= OOS_SPLIT_DATE),
            "direction": sig["direction"],
            "tf": sig["tf"],
            "setup_agent": sig["setup_agent"],
            "playbook": sig.get("playbook", ""),
            "htf_reason": sig.get("htf_reason", ""),
            "session": sig.get("session_tag", "ASIA"),
            "owen_macro_score": round(float(OWEN["owen_score"][e_idx]), 2),
            "entry_price": e_px,
            "exit_price": exit_px,
            "sl_dist": sl_dist,
            "lots": int(initial_lots),
            "liq_target_px": round(float(liq_target_px), 2) if liq_target_px is not None else None,
            "liq_touched": bool(liq_touched_bar >= 0),
            "partial_50pct": bool(partial_done),
            "scaled_up": bool(scaled_up),
            "move_pts": round(s_mult * (exit_px - e_px), 2),
            "peak_pts": round(peak_fav, 2),
            "r_multiple": round(net_usd / BASE_RISK_USD, 2),
            "gross_pnl_usd": gross_usd,
            "fee_usd": fee_usd,
            "net_pnl_usd": net_usd,
            "equity_after": eq,
            "hold_mins": int(exit_idx - e_idx),
            "exit_reason": full_reason,
        })

        k = exit_idx if exit_reason == "SCRATCH_AND_FLIP" else (exit_idx + 1)

    for idx_t in range(1, len(trades)):
        assert trades[idx_t]["entry_idx"] >= trades[idx_t - 1]["exit_idx"], f"Overlap in {profile_id}"

    res = summarize_profile(profile_id, trades)
    res["summary"]["owen_vetoed"] = owen_vetoed
    return res


def _sub_metrics(trs: list[dict]) -> dict:
    if not trs:
        return {"trades": 0, "wins": 0, "losses": 0, "wr_pct": 0.0, "pf": 0.0, "net_pnl_usd": 0.0}
    w = [t for t in trs if t["net_pnl_usd"] > 0]
    l_ = [t for t in trs if t["net_pnl_usd"] <= 0]
    gw = sum(t["net_pnl_usd"] for t in w)
    gl = abs(sum(t["net_pnl_usd"] for t in l_))
    return {
        "trades": len(trs),
        "wins": len(w),
        "losses": len(l_),
        "wr_pct": round(len(w) / len(trs) * 100.0, 2),
        "pf": round(gw / gl, 2) if gl > 0 else 99.0,
        "net_pnl_usd": round(sum(t["net_pnl_usd"] for t in trs), 2),
    }


def summarize_profile(profile_id: str, trades: list[dict]) -> dict:
    n_t = len(trades)
    wins = [t for t in trades if t["net_pnl_usd"] > 0]
    losses = [t for t in trades if t["net_pnl_usd"] <= 0]
    gw = sum(t["net_pnl_usd"] for t in wins)
    gl = abs(sum(t["net_pnl_usd"] for t in losses))
    pf = round(gw / gl, 2) if gl > 0 else 99.0

    eq, pk, max_dd_usd, max_dd_pct = START_EQUITY, START_EQUITY, 0.0, 0.0
    eq_curve = [{"idx": 0, "date": trades[0]["date"] if trades else "2026-10-08", "eq": START_EQUITY, "dd_pct": 0.0}]
    daily_pnl = defaultdict(float)
    for i, t in enumerate(trades, 1):
        eq = round(eq + t["net_pnl_usd"], 2)
        pk = max(pk, eq)
        dd_u = pk - eq
        dd_p = (dd_u / pk * 100.0) if pk > 0 else 0.0
        max_dd_usd = max(max_dd_usd, dd_u)
        max_dd_pct = max(max_dd_pct, dd_p)
        daily_pnl[t["date"]] = round(daily_pnl[t["date"]] + t["net_pnl_usd"], 2)
        eq_curve.append({"idx": i, "date": t["date"], "eq": eq, "dd_pct": round(-dd_p, 2)})

    is_trs = [t for t in trades if not t["is_oos"]]
    oos_trs = [t for t in trades if t["is_oos"]]
    liq_trs = [t for t in trades if t["setup_agent"] == "5:LEO_x_7:NINA" or t["liq_target_px"] is not None]
    atlas_trs = [t for t in trades if t["setup_agent"] == "17:ATLAS"]

    by_session = {}
    for s_key in ("ASIA", "LONDON", "NEW_YORK"):
        st = [t for t in trades if s_key in str(t["session"]).upper() or (s_key == "NEW_YORK" and "NY" in str(t["session"]).upper())]
        by_session[s_key] = _sub_metrics(st)

    return {
        "profile_id": profile_id,
        "summary": {
            "trades": n_t,
            "wins": len(wins),
            "losses": len(losses),
            "wr_pct": round(len(wins) / n_t * 100.0, 2) if n_t else 0.0,
            "pf": pf,
            "gross_pnl_usd": round(sum(t["gross_pnl_usd"] for t in trades), 2),
            "fee_usd": round(sum(t["fee_usd"] for t in trades), 2),
            "net_pnl_usd": round(sum(t["net_pnl_usd"] for t in trades), 2),
            "end_equity": round(eq, 2),
            "return_pct": round(eq - START_EQUITY, 2),
            "max_dd_usd": round(max_dd_usd, 2),
            "max_dd_pct": round(max_dd_pct, 2),
            "avg_win_usd": round(gw / len(wins), 2) if wins else 0.0,
            "avg_loss_usd": round(-gl / len(losses), 2) if losses else 0.0,
            "best_trade_usd": round(max((t["net_pnl_usd"] for t in trades), default=0.0), 2),
            "max_r": round(max((t["r_multiple"] for t in trades), default=0.0), 2),
            "max_peak_pts": round(max((t["peak_pts"] for t in trades), default=0.0), 1),
            "halfcut_count": sum(1 for t in trades if t["partial_50pct"]),
            "scaleup_count": sum(1 for t in trades if t["scaled_up"]),
            "active_days": len(daily_pnl),
            "profitable_days": sum(1 for v in daily_pnl.values() if v > 0),
            "is_stats": _sub_metrics(is_trs),
            "oos_stats": _sub_metrics(oos_trs),
            "liq_box_stats": _sub_metrics(liq_trs),
            "atlas_stats": _sub_metrics(atlas_trs),
            "by_session": by_session,
            "exit_counts": dict(Counter(t["exit_reason"] for t in trades).most_common(12)),
        },
        "daily_pnl": [{"date": k, "net": daily_pnl[k]} for k in sorted(daily_pnl.keys())],
        "trades": trades,
        "equity_curve": eq_curve,
    }


def render_eth_and_unified_html(report: dict, gold_rep: dict | None, btc_rep: dict | None) -> tuple[str, str, dict]:
    pm = report["profiles_meta"]
    res = report["results"]
    base_s = res["P0_LIVE_BASELINE"]["summary"]

    max_net_id = max(res.keys(), key=lambda pid: res[pid]["summary"]["net_pnl_usd"])
    ms = res[max_net_id]["summary"]

    rows_html = []
    for pid, meta in pm.items():
        s = res[pid]["summary"]
        delta_vs_base = round(s["net_pnl_usd"] - base_s["net_pnl_usd"], 2)
        d_badge = (
            f"<span style='color:#4ade80;font-size:11px;font-weight:700;'> (+${delta_vs_base:.2f})</span>"
            if delta_vs_base > 0
            else (f"<span style='color:#f87171;font-size:11px;'> (${delta_vs_base:+.2f})</span>" if delta_vs_base < 0 else "")
        )
        rows_html.append(f"""
        <tr onclick="selectProfile('{pid}')" style="cursor:pointer;">
          <td>
            <span style="display:inline-block;width:10px;height:10px;border-radius:50%;background:{meta['color']};margin-right:8px;"></span>
            <b>{meta['label']}</b>
            <div style="font-size:11px;color:#94a3b8;margin-top:3px;">{meta['desc']}</div>
          </td>
          <td style="text-align:right;">{s['trades']}</td>
          <td style="text-align:right;color:#38bdf8;font-weight:700;">{s['wr_pct']:.2f}%</td>
          <td style="text-align:right;color:#fbbf24;font-weight:700;">{s['pf']:.2f}</td>
          <td style="text-align:right;color:#94a3b8;">+${s['gross_pnl_usd']:.2f}</td>
          <td style="text-align:right;color:#f87171;">-${s['fee_usd']:.2f}</td>
          <td style="text-align:right;color:#4ade80;font-weight:800;font-size:15px;">+${s['net_pnl_usd']:.2f}{d_badge}</td>
          <td style="text-align:right;font-weight:800;">${s['end_equity']:.2f}</td>
          <td style="text-align:right;color:#fb7185;">-{s['max_dd_pct']:.2f}% (-${s['max_dd_usd']:.2f})</td>
          <td style="text-align:right;color:#a7f3d0;">+${s['is_stats']['net_pnl_usd']:.2f} / +${s['oos_stats']['net_pnl_usd']:.2f}</td>
          <td style="text-align:right;">+${s['best_trade_usd']:.2f} ({s['max_r']:+.1f}R)</td>
          <td style="text-align:right;">{s['liq_box_stats']['trades']}T (+${s['liq_box_stats']['net_pnl_usd']:.2f})</td>
          <td style="text-align:right;">{s['owen_vetoed']} veto · {s['halfcut_count']} HC</td>
        </tr>""")

    # Build Unified 3-Asset Master Summary if Gold & BTC reports exist in `port 5059/data/`
    unified_rows_html = []
    unified_summary = {}
    if gold_rep and btc_rep:
        g_res = gold_rep["results"]
        b_res = btc_rep["results"]
        base_3_net = round(
            g_res["P0_LIVE_BASELINE"]["summary"]["net_pnl_usd"]
            + b_res["P0_LIVE_BASELINE"]["summary"]["net_pnl_usd"]
            + res["P0_LIVE_BASELINE"]["summary"]["net_pnl_usd"],
            2,
        )
        for pid, meta in pm.items():
            sg = g_res[pid]["summary"]
            sb = b_res[pid]["summary"]
            se = res[pid]["summary"]
            tot_t = sg["trades"] + sb["trades"] + se["trades"]
            tot_w = sg["wins"] + sb["wins"] + se["wins"]
            tot_net = round(sg["net_pnl_usd"] + sb["net_pnl_usd"] + se["net_pnl_usd"], 2)
            tot_oos = round(sg["oos_stats"]["net_pnl_usd"] + sb["oos_stats"]["net_pnl_usd"] + se["oos_stats"]["net_pnl_usd"], 2)
            tot_fee = round(sg["fee_usd"] + sb["fee_usd"] + se["fee_usd"], 2)
            alpha_u = round(tot_net - base_3_net, 2)
            unified_summary[pid] = {
                "label": meta["label"],
                "trades": tot_t,
                "wr_pct": round(tot_w / max(tot_t, 1) * 100.0, 2),
                "gold_net": sg["net_pnl_usd"],
                "btc_net": sb["net_pnl_usd"],
                "eth_net": se["net_pnl_usd"],
                "oos_total_net": tot_oos,
                "total_fees": tot_fee,
                "total_net_pnl_usd": tot_net,
                "alpha_vs_baseline_usd": alpha_u,
                "combined_100_end_equity": round(100.0 + tot_net, 2),
            }
            a_str = f" <span style='color:#4ade80;font-size:11px;'>(+${alpha_u:.2f})</span>" if alpha_u > 0 else ""
            unified_rows_html.append(f"""
            <tr>
              <td><span style="display:inline-block;width:10px;height:10px;border-radius:50%;background:{meta['color']};margin-right:8px;"></span><b>{meta['label']}</b></td>
              <td style="text-align:right;">{tot_t}</td>
              <td style="text-align:right;color:#38bdf8;font-weight:700;">{(tot_w/max(tot_t,1)*100):.2f}%</td>
              <td style="text-align:right;color:#fbbf24;font-weight:700;">+${sg['net_pnl_usd']:.2f}</td>
              <td style="text-align:right;color:#f59e0b;font-weight:700;">+${sb['net_pnl_usd']:.2f}</td>
              <td style="text-align:right;color:#c084fc;font-weight:700;">+${se['net_pnl_usd']:.2f}</td>
              <td style="text-align:right;color:#a7f3d0;">+${tot_oos:.2f}</td>
              <td style="text-align:right;color:#f87171;">-${tot_fee:.2f}</td>
              <td style="text-align:right;color:#4ade80;font-weight:800;font-size:15px;">+${tot_net:.2f}{a_str}</td>
              <td style="text-align:right;font-weight:800;font-size:15px;">${100.0 + tot_net:.2f}</td>
            </tr>""")

    p0 = res["P0_LIVE_BASELINE"]["summary"]["net_pnl_usd"]
    p1 = res["P1_PLUS_ATLAS_LIFECYCLE"]["summary"]["net_pnl_usd"]
    p2 = res["P2_PLUS_OWEN_MACRO"]["summary"]["net_pnl_usd"]
    p3 = res["P3_FULL_20YR_NO_HALFCUT"]["summary"]["net_pnl_usd"]

    payload_js = json.dumps({
        "meta": pm,
        "champ_id": max_net_id,
        "profiles": {
            k: {
                "summary": v["summary"],
                "equity_curve": v["equity_curve"],
                "daily_pnl": v["daily_pnl"],
                "trades": v["trades"],
            }
            for k, v in res.items()
        },
    })

    eth_html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>PORT 5059 · Ethereum (ETHUSD) + 3-Asset Master Institutional Backtest Report (Oct 8 – Nov 28, 2026)</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
  :root {{ --bg:#080c14; --card:#0f172a; --border:#1e293b; --muted:#94a3b8; --text:#f1f5f9; --green:#4ade80; --purple:#c084fc; --blue:#38bdf8; --red:#fb7185; }}
  * {{ box-sizing:border-box; }}
  body {{ background:var(--bg); color:var(--text); font-family:Inter,system-ui,-apple-system,sans-serif; margin:0; padding:24px; }}
  .wrap {{ max-width:1520px; margin:0 auto; }}
  .hdr {{ display:flex; justify-content:space-between; align-items:flex-start; gap:16px; flex-wrap:wrap; margin-bottom:20px; padding:20px 24px; background:linear-gradient(135deg,#0f172a 0%,#1e1b4b 100%); border:1px solid #334155; border-radius:14px; }}
  .badge {{ display:inline-block; padding:4px 10px; border-radius:999px; font-size:11px; font-weight:700; letter-spacing:0.4px; background:#1e293b; color:#c084fc; border:1px solid #475569; margin-right:6px; }}
  .badge-safe {{ background:rgba(74,222,128,0.12); color:#4ade80; border-color:rgba(74,222,128,0.35); }}
  h1 {{ font-size:22px; margin:8px 0 6px; }}
  .sub {{ font-size:13px; color:var(--muted); }}
  .kpis {{ display:grid; grid-template-columns:repeat(6,1fr); gap:14px; margin-bottom:20px; }}
  .kpi {{ background:var(--card); border:1px solid var(--border); border-radius:12px; padding:16px; }}
  .kpi .lbl {{ font-size:11px; color:var(--muted); text-transform:uppercase; letter-spacing:0.5px; }}
  .kpi .val {{ font-size:24px; font-weight:800; margin-top:6px; }}
  .kpi .hint {{ font-size:11px; color:var(--muted); margin-top:4px; }}
  .tabs {{ display:flex; gap:8px; margin-bottom:18px; flex-wrap:wrap; }}
  .tab-btn {{ background:#111827; color:#cbd5e1; border:1px solid #334155; padding:10px 18px; border-radius:10px; font-weight:700; font-size:13px; cursor:pointer; }}
  .tab-btn.active {{ background:#a855f7; color:#fff; border-color:#a855f7; }}
  .tab-pane {{ display:none; }}
  .tab-pane.active {{ display:block; }}
  .card {{ background:var(--card); border:1px solid var(--border); border-radius:12px; padding:20px; margin-bottom:20px; overflow-x:auto; }}
  h2 {{ font-size:16px; margin:0 0 14px; color:#f8fafc; }}
  table {{ width:100%; border-collapse:collapse; font-size:12.5px; }}
  th {{ text-align:left; padding:10px 8px; border-bottom:1px solid #334155; color:var(--muted); font-size:11px; text-transform:uppercase; white-space:nowrap; }}
  td {{ padding:10px 8px; border-bottom:1px solid #1e293b; vertical-align:middle; }}
  tr:hover td {{ background:rgba(168,85,247,0.06); }}
  .grid2 {{ display:grid; grid-template-columns:1fr 1fr; gap:18px; }}
  .grid3 {{ display:grid; grid-template-columns:repeat(3,1fr); gap:16px; }}
  .pill {{ padding:3px 8px; border-radius:6px; font-size:11px; font-weight:700; }}
  .pill-l {{ background:rgba(74,222,128,0.15); color:#4ade80; }}
  .pill-s {{ background:rgba(251,113,133,0.15); color:#fb7185; }}
  .ctrl-bar {{ display:flex; gap:10px; align-items:center; flex-wrap:wrap; margin-bottom:14px; }}
  select {{ background:#090d16; color:#f1f5f9; border:1px solid #334155; border-radius:8px; padding:8px 12px; font-size:12.5px; }}
  @media (max-width:1100px) {{ .kpis {{ grid-template-columns:repeat(2,1fr); }} .grid2, .grid3 {{ grid-template-columns:1fr; }} }}
</style>
</head>
<body>
<div class="wrap">
  <div class="hdr">
    <div>
      <div>
        <span class="badge">PORT 5059 · ETHEREUM + 3-ASSET INSTITUTIONAL LAB</span>
        <span class="badge">24/7 REAL DELTA L2 + LIVE BTC LEAD-LAG (OCT 8 – NOV 28, 2026)</span>
        <span class="badge badge-safe">GITHUB &amp; VPS 100% UNTOUCHED</span>
      </div>
      <h1>Ethereum (ETHUSD) — 20-Year Institutional Trader Upgrade &amp; Liquidation-Hunt Backtest</h1>
      <div class="sub">
        17:ATLAS (D/W/M S/R + Daily Hammer + 30m PA) &bull; 4:OWEN (52% Live BTC Lead-Lag + 28% NQ=F - 20% DXY) &bull;
        5:LEO &times; 7:NINA 5-Rule Liquidation-Cascade Engine &bull; $100 Start &bull; $5.00 Risk &bull; 0.02%M / 0.05%T Delta Fee
      </div>
    </div>
    <div style="text-align:right;">
      <div style="font-size:11px;color:var(--muted);">DATA WINDOW</div>
      <div style="font-size:14px;font-weight:700;color:#c084fc;">2026-10-08 &rarr; {report['meta']['end_utc'][:16]} UTC</div>
      <div style="font-size:11px;color:var(--muted);margin-top:2px;">{report['meta']['bars_oct8_to_now']:,} 1m Bars &bull; IS Oct 8–Nov 5 / OOS Nov 6–28</div>
    </div>
  </div>

  <div class="kpis">
    <div class="kpi">
      <div class="lbl">Max ETH Net Profit ($100)</div>
      <div class="val" style="color:var(--green);">+${ms['net_pnl_usd']:.2f}</div>
      <div class="hint">Baseline: +${base_s['net_pnl_usd']:.2f} (<b>+${ms['net_pnl_usd'] - base_s['net_pnl_usd']:.2f} Alpha</b>)</div>
    </div>
    <div class="kpi">
      <div class="lbl">End ETH Account Equity</div>
      <div class="val" style="color:#c084fc;">${ms['end_equity']:.2f}</div>
      <div class="hint">{ms['trades']} Trades &bull; {ms['active_days']} Active 24/7 Days</div>
    </div>
    <div class="kpi">
      <div class="lbl">Champion WR / PF</div>
      <div class="val" style="color:var(--blue);">{ms['wr_pct']:.1f}% <span style="font-size:16px;color:#fbbf24;">PF {ms['pf']:.2f}</span></div>
      <div class="hint">Baseline PF: {base_s['pf']:.2f}</div>
    </div>
    <div class="kpi">
      <div class="lbl">Max Equity Drawdown</div>
      <div class="val" style="color:var(--red);">-{ms['max_dd_pct']:.2f}%</div>
      <div class="hint">-${ms['max_dd_usd']:.2f} Peak-to-Valley ($5 Risk)</div>
    </div>
    <div class="kpi">
      <div class="lbl">Liquidation-Box Trades</div>
      <div class="val" style="color:#c084fc;">{ms['liq_box_stats']['trades']}T <span style="font-size:15px;color:var(--green);">+${ms['liq_box_stats']['net_pnl_usd']:.2f}</span></div>
      <div class="hint">WR {ms['liq_box_stats']['wr_pct']:.1f}% &bull; PF {ms['liq_box_stats']['pf']:.2f}</div>
    </div>
    <div class="kpi">
      <div class="lbl">Largest ETH Runner</div>
      <div class="val" style="color:var(--green);">+${ms['best_trade_usd']:.2f}</div>
      <div class="hint">+{ms['max_peak_pts']:.1f} pts (+{ms['max_r']:.1f}R on $5 Risk)</div>
    </div>
  </div>

  <div class="tabs">
    <button class="tab-btn active" onclick="showTab('tab-leader', this)">1. ETH Strategy &amp; Ablation Leaderboard</button>
    <button class="tab-btn" onclick="showTab('tab-unified', this)">2. Unified 3-Asset Master (GOLD + BTC + ETH)</button>
    <button class="tab-btn" onclick="showTab('tab-charts', this)">3. Equity, Drawdown &amp; Daily P&amp;L</button>
    <button class="tab-btn" onclick="showTab('tab-forensics', this)">4. Liquidation-Hunt &amp; BTC Lead-Lag Forensics</button>
    <button class="tab-btn" onclick="showTab('tab-journal', this)">5. Full ETH Trade Journal</button>
  </div>

  <div id="tab-leader" class="tab-pane active">
    <div class="card">
      <h2>Ethereum (ETHUSD) Head-to-Head Comparison: Live Baseline vs. 20-Year Institutional Upgrades (Click Row to Inspect)</h2>
      <table>
        <thead>
          <tr>
            <th>Strategy Profile</th>
            <th style="text-align:right;">Trades</th>
            <th style="text-align:right;">Win Rate</th>
            <th style="text-align:right;">PF</th>
            <th style="text-align:right;">Gross</th>
            <th style="text-align:right;">Delta Fee</th>
            <th style="text-align:right;">Net Profit (vs Base)</th>
            <th style="text-align:right;">End Eq</th>
            <th style="text-align:right;">Max DD</th>
            <th style="text-align:right;">IS / Unseen OOS</th>
            <th style="text-align:right;">Best Trade</th>
            <th style="text-align:right;">Liq-Box Alpha</th>
            <th style="text-align:right;">Owen Veto / HC</th>
          </tr>
        </thead>
        <tbody>{"".join(rows_html)}</tbody>
      </table>
    </div>

    <div class="grid3">
      <div class="card">
        <h2>Upgrade Step 1: + 17:ATLAS &amp; 24/7 Runner Hold</h2>
        <div style="font-size:22px;font-weight:800;color:#fbbf24;">{p1 - p0:+.2f} USD</div>
        <p style="font-size:12.5px;color:var(--muted);line-height:1.55;">
          Replaces the 480m hard winner timer with causal Monthly/Weekly/Daily 00:00 UTC Maker targets (0.02% fee),
          $100 round-number front-running, unbroken Daily Hammer/Star memory, and 30m base-launch snipers.
        </p>
      </div>
      <div class="card">
        <h2>Upgrade Step 2: + 4:OWEN Live BTC Lead-Lag</h2>
        <div style="font-size:22px;font-weight:800;color:var(--blue);">{p2 - p1:+.2f} USD</div>
        <p style="font-size:12.5px;color:var(--muted);line-height:1.55;">
          Because ETH lags Bitcoin, feeding 52% live BTCUSD impulse + 28% NQ=F Nasdaq 100 - 20% DXY directly lifts
          Win Rate, Profit Factor, and runner retention!
        </p>
      </div>
      <div class="card">
        <h2>Upgrade Step 3: + 5-Rule Liquidation-Cascade Engine</h2>
        <div style="font-size:22px;font-weight:800;color:var(--green);">{p3 - p2:+.2f} USD</div>
        <p style="font-size:12.5px;color:var(--muted);line-height:1.55;">
          Maps multi-touch 2H-4H ETH consolidation coils, protects mid-box breathing room while locking +0.42R
          Breakeven at 1.15R, and holds a Breakout-Confirmed Retest Cushion through S/R retests!
        </p>
      </div>
    </div>
  </div>

  <div id="tab-unified" class="tab-pane">
    <div class="card">
      <h2>Unified 3-Asset Institutional Portfolio Inside Port 5059 (GOLD + BTC + ETH Combined on $100 Start Equity · Oct 8 – Nov 28, 2026)</h2>
      <table>
        <thead>
          <tr>
            <th>Port 5059 Architecture</th>
            <th style="text-align:right;">Total Trades</th>
            <th style="text-align:right;">Combined WR</th>
            <th style="text-align:right;">GOLD Net</th>
            <th style="text-align:right;">BTC Net</th>
            <th style="text-align:right;">ETH Net</th>
            <th style="text-align:right;">Unseen OOS Net</th>
            <th style="text-align:right;">Total Fees</th>
            <th style="text-align:right;">Combined Net Profit</th>
            <th style="text-align:right;">$100 &rarr; End Equity</th>
          </tr>
        </thead>
        <tbody>{"".join(unified_rows_html)}</tbody>
      </table>
    </div>
  </div>

  <div id="tab-charts" class="tab-pane">
    <div class="grid2">
      <div class="card"><h2>Cumulative ETHUSD Equity Curves ($100 Start)</h2><canvas id="eqChart" height="175"></canvas></div>
      <div class="card"><h2>Underwater Drawdown (%)</h2><canvas id="ddChart" height="175"></canvas></div>
    </div>
    <div class="card">
      <div class="ctrl-bar">
        <h2 style="margin:0;">Daily Net P&amp;L Histogram (24/7 UTC):</h2>
        <select id="dailyProfSel" onchange="renderDailyChart()"></select>
      </div>
      <canvas id="dailyChart" height="95"></canvas>
    </div>
  </div>

  <div id="tab-forensics" class="tab-pane">
    <div class="grid2">
      <div class="card">
        <h2>Session Performance Breakdown (<span id="forensicProfLbl"></span>)</h2>
        <table id="sessTbl"><thead><tr><th>Session</th><th style="text-align:right;">Trades</th><th style="text-align:right;">Win Rate</th><th style="text-align:right;">Profit Factor</th><th style="text-align:right;">Net P&amp;L</th></tr></thead><tbody></tbody></table>
      </div>
      <div class="card">
        <h2>Exit Reason Telemetry (<span id="exitProfLbl"></span>)</h2>
        <table id="exitTbl"><thead><tr><th>Exit Mechanism</th><th style="text-align:right;">Count</th></tr></thead><tbody></tbody></table>
      </div>
    </div>
    <div class="card">
      <h2>Top 15 ETH Consolidation Liquidation-Hunt &amp; 30m Institutional Runner Trades</h2>
      <table id="topLiqTbl">
        <thead><tr><th>Entry UTC</th><th>Dir&bull;TF</th><th>Agent / Playbook</th><th>Liquidity / HTF Thesis</th><th style="text-align:right;">Entry &rarr; Exit</th><th style="text-align:right;">SL Dist</th><th style="text-align:right;">Liq Magnet</th><th style="text-align:right;">Peak Move</th><th style="text-align:right;">Net P&amp;L</th><th>Exit Reason</th></tr></thead>
        <tbody></tbody>
      </table>
    </div>
  </div>

  <div id="tab-journal" class="tab-pane">
    <div class="card">
      <div class="ctrl-bar">
        <b>Profile:</b>
        <select id="jProfSel" onchange="renderJournal()"></select>
        <b>Filter:</b>
        <select id="jFilterSel" onchange="renderJournal()">
          <option value="ALL">All Trades</option>
          <option value="LIQ">Liquidation-Box &amp; Magnet Setups</option>
          <option value="ATLAS">17:ATLAS 30m Setups</option>
          <option value="WIN">Winners Only</option>
          <option value="LOSS">Losses Only</option>
          <option value="OOS">Unseen OOS (Nov 6+)</option>
        </select>
        <span id="jCountLbl" style="color:var(--muted);font-size:12px;"></span>
      </div>
      <table>
        <thead>
          <tr>
            <th>#</th><th>Entry Time</th><th>Exit Time</th><th>Sess</th><th>Dir&bull;TF</th><th>Agent</th><th>Thesis</th>
            <th style="text-align:right;">Entry</th><th style="text-align:right;">Exit</th><th style="text-align:right;">SL</th>
            <th style="text-align:right;">Lots</th><th style="text-align:right;">Owen Z</th><th style="text-align:right;">Peak</th>
            <th style="text-align:right;">Net USD (R)</th><th>Exit Reason</th>
          </tr>
        </thead>
        <tbody id="jBody"></tbody>
      </table>
    </div>
  </div>
</div>

<script>
const DATA = {payload_js};
let activePid = DATA.champ_id;
let dailyChartInst = null;

function showTab(id, btn) {{
  document.querySelectorAll('.tab-pane').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById(id).classList.add('active');
  btn.classList.add('active');
}}

function selectProfile(pid) {{
  activePid = pid;
  document.getElementById('jProfSel').value = pid;
  document.getElementById('dailyProfSel').value = pid;
  renderForensics();
  renderJournal();
  renderDailyChart();
  showTab('tab-journal', document.querySelectorAll('.tab-btn')[4]);
}}

function initSelectors() {{
  const keys = Object.keys(DATA.meta);
  ['jProfSel', 'dailyProfSel'].forEach(id => {{
    const el = document.getElementById(id);
    el.innerHTML = keys.map(k => `<option value="${{k}}">${{DATA.meta[k].label}}</option>`).join('');
    el.value = activePid;
  }});
}}

function renderMainCharts() {{
  const keys = Object.keys(DATA.meta);
  new Chart(document.getElementById('eqChart'), {{
    type: 'line',
    data: {{
      datasets: keys.map(k => ({{
        label: DATA.meta[k].label,
        data: DATA.profiles[k].equity_curve.map(p => ({{x: p.idx, y: p.eq}})),
        borderColor: DATA.meta[k].color,
        borderWidth: k.startsWith('P3') || k.startsWith('P5') ? 2.8 : 1.6,
        pointRadius: 0,
        tension: 0.14
      }}))
    }},
    options: {{
      parsing: false,
      plugins: {{ legend: {{ labels: {{ color: '#cbd5e1', boxWidth: 11, font: {{ size: 10 }} }} }} }},
      scales: {{
        x: {{ type: 'linear', grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8' }} }},
        y: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8', callback: v => '$' + v }} }}
      }}
    }}
  }});

  new Chart(document.getElementById('ddChart'), {{
    type: 'line',
    data: {{
      datasets: keys.map(k => ({{
        label: DATA.meta[k].label,
        data: DATA.profiles[k].equity_curve.map(p => ({{x: p.idx, y: p.dd_pct}})),
        borderColor: DATA.meta[k].color,
        borderWidth: 1.6,
        pointRadius: 0,
        tension: 0.12
      }}))
    }},
    options: {{
      parsing: false,
      plugins: {{ legend: {{ labels: {{ color: '#cbd5e1', boxWidth: 11, font: {{ size: 10 }} }} }} }},
      scales: {{
        x: {{ type: 'linear', grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8' }} }},
        y: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#fb7185', callback: v => v + '%' }} }}
      }}
    }}
  }});
}}

function renderDailyChart() {{
  const pid = document.getElementById('dailyProfSel').value;
  const rows = DATA.profiles[pid].daily_pnl;
  if (dailyChartInst) dailyChartInst.destroy();
  dailyChartInst = new Chart(document.getElementById('dailyChart'), {{
    type: 'bar',
    data: {{
      labels: rows.map(r => r.date.slice(5)),
      datasets: [{{
        label: 'Daily Net P&L (USD)',
        data: rows.map(r => r.net),
        backgroundColor: rows.map(r => r.net >= 0 ? 'rgba(74,222,128,0.75)' : 'rgba(251,113,133,0.75)')
      }}]
    }},
    options: {{
      plugins: {{ legend: {{ display: false }} }},
      scales: {{
        x: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8', font: {{ size: 10 }} }} }},
        y: {{ grid: {{ color: '#1e293b' }}, ticks: {{ color: '#94a3b8', callback: v => '$' + v }} }}
      }}
    }}
  }});
}}

function renderForensics() {{
  const p = DATA.profiles[activePid];
  const lbl = DATA.meta[activePid].label;
  document.getElementById('forensicProfLbl').textContent = lbl;
  document.getElementById('exitProfLbl').textContent = lbl;

  const bs = p.summary.by_session;
  document.querySelector('#sessTbl tbody').innerHTML = Object.keys(bs).map(k => {{
    const s = bs[k];
    return `<tr><td><b>${{k}}</b></td><td style="text-align:right;">${{s.trades}}</td><td style="text-align:right;color:#38bdf8;">${{s.wr_pct.toFixed(1)}}%</td><td style="text-align:right;color:#fbbf24;">${{s.pf.toFixed(2)}}</td><td style="text-align:right;color:#4ade80;font-weight:700;">$${{s.net_pnl_usd.toFixed(2)}}</td></tr>`;
  }}).join('');

  const ex = p.summary.exit_counts;
  document.querySelector('#exitTbl tbody').innerHTML = Object.keys(ex).map(k =>
    `<tr><td>${{k}}</td><td style="text-align:right;font-weight:700;">${{ex[k]}}</td></tr>`
  ).join('');

  const special = p.trades.filter(t => t.liq_target_px !== null || t.setup_agent === '17:ATLAS')
    .sort((a, b) => b.net_pnl_usd - a.net_pnl_usd).slice(0, 15);
  document.querySelector('#topLiqTbl tbody').innerHTML = special.map(t => `
    <tr>
      <td>${{t.entry_time}}</td>
      <td><span class="pill ${{t.direction==='LONG'?'pill-l':'pill-s'}}">${{t.direction}}&bull;${{t.tf}}</span></td>
      <td><b>${{t.setup_agent}}</b><div style="font-size:10.5px;color:#94a3b8;">${{t.playbook}}</div></td>
      <td style="font-size:11px;color:#cbd5e1;">${{t.htf_reason}}</td>
      <td style="text-align:right;">$${{t.entry_price.toFixed(2)}} &rarr; $${{t.exit_price.toFixed(2)}}</td>
      <td style="text-align:right;">$${{t.sl_dist.toFixed(2)}}</td>
      <td style="text-align:right;color:#c084fc;">${{t.liq_target_px ? '$'+t.liq_target_px.toFixed(2) : 'HTF S/R'}}</td>
      <td style="text-align:right;color:#fbbf24;">+${{t.peak_pts.toFixed(1)}}pt</td>
      <td style="text-align:right;color:${{t.net_pnl_usd>=0?'#4ade80':'#fb7185'}};font-weight:800;">$${{t.net_pnl_usd>=0?'+':''}}${{t.net_pnl_usd.toFixed(2)}} (${{t.r_multiple>=0?'+':''}}${{t.r_multiple.toFixed(1)}}R)</td>
      <td style="font-size:11px;">${{t.exit_reason}}</td>
    </tr>`).join('');
}}

function renderJournal() {{
  activePid = document.getElementById('jProfSel').value;
  renderForensics();
  const flt = document.getElementById('jFilterSel').value;
  let trs = DATA.profiles[activePid].trades;
  if (flt === 'LIQ') trs = trs.filter(t => t.liq_target_px !== null || t.setup_agent === '5:LEO_x_7:NINA');
  else if (flt === 'ATLAS') trs = trs.filter(t => t.setup_agent === '17:ATLAS');
  else if (flt === 'WIN') trs = trs.filter(t => t.net_pnl_usd > 0);
  else if (flt === 'LOSS') trs = trs.filter(t => t.net_pnl_usd <= 0);
  else if (flt === 'OOS') trs = trs.filter(t => t.is_oos);

  document.getElementById('jCountLbl').textContent = `Showing ${{trs.length}} trades`;
  document.getElementById('jBody').innerHTML = trs.map(t => `
    <tr>
      <td>${{t.id}}</td>
      <td>${{t.entry_time}}</td>
      <td>${{t.exit_time}}</td>
      <td>${{t.session}}</td>
      <td><span class="pill ${{t.direction==='LONG'?'pill-l':'pill-s'}}">${{t.direction}}&bull;${{t.tf}}</span></td>
      <td><b>${{t.setup_agent}}</b></td>
      <td style="font-size:11px;color:#94a3b8;">${{t.htf_reason}}</td>
      <td style="text-align:right;">$${{t.entry_price.toFixed(2)}}</td>
      <td style="text-align:right;">$${{t.exit_price.toFixed(2)}}</td>
      <td style="text-align:right;">$${{t.sl_dist.toFixed(2)}}</td>
      <td style="text-align:right;">${{t.lots}}</td>
      <td style="text-align:right;color:#38bdf8;">${{t.owen_macro_score>=0?'+':''}}${{t.owen_macro_score.toFixed(2)}}</td>
      <td style="text-align:right;color:#fbbf24;">+${{t.peak_pts.toFixed(1)}}pt</td>
      <td style="text-align:right;color:${{t.net_pnl_usd>=0?'#4ade80':'#fb7185'}};font-weight:800;">$${{t.net_pnl_usd>=0?'+':''}}${{t.net_pnl_usd.toFixed(2)}} (${{t.r_multiple>=0?'+':''}}${{t.r_multiple.toFixed(2)}}R)</td>
      <td style="font-size:11px;">${{t.exit_reason}}</td>
    </tr>`).join('');
}}

initSelectors();
renderMainCharts();
renderDailyChart();
renderForensics();
renderJournal();
</script>
</body>
</html>"""

    # Also build a dedicated Unified 3-Asset Executive HTML Page inside `port 5059/`
    unified_html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>PORT 5059 · Unified 3-Asset (GOLD + BTC + ETH) 20-Year Institutional Master Report</title>
<style>
  body {{ background:#080c14; color:#f1f5f9; font-family:Inter,system-ui,sans-serif; margin:0; padding:28px; }}
  .wrap {{ max-width:1460px; margin:0 auto; }}
  .card {{ background:#0f172a; border:1px solid #1e293b; border-radius:14px; padding:22px; margin-bottom:22px; }}
  h1 {{ font-size:23px; margin:6px 0; }}
  h2 {{ font-size:16px; margin:0 0 14px; color:#f8fafc; }}
  table {{ width:100%; border-collapse:collapse; font-size:13px; }}
  th {{ text-align:left; padding:10px 8px; border-bottom:1px solid #334155; color:#94a3b8; font-size:11px; text-transform:uppercase; }}
  td {{ padding:11px 8px; border-bottom:1px solid #1e293b; }}
  a.btn {{ display:inline-block; padding:9px 16px; border-radius:8px; background:#1e293b; color:#38bdf8; text-decoration:none; font-weight:700; font-size:12.5px; margin-right:10px; border:1px solid #334155; }}
</style>
</head>
<body>
<div class="wrap">
  <div class="card">
    <div style="font-size:11px;font-weight:700;color:#4ade80;letter-spacing:0.5px;">PORT 5059 &bull; 100% STANDALONE &bull; ZERO GITHUB OR VPS CHANGES</div>
    <h1>Unified 3-Asset Institutional Master Portfolio (GOLD + BTC + ETH &bull; Oct 8 &ndash; Nov 28, 2026)</h1>
    <p style="color:#94a3b8;font-size:13px;margin:6px 0 16px;">
      $100.00 Start Equity &bull; $5.00 Fixed Risk Cap per Trade &bull; Exact Delta Exchange India Fees (Gold 0.01%/side &bull; BTC &amp; ETH 0.02%M / 0.05%T)
    </p>
    <div>
      <a class="btn" href="backtest_GOLD_OCT8_PORT5059_INSTITUTIONAL_REPORT.html">Open GOLD (XAUTUSD) Report</a>
      <a class="btn" href="backtest_BTC_OCT8_PORT5059_INSTITUTIONAL_REPORT.html">Open BITCOIN (BTCUSD) Report</a>
      <a class="btn" href="backtest_ETH_OCT8_PORT5059_INSTITUTIONAL_REPORT.html">Open ETHEREUM (ETHUSD) Report</a>
    </div>
  </div>
  <div class="card">
    <h2>Unified 3-Asset Comparison Across All 6 Institutional Profiles</h2>
    <table>
      <thead>
        <tr>
          <th>Port 5059 Architecture</th>
          <th style="text-align:right;">Total Trades</th>
          <th style="text-align:right;">Combined WR</th>
          <th style="text-align:right;">GOLD Net</th>
          <th style="text-align:right;">BTC Net</th>
          <th style="text-align:right;">ETH Net</th>
          <th style="text-align:right;">Unseen OOS Net</th>
          <th style="text-align:right;">Total Fees</th>
          <th style="text-align:right;">Combined Net Profit</th>
          <th style="text-align:right;">$100 &rarr; End Equity</th>
        </tr>
      </thead>
      <tbody>{"".join(unified_rows_html)}</tbody>
    </table>
  </div>
</div>
</body>
</html>"""

    return eth_html, unified_html, unified_summary


def main():
    t0 = time.time()
    eth_1m, btc_1m, w_eth, macro_all, meta = load_eth_btc_and_macro_port5059()
    OWEN = build_eth_owen_matrix(eth_1m, btc_1m, macro_all)
    H, M, atlas_signals, desk_signals, liq_box_signals = build_eth_htf_liq_and_signals(eth_1m, w_eth, OWEN)

    profiles_meta = {
        "P0_LIVE_BASELINE": {
            "mode": "baseline", "owen": False, "liq": False, "color": "#94a3b8",
            "label": "0. Live Baseline (Multi-TP · Stall Lock · 480m Timer)",
            "desc": "Current production ETH engine — no 17:ATLAS HTF S/R, no 4:OWEN BTC Lead-Lag, no Liquidation-Box Engine",
        },
        "P1_PLUS_ATLAS_LIFECYCLE": {
            "mode": "no_halfcut", "owen": False, "liq": False, "color": "#f59e0b",
            "label": "1. + 17:ATLAS HTF S/R & 30m PA + 24/7 Runner Hold",
            "desc": "Adds D/W/M 00:00 UTC Maker targets, $100 front-running, Daily Hammer memory, 30m PA, No Winner Timer",
        },
        "P2_PLUS_OWEN_MACRO": {
            "mode": "no_halfcut", "owen": True, "liq": False, "color": "#38bdf8",
            "label": "2. + 4:OWEN Live BTC Lead-Lag + NQ=F + DXY Matrix",
            "desc": "Adds causal 52% Live BTCUSD Lead-Lag + 28% Nasdaq 100 - 20% DXY Z-Score matrix for ETH runner trailing",
        },
        "P3_FULL_20YR_NO_HALFCUT": {
            "mode": "no_halfcut", "owen": True, "liq": True, "color": "#10b981",
            "label": "3A. Full 20-Yr Desk + 5-Rule Liquidation Engine — WITHOUT Half-Cut",
            "desc": "All 4 Pillars + Multi-Touch 2H-4H ETH Liquidation-Pool Patience & Retest Cushion · 0% Half-Cut",
        },
        "P4_FULL_20YR_WITH_HALFCUT": {
            "mode": "with_halfcut", "owen": True, "liq": True, "color": "#a855f7",
            "label": "3B. Full 20-Yr Desk + 5-Rule Liquidation Engine — WITH 50% Half-Cut",
            "desc": "All 4 Pillars · Banks 50% Maker TP (0.02% fee!) at Liquidation Pool / 1st Wall + Lets 50% Ride Wide 30m",
        },
        "P5_FULL_20YR_ADAPTIVE": {
            "mode": "adaptive_hybrid", "owen": True, "liq": True, "color": "#ec4899",
            "label": "3C. Full 20-Yr Institutional ETH Master — Adaptive Hybrid",
            "desc": "Holds 100% when HTF space open or Liquidation-Cascade ignites; 50% Maker Half-Cut at Wall / Liq Rejection",
        },
    }

    results = {}
    all_csv_rows = []
    print("\n" + "=" * 142)
    print("PORT 5059 · ETHEREUM (ETHUSD) OCT 8 -> NOV 28 INSTITUTIONAL BACKTEST ($100 Start · $5.00 Risk · 0.02%M / 0.05%T Delta Fee)")
    print("=" * 142)

    for pid, pcfg in profiles_meta.items():
        r = simulate_eth_port5059_profile(
            pid, M, H, OWEN, atlas_signals, desk_signals, liq_box_signals,
            mode=pcfg["mode"], use_owen_macro=pcfg["owen"], use_liq_sniper=pcfg["liq"],
        )
        results[pid] = r
        s = r["summary"]
        all_csv_rows.extend(r["trades"])
        print(
            f"{pid:<26} | {s['trades']:3d}T | WR {s['wr_pct']:5.2f}% | PF {s['pf']:4.2f} | "
            f"Net ${s['net_pnl_usd']:+7.2f} (IS ${s['is_stats']['net_pnl_usd']:+6.2f} / OOS ${s['oos_stats']['net_pnl_usd']:+6.2f}) | "
            f"Eq ${s['end_equity']:6.2f} | DD -{s['max_dd_pct']:5.2f}% (-${s['max_dd_usd']:5.2f}) | "
            f"LiqBox {s['liq_box_stats']['trades']:2d}T (${s['liq_box_stats']['net_pnl_usd']:+6.2f}) | Best +${s['best_trade_usd']:5.2f}"
        )

    gold_rep = json.load(open(GOLD_PORT5059_JSON, "r", encoding="utf-8")) if os.path.exists(GOLD_PORT5059_JSON) else None
    btc_rep = json.load(open(BTC_PORT5059_JSON, "r", encoding="utf-8")) if os.path.exists(BTC_PORT5059_JSON) else None

    best_pid = max(results.keys(), key=lambda p: results[p]["summary"]["net_pnl_usd"])
    report = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "runtime_sec": round(time.time() - t0, 2),
        "meta": meta,
        "best_profile_id": best_pid,
        "profiles_meta": profiles_meta,
        "results": results,
    }

    eth_html, unified_html, unified_summary = render_eth_and_unified_html(report, gold_rep, btc_rep)
    report["unified_3asset_summary"] = unified_summary

    with open(OUT_JSON, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)
    if unified_summary:
        with open(OUT_UNIFIED_JSON, "w", encoding="utf-8") as f:
            json.dump(unified_summary, f, indent=2)
        try:
            import importlib.util as _ilu
            _ub_path = os.path.join(PORT_DIR, "build_unified_3asset_port5059_master_report.py")
            _spec = _ilu.spec_from_file_location("ub5059", _ub_path)
            _ub = _ilu.module_from_spec(_spec)
            _spec.loader.exec_module(_ub)
            _ub.main()
        except Exception:
            with open(OUT_UNIFIED_HTML, "w", encoding="utf-8") as f:
                f.write(unified_html)

    if all_csv_rows:
        fieldnames = list(all_csv_rows[0].keys())
        with open(OUT_CSV_ALL, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(all_csv_rows)
        with open(OUT_CSV_CHAMP, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(results[best_pid]["trades"])

    with open(OUT_HTML, "w", encoding="utf-8") as f:
        f.write(eth_html)

    if unified_summary:
        print("\n" + "=" * 142)
        print("PORT 5059 · UNIFIED 3-ASSET MASTER PORTFOLIO (GOLD + BTC + ETH COMBINED · $100 START EQUITY · OCT 8 -> NOV 28, 2026)")
        print("=" * 142)
        for pid, u in unified_summary.items():
            print(
                f"{pid:<26} | {u['trades']:3d}T | WR {u['wr_pct']:5.2f}% | "
                f"GOLD +${u['gold_net']:6.2f} + BTC +${u['btc_net']:6.2f} + ETH +${u['eth_net']:6.2f} = "
                f"TOTAL +${u['total_net_pnl_usd']:7.2f} ({u['alpha_vs_baseline_usd']:+6.2f} vs Base) | "
                f"$100 -> ${u['combined_100_end_equity']:7.2f}"
            )

    _restore_edge_matrix()
    print(f"\n[6/6] Saved all Port 5059 ETH & Unified 3-Asset artifacts in {time.time() - t0:.2f}s:")
    print(f"      ETH HTML     -> {OUT_HTML}")
    print(f"      UNIFIED HTML -> {OUT_UNIFIED_HTML}")
    print(f"      JSON         -> {OUT_JSON}")
    print(f"      CSV          -> {OUT_CSV_CHAMP}")
    print(f"      DATA         -> {OUT_PARQUET}")


if __name__ == "__main__":
    main()
