"""
PORT 5059 — Institutional Gold (XAUTUSD) 20-Year Trader Backtest Lab (Oct 8 -> Nov 28, 2026)
=============================================================================================
100% Standalone Inside `port 5059/` — ZERO Changes to GitHub, VPS, or Any Existing Live Files!

Synthesizes ALL Four Institutional Pillars Discussed & Designed:
  1. Pillar I   — 17:ATLAS Higher-Timeframe S/R & 30m Price Action:
       * Causal Monthly (PMH/PML), Weekly (PWH/PWL), 5-Day H/L & Confirmed Daily Swing Pivots
       * Unbroken Daily Hammer / Pinbar / Shooting-Star Memory (1-3 days while wick holds)
       * Psychological $50 / $100 Round-Number Front-Running ($1.60) & $100 Wall Entry Shield
       * 30m Base-Launch Engulfing Sniper (captures multi-hour $50-$100+ trend waves)
  2. Pillar II  — 4:OWEN Intermarket Macro Correlation Matrix (Strictly Causal +5m Shift):
       * Effective 24h US Dollar (Official DXY 5m + seamless -0.75*EURUSD + 0.25*USDJPY fallback)
       * Effective 24h US 10Y Real-Yield Impulse (-ZN=F 10Y Treasury Futures + ^TNX Cash)
       * USOil (CL=F) Dual-Regime Engine:
           a) Inflationary USD + USOil Co-Rise -> Bearish Gold headwind (USD up + Oil up => Gold down)
           b) Geopolitical Crisis Shock Override (Oil >=1.85 SD + Gold surging >=+$12/hr) -> Veto Shorts!
       * Silver (SI=F) Precious-Metals Twin Confirmation
  3. Pillar III — 5:LEO x 7:NINA 5-Rule Consolidation Liquidity-Hunt & Opposite-Pool Sniper:
       * Rule 1: Detects real multi-touch tight consolidation boxes (60m-150m) with >=2 untouched
                 Equal Highs (BSL stop cluster) or Equal Lows (SSL stop cluster) on the target edge.
       * Rule 2: Solves "Both-Sides SL Hunt" — NEVER enters on an unswept edge! Waits for Side 1
                 stops to be swept FIRST + L2/Delta reclaim back inside box, placing SL buffered
                 outside the sweep wick ($5 risk => tight SL => larger lot size, >=2.2R inside box!).
       * Rule 3: Armed "2nd-Spring" Double-Sweep Re-Entry if whales run a deeper 2nd undercut & reclaim.
       * Rule 4: Solves "Extended Consolidation" — suppresses early 6m stall-choke inside the box
                 until price travels >=76% to the opposite liquidity pool (locking retest-proof BE),
                 while scratching early ONLY if the coil turns toxic (midpoint rejection + flow flip).
       * Rule 5: Smart Liquidity-Touch Execution — banks spike profit if rejected at the stop pool,
                 or holds retest-proof runner when triggered stops ignite a fast stop-cascade!
  4. Pillar IV  — Dynamic Position Lifecycle (No Winner Timer + $5-Capped Scale-Up + Half-Cut Modes):
       * Compares 6 Profiles side-by-side:
           P0_LIVE_BASELINE         : Current Live Gold Engine (Timer + 3.5R Cap, No Upgrades)
           P1_PLUS_ATLAS_LIFECYCLE  : + 17:ATLAS + Smart Winner Hold + $5-Capped Scale-Up
           P2_PLUS_OWEN_MACRO       : + 4:OWEN Macro (DXY + USOil + US10Y + Silver), No Half-Cut
           P3_FULL_20YR_NO_HALFCUT  : + 5-Rule Liquidity-Hunt Box Sniper (0% Half-Cut, 100% Runner)
           P4_FULL_20YR_WITH_HALFCUT: + 5-Rule Liquidity-Hunt Box Sniper (50% Half-Cut + 50% Runner)
           P5_FULL_20YR_ADAPTIVE    : #1 Institutional Master (Adaptive Hybrid: 100% in Open Air /
                                      Stop-Cascade, 50% Half-Cut at Walls / Liq-Rejection / Macro Slow)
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

import hostinger_delta_unified_live as live
from backtest_runner import CONFIG_PATH, load_config
from scripts.backtest_agent_2_maya_lab import compute_maya_indicators
from src.agents.syndicate_agents import precompute_features

# Input Read-Only Datasets
GC_PARQUET = os.path.join(BASE_DIR, "data", "processed", "GC_v0_2Year_L2_OrderFlow_Master.parquet")
DELTA_1Y_PARQUET = os.path.join(BASE_DIR, "data", "processed", "xautusd_delta_1year_1m.parquet")
PROP_NOV26_PARQUET = os.path.join(BASE_DIR, "data", "processed", "xautusd_gold_oct8_nov26_prop_l2_1m.parquet")
OCT26_REPORT_JSON = os.path.join(BASE_DIR, "data", "processed", "delta_gold_oct8_nov26_l2_24h_report.json")
PORT_MACRO_JSON = os.path.join(PORT_DATA_DIR, "gold_macro_oct1_nov28_5m.json")
FALLBACK_MACRO_JSON = os.path.join(BASE_DIR, "data", "processed", "macro_oct1_nov27_5m.json")

# Self-Contained Outputs Inside `port 5059/`
OUT_PARQUET = os.path.join(PORT_DATA_DIR, "gold_oct8_to_now_l2_macro_master.parquet")
OUT_JSON = os.path.join(PORT_DATA_DIR, "gold_port5059_institutional_report.json")
OUT_CSV_CHAMP = os.path.join(PORT_DATA_DIR, "trades_GOLD_PORT5059_CHAMPION.csv")
OUT_CSV_ALL = os.path.join(PORT_DATA_DIR, "trades_GOLD_PORT5059_ALL_PROFILES.csv")
OUT_HTML = os.path.join(PORT_DIR, "backtest_GOLD_OCT8_PORT5059_INSTITUTIONAL_REPORT.html")

LOT_SIZE = 0.001
FEE_PER_SIDE = 0.0001  # 0.01% per side Delta Exchange India XAUTUSD
BASE_RISK_USD = 5.00
START_EQUITY = 100.00
OOS_SPLIT_DATE = "2026-11-02"  # Matches verified Oct 8 - Nov 1 IS / Nov 2+ Unseen OOS boundary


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


def load_gold_and_macro_port5059() -> tuple[pd.DataFrame, dict, dict]:
    t0 = time.time()
    df_gc = _ensure_utc(pd.read_parquet(GC_PARQUET))
    df_1y = _ensure_utc(pd.read_parquet(DELTA_1Y_PARQUET))
    df_nov = _ensure_utc(pd.read_parquet(PROP_NOV26_PARQUET))

    macro_src = PORT_MACRO_JSON if os.path.exists(PORT_MACRO_JSON) else FALLBACK_MACRO_JSON
    with open(macro_src, "r", encoding="utf-8") as f:
        macro_raw = json.load(f)

    d_vol_nov = np.maximum(df_nov["delta_raw_volume"].astype(np.float64) / 1000.0, 1.0)
    vol_cap = float(np.percentile(d_vol_nov, 98.5))
    mature_med_vol = float(np.median(np.clip(d_vol_nov, 1.0, vol_cap)))

    delta_launch_ts = pd.Timestamp("2026-04-17 12:45:00+00:00")
    seg_pre = df_gc.loc[pd.Timestamp("2026-01-01 00:00:00+00:00") : pd.Timestamp("2026-04-17 12:44:00+00:00")].copy()
    basis_shift = float(df_1y.loc[delta_launch_ts, "open"] - seg_pre["close"].iloc[-1])
    for col in ("open", "high", "low", "close"):
        seg_pre[col] = (seg_pre[col].astype(np.float64) + basis_shift).round(2)
    gc_med = float(seg_pre["volume"].median())
    seg_pre["volume"] = np.clip(np.maximum(seg_pre["volume"].astype(np.float64) * (mature_med_vol / max(gc_med, 1.0)), 1.0), 1.0, vol_cap)
    seg_pre["delta_raw_volume"] = seg_pre["volume"] * 1000.0
    for c_b in ("has_mbp10", "has_db_5m_of"):
        seg_pre[c_b] = False
    for c_z in ("db_5m_delta", "db_5m_buy_vol", "db_5m_sell_vol"):
        seg_pre[c_z] = 0.0
    seg_pre["l2_bid_ask_ratio_mean"] = np.nan
    seg_pre["l2_bid_ask_ratio_max"] = np.nan
    seg_pre["avg_spread_pts"] = 0.12

    seg2 = df_1y.loc[delta_launch_ts : pd.Timestamp("2026-09-30 23:59:59+00:00")].copy()
    seg2["volume"] = np.clip(np.maximum(seg2["delta_raw_volume"].astype(np.float64) / 1000.0, 1.0), 1.0, vol_cap)
    for c_b in ("has_mbp10", "has_db_5m_of"):
        if c_b not in seg2.columns:
            seg2[c_b] = False
    for c_z in ("db_5m_delta", "db_5m_buy_vol", "db_5m_sell_vol"):
        if c_z not in seg2.columns:
            seg2[c_z] = 0.0
    seg2["avg_spread_pts"] = seg2.get("avg_spread_pts", pd.Series(0.12, index=seg2.index)).fillna(0.12)

    seg3 = df_nov.copy()
    seg3["volume"] = np.clip(np.maximum(seg3["delta_raw_volume"].astype(np.float64) / 1000.0, 1.0), 1.0, vol_cap)

    tail_rows = macro_raw.get("xaut_tail_1m", [])
    tdf = pd.DataFrame(tail_rows)
    if not tdf.empty:
        tdf["timestamp"] = pd.to_datetime(tdf["time"].astype(np.int64), unit="s", utc=True)
        tdf = tdf.sort_values("timestamp").drop_duplicates("timestamp").set_index("timestamp")
        tdf.index = tdf.index.as_unit("ns")
        tdf = tdf.loc[tdf.index > seg3.index[-1]].copy()
        if not tdf.empty:
            tdf["delta_raw_volume"] = tdf["volume"].astype(np.float64)
            tdf["volume"] = np.clip(np.maximum(tdf["delta_raw_volume"] / 1000.0, 1.0), 1.0, vol_cap)
            tdf["has_mbp10"] = False
            tdf["has_db_5m_of"] = False
            tdf["db_5m_delta"] = 0.0
            tdf["db_5m_buy_vol"] = 0.0
            tdf["db_5m_sell_vol"] = 0.0
            tdf["l2_bid_ask_ratio_mean"] = np.nan
            tdf["l2_bid_ask_ratio_max"] = np.nan
            tdf["avg_spread_pts"] = 0.12

    common_cols = [
        "open", "high", "low", "close", "volume", "delta_raw_volume",
        "has_mbp10", "has_db_5m_of", "db_5m_delta", "db_5m_buy_vol", "db_5m_sell_vol",
        "l2_bid_ask_ratio_mean", "l2_bid_ask_ratio_max", "avg_spread_pts",
    ]
    parts = [seg_pre[common_cols], seg2[common_cols], seg3[common_cols]]
    if not tdf.empty:
        parts.append(tdf[common_cols])
    df_all = pd.concat(parts).sort_index()
    df_all = df_all[~df_all.index.duplicated(keep="last")]

    rng = np.maximum(df_all["high"] - df_all["low"], 1e-6)
    clv_body = (df_all["close"] - df_all["open"]) / rng
    u_wick = df_all["high"] - np.maximum(df_all["open"], df_all["close"])
    l_wick = np.minimum(df_all["open"], df_all["close"]) - df_all["low"]
    clv_wick = (l_wick - u_wick) / rng
    eff_bias = np.clip(0.7 * clv_body + 0.3 * clv_wick, -1.0, 1.0)
    clv_delta = (eff_bias * df_all["volume"] * 0.45).astype(np.float64)

    has_db = df_all["has_db_5m_of"].fillna(False).astype(bool)
    bv = np.maximum(df_all["db_5m_buy_vol"].fillna(1.0), 1e-6)
    sv = np.maximum(df_all["db_5m_sell_vol"].fillna(1.0), 1e-6)
    imbal = np.clip((bv - sv) / (bv + sv), -0.95, 0.95)
    delta_native = np.where(has_db, 0.55 * clv_delta + 0.45 * imbal * df_all["volume"], clv_delta)
    df_all["bar_delta"] = delta_native
    df_all["cvd"] = pd.Series(delta_native, index=df_all.index).cumsum()

    ratio_native = np.where(has_db, np.clip(bv / sv, 0.35, 3.0), np.clip(1.0 + 0.65 * eff_bias, 0.45, 2.2))
    has_mbp = df_all["has_mbp10"].fillna(False).astype(bool)
    df_all["l2_bid_ask_ratio_mean"] = np.where(
        has_mbp, 0.5 * df_all["l2_bid_ask_ratio_mean"].fillna(1.0) + 0.5 * ratio_native, ratio_native
    )
    df_all["l2_bid_ask_ratio_max"] = np.maximum(1.1, np.abs(df_all["l2_bid_ask_ratio_mean"]) * 1.15)
    df_all["avg_spread_pts"] = np.clip(df_all["avg_spread_pts"].fillna(0.12), 0.08, 0.45)

    oct8_slice = df_all.loc[df_all.index >= pd.Timestamp("2026-10-08 00:00:00+00:00")]
    meta = {
        "eval_start_utc": "2026-10-08 00:00:00+00:00",
        "end_utc": str(df_all.index[-1]),
        "bars_total_with_warmup": int(len(df_all)),
        "bars_oct8_to_now": int(len(oct8_slice)),
        "mbp10_l2_bars": int(oct8_slice["has_mbp10"].sum()),
        "db_5m_of_bars": int(oct8_slice["has_db_5m_of"].sum()),
        "price_low_oct8": round(float(oct8_slice["low"].min()), 2),
        "price_high_oct8": round(float(oct8_slice["high"].max()), 2),
        "macro_source": os.path.basename(macro_src),
        "load_sec": round(time.time() - t0, 2),
    }
    print(f"[1/6] Loaded Gold Master ({meta['bars_oct8_to_now']:,} Oct 8+ 1m bars -> {meta['end_utc']}) in {meta['load_sec']}s")
    return df_all, macro_raw["macro"], meta


def build_owen_macro_matrix(df_1m: pd.DataFrame, macro_dict: dict) -> dict:
    """
    Upgraded 4:OWEN Intermarket Macro Engine (Zero Lookahead +5m Shift):
      - DXY + 24h FX Dollar Basket (-0.75*EURUSD + 0.25*USDJPY)
      - US10Y Yields (-ZN=F 10Y Note Futures + ^TNX)
      - USOil (CL=F) Dual-Regime Intelligence:
          1) Inflationary Co-Rise: When USD + USOil rise together (without geopolitical Gold bid),
             inflationary yield pressure pushes Gold DOWN!
          2) Geopolitical Safe-Haven Override: Oil shock >=1.85 SD + Gold surging >=+$12/hr -> Veto Shorts!
      - Silver (SI=F) Precious-Metals Twin Flow
    """
    t0 = time.time()
    close_ts_1m = (df_1m.index + pd.Timedelta(minutes=1)).to_numpy()
    n = len(df_1m)

    def _align_macro_z(key: str) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        rows = macro_dict.get(key, {}).get("rows", [])
        if not rows:
            z0 = np.zeros(n, dtype=np.float64)
            return z0, z0, np.full(n, 999999.0)
        mdf = pd.DataFrame(rows)
        end_ts = pd.DatetimeIndex(pd.to_datetime(mdf["time"].astype(np.int64) + 300, unit="s", utc=True)).as_unit("ns")
        mc = pd.Series(mdf["close"].to_numpy(dtype=np.float64), index=end_ts)
        mc = mc[~mc.index.duplicated(keep="last")].sort_index()

        ret3 = mc.pct_change(3).fillna(0.0)
        ret12 = mc.pct_change(12).fillna(0.0)
        std3 = ret3.rolling(72, min_periods=12).std().bfill().replace(0.0, 1e-6)
        std12 = ret12.rolling(72, min_periods=12).std().bfill().replace(0.0, 1e-6)
        z15 = np.clip((ret3 / std3).to_numpy(dtype=np.float64), -4.5, 4.5)
        z60 = np.clip((ret12 / std12).to_numpy(dtype=np.float64), -4.5, 4.5)
        m_ts = mc.index.to_numpy()

        pos = np.searchsorted(m_ts, close_ts_1m, side="right") - 1
        valid = pos >= 0
        pos_c = np.maximum(pos, 0)
        age_mins = np.where(
            valid,
            (close_ts_1m - m_ts[pos_c]).astype("timedelta64[s]").astype(np.float64) / 60.0,
            999999.0,
        )
        return np.where(valid, z15[pos_c], 0.0), np.where(valid, z60[pos_c], 0.0), age_mins

    dxy_z15, dxy_z60, dxy_age = _align_macro_z("DXY")
    eur_z15, eur_z60, eur_age = _align_macro_z("EURUSD")
    jpy_z15, jpy_z60, _ = _align_macro_z("USDJPY")
    oil_z15, oil_z60, oil_age = _align_macro_z("USOIL")
    zn_z15, zn_z60, zn_age = _align_macro_z("ZN_10Y_FUT")
    tnx_z15, tnx_z60, tnx_age = _align_macro_z("TNX_10Y")
    sil_z15, sil_z60, sil_age = _align_macro_z("SILVER")

    fx_usd_z15 = np.where(eur_age <= 30.0, -0.75 * eur_z15 + 0.25 * jpy_z15, 0.0)
    fx_usd_z60 = np.where(eur_age <= 60.0, -0.75 * eur_z60 + 0.25 * jpy_z60, 0.0)
    usd_z15 = np.where(dxy_age <= 20.0, dxy_z15, fx_usd_z15)
    usd_z60 = np.where(dxy_age <= 45.0, dxy_z60, fx_usd_z60)
    usd_score = 0.60 * usd_z15 + 0.40 * usd_z60

    zn_yield_z15 = np.where(zn_age <= 30.0, -zn_z15, 0.0)
    zn_yield_z60 = np.where(zn_age <= 60.0, -zn_z60, 0.0)
    yield_z15 = np.where(tnx_age <= 20.0, 0.55 * zn_yield_z15 + 0.45 * tnx_z15, zn_yield_z15)
    yield_z60 = np.where(tnx_age <= 45.0, 0.55 * zn_yield_z60 + 0.45 * tnx_z60, zn_yield_z60)
    yield_score = 0.60 * yield_z15 + 0.40 * yield_z60

    oil_score = np.where(oil_age <= 45.0, 0.55 * oil_z15 + 0.45 * oil_z60, 0.0)
    silver_score = np.where(sil_age <= 30.0, 0.65 * sil_z15 + 0.35 * sil_z60, 0.0)

    gold_c = df_1m["close"].to_numpy(dtype=np.float64)
    gold_roc60 = gold_c - np.roll(gold_c, 60)
    gold_roc60[:60] = 0.0

    # Regime A: Geopolitical Crisis Safe-Haven Bid (Oil surging >=1.85 SD + Gold surging >=+$12/hr)
    safe_haven_bid = (oil_score >= 1.85) & (usd_score >= 0.35) & (gold_roc60 >= 12.0)
    # Regime B: Inflationary USD + USOil Co-Movement (USD up & Oil up => yields/Fed hawkish => Gold pressured down;
    #           USD down & Oil down => disinflationary ease => Gold supported!)
    usd_oil_co_bear = (~safe_haven_bid) & (usd_score >= 0.35) & (oil_score >= 0.40) & (gold_roc60 < 6.0)
    usd_oil_co_bull = (usd_score <= -0.35) & (oil_score <= -0.40)
    oil_macro_term = np.where(usd_oil_co_bear, -0.16 * oil_score, np.where(usd_oil_co_bull, -0.12 * oil_score, 0.0))

    raw_gold_macro = (-0.46 * usd_score) + (-0.28 * yield_score) + (0.22 * silver_score) + oil_macro_term
    owen_gold_score = np.where(safe_haven_bid, np.maximum(raw_gold_macro, 1.35), raw_gold_macro)

    veto_long_scalp = (~safe_haven_bid) & (
        ((owen_gold_score <= -2.05) & (usd_z15 >= 1.15))
        | (usd_oil_co_bear & (usd_z15 >= 1.35) & (oil_z15 >= 1.15) & (yield_z15 >= 0.60))
    )
    veto_short_scalp = safe_haven_bid | ((owen_gold_score >= 2.05) & (usd_z15 <= -1.15))

    macro_bull_flow = (owen_gold_score >= 0.25) & (silver_score >= -0.20)
    macro_bear_flow = (owen_gold_score <= -0.25) & (silver_score <= 0.20)
    macro_flip_against_long = (~safe_haven_bid) & (owen_gold_score <= -1.80) & (usd_z15 >= 1.20) & ((yield_z15 >= 0.45) | (oil_z15 >= 0.85))
    macro_flip_against_short = safe_haven_bid | ((owen_gold_score >= 1.80) & (usd_z15 <= -1.20) & (yield_z15 <= -0.45))

    print(
        f"[2/6] Built 4:OWEN Macro Matrix (DXY + US10Y + USOil Dual-Regime + Silver) in {time.time() - t0:.2f}s | "
        f"USD+Oil Bear Bars: {int(usd_oil_co_bear.sum()):,} | Safe-Haven Bars: {int(safe_haven_bid.sum()):,}"
    )
    return {
        "usd_score": usd_score,
        "yield_score": yield_score,
        "oil_score": oil_score,
        "silver_score": silver_score,
        "safe_haven_bid": safe_haven_bid,
        "usd_oil_co_bear": usd_oil_co_bear,
        "owen_gold_score": owen_gold_score,
        "veto_long_scalp": veto_long_scalp,
        "veto_short_scalp": veto_short_scalp,
        "macro_bull_flow": macro_bull_flow,
        "macro_bear_flow": macro_bear_flow,
        "macro_flip_against_long": macro_flip_against_long,
        "macro_flip_against_short": macro_flip_against_short,
    }


def _count_distinct_touches(arr: np.ndarray, level: float, tol: float, is_high: bool, min_sep: int = 8) -> int:
    """Counts distinct swing touches near `level` within `tol` separated by at least `min_sep` bars."""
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


def build_htf_liq_boxes_and_signals(df_all: pd.DataFrame, OWEN: dict) -> tuple[dict, dict, list[dict], list[dict], list[dict]]:
    """
    Builds:
      1) 17:ATLAS Causal Monthly/Weekly/Daily S/R + Unbroken Daily Hammer/Star + 30m Price Action Snipers
      2) Verified Oct 8 -> Nov 26 Desk Signals + Causal Live Engine Extension onto Nov 26 -> Nov 28 Tail
      3) NEW 5:LEO x 7:NINA 5-Rule Consolidation Liquidity-Hunt & Opposite-Pool Sniper Signals (`LIQ_BOX_SNIPER`)
    """
    t0 = time.time()
    n = len(df_all)
    idx_1m = df_all.index
    h1 = df_all["high"].to_numpy(dtype=np.float64)
    l1 = df_all["low"].to_numpy(dtype=np.float64)
    c1 = df_all["close"].to_numpy(dtype=np.float64)

    shifted = df_all.copy()
    shifted.index = idx_1m + pd.Timedelta(hours=2)
    agg_spec = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}

    d_bars = shifted.resample("1D", closed="left", label="right").agg(agg_spec).dropna()
    d_bars.index = d_bars.index - pd.Timedelta(hours=2)
    w_bars = shifted.resample("W-SAT", closed="left", label="right").agg(agg_spec).dropna()
    w_bars.index = w_bars.index - pd.Timedelta(hours=2)
    m_bars = shifted.resample("ME", closed="left", label="right").agg(agg_spec).dropna()
    m_bars.index = m_bars.index - pd.Timedelta(hours=2)
    m30_bars = df_all.resample("30min", closed="left", label="right").agg(agg_spec).dropna()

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
        rng_d = max(dh[i] - dl[i], 0.10)
        body_d = abs(dc[i] - do[i])
        lw_d = min(do[i], dc[i]) - dl[i]
        uw_d = dh[i] - max(do[i], dc[i])
        close_pos = (dc[i] - dl[i]) / rng_d
        prev5_low = float(np.min(dl[max(0, i - 5) : i]))
        prev5_high = float(np.max(dh[max(0, i - 5) : i]))

        is_hammer = (rng_d >= 0.45 * d_atr[i]) and (lw_d / rng_d >= 0.42) and (lw_d >= 1.55 * max(body_d, 0.5)) and (close_pos >= 0.52) and (dl[i] <= prev5_low + 0.35 * d_atr[i])
        is_bull_eng = (dc[i] > do[i]) and (dc[i - 1] < do[i - 1]) and (dc[i] >= do[i - 1]) and ((dc[i] - do[i]) >= 0.85 * (do[i - 1] - dc[i - 1])) and ((dc[i] - do[i]) / rng_d >= 0.48)
        if is_hammer or is_bull_eng:
            d_bull_candle[i] = True

        is_star = (rng_d >= 0.45 * d_atr[i]) and (uw_d / rng_d >= 0.42) and (uw_d >= 1.55 * max(body_d, 0.5)) and (close_pos <= 0.48) and (dh[i] >= prev5_high - 0.35 * d_atr[i])
        is_bear_eng = (dc[i] < do[i]) and (dc[i - 1] > do[i - 1]) and (dc[i] <= do[i - 1]) and ((do[i] - dc[i]) >= 0.85 * (dc[i - 1] - do[i - 1])) and ((do[i] - dc[i]) / rng_d >= 0.48)
        if is_star or is_bear_eng:
            d_bear_candle[i] = True

    d_pivot_highs_at, d_pivot_lows_at = [], []
    cur_ph, cur_pl = [], []
    for i in range(n_d):
        if i >= 4:
            p = i - 2
            if dh[p] >= dh[p - 1] and dh[p] >= dh[p - 2] and dh[p] >= dh[p + 1] and dh[p] >= dh[p + 2]:
                cur_ph = (cur_ph + [float(dh[p])])[-25:]
            if dl[p] <= dl[p - 1] and dl[p] <= dl[p - 2] and dl[p] <= dl[p + 1] and dl[p] <= dl[p + 2]:
                cur_pl = (cur_pl + [float(dl[p])])[-25:]
        d_pivot_highs_at.append(list(cur_ph))
        d_pivot_lows_at.append(list(cur_pl))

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
    daily_atr_1m = np.full(n, 45.0, dtype=np.float64)

    d_ts_arr, w_ts_arr, m_ts_arr = d_bars.index.to_numpy(), w_bars.index.to_numpy(), m_bars.index.to_numpy()
    day_level_pool, day_recent_bull, day_recent_bear = {}, {}, {}
    for di in range(max(0, int(d_idx_map.min())), n_d):
        wi = int(np.searchsorted(w_ts_arr, d_ts_arr[di], side="right") - 1)
        mi = int(np.searchsorted(m_ts_arr, d_ts_arr[di], side="right") - 1)
        lvls = [float(np.max(dh[max(0, di - 4) : di + 1])), float(np.min(dl[max(0, di - 4) : di + 1]))]
        lvls.extend(d_pivot_highs_at[di])
        lvls.extend(d_pivot_lows_at[di])
        if wi >= 0:
            for kw in range(max(0, wi - 6), wi + 1):
                lvls.extend([float(wh[kw]), float(wl[kw])])
        if mi >= 0:
            for km in range(max(0, mi - 4), mi + 1):
                lvls.extend([float(mh_arr[km]), float(ml_arr[km])])
        day_level_pool[di] = np.array(sorted(set(round(x, 2) for x in lvls)), dtype=np.float64)
        day_recent_bull[di] = [
            (float(dl[ld]), float(dh[ld]))
            for ld in range(max(0, di - 2), di + 1)
            if d_bull_candle[ld] and not any(dl[c_k] <= dl[ld] for c_k in range(ld + 1, di + 1))
        ]
        day_recent_bear[di] = [
            (float(dl[ld]), float(dh[ld]))
            for ld in range(max(0, di - 2), di + 1)
            if d_bear_candle[ld] and not any(dh[c_k] >= dh[ld] for c_k in range(ld + 1, di + 1))
        ]

    cur_di = -999
    sess_min_low, sess_max_high = 1e18, -1e18
    cur_pool = np.array([3500.0])
    cur_b_list, cur_s_list = [], []
    cur_datr = 45.0

    for i in range(n):
        di = int(d_idx_map[i])
        wi = int(w_idx_map[i])
        mi = int(m_idx_map[i])
        if di != cur_di:
            cur_di = di
            sess_min_low, sess_max_high = float(l1[i]), float(h1[i])
            if di >= 0:
                cur_pool = day_level_pool[di]
                cur_b_list = day_recent_bull[di]
                cur_s_list = day_recent_bear[di]
                cur_datr = float(d_atr[di])
        else:
            if l1[i] < sess_min_low:
                sess_min_low = float(l1[i])
            if h1[i] > sess_max_high:
                sess_max_high = float(h1[i])

        px = float(c1[i])
        daily_atr_1m[i] = cur_datr
        if di >= 0:
            pdh[i], pdl[i] = dh[di], dl[di]
            daily_trend_bull[i] = (px > d_ema10[di]) and (d_ema10[di] >= d_ema20[di])
            daily_trend_bear[i] = (px < d_ema10[di]) and (d_ema10[di] <= d_ema20[di])

        for b_lo, _ in reversed(cur_b_list):
            if sess_min_low > b_lo:
                active_d_hammer_bull[i] = True
                active_d_bull_low[i] = b_lo
                break
        for _, s_hi in reversed(cur_s_list):
            if sess_max_high < s_hi:
                active_d_star_bear[i] = True
                active_d_bear_high[i] = s_hi
                break

        pos_idx = int(np.searchsorted(cur_pool, px + 4.50, side="left"))
        next_htf_res[i] = float(cur_pool[pos_idx]) if pos_idx < len(cur_pool) else (px + 110.0)
        neg_idx = int(np.searchsorted(cur_pool, px - 4.50, side="right")) - 1
        next_htf_sup[i] = float(cur_pool[neg_idx]) if neg_idx >= 0 else (px - 110.0)

        sr_prox = max(4.5, min(12.0, 0.22 * cur_datr))
        near_idx = int(np.searchsorted(cur_pool, px, side="left"))
        d_up = abs(cur_pool[near_idx] - px) if near_idx < len(cur_pool) else 999.0
        d_dn = abs(px - cur_pool[near_idx - 1]) if near_idx > 0 else 999.0
        pwh_v = float(wh[wi]) if wi >= 0 else -1e9
        pwl_v = float(wl[wi]) if wi >= 0 else -1e9
        pmh_v = float(mh_arr[mi]) if mi >= 0 else -1e9
        pml_v = float(ml_arr[mi]) if mi >= 0 else -1e9
        if d_dn <= sr_prox or abs(px - pdl[i]) <= sr_prox or abs(px - pwl_v) <= sr_prox or abs(px - pml_v) <= sr_prox:
            near_htf_sup[i] = True
        if d_up <= sr_prox or abs(pdh[i] - px) <= sr_prox or abs(pwh_v - px) <= sr_prox or abs(pmh_v - px) <= sr_prox:
            near_htf_res[i] = True

    cfg = load_config(CONFIG_PATH)
    df_feat = precompute_features(df_all.copy(), cfg)
    A = compute_maya_indicators(df_feat)

    o, h, l, c = A["o"], A["h"], A["l"], A["c"]
    ema9, ema15, ema50, ema200 = A["ema9"], A["ema15"], A["ema50"], A["ema200"]
    vz, lw, uw, b_mss, s_mss = A["vz"], A["lw"], A["uw"], A["b_mss"], A["s_mss"]
    bull_disp, bear_disp = A["bull_disp"], A["bear_disp"]
    chop, adx, atr_5m, d5, d15 = A["chop"], A["adx"], A["atr"], A["d5"], A["d15"]
    spread = df_all["avg_spread_pts"].to_numpy(dtype=np.float64)
    l2_ratio = df_all["l2_bid_ask_ratio_mean"].to_numpy(dtype=np.float64)
    rpos60 = df_feat["range_pos_60"].to_numpy(dtype=np.float64)
    sh20, sl20 = A["sh20"], A["sl20"]
    b_abs = df_feat["bull_absorption"].to_numpy(dtype=bool)
    s_abs = df_feat["bear_absorption"].to_numpy(dtype=bool)

    sh, sl_s = pd.Series(h), pd.Series(l)
    rh60 = sh.rolling(60, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl60 = sl_s.rolling(60, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    rh120 = sh.rolling(120, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl120 = sl_s.rolling(120, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    rh240 = sh.rolling(240, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl240 = sl_s.rolling(240, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    rh360 = sh.rolling(360, min_periods=1).max().shift(1).bfill().to_numpy(dtype=np.float64)
    rl360 = sl_s.rolling(360, min_periods=1).min().shift(1).bfill().to_numpy(dtype=np.float64)
    sw12_l = sl_s.rolling(12, min_periods=1).min().to_numpy(dtype=np.float64)
    sw12_h = sh.rolling(12, min_periods=1).max().to_numpy(dtype=np.float64)
    sw60_l = sl_s.rolling(60, min_periods=5).min().to_numpy(dtype=np.float64)
    sw60_h = sh.rolling(60, min_periods=5).max().to_numpy(dtype=np.float64)

    utc_hr = np.asarray(idx_1m.hour, dtype=np.int32)
    mins = np.asarray(idx_1m.minute, dtype=np.int32)
    est_hr = ((utc_hr - 5) % 24).astype(np.int32)
    ist_min_of_day = ((utc_hr * 60 + mins + 330) % 1440).astype(np.int32)
    dow = np.asarray(idx_1m.day_of_week, dtype=np.int32)
    news_lock = np.asarray(A["news_lock"], dtype=bool)

    oct8_idx = int(idx_1m.searchsorted(pd.Timestamp("2026-10-08 00:00:00+00:00"), side="left"))
    ts_sec = ((idx_1m - pd.Timestamp("1970-01-01", tz="UTC")).total_seconds()).astype(np.int64)
    ts_to_idx = {int(ts): i for i, ts in enumerate(ts_sec)}

    # -------------------------------------------------------------------------
    # 1. 17:ATLAS 30m Price Action Sniper Setups
    # -------------------------------------------------------------------------
    atlas_signals: list[dict] = []
    m30_close_indices = np.where(is_m30_close & (np.arange(n) >= oct8_idx))[0]
    for i in m30_close_indices:
        hm_utc = int(utc_hr[i]) * 60 + int(mins[i])
        if dow[i] == 5 or (dow[i] == 6 and hm_utc < 22 * 60 + 30) or (dow[i] == 4 and hm_utc >= 19 * 60):
            continue
        if (20 * 60 + 45) <= hm_utc <= (22 * 60 + 15) or news_lock[i] or spread[i] > 0.60:
            continue
        ist_m = int(ist_min_of_day[i])
        in_asia_5_10 = 300 <= ist_m <= 600
        in_lon_ny = 750 <= ist_m <= 1380
        if not (in_asia_5_10 or in_lon_ny):
            continue

        k30 = int(m30_idx_map[i])
        if k30 < 6:
            continue
        bo, bh, bl, bc = float(o30[k30]), float(h30[k30]), float(l30[k30]), float(c30[k30])
        po, ph, pl, pc = float(o30[k30 - 1]), float(h30[k30 - 1]), float(l30[k30 - 1]), float(c30[k30 - 1])
        rng30 = max(bh - bl, 0.10)
        body30 = abs(bc - bo)
        prev_body30 = abs(pc - po)
        eff_a30 = max(float(atr30[k30]), 0.22 * float(daily_atr_1m[i]), 6.0)
        e20_30, e50_30 = float(ema20_30[k30]), float(ema50_30[k30])

        near_base_30m = abs(bo - e20_30) <= 0.95 * eff_a30
        bull_engulf_30m = (
            near_base_30m and (bc > bo) and (bc > ph) and (body30 / rng30 >= 0.52)
            and (0.35 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bh - bc) / rng30 <= 0.26) and (bc >= e20_30)
            and (
                ((pc <= po) and (bo <= pc + 0.20 * eff_a30) and (body30 >= 1.05 * max(prev_body30, 0.35)))
                or ((bc > float(box5_h30_prev[k30])) and ((float(box5_h30_prev[k30]) - float(box5_l30_prev[k30])) <= 1.65 * eff_a30))
            )
        )
        bear_engulf_30m = (
            near_base_30m and (bc < bo) and (bc < pl) and (body30 / rng30 >= 0.52)
            and (0.35 * eff_a30 <= rng30 <= 1.65 * eff_a30) and ((bc - bl) / rng30 <= 0.26) and (bc <= e20_30)
            and (
                ((pc >= po) and (bo >= pc - 0.20 * eff_a30) and (body30 >= 1.05 * max(prev_body30, 0.35)))
                or ((bc < float(box5_l30_prev[k30])) and ((float(box5_h30_prev[k30]) - float(box5_l30_prev[k30])) <= 1.65 * eff_a30))
            )
        )

        htf_long_ok = active_d_hammer_bull[i] or (near_htf_sup[i] and (daily_trend_bull[i] or e20_30 >= e50_30) and not active_d_star_bear[i]) or (daily_trend_bull[i] and e20_30 > e50_30 and c[i] > ema200[i] and not active_d_star_bear[i])
        htf_short_ok = active_d_star_bear[i] or (near_htf_res[i] and (daily_trend_bear[i] or e20_30 <= e50_30) and not active_d_hammer_bull[i]) or (daily_trend_bear[i] and e20_30 < e50_30 and c[i] < ema200[i] and not active_d_hammer_bull[i])
        flow_long_ok = (l2_ratio[i] >= 1.01) and (d5[i] > 0 or d15[i] > 0) and (vz[i] >= -0.05)
        flow_short_ok = (l2_ratio[i] <= 0.99) and (d5[i] < 0 or d15[i] < 0) and (vz[i] >= -0.05)

        if bull_engulf_30m and htf_long_ok and flow_long_ok:
            sl_dist = round(max(4.50, min(20.00, (bc - min(bl, pl)) + 0.60)), 2)
            if (float(next_htf_res[i]) - bc) >= max(2.0 * sl_dist, 14.0):
                atlas_signals.append({
                    "idx": int(i), "direction": "LONG", "tf": "30m", "setup_agent": "17:ATLAS",
                    "playbook": "ATLAS_30M_ENGULF_HTF", "sl_dist": sl_dist, "exit_sd": sl_dist,
                    "is_atlas": True, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None,
                    "htf_reason": "DAILY_HAMMER_RESPECT" if active_d_hammer_bull[i] else ("HTF_SR_RECLAIM" if near_htf_sup[i] else "DAILY_TREND_ALIGN"),
                    "session_tag": "ASIA" if in_asia_5_10 else ("LONDON" if 2 <= est_hr[i] <= 7 else "NEW_YORK"),
                })
        elif bear_engulf_30m and htf_short_ok and flow_short_ok:
            sl_dist = round(max(4.50, min(20.00, (max(bh, ph) - bc) + 0.60)), 2)
            if (bc - float(next_htf_sup[i])) >= max(2.0 * sl_dist, 14.0):
                atlas_signals.append({
                    "idx": int(i), "direction": "SHORT", "tf": "30m", "setup_agent": "17:ATLAS",
                    "playbook": "ATLAS_30M_ENGULF_HTF", "sl_dist": sl_dist, "exit_sd": sl_dist,
                    "is_atlas": True, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None,
                    "htf_reason": "DAILY_STAR_RESPECT" if active_d_star_bear[i] else ("HTF_SR_REJECT" if near_htf_res[i] else "DAILY_TREND_ALIGN"),
                    "session_tag": "ASIA" if in_asia_5_10 else ("LONDON" if 2 <= est_hr[i] <= 7 else "NEW_YORK"),
                })

    # -------------------------------------------------------------------------
    # 2. Verified Oct 8 -> Nov 26 Desk Signals + Causal Nov 26 -> Nov 28 Tail
    # -------------------------------------------------------------------------
    with open(OCT26_REPORT_JSON, "r", encoding="utf-8") as f:
        oct_rep = json.load(f)
    desk_by_idx: dict[int, dict] = {}
    max_rep_ts = 0
    for t in oct_rep["profiles"]["MASTER_24H_ASIA_NY_PEAK"]["trades"]:
        ets = int(t["entry_ts"])
        max_rep_ts = max(max_rep_ts, ets)
        if ets in ts_to_idx:
            i = ts_to_idx[ets]
            sld = round(max(3.0, min(9.35, float(t.get("init_risk_pts", 5.2)))), 2)
            desk_by_idx[i] = {
                "idx": i, "direction": str(t["direction"]), "tf": str(t.get("tf", "5m")),
                "setup_agent": str(t.get("setup_agent", "16AG_MASTER")),
                "playbook": str(t.get("playbook", "MASTER_24H_L2")),
                "sl_dist": sld, "exit_sd": round(max(sld, sld / 0.85), 2),
                "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None,
                "htf_reason": "VERIFIED_24H_L2_MASTER",
                "session_tag": str(t.get("session", "ASIA")).upper(),
            }

    # Extend Desk Signals causally onto Nov 26 -> Nov 28 tail via live.evaluate_gold_signal + 24H Asia/NY Peak L2 Patterns
    s_rh15_g = pd.Series(h).shift(1).rolling(15).max().to_numpy()
    s_rl15_g = pd.Series(l).shift(1).rolling(15).min().to_numpy()
    s_rh30_g = pd.Series(h).shift(1).rolling(30).max().to_numpy()
    s_rl30_g = pd.Series(l).shift(1).rolling(30).min().to_numpy()
    tr1_g = np.maximum(h - l, np.maximum(np.abs(h - np.roll(c, 1)), np.abs(l - np.roll(c, 1))))
    tr1_g[0] = h[0] - l[0]
    atr1m_g = pd.Series(tr1_g).rolling(14, min_periods=1).mean().to_numpy()
    last_24h_pb_i, last_24h_2h_i = -999, -999

    tail_start_idx = int(idx_1m.searchsorted(pd.Timestamp(max_rep_ts + 60, unit="s", tz="UTC"), side="left"))
    if tail_start_idx < n:
        buf = live.HUB.markets["XAUTUSD"]
        buf.bars_1m.clear()
        warm_from = max(0, tail_start_idx - 3000)
        for w_i in range(warm_from, tail_start_idx):
            buf.bars_1m.append({
                "time": int(ts_sec[w_i]),
                "open": float(o[w_i]), "high": float(h[w_i]), "low": float(l[w_i]), "close": float(c[w_i]),
                "volume": float(df_all["delta_raw_volume"].iloc[w_i]),
            })
        for t_i in range(tail_start_idx, n):
            buf.bars_1m.append({
                "time": int(ts_sec[t_i]),
                "open": float(o[t_i]), "high": float(h[t_i]), "low": float(l[t_i]), "close": float(c[t_i]),
                "volume": float(df_all["delta_raw_volume"].iloc[t_i]),
            })
            if dow[t_i] == 5 or (dow[t_i] == 6 and int(utc_hr[t_i]) < 22):
                continue

            # 1) 16-Agent + 4H Judas Live Engine (on 5m close)
            added_desk = False
            if int(mins[t_i]) % 5 == 0:
                r5 = float(l2_ratio[t_i])
                buf.l2_depth = {
                    "ratio": r5, "l2_max": max(1.1, r5 * 1.12),
                    "imbalance": round((r5 - 1.0) / max(r5 + 1.0, 1.0), 3),
                    "spread": float(spread[t_i]), "timestamp": float(ts_sec[t_i]),
                }
                ctx = live.compute_symbol_context("XAUTUSD", bar_ts=int(ts_sec[t_i]))
                if ctx:
                    sig = live.evaluate_gold_signal(ctx)
                    if sig:
                        desk_by_idx[t_i] = {
                            "idx": t_i, "direction": sig["direction"], "tf": sig["tf"],
                            "setup_agent": sig["setup_agent"], "playbook": sig["playbook"],
                            "sl_dist": float(sig["sl_dist"]), "exit_sd": float(sig["exit_sd"]),
                            "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None,
                            "htf_reason": "LIVE_TAIL_ENGINE", "session_tag": ctx["sess"],
                        }
                        added_desk = True

            # 2) Causal 24H_TREND_PB_L2 & 24H_2H_SWEEP_L2OF (Asia + NY Peak hours: not 07-12 UTC)
            if (not added_desk) and not (7 <= int(utc_hr[t_i]) < 13) and t_i >= 130:
                rng_t = max(float(h[t_i] - l[t_i]), 0.10)
                is_b_t = (c[t_i] > o[t_i]) and ((c[t_i] - o[t_i]) >= 0.35 * rng_t)
                is_s_t = (c[t_i] < o[t_i]) and ((o[t_i] - c[t_i]) >= 0.35 * rng_t)
                lr_t = float(l2_ratio[t_i])
                dv5_t, dv15_t, ad_t = float(d5[t_i]), float(d15[t_i]), float(adx[t_i])
                pat_dir, pat_fam = None, None
                if ad_t >= 20.0 and (t_i - last_24h_pb_i >= 20):
                    if (ema50[t_i] > ema200[t_i] + 2.0) and (s_rh30_g[t_i] - float(np.min(l[t_i - 6 : t_i + 1])) >= 4.0) and (float(np.min(l[t_i - 4 : t_i + 1])) < s_rl15_g[t_i]) and (c[t_i] > s_rl15_g[t_i]) and is_b_t and lr_t >= 1.02 and dv5_t > 0:
                        pat_dir, pat_fam, last_24h_pb_i = "LONG", "24H_TREND_PB_L2", t_i
                    elif (ema50[t_i] < ema200[t_i] - 2.0) and (float(np.max(h[t_i - 6 : t_i + 1])) - s_rl30_g[t_i] >= 4.0) and (float(np.max(h[t_i - 4 : t_i + 1])) > s_rh15_g[t_i]) and (c[t_i] < s_rh15_g[t_i]) and is_s_t and lr_t <= 0.98 and dv5_t < 0:
                        pat_dir, pat_fam, last_24h_pb_i = "SHORT", "24H_TREND_PB_L2", t_i
                if pat_dir is None and (t_i - last_24h_2h_i >= 25):
                    if float(np.min(l[t_i - 6 : t_i + 1])) < float(rl120[t_i]) - 1.0 and c[t_i] > float(rl120[t_i]) + 0.5 and is_b_t and lr_t >= 1.04 and dv5_t > 0 and dv15_t > -0.1:
                        pat_dir, pat_fam, last_24h_2h_i = "LONG", "24H_2H_SWEEP_L2OF", t_i
                    elif float(np.max(h[t_i - 6 : t_i + 1])) > float(rh120[t_i]) + 1.0 and c[t_i] < float(rh120[t_i]) - 0.5 and is_s_t and lr_t <= 0.96 and dv5_t < 0 and dv15_t < 0.1:
                        pat_dir, pat_fam, last_24h_2h_i = "SHORT", "24H_2H_SWEEP_L2OF", t_i
                if pat_dir is not None and not any(abs(t_i - bi) < 10 for bi in desk_by_idx):
                    sld_p = round(max(3.0, min(9.35, float(np.clip(float(atr1m_g[t_i]) * 2.5, 5.5, 11.0)))), 2)
                    sess_p = "ASIA" if int(utc_hr[t_i]) < 7 else "NEW_YORK"
                    desk_by_idx[t_i] = {
                        "idx": t_i, "direction": pat_dir, "tf": "15m",
                        "setup_agent": pat_fam, "playbook": pat_fam,
                        "sl_dist": sld_p, "exit_sd": round(max(sld_p, sld_p / 0.85), 2),
                        "is_atlas": False, "is_liq_box": False, "liq_target_px": None, "box_mid_px": None,
                        "htf_reason": "LIVE_24H_L2_PATTERN", "session_tag": sess_p,
                    }

    desk_signals = [desk_by_idx[k] for k in sorted(desk_by_idx.keys())]

    # -------------------------------------------------------------------------
    # 3. NEW 5:LEO x 7:NINA 5-Rule Consolidation Liquidity-Hunt & Opposite-Pool Sniper
    #    - Asia builds the consolidation box; London (07:00-12:00 UTC) & NY (12:15-17:30 UTC) hunt it!
    #    - Rule 1: Multi-touch tight consolidation box (75m or 135m) with >=2 untouched EQH/EQL on target side
    #    - Rule 2: Side 1 swept FIRST (>= $0.45 sweep in last 4m) + L2/Delta/MSS reclaim inside box, aligned with HTF/Macro!
    # -------------------------------------------------------------------------
    liq_box_signals: list[dict] = []
    last_liq_sig_idx = -999
    eval_5m_indices = np.where((mins % 5 == 4) & (np.arange(n) >= oct8_idx))[0]

    for i in eval_5m_indices:
        if i - last_liq_sig_idx < 25 or i < 200:
            continue
        hm_utc = int(utc_hr[i]) * 60 + int(mins[i])
        if dow[i] == 5 or (dow[i] == 6 and hm_utc < 22 * 60 + 15) or (dow[i] == 4 and hm_utc >= 19 * 60 + 30):
            continue
        if (20 * 60 + 45) <= hm_utc <= (22 * 60 + 15) or news_lock[i] or spread[i] > 0.50:
            continue
        # Trade Liquidity-Box Hunts during institutional London & NY Liquidity Killzones (06:45 - 17:45 UTC),
        # or in Asia ONLY when backed by an Unbroken Daily Hammer / Shooting-Star!
        in_ldn_ny_kz = (6 * 60 + 45) <= hm_utc <= (17 * 60 + 45)
        if (not in_ldn_ny_kz) and not (active_d_hammer_bull[i] or active_d_star_bear[i]):
            continue

        px = float(c[i])
        o5 = float(o[i - 4])
        h5 = float(np.max(h[i - 4 : i + 1]))
        l5 = float(np.min(l[i - 4 : i + 1]))
        body5 = max(abs(px - o5), 0.25)
        lw5 = (min(o5, px) - l5) / body5
        uw5 = (h5 - max(o5, px)) / body5
        b_reclaim_5m = (px > o5 and (px - o5) >= 0.35 * max(h5 - l5, 0.2)) or (lw5 >= 1.25 and px >= o[i])
        s_reclaim_5m = (px < o5 and (o5 - px) >= 0.35 * max(h5 - l5, 0.2)) or (uw5 >= 1.25 and px <= o[i])
        a5 = max(float(atr_5m[i]), 1.50)
        datr = max(float(daily_atr_1m[i]), 25.0)
        sess_lbl = "ASIA" if int(utc_hr[i]) < 7 else ("LONDON" if int(utc_hr[i]) < 13 else "NEW_YORK")

        best_setup = None
        sw_lo_4 = l5
        sw_hi_4 = h5

        for win_len in (90, 150):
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

            if not (6.50 <= box_w <= min(18.50, 0.40 * datr)):
                continue
            in_core = np.mean((c_win >= box_lo + 0.08 * box_w) & (c_win <= box_hi - 0.08 * box_w))
            if in_core < 0.68:
                continue

            tol = max(0.60, 0.12 * box_w)
            # LONG CANDIDATE: Bottom (SSL) swept >= $0.50 & 5m reclaimed + Top (BSL) has >=3 untouched Equal Highs!
            if (sw_lo_4 <= box_lo - 0.50) and (sw_hi_4 <= box_hi - 0.40):
                if (box_lo + 0.30 <= px <= box_lo + 0.35 * box_w) and b_reclaim_5m and (px >= ema9[i] - 0.30):
                    eqh_touches = _count_distinct_touches(h_win, box_hi, tol, is_high=True, min_sep=12)
                    if eqh_touches >= 3:
                        flow_ok = (l2_ratio[i] >= 1.06) and (d5[i] > 0) and (d15[i] > 0 or b_abs[i]) and (vz[i] >= 0.10)
                        trend_ok = (
                            (ema50[i] > ema200[i] and px >= ema50[i] - 3.5)
                            or active_d_hammer_bull[i]
                            or (near_htf_sup[i] and OWEN["owen_gold_score"][i] >= 0.30)
                        ) and (not active_d_star_bear[i] or (active_d_bear_high[i] - px > 15.0))
                        if flow_ok and trend_ok:
                            buf_pts = max(0.80, min(1.75, 0.28 * a5))
                            sl_d = round(float(np.clip((px - sw_lo_4) + buf_pts, 3.20, 6.80)), 2)
                            liq_tgt = round(box_hi + 0.35, 2)
                            if (liq_tgt - px) >= max(2.40 * sl_d, 8.00):
                                best_setup = {
                                    "idx": int(i), "direction": "LONG", "tf": "5m",
                                    "setup_agent": "5:LEO_x_7:NINA", "playbook": f"LIQ_BOX_SNIPER_{win_len}M",
                                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, sl_d / 0.85), 2),
                                    "is_atlas": False, "is_liq_box": True,
                                    "liq_target_px": liq_tgt, "box_edge_swept": round(box_lo, 2),
                                    "box_mid_px": round(0.5 * (box_hi + box_lo), 2),
                                    "eq_touches": int(eqh_touches),
                                    "htf_reason": f"SSL_SWEPT->BSL_{eqh_touches}xEQH_MAGNET",
                                    "session_tag": sess_lbl,
                                }
                                break

            # SHORT CANDIDATE: Top (BSL) swept >= $0.50 & 5m reclaimed + Bottom (SSL) has >=3 untouched Equal Lows!
            if (sw_hi_4 >= box_hi + 0.50) and (sw_lo_4 >= box_lo + 0.40):
                if (box_hi - 0.35 * box_w <= px <= box_hi - 0.30) and s_reclaim_5m and (px <= ema9[i] + 0.30):
                    eql_touches = _count_distinct_touches(l_win, box_lo, tol, is_high=False, min_sep=12)
                    if eql_touches >= 3:
                        flow_ok = (l2_ratio[i] <= 0.94) and (d5[i] < 0) and (d15[i] < 0 or s_abs[i]) and (vz[i] >= 0.10)
                        trend_ok = (
                            (ema50[i] < ema200[i] and px <= ema50[i] + 3.5)
                            or active_d_star_bear[i]
                            or (near_htf_res[i] and OWEN["owen_gold_score"][i] <= -0.30)
                        ) and (not active_d_hammer_bull[i] or (px - active_d_bull_low[i] > 15.0))
                        if flow_ok and trend_ok:
                            buf_pts = max(0.80, min(1.75, 0.28 * a5))
                            sl_d = round(float(np.clip((sw_hi_4 - px) + buf_pts, 3.20, 6.80)), 2)
                            liq_tgt = round(box_lo - 0.35, 2)
                            if (px - liq_tgt) >= max(2.40 * sl_d, 8.00):
                                best_setup = {
                                    "idx": int(i), "direction": "SHORT", "tf": "5m",
                                    "setup_agent": "5:LEO_x_7:NINA", "playbook": f"LIQ_BOX_SNIPER_{win_len}M",
                                    "sl_dist": sl_d, "exit_sd": round(max(sl_d, sl_d / 0.85), 2),
                                    "is_atlas": False, "is_liq_box": True,
                                    "liq_target_px": liq_tgt, "box_edge_swept": round(box_hi, 2),
                                    "box_mid_px": round(0.5 * (box_hi + box_lo), 2),
                                    "eq_touches": int(eql_touches),
                                    "htf_reason": f"BSL_SWEPT->SSL_{eql_touches}xEQL_MAGNET",
                                    "session_tag": sess_lbl,
                                }
                                break

        if best_setup is not None:
            liq_box_signals.append(best_setup)
            last_liq_sig_idx = int(i)

    # Also enrich existing Desk sweep setups (`JUDAS`, `NINA`, `2H_SWEEP`) with opposite liquidity magnet if inside a tight 2H coil!
    for ds in desk_signals:
        di = ds["idx"]
        if any(tok in ds["setup_agent"] for tok in ("JUDAS", "NINA", "2H_SWEEP")) and di >= 130:
            bh_120 = float(rh120[di])
            bl_120 = float(rl120[di])
            bw_120 = bh_120 - bl_120
            epx = float(c[di])
            if 6.0 <= bw_120 <= 20.0:
                if ds["direction"] == "LONG" and (epx <= bl_120 + 0.35 * bw_120) and ((bh_120 - epx) >= 2.2 * ds["sl_dist"]):
                    ds["liq_target_px"] = round(bh_120 + 0.30, 2)
                    ds["box_mid_px"] = round(0.5 * (bh_120 + bl_120), 2)
                elif ds["direction"] == "SHORT" and (epx >= bh_120 - 0.35 * bw_120) and ((epx - bl_120) >= 2.2 * ds["sl_dist"]):
                    ds["liq_target_px"] = round(bl_120 - 0.30, 2)
                    ds["box_mid_px"] = round(0.5 * (bh_120 + bl_120), 2)

    bear_votes = (
        ((c < o) & ((uw >= 1.15) | bear_disp)).astype(np.int8)
        + ((d5 < 0) & (d15 < 0)).astype(np.int8)
        + (l2_ratio <= 0.88).astype(np.int8)
        + (s_mss & (c < ema15)).astype(np.int8)
        + ((vz >= 1.15) & (c < o)).astype(np.int8)
    )
    bull_votes = (
        ((c > o) & ((lw >= 1.15) | bull_disp)).astype(np.int8)
        + ((d5 > 0) & (d15 > 0)).astype(np.int8)
        + (l2_ratio >= 1.12).astype(np.int8)
        + (b_mss & (c > ema15)).astype(np.int8)
        + ((vz >= 1.15) & (c > o)).astype(np.int8)
    )
    bull_flow_ok = ((c >= ema15).astype(np.int8) + (d15 >= 0).astype(np.int8) + (l2_ratio >= 0.99).astype(np.int8)) >= 2
    bear_flow_ok = ((c <= ema15).astype(np.int8) + (d15 <= 0).astype(np.int8) + (l2_ratio <= 1.01).astype(np.int8)) >= 2

    # Save enriched Oct 8 -> Now dataset inside `port 5059/data/`
    oct8_export = df_all.iloc[oct8_idx:].copy()
    oct8_export["owen_gold_score"] = np.round(OWEN["owen_gold_score"][oct8_idx:], 4)
    oct8_export["usd_score"] = np.round(OWEN["usd_score"][oct8_idx:], 4)
    oct8_export["yield_score"] = np.round(OWEN["yield_score"][oct8_idx:], 4)
    oct8_export["oil_score"] = np.round(OWEN["oil_score"][oct8_idx:], 4)
    oct8_export["silver_score"] = np.round(OWEN["silver_score"][oct8_idx:], 4)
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
        "o": o, "h": h, "l": l, "c": c, "ema9": ema9, "ema15": ema15, "atr_5m": atr_5m,
        "lw": lw, "uw": uw, "b_mss": b_mss, "s_mss": s_mss, "d5": d5, "d15": d15, "vz": vz,
        "l2_ratio": l2_ratio, "rpos60": rpos60, "sh20": sh20, "sl20": sl20,
        "rh60": rh60, "rl60": rl60, "rh120": rh120, "rl120": rl120,
        "rh240": rh240, "rl240": rl240, "rh360": rh360, "rl360": rl360,
        "sw12_l": sw12_l, "sw12_h": sw12_h, "sw60_l": sw60_l, "sw60_h": sw60_h,
        "utc_hr": utc_hr, "mins": mins, "dow": dow, "news_lock": news_lock, "spread": spread,
        "bear_votes": bear_votes, "bull_votes": bull_votes,
        "bull_flow_ok": bull_flow_ok, "bear_flow_ok": bear_flow_ok,
    }
    print(
        f"[3/6] Prepared {len(desk_signals)} Desk setups, {len(atlas_signals)} 17:ATLAS 30m setups, "
        f"& {len(liq_box_signals)} 5-Rule Liquidity-Box Sniper setups in {time.time() - t0:.2f}s"
    )
    print(f"[4/6] Saved self-contained master dataset -> {OUT_PARQUET}")
    return H, M, atlas_signals, desk_signals, liq_box_signals


def round_number_front_run(entry_px: float, target_px: float, is_long: bool) -> float:
    step = 50.0
    if is_long and target_px > entry_px + 5.0:
        first_lvl = math.ceil((entry_px + 3.0) / step) * step
        if entry_px + 6.0 <= first_lvl <= target_px + 2.2 and abs(target_px - first_lvl) <= 3.2:
            return round(first_lvl - 1.60, 2)
    elif (not is_long) and target_px < entry_px - 5.0:
        first_lvl = math.floor((entry_px - 3.0) / step) * step
        if target_px - 2.2 <= first_lvl <= entry_px - 6.0 and abs(target_px - first_lvl) <= 3.2:
            return round(first_lvl + 1.60, 2)
    return round(target_px, 2)


def blocked_by_round_wall(px: float, is_long: bool) -> bool:
    nearest_100 = round(px / 100.0) * 100.0
    if is_long and (0.05 <= (nearest_100 - px) <= 1.50):
        return True
    if (not is_long) and (0.05 <= (px - nearest_100) <= 1.50):
        return True
    return False


def _size_lots(risk_usd: float, sl_dist: float, entry_px: float, live_eq: float = 100.0) -> int:
    # Fee-inclusive $5.00 risk cap (0.01%/side round-trip = 0.02% * entry_px) + 50x Cross-Margin Guard
    eff_sl = max(sl_dist, 0.50) + (2.0 * FEE_PER_SIDE * entry_px)
    raw_lots = max(1, int(round((risk_usd / eff_sl) / LOT_SIZE)))
    max_margin_lots = max(1, int((max(live_eq, 50.0) * 50.0 * 0.85) / max(entry_px * LOT_SIZE, 1e-6)))
    return min(raw_lots, max_margin_lots)


def simulate_gold_port5059_profile(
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
    ema9, ema15, atr_5m = M["ema9"], M["ema15"], M["atr_5m"]
    b_mss, s_mss, d5, d15, vz, l2_ratio = M["b_mss"], M["s_mss"], M["d5"], M["d15"], M["vz"], M["l2_ratio"]
    lw, uw, rpos60, sh20, sl20 = M["lw"], M["uw"], M["rpos60"], M["sh20"], M["sl20"]
    sw12_l, sw12_h, sw60_l, sw60_h = M["sw12_l"], M["sw12_h"], M["sw60_l"], M["sw60_h"]
    utc_hr, mins, dow, news_lock, spread = M["utc_hr"], M["mins"], M["dow"], M["news_lock"], M["spread"]
    bear_votes, bull_votes = M["bear_votes"], M["bull_votes"]
    bull_flow_ok, bear_flow_ok = M["bull_flow_ok"], M["bear_flow_ok"]

    is_baseline = mode == "baseline"
    use_halfcut = mode == "with_halfcut"
    use_hybrid = mode == "adaptive_hybrid"

    sig_map: dict[int, dict] = {}
    atlas_map: dict[int, dict] = {}
    scaleup_map: dict[int, dict] = {}
    owen_vetoed_count = 0

    for asig in atlas_signals:
        i = asig["idx"]
        if i < start_idx:
            continue
        if use_owen_macro and asig["direction"] == "SHORT" and OWEN["safe_haven_bid"][i]:
            owen_vetoed_count += 1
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
        # 1. Liquidity-Box Sniper signals (if enabled) — Desk retains priority on exact same bar
        if use_liq_sniper:
            for lsig in liq_box_signals:
                i = lsig["idx"]
                if i < start_idx:
                    continue
                is_l = lsig["direction"] == "LONG"
                if blocked_by_round_wall(float(c[i]), is_l):
                    continue
                if use_owen_macro:
                    if (not is_l) and OWEN["safe_haven_bid"][i]:
                        owen_vetoed_count += 1
                        continue
                    if is_l and OWEN["veto_long_scalp"][i]:
                        owen_vetoed_count += 1
                        continue
                    if (not is_l) and OWEN["veto_short_scalp"][i]:
                        owen_vetoed_count += 1
                        continue
                sig_map[i] = dict(lsig)
                scaleup_map[i] = dict(lsig)

        # 2. Verified 16-Agent + 24H L2 Desk Signals
        for s in desk_signals:
            i = s["idx"]
            if i < start_idx:
                continue
            is_l = s["direction"] == "LONG"
            if is_l and H["active_d_star_bear"][i] and (float(H["active_d_bear_high"][i]) - float(c[i])) <= 12.0:
                continue
            if (not is_l) and H["active_d_hammer_bull"][i] and (float(c[i]) - float(H["active_d_bull_low"][i])) <= 12.0:
                continue
            if blocked_by_round_wall(float(c[i]), is_l):
                continue
            if use_owen_macro:
                ag_name = s["setup_agent"]
                is_fast_scalp = (s["tf"] in ("1m", "5m")) and not any(x in ag_name for x in ("JUDAS", "NINA", "MAYA", "2H_SWEEP"))
                if is_fast_scalp:
                    if is_l and OWEN["veto_long_scalp"][i]:
                        owen_vetoed_count += 1
                        continue
                    if (not is_l) and OWEN["veto_short_scalp"][i]:
                        owen_vetoed_count += 1
                        continue
                elif (not is_l) and OWEN["safe_haven_bid"][i]:
                    owen_vetoed_count += 1
                    continue
            sc = dict(s)
            if not use_liq_sniper:
                sc["liq_target_px"] = None
                sc["box_mid_px"] = None
            sig_map[i] = sc

        # 3. 17:ATLAS 30m Institutional Launches
        for i, asig in atlas_map.items():
            sig_map[i] = dict(asig)

    trades: list[dict] = []
    eq = START_EQUITY
    k = start_idx

    # Rule 3 ("Double-Sweep" 2nd-Spring Armed Re-Entry State)
    armed_spring: dict | None = None

    while k < n - 2:
        sig = None
        if use_liq_sniper and armed_spring is not None:
            if k > armed_spring["expire_idx"]:
                armed_spring = None
            elif not news_lock[k] and spread[k] <= 0.55:
                sp_l = armed_spring["direction"] == "LONG"
                edge_px = armed_spring["box_edge_swept"]
                if sp_l:
                    w2_lo = float(np.min(l[max(0, k - 2) : k + 1]))
                    if (w2_lo < armed_spring["prev_stop_px"] + 0.30) and (edge_px + 0.20 <= c[k] <= edge_px + 3.20) and (c[k] > o[k]) and (l2_ratio[k] >= 1.04) and (d5[k] > 0):
                        sld2 = round(float(np.clip((float(c[k]) - w2_lo) + max(0.75, 0.26 * float(atr_5m[k])), 3.00, 7.00)), 2)
                        if (armed_spring["liq_target_px"] - float(c[k])) >= 2.2 * sld2:
                            sig = {
                                **armed_spring["base_sig"],
                                "idx": int(k), "sl_dist": sld2, "exit_sd": round(max(sld2, sld2 / 0.85), 2),
                                "playbook": "LIQ_2ND_SPRING_RECLAIM",
                                "htf_reason": "DOUBLE_SWEEP_2ND_SPRING->" + armed_spring["base_sig"]["htf_reason"],
                            }
                            armed_spring = None
                else:
                    w2_hi = float(np.max(h[max(0, k - 2) : k + 1]))
                    if (w2_hi > armed_spring["prev_stop_px"] - 0.30) and (edge_px - 3.20 <= c[k] <= edge_px - 0.20) and (c[k] < o[k]) and (l2_ratio[k] <= 0.96) and (d5[k] < 0):
                        sld2 = round(float(np.clip((w2_hi - float(c[k])) + max(0.75, 0.26 * float(atr_5m[k])), 3.00, 7.00)), 2)
                        if (float(c[k]) - armed_spring["liq_target_px"]) >= 2.2 * sld2:
                            sig = {
                                **armed_spring["base_sig"],
                                "idx": int(k), "sl_dist": sld2, "exit_sd": round(max(sld2, sld2 / 0.85), 2),
                                "playbook": "LIQ_2ND_SPRING_RECLAIM",
                                "htf_reason": "DOUBLE_SWEEP_2ND_SPRING->" + armed_spring["base_sig"]["htf_reason"],
                            }
                            armed_spring = None

        if sig is None:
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
        tf = sig["tf"]

        lots = _size_lots(BASE_RISK_USD, sl_dist, e_px, eq)
        initial_lots = lots
        avg_entry = e_px
        fee_be_pts = 2.0 * FEE_PER_SIDE * e_px
        realized_gross = 0.0
        realized_fees = (lots * LOT_SIZE) * e_px * FEE_PER_SIDE
        init_sl_px = round(e_px - s_mult * sl_dist, 2)
        cur_sl = init_sl_px

        if is_long:
            sr1h = (M["rh60"][e_idx] - e_px) / exit_sd
            w_cands = [sr1h, (M["rh120"][e_idx] - e_px) / exit_sd, (M["rh240"][e_idx] - e_px) / exit_sd, (M["rh360"][e_idx] - e_px) / exit_sd]
        else:
            sr1h = (e_px - M["rl60"][e_idx]) / exit_sd
            w_cands = [sr1h, (e_px - M["rl120"][e_idx]) / exit_sd, (e_px - M["rl240"][e_idx]) / exit_sd, (e_px - M["rl360"][e_idx]) / exit_sd]
        sr_walls = sorted({round(float(w), 2) for w in w_cands if 1.15 <= w <= 3.60})

        if is_baseline:
            outer_tp_r = 3.50
            for w in reversed(sr_walls):
                if 2.60 <= w <= 3.65:
                    outer_tp_r = round(w * 0.98, 2)
                    break
            tp_px = round(e_px + s_mult * outer_tp_r * exit_sd, 2)
            halfcut_px = None
        else:
            raw_htf_tp = float(H["next_htf_res"][e_idx]) if is_long else float(H["next_htf_sup"][e_idx])
            min_htf_tp = e_px + s_mult * (5.5 * exit_sd if is_atlas else 4.8 * exit_sd)
            if (is_long and raw_htf_tp < min_htf_tp) or ((not is_long) and raw_htf_tp > min_htf_tp):
                raw_htf_tp = e_px + s_mult * (8.5 * exit_sd if is_atlas else 6.5 * exit_sd)
            tp_px = round_number_front_run(e_px, raw_htf_tp, is_long)

            if has_liq_magnet:
                # Place Half-Cut right on the opposite Consolidation Liquidity Pool!
                halfcut_px = round_number_front_run(e_px, float(liq_target_px), is_long)
            else:
                first_w = sr_walls[0] if sr_walls else 1.85
                hc_r = max(1.60, min(2.20, first_w * 0.97)) if sr_walls else 1.80
                halfcut_px = round_number_front_run(e_px, e_px + s_mult * hc_r * exit_sd, is_long)

        liq_dist_pts = max(abs(float(liq_target_px) - e_px), 4.0) if has_liq_magnet else 0.0
        liq_touched_bar = -1

        partial_done = False
        scaled_up = False
        box_hugged = False
        stall_locked = False
        stage = 0
        stage_reason = ""
        peak_fav = 0.0
        peak_bar = e_idx
        exit_px = e_px
        exit_idx = e_idx + 1
        exit_reason = "STOP_LOSS"
        base_max_hold = 270 if tf in ("15m", "30m", "1h") else 180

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
            sl_close_r = s_mult * (cj - avg_entry) / sl_dist

            if (lj <= cur_sl) if is_long else (hj >= cur_sl):
                # Gap-open realism: if 1m bar opens beyond stop, fill at gap open oj!
                exit_px = round(min(cur_sl, oj) if is_long else max(cur_sl, oj), 2)
                exit_idx = j
                exit_reason = stage_reason if stage_reason else "STOP_LOSS"
                break

            if (not is_baseline) and dow[j] == 4 and (int(utc_hr[j]) * 60 + int(mins[j])) >= (20 * 60 + 50):
                exit_px = round(cj, 2)
                exit_idx = j
                exit_reason = "FRIDAY_WEEKEND_LOCK"
                break

            if (hj >= tp_px) if is_long else (lj <= tp_px):
                exit_px = tp_px
                exit_idx = j
                exit_reason = "SR_CEILING_TP" if is_baseline else "HTF_DAILY_SR_TP"
                break

            opp_mss = bool(s_mss[j]) if is_long else bool(b_mss[j])
            opp_d5 = (d5[j] < 0) if is_long else (d5[j] > 0)
            opp_d15 = (d15[j] < 0) if is_long else (d15[j] > 0)
            ema15_lost = (cj < ema15[j]) if is_long else (cj > ema15[j])
            sw20_brk = (cj < sl20[j]) if is_long else (cj > sh20[j])

            # Rule 4: On Consolidation Liquidity-Box trades, give extra patience against tiny <1.0R mid-box wiggles
            # (stall_trig=0.72R & 12m instead of 0.54R & 6m), while ALWAYS locking Breakeven at >=1.05R!
            liq_progress = (peak_fav / liq_dist_pts) if has_liq_magnet else 1.0

            if (not is_atlas) and (not partial_done):
                if stage == 0 and bars_held >= 6 and (peak_fav / sl_dist) <= 0.32 and (-0.86 <= sl_close_r <= -0.68):
                    if opp_mss and sw20_brk and opp_d5 and vz[j] >= 1.15:
                        exit_px, exit_idx, exit_reason = round(cj, 2), j, "INSTANT_PRE_SL_CUT"
                        break
                if (not is_liq_box) and stage == 0 and sr1h <= 0.15 and bars_held >= 5 and mfe_r >= 0.50 and cur_r <= -0.25 and opp_mss and ema15_lost:
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "FAILED_SR_BREAK_CUT"
                    break
                if tf in ("1m", "5m") and stage <= 1 and mfe_r >= (0.88 if has_liq_magnet else 0.75) and (0.18 <= cur_r <= 0.26) and opp_mss and opp_d5:
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "FAST_REVERSAL_SAVE"
                    break
                st_trig = 0.72 if has_liq_magnet else 0.54
                st_bars = 12 if has_liq_magnet else 6
                if stage <= 1 and mfe_r >= st_trig:
                    stalled = (j - peak_bar) >= st_bars
                    if (opp_mss and opp_d5 and (not has_liq_magnet or mfe_r >= 0.85)) or (stalled and ema15_lost):
                        lock_px = round(avg_entry + s_mult * max(0.33 * exit_sd, fee_be_pts), 2)
                        if (cj >= lock_px and lock_px > cur_sl) if is_long else (cj <= lock_px and lock_px < cur_sl):
                            cur_sl, stage, stall_locked, stage_reason = lock_px, max(stage, 1), True, "SMART_STALL_LOCK"
                    elif (not has_liq_magnet) and stalled and (not ema15_lost) and (not stall_locked):
                        breath_r = min(0.40, max(0.12, mfe_r - 0.52))
                        lock_px = round(avg_entry + s_mult * max(breath_r * exit_sd, fee_be_pts), 2)
                        if (cj >= lock_px and lock_px > cur_sl) if is_long else (cj <= lock_px and lock_px < cur_sl):
                            cur_sl, stage, stage_reason = lock_px, max(stage, 1), "BREATHING_LOCK"

            if is_baseline:
                if mfe_r >= 1.25:
                    hit_w = False
                    for w in sr_walls:
                        if (0.95 * w <= mfe_r <= 1.08 * w) and cur_r >= 1.10:
                            rej = (
                                (cj < oj and (d5[j] < 0 or uw[j] >= 1.05 or cj < ema9[j]))
                                or ((j - peak_bar >= 2) and cur_r >= 0.88 * w and (d5[j] < 0 or s_mss[j]))
                            ) if is_long else (
                                (cj > oj and (d5[j] > 0 or lw[j] >= 1.05 or cj > ema9[j]))
                                or ((j - peak_bar >= 2) and cur_r >= 0.88 * w and (d5[j] > 0 or b_mss[j]))
                            )
                            if rej:
                                exit_px, exit_idx, exit_reason, hit_w = round(cj, 2), j, "SR_WALL_TP", True
                                break
                        elif mfe_r > 1.08 * w:
                            fl_sl = round(avg_entry + s_mult * (w * 0.86) * exit_sd, 2)
                            if (fl_sl > cur_sl and fl_sl < cj) if is_long else (fl_sl < cur_sl and fl_sl > cj):
                                cur_sl, stage, stage_reason = fl_sl, 4, "SR_FLIP_FLOOR"
                    if hit_w:
                        break
                if bars_held >= 7 and (0.75 <= mfe_r <= 1.75) and cur_r >= 0.48 and (mfe_r - cur_r >= 0.22):
                    rpos_ext = (rpos60[j] >= 0.85) if is_long else (rpos60[j] <= 0.15)
                    if opp_mss and opp_d5 and opp_d15 and (ema15_lost or rpos_ext):
                        exit_px, exit_idx, exit_reason = round(cj, 2), j, "FLOW_REVERSAL_CUT"
                        break
                if bars_held >= 10 and mfe_r >= 1.15 and cur_r >= 0.45 and (mfe_r - cur_r >= 0.55) and opp_mss and opp_d5 and vz[j] >= 1.25:
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "REVERSAL_PROFIT_LOCK"
                    break
                if stage <= 1 and mfe_r >= 1.05:
                    be_px = round(avg_entry + s_mult * 0.45 * exit_sd, 2)
                    if (be_px > cur_sl and be_px < cj) if is_long else (be_px < cur_sl and be_px > cj):
                        cur_sl, stage, stage_reason = be_px, 2, "BREAKEVEN"
                if mfe_r >= 1.10:
                    in_sr = ((rpos60[j] >= 0.88) if is_long else (rpos60[j] <= 0.12)) or any(0.92 * w <= mfe_r <= 1.05 * w for w in sr_walls)
                    keep_pct = 0.72 if in_sr else 0.62
                    cand_sl = avg_entry + s_mult * max(0.45, mfe_r * keep_pct) * exit_sd
                    if mfe_r >= 1.50:
                        sw_px = (float(sw12_l[j]) - 0.15 * exit_sd) if is_long else (float(sw12_h[j]) + 0.15 * exit_sd)
                        cand_sl = max(cand_sl, sw_px) if is_long else min(cand_sl, sw_px)
                    cand_sl = round(cand_sl, 2)
                    if (cand_sl > cur_sl and cand_sl < cj) if is_long else (cand_sl < cur_sl and cand_sl > cj):
                        cur_sl, stage, stage_reason = cand_sl, 4, "CONTINUOUS_RATCHET_TRAIL"
                if bars_held >= base_max_hold:
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, f"TIME_{base_max_hold}M"
                    break
                j += 1
                continue

            # =================================================================
            # UPGRADED 20-YEAR PRO TRADER + 4:OWEN + 5-RULE LIQUIDITY ENGINE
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
            near_major_wall = htf_room_pts <= 4.5

            # Rule 4 & Rule 5: Liquidity-Pool Approach, Touch, Rejection Spike vs Stop-Cascade Retest Runner!
            liq_pool_rejecting = False
            stop_cascade_active = False
            if has_liq_magnet:
                lt_px = float(liq_target_px)
                # Lock Retest-Proof Breakeven as soon as price reaches 76% across the consolidation box!
                if stage < 2 and liq_progress >= 0.76:
                    be_liq = round(avg_entry + s_mult * 0.48 * exit_sd, 2)
                    if (be_liq > cur_sl and be_liq < cj) if is_long else (be_liq < cur_sl and be_liq > cj):
                        cur_sl, stage, stage_reason = be_liq, 2, "LIQ_BOX_RETEST_PROOF_BE"

                # Detect exact touch of the opposite Stop-Loss cluster!
                if liq_touched_bar < 0 and ((hj >= lt_px) if is_long else (lj <= lt_px)):
                    liq_touched_bar = j

                if liq_touched_bar >= 0:
                    # Did stops ignite a Stop-Cascade (price closing/holding beyond pool or strong HTF space + positive flow) OR reject?
                    beyond_pool = (cj >= lt_px - 0.15) if is_long else (cj <= lt_px + 0.15)
                    back_inside = (cj < lt_px - 0.35) if is_long else (cj > lt_px + 0.35)
                    if (beyond_pool or htf_room_r >= 2.8) and (flow_with_us or macro_with_us) and opp_votes <= 1:
                        stop_cascade_active = True
                    elif (j - liq_touched_bar <= 4) and back_inside and (
                        ((cj < oj and (uw[j] >= 1.00 or opp_d5)) if is_long else (cj > oj and (lw[j] >= 1.00 or opp_d5)))
                        or opp_votes >= 2
                    ):
                        liq_pool_rejecting = True

                    # Once price blasts >= 0.85 * exit_sd past the liquidity pool, anchor SL just behind the broken box edge (S/R Flip)!
                    if (s_mult * (cj - lt_px)) >= 0.85 * exit_sd:
                        sr_retest_sl = round(lt_px - s_mult * (0.42 * exit_sd), 2)
                        if (sr_retest_sl > cur_sl and sr_retest_sl < cj) if is_long else (sr_retest_sl < cur_sl and sr_retest_sl > cj):
                            cur_sl, stage, stage_reason = sr_retest_sl, 4, "LIQ_BREAK_RETEST_FLOOR"

                # Rule 4B: Toxic-Coil Early Scratch (if stuck inside box below midpoint for 45m+ with heavy opposing flow)
                if liq_touched_bar < 0 and is_liq_box and bars_held >= 45 and (-0.42 <= cur_r <= 0.12) and box_mid_px is not None:
                    below_mid = (cj < float(box_mid_px)) if is_long else (cj > float(box_mid_px))
                    if below_mid and (not flow_with_us) and (opp_votes >= 3 or macro_flip_against):
                        exit_px, exit_idx, exit_reason = round(cj, 2), j, "TOXIC_COIL_SCRATCH"
                        break

            wall_rejecting = liq_pool_rejecting
            if (not has_liq_magnet or liq_touched_bar >= 0) and mfe_r >= 1.25:
                for w in sr_walls:
                    if (0.95 * w <= mfe_r <= 1.08 * w) and cur_r >= 1.10:
                        rej = (
                            (cj < oj and (d5[j] < 0 or uw[j] >= 1.05 or cj < ema9[j]))
                            or ((j - peak_bar >= 2) and cur_r >= 0.88 * w and (d5[j] < 0 or s_mss[j]))
                        ) if is_long else (
                            (cj > oj and (d5[j] > 0 or lw[j] >= 1.05 or cj > ema9[j]))
                            or ((j - peak_bar >= 2) and cur_r >= 0.88 * w and (d5[j] > 0 or b_mss[j]))
                        )
                        if rej:
                            wall_rejecting = True
                            break
                    elif mfe_r > 1.08 * w and (not partial_done) and not (has_liq_magnet and liq_touched_bar >= 0 and (j - liq_touched_bar <= 12)):
                        # Give Liquidity-Breakout trades 12m room to retest the broken box edge before clamping 0.86*w!
                        fl_sl = round(avg_entry + s_mult * (w * 0.86) * exit_sd, 2)
                        if (fl_sl > cur_sl and fl_sl < cj) if is_long else (fl_sl < cur_sl and fl_sl > cj):
                            cur_sl, stage, stage_reason = fl_sl, 4, "SR_FLIP_FLOOR"

            # A. 50% HALF-CUT vs ADAPTIVE HYBRID vs NO HALF-CUT
            if (use_halfcut or use_hybrid) and (not partial_done) and lots >= 2 and halfcut_px is not None:
                hc_hit = (hj >= halfcut_px) if is_long else (lj <= halfcut_px)
                stall_hc = wall_rejecting or ((cur_r >= 1.35) and (opp_votes >= 2 or macro_flip_against))
                do_hc = False
                if use_halfcut and (hc_hit or stall_hc):
                    do_hc = True
                elif use_hybrid:
                    strong_tailwind = (
                        (stop_cascade_active or (htf_room_r >= 3.4))
                        and (flow_with_us or macro_with_us)
                        and (opp_votes == 0)
                        and (not macro_flip_against)
                        and (not liq_pool_rejecting)
                    )
                    if stall_hc or (hc_hit and not strong_tailwind):
                        do_hc = True

                if do_hc:
                    fill_hc = halfcut_px if (hc_hit and not stall_hc) else round(cj, 2)
                    cut_lots = max(1, lots // 2)
                    cut_qty = cut_lots * LOT_SIZE
                    realized_gross += s_mult * (fill_hc - avg_entry) * cut_qty
                    realized_fees += cut_qty * fill_hc * FEE_PER_SIDE
                    lots -= cut_lots
                    partial_done = True
                    be_runner = round(avg_entry + s_mult * 0.48 * exit_sd, 2)
                    if (be_runner > cur_sl and be_runner < cj) if is_long else (be_runner < cur_sl and be_runner > cj):
                        cur_sl, stage, stage_reason = be_runner, max(stage, 2), "HALFCUT_BE_RUNNER"

            if liq_pool_rejecting and (not partial_done) and (opp_votes >= 2 or macro_flip_against):
                exit_px, exit_idx, exit_reason = round(cj, 2), j, "LIQ_POOL_SPIKE_BANK_TP"
                break

            if wall_rejecting and (not partial_done):
                if htf_room_r < 2.4 or opp_votes >= 3 or macro_flip_against:
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "SR_WALL_MACRO_TP" if macro_flip_against else "SR_WALL_AGENT_TP"
                    break

            # B. $5-Capped Stop-Compress & Scale-Up OR Scratch & Flip
            if j in scaleup_map and bars_held >= 30:
                new_sig = scaleup_map[j]
                if new_sig["direction"] == sig["direction"] and (not scaled_up):
                    new_sl_d = float(new_sig["sl_dist"])
                    cand_new_sl = round(cj - s_mult * new_sl_d, 2)
                    if (cand_new_sl > cur_sl and cand_new_sl < cj) if is_long else (cand_new_sl < cur_sl and cand_new_sl > cj):
                        existing_risk_usd = max(0.0, s_mult * (avg_entry - cand_new_sl) * (lots * LOT_SIZE))
                        freed_risk = BASE_RISK_USD - existing_risk_usd
                        if freed_risk >= 1.40:
                            add_l = _size_lots(freed_risk, new_sl_d, cj, eq)
                            if add_l >= 1:
                                tot_l = lots + add_l
                                new_avg = round((lots * avg_entry + add_l * cj) / tot_l, 2)
                                fee_be_new = 2.0 * FEE_PER_SIDE * new_avg
                                safe_be = (cand_new_sl >= new_avg + fee_be_new) if is_long else (cand_new_sl <= new_avg - fee_be_new)
                                if safe_be or stage == 0:
                                    cur_sl = cand_new_sl
                                    avg_entry = new_avg
                                    fee_be_pts = fee_be_new
                                    realized_fees += (add_l * LOT_SIZE) * cj * FEE_PER_SIDE
                                    lots = tot_l
                                    initial_lots += add_l
                                    scaled_up = True
                                    stage_reason = "SCALEUP_COMPRESSED_SL"
                elif new_sig.get("is_atlas") and new_sig["direction"] != sig["direction"] and cur_r <= 0.70 and (not partial_done) and stage == 0:
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "SCRATCH_AND_FLIP"
                    break

            # C. Smart Time Engine (Respect Liquidity Consolidation Coils; NEVER Time-Stop Winners!)
            in_profit_trend = (cur_r >= 0.45) or (mfe_r >= 0.95) or partial_done or (stage >= 2)
            sideways_wait = 150 if is_liq_box else 105
            stale_wait = 250 if is_liq_box else 210
            if (not in_profit_trend) and bars_held >= sideways_wait and (-0.30 <= cur_r <= 0.25) and (mfe_r < 0.70):
                htf_backing = (H["active_d_hammer_bull"][j] or H["near_htf_sup"][j]) if is_long else (H["active_d_star_bear"][j] or H["near_htf_res"][j])
                if (not flow_with_us) and (not htf_backing) and (opp_votes >= 2 or macro_flip_against):
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "SCRATCH_DEAD_SIDEWAYS"
                    break
                elif (not box_hugged) and (not is_liq_box):
                    hug_sl = round((float(sw60_l[j]) - 0.70) if is_long else (float(sw60_h[j]) + 0.70), 2)
                    if (hug_sl > cur_sl and hug_sl < cj) if is_long else (hug_sl < cur_sl and hug_sl > cj):
                        cur_sl, box_hugged, stage_reason = hug_sl, True, "SIDEWAYS_BOX_HUG_SL"

            if (not in_profit_trend) and bars_held >= stale_wait and cur_r <= 0.15:
                exit_px, exit_idx, exit_reason = round(cj, 2), j, "STALE_NON_PROFIT_EXIT"
                break

            # D. Multi-Agent + 4:OWEN Macro Reversal Protection
            if cur_r >= 1.20 and near_major_wall and (opp_votes >= 3 or macro_flip_against):
                exit_px, exit_idx, exit_reason = round(cj, 2), j, "HTF_SR_OWEN_MACRO_TP"
                break
            if (not partial_done) and bars_held >= 10 and mfe_r >= 1.20 and cur_r >= 0.48 and (mfe_r - cur_r >= 0.50):
                # Do NOT prematurely choke a Liquidity-Box trade during a normal retest of the broken box top!
                in_liq_retest_grace = has_liq_magnet and (liq_touched_bar >= 0) and (j - liq_touched_bar <= 15) and (not macro_flip_against)
                if (not in_liq_retest_grace) and opp_mss and opp_d5 and opp_d15 and (htf_room_r < 3.2 or vz[j] >= 1.25 or macro_flip_against):
                    exit_px, exit_idx, exit_reason = round(cj, 2), j, "AGENT_MACRO_PROFIT_LOCK"
                    break

            # E. Breakeven + Macro-Aware Runner Ratchet & 30m Structure Trail (ALWAYS active >= 1.05R!)
            if stage < 2 and mfe_r >= 1.05:
                be_px = round(avg_entry + s_mult * 0.45 * exit_sd, 2)
                if (be_px > cur_sl and be_px < cj) if is_long else (be_px < cur_sl and be_px > cj):
                    cur_sl, stage = be_px, 2
                    if not stage_reason:
                        stage_reason = "BREAKEVEN_LOCK"

            if mfe_r >= 1.15:
                if partial_done:
                    keep_pct = 0.68 if (near_major_wall or mfe_r >= 4.5 or macro_flip_against) else (0.44 if (macro_with_us or stop_cascade_active) else 0.48)
                    cand_sl = avg_entry + s_mult * max(0.48, mfe_r * keep_pct) * exit_sd
                    if H["is_m30_close"][j]:
                        k30_now = int(H["m30_idx_map"][j])
                        if k30_now >= 4:
                            a30_now = float(H["atr30"][k30_now])
                            sw30_px = (float(H["sw3_l30"][k30_now - 1]) - 0.20 * a30_now) if is_long else (float(H["sw3_h30"][k30_now - 1]) + 0.20 * a30_now)
                            cand_sl = max(cand_sl, sw30_px) if is_long else min(cand_sl, sw30_px)
                    cand_sl = round(cand_sl, 2)
                    if (cand_sl > cur_sl and cand_sl < cj) if is_long else (cand_sl < cur_sl and cand_sl > cj):
                        cur_sl, stage, stage_reason = cand_sl, 4, "HALFCUT_RUNNER_TRAIL"
                else:
                    if is_atlas:
                        keep_pct = 0.68 if (near_major_wall or macro_flip_against or mfe_r >= 5.5) else 0.46
                        cand_sl = avg_entry + s_mult * max(0.42, mfe_r * keep_pct) * exit_sd
                        if H["is_m30_close"][j]:
                            k30_now = int(H["m30_idx_map"][j])
                            if k30_now >= 3:
                                sw30_px = (float(H["sw3_l30"][k30_now - 1]) - 0.80) if is_long else (float(H["sw3_h30"][k30_now - 1]) + 0.80)
                                cand_sl = max(cand_sl, sw30_px) if is_long else min(cand_sl, sw30_px)
                    elif has_liq_magnet and liq_touched_bar >= 0 and (j - liq_touched_bar <= 15) and (not liq_pool_rejecting) and (not macro_flip_against):
                        # Retest-Proof Cushion: while retesting the broken liquidity edge, keep SL safely below the retest zone!
                        keep_pct = 0.46
                        cand_sl = avg_entry + s_mult * max(0.48, mfe_r * keep_pct) * exit_sd
                    else:
                        if (htf_room_r >= 3.2 or stop_cascade_active) and (flow_with_us or macro_with_us) and opp_votes <= 1 and not macro_flip_against:
                            keep_pct = 0.54 if macro_with_us else 0.56
                        elif near_major_wall or opp_votes >= 2 or macro_flip_against:
                            keep_pct = 0.74
                        else:
                            keep_pct = 0.63
                        cand_sl = avg_entry + s_mult * max(0.45, mfe_r * keep_pct) * exit_sd
                        if mfe_r >= 1.65 and not ((htf_room_r >= 3.2 or stop_cascade_active) and (flow_with_us or macro_with_us)):
                            sw_px = (float(sw12_l[j]) - 0.20 * exit_sd) if is_long else (float(sw12_h[j]) + 0.20 * exit_sd)
                            cand_sl = max(cand_sl, sw_px) if is_long else min(cand_sl, sw_px)
                    cand_sl = round(cand_sl, 2)
                    if (cand_sl > cur_sl and cand_sl < cj) if is_long else (cand_sl < cur_sl and cand_sl > cj):
                        cur_sl, stage, stage_reason = cand_sl, 4, "FULL_HOLD_ADAPTIVE_TRAIL"

            j += 1

        if j >= n:
            exit_idx = n - 1
            exit_px = round(float(c[-1]), 2)
            exit_reason = "END_OF_DATA"

        rem_qty = lots * LOT_SIZE
        rem_gross = s_mult * (exit_px - avg_entry) * rem_qty
        rem_fee = rem_qty * exit_px * FEE_PER_SIDE
        gross_usd = round(realized_gross + rem_gross, 2)
        fee_usd = round(realized_fees + rem_fee, 2)
        net_usd = round(gross_usd - fee_usd, 2)
        eq = round(eq + net_usd, 2)

        # Rule 3: If a first-attempt Liquidity-Box Sniper was stopped by a deeper 2nd liquidity poke, arm 2nd-Spring for 25 mins!
        if (
            use_liq_sniper
            and is_liq_box
            and sig.get("playbook") != "LIQ_2ND_SPRING_RECLAIM"
            and exit_reason in ("STOP_LOSS", "TOXIC_COIL_SCRATCH")
            and (exit_idx - e_idx) <= 35
            and sig.get("box_edge_swept") is not None
        ):
            armed_spring = {
                "direction": sig["direction"],
                "box_edge_swept": float(sig["box_edge_swept"]),
                "liq_target_px": float(sig["liq_target_px"]),
                "prev_stop_px": float(exit_px),
                "expire_idx": int(exit_idx + 25),
                "base_sig": sig,
            }

        full_reason = f"50PCT_HALFCUT+{exit_reason}" if (partial_done and "HALFCUT" not in exit_reason) else exit_reason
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
            "tf": tf,
            "setup_agent": sig["setup_agent"],
            "playbook": sig.get("playbook", ""),
            "htf_reason": sig.get("htf_reason", ""),
            "session": sig.get("session_tag", "ASIA"),
            "owen_macro_score": round(float(OWEN["owen_gold_score"][e_idx]), 2),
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
    res["summary"]["owen_vetoed"] = owen_vetoed_count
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
            "runners_50pt_plus": sum(1 for t in trades if t["peak_pts"] >= 50.0 and t["net_pnl_usd"] > 0),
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


def render_port5059_html(report: dict) -> str:
    pm = report["profiles_meta"]
    res = report["results"]
    base_s = res["P0_LIVE_BASELINE"]["summary"]

    # Pick #1 Overall Champion by Net Profit & Risk-Adjusted Calmar
    champ_id = max(
        ("P3_FULL_20YR_NO_HALFCUT", "P4_FULL_20YR_WITH_HALFCUT", "P5_FULL_20YR_ADAPTIVE"),
        key=lambda pid: (res[pid]["summary"]["net_pnl_usd"] - 1.5 * res[pid]["summary"]["max_dd_usd"]),
    )
    max_net_id = max(res.keys(), key=lambda pid: res[pid]["summary"]["net_pnl_usd"])
    cs = res[champ_id]["summary"]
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

    # Step-by-Step Alpha Attribution Waterfall
    p0 = res["P0_LIVE_BASELINE"]["summary"]["net_pnl_usd"]
    p1 = res["P1_PLUS_ATLAS_LIFECYCLE"]["summary"]["net_pnl_usd"]
    p2 = res["P2_PLUS_OWEN_MACRO"]["summary"]["net_pnl_usd"]
    p3 = res["P3_FULL_20YR_NO_HALFCUT"]["summary"]["net_pnl_usd"]
    p4 = res["P4_FULL_20YR_WITH_HALFCUT"]["summary"]["net_pnl_usd"]
    p5 = res["P5_FULL_20YR_ADAPTIVE"]["summary"]["net_pnl_usd"]

    payload_js = json.dumps({
        "meta": pm,
        "champ_id": champ_id,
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

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>PORT 5059 · Gold (XAUTUSD) 20-Year Institutional Backtest Report (Oct 8 – Nov 28, 2026)</title>
<script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
<style>
  :root {{ --bg:#080c14; --card:#0f172a; --border:#1e293b; --muted:#94a3b8; --text:#f1f5f9; --green:#4ade80; --gold:#fbbf24; --blue:#38bdf8; --pink:#ec4899; --red:#fb7185; }}
  * {{ box-sizing:border-box; }}
  body {{ background:var(--bg); color:var(--text); font-family:Inter,system-ui,-apple-system,sans-serif; margin:0; padding:24px; }}
  .wrap {{ max-width:1520px; margin:0 auto; }}
  .hdr {{ display:flex; justify-content:space-between; align-items:flex-start; gap:16px; flex-wrap:wrap; margin-bottom:20px; padding:20px 24px; background:linear-gradient(135deg,#0f172a 0%,#172036 100%); border:1px solid #334155; border-radius:14px; }}
  .badge {{ display:inline-block; padding:4px 10px; border-radius:999px; font-size:11px; font-weight:700; letter-spacing:0.4px; background:#1e293b; color:var(--gold); border:1px solid #475569; margin-right:6px; }}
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
  .tab-btn.active {{ background:#fbbf24; color:#090d16; border-color:#fbbf24; }}
  .tab-pane {{ display:none; }}
  .tab-pane.active {{ display:block; }}
  .card {{ background:var(--card); border:1px solid var(--border); border-radius:12px; padding:20px; margin-bottom:20px; overflow-x:auto; }}
  h2 {{ font-size:16px; margin:0 0 14px; color:#f8fafc; }}
  table {{ width:100%; border-collapse:collapse; font-size:12.5px; }}
  th {{ text-align:left; padding:10px 8px; border-bottom:1px solid #334155; color:var(--muted); font-size:11px; text-transform:uppercase; white-space:nowrap; }}
  td {{ padding:10px 8px; border-bottom:1px solid #1e293b; vertical-align:middle; }}
  tr:hover td {{ background:rgba(56,189,248,0.05); }}
  .grid2 {{ display:grid; grid-template-columns:1fr 1fr; gap:18px; }}
  .grid3 {{ display:grid; grid-template-columns:repeat(3,1fr); gap:16px; }}
  .pill {{ padding:3px 8px; border-radius:6px; font-size:11px; font-weight:700; }}
  .pill-l {{ background:rgba(74,222,128,0.15); color:#4ade80; }}
  .pill-s {{ background:rgba(251,113,133,0.15); color:#fb7185; }}
  .ctrl-bar {{ display:flex; gap:10px; align-items:center; flex-wrap:wrap; margin-bottom:14px; }}
  select, input {{ background:#090d16; color:#f1f5f9; border:1px solid #334155; border-radius:8px; padding:8px 12px; font-size:12.5px; }}
  @media (max-width:1100px) {{ .kpis {{ grid-template-columns:repeat(2,1fr); }} .grid2, .grid3 {{ grid-template-columns:1fr; }} }}
</style>
</head>
<body>
<div class="wrap">
  <div class="hdr">
    <div>
      <div>
        <span class="badge">PORT 5059 · GOLD INSTITUTIONAL LAB</span>
        <span class="badge">REAL DELTA MBP-10 L2 + ORDER FLOW (OCT 8 – NOV 28, 2026)</span>
        <span class="badge badge-safe">GITHUB &amp; VPS 100% UNTOUCHED</span>
      </div>
      <h1>Gold (XAUTUSD) — 20-Year Institutional Trader Upgrade &amp; Liquidity-Hunt Backtest</h1>
      <div class="sub">
        17:ATLAS (D/W/M S/R + Daily Hammer + 30m PA) &bull; 4:OWEN Macro (DXY + USOil Dual-Regime + US10Y + Silver) &bull;
        5:LEO &times; 7:NINA 5-Rule Consolidation Liquidity-Hunt Sniper &bull; $100 Start &bull; $5.00 Max Risk &bull; 0.01%/side Delta Fee
      </div>
    </div>
    <div style="text-align:right;">
      <div style="font-size:11px;color:var(--muted);">DATA WINDOW</div>
      <div style="font-size:14px;font-weight:700;color:var(--gold);">2026-10-08 &rarr; {report['meta']['end_utc'][:16]} UTC</div>
      <div style="font-size:11px;color:var(--muted);margin-top:2px;">{report['meta']['bars_oct8_to_now']:,} 1m Bars &bull; IS Oct 8–Nov 1 / OOS Nov 2–28</div>
    </div>
  </div>

  <div class="kpis">
    <div class="kpi">
      <div class="lbl">Max Net Profit ($100 Start)</div>
      <div class="val" style="color:var(--green);">+${ms['net_pnl_usd']:.2f}</div>
      <div class="hint">Baseline: +${base_s['net_pnl_usd']:.2f} (<b>+${ms['net_pnl_usd'] - base_s['net_pnl_usd']:.2f} Alpha</b>)</div>
    </div>
    <div class="kpi">
      <div class="lbl">End Account Equity</div>
      <div class="val" style="color:var(--gold);">${ms['end_equity']:.2f}</div>
      <div class="hint">{ms['trades']} Trades &bull; {ms['active_days']} Active Days</div>
    </div>
    <div class="kpi">
      <div class="lbl">#1 Hybrid Win Rate / PF</div>
      <div class="val" style="color:var(--blue);">{cs['wr_pct']:.1f}% <span style="font-size:16px;color:var(--gold);">PF {cs['pf']:.2f}</span></div>
      <div class="hint">Baseline PF: {base_s['pf']:.2f}</div>
    </div>
    <div class="kpi">
      <div class="lbl">Max Equity Drawdown</div>
      <div class="val" style="color:var(--red);">-{cs['max_dd_pct']:.2f}%</div>
      <div class="hint">-${cs['max_dd_usd']:.2f} Max Peak-to-Valley ($5 Risk)</div>
    </div>
    <div class="kpi">
      <div class="lbl">5-Rule Liq-Box Trades</div>
      <div class="val" style="color:#c084fc;">{cs['liq_box_stats']['trades']}T <span style="font-size:15px;color:var(--green);">+${cs['liq_box_stats']['net_pnl_usd']:.2f}</span></div>
      <div class="hint">WR {cs['liq_box_stats']['wr_pct']:.1f}% &bull; PF {cs['liq_box_stats']['pf']:.2f}</div>
    </div>
    <div class="kpi">
      <div class="lbl">Largest Single Runner</div>
      <div class="val" style="color:var(--green);">+${ms['best_trade_usd']:.2f}</div>
      <div class="hint">+{ms['max_peak_pts']:.1f} pts (+{ms['max_r']:.1f}R on $5 Risk)</div>
    </div>
  </div>

  <div class="tabs">
    <button class="tab-btn active" onclick="showTab('tab-leader', this)">1. Strategy &amp; Ablation Leaderboard</button>
    <button class="tab-btn" onclick="showTab('tab-charts', this)">2. Equity, Drawdown &amp; Daily P&amp;L</button>
    <button class="tab-btn" onclick="showTab('tab-forensics', this)">3. Liquidity-Hunt &amp; 4:OWEN Macro Forensics</button>
    <button class="tab-btn" onclick="showTab('tab-journal', this)">4. Full Trade-by-Trade Journal</button>
  </div>

  <div id="tab-leader" class="tab-pane active">
    <div class="card">
      <h2>Head-to-Head Comparison: Live Baseline vs. Step-by-Step 20-Year Trader Upgrades (Click Any Row to Inspect Journal)</h2>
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
        <h2>Upgrade Step 1: + 17:ATLAS &amp; Smart Hold</h2>
        <div style="font-size:22px;font-weight:800;color:var(--gold);">{p1 - p0:+.2f} USD</div>
        <p style="font-size:12.5px;color:var(--muted);line-height:1.55;">
          Replaces the arbitrary 180m/270m winner timer and 3.5R cap with causal Monthly/Weekly/Daily S/R targets,
          unbroken Daily Hammer/Shooting-Star memory, $50/$100 front-running, and 30m base-launch engulfing snipers.
        </p>
      </div>
      <div class="card">
        <h2>Upgrade Step 2: + 4:OWEN Macro Matrix</h2>
        <div style="font-size:22px;font-weight:800;color:var(--blue);">{p2 - p1:+.2f} USD</div>
        <p style="font-size:12.5px;color:var(--muted);line-height:1.55;">
          Adds causal +5m shifted DXY/FX Dollar, US10Y Yields, Silver, and Dual-Regime USOil (inflationary USD+Oil
          bearish pressure vs. Geopolitical Crisis safe-haven override).
        </p>
      </div>
      <div class="card">
        <h2>Upgrade Step 3: + 5-Rule Liquidity Box Sniper</h2>
        <div style="font-size:22px;font-weight:800;color:var(--green);">No-HC {p3 - p2:+.2f} USD &bull; Hybrid {p5 - p2:+.2f} USD</div>
        <p style="font-size:12.5px;color:var(--muted);line-height:1.55;">
          Waits for Side-1 consolidation stops to be hunted &amp; reclaimed first, places buffered SL under the sweep wick
          for larger $5-risk lot size, holds patiently inside the coil until 76% box progress, and rides opposite-pool cascades!
        </p>
      </div>
    </div>
  </div>

  <div id="tab-charts" class="tab-pane">
    <div class="grid2">
      <div class="card"><h2>Cumulative Equity Curves ($100 Start)</h2><canvas id="eqChart" height="175"></canvas></div>
      <div class="card"><h2>Underwater Drawdown (%)</h2><canvas id="ddChart" height="175"></canvas></div>
    </div>
    <div class="card">
      <div class="ctrl-bar">
        <h2 style="margin:0;">Daily Net P&amp;L Histogram:</h2>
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
      <h2>Top 15 Consolidation Liquidity-Hunt &amp; 30m Institutional Runner Trades</h2>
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
          <option value="LIQ">Liquidity-Box &amp; Magnet Setups</option>
          <option value="ATLAS">17:ATLAS 30m Setups</option>
          <option value="WIN">Winners Only</option>
          <option value="LOSS">Losses Only</option>
          <option value="OOS">Unseen OOS (Nov 2+)</option>
        </select>
        <span id="jCountLbl" style="color:var(--muted);font-size:12px;"></span>
      </div>
      <table>
        <thead>
          <tr>
            <th>#</th><th>Entry Time</th><th>Exit Time</th><th>Sess</th><th>Dir&bull;TF</th><th>Agent</th><th>Thesis</th>
            <th style="text-align:right;">Entry</th><th style="text-align:right;">Exit</th><th style="text-align:right;">SL</th>
            <th style="text-align:right;">Lots</th><th style="text-align:right;">Owen</th><th style="text-align:right;">Peak</th>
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
  showTab('tab-journal', document.querySelectorAll('.tab-btn')[3]);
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
        borderWidth: k.startsWith('P5') || k.startsWith('P3') ? 2.8 : 1.6,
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


def main():
    t0 = time.time()
    df_all, macro_dict, meta = load_gold_and_macro_port5059()
    OWEN = build_owen_macro_matrix(df_all, macro_dict)
    H, M, atlas_signals, desk_signals, liq_box_signals = build_htf_liq_boxes_and_signals(df_all, OWEN)

    profiles_meta = {
        "P0_LIVE_BASELINE": {
            "mode": "baseline", "owen": False, "liq": False, "color": "#94a3b8",
            "label": "0. Live Baseline (16 Agents · 3.5R Cap · 180m/270m Timer)",
            "desc": "Current production Gold engine — no 17:ATLAS HTF S/R, no 4:OWEN Macro, no 5-Rule Liquidity-Box Sniper",
        },
        "P1_PLUS_ATLAS_LIFECYCLE": {
            "mode": "no_halfcut", "owen": False, "liq": False, "color": "#f59e0b",
            "label": "1. + 17:ATLAS HTF S/R & 30m PA + Smart Hold (No Owen · No Liq-Box)",
            "desc": "Adds D/W/M S/R, Unbroken Daily Hammer/Star memory, 30m PA launches, No Winner Timer, $5-Capped Scale-Up",
        },
        "P2_PLUS_OWEN_MACRO": {
            "mode": "no_halfcut", "owen": True, "liq": False, "color": "#38bdf8",
            "label": "2. + 4:OWEN Intermarket Macro (DXY + USOil + US10Y + Silver)",
            "desc": "Adds causal +5m DXY/FX Dollar, US10Y Yields, Silver & USOil Dual-Regime (USD+Oil bear vs Safe-Haven bid)",
        },
        "P3_FULL_20YR_NO_HALFCUT": {
            "mode": "no_halfcut", "owen": True, "liq": True, "color": "#10b981",
            "label": "3A. Full 20-Yr Desk + 5-Rule Liquidity Sniper — WITHOUT Half-Cut",
            "desc": "All 4 Pillars + Consolidation Side-1 Sweep -> Opposite-Pool Magnet · 0% Half-Cut (100% Full Runner)",
        },
        "P4_FULL_20YR_WITH_HALFCUT": {
            "mode": "with_halfcut", "owen": True, "liq": True, "color": "#a855f7",
            "label": "3B. Full 20-Yr Desk + 5-Rule Liquidity Sniper — WITH 50% Half-Cut",
            "desc": "All 4 Pillars · Banks 50% at Opposite Liquidity Pool / 1st Wall + Lets 50% Ride on Wide 30m Structure",
        },
        "P5_FULL_20YR_ADAPTIVE": {
            "mode": "adaptive_hybrid", "owen": True, "liq": True, "color": "#ec4899",
            "label": "3C. Full 20-Yr Institutional Master — Adaptive Hybrid",
            "desc": "Holds 100% when HTF space open or Stop-Cascade blasts through Liquidity; 50% Half-Cut at Wall / Liq Rejection",
        },
    }

    results = {}
    all_csv_rows = []
    print("\n" + "=" * 140)
    print("PORT 5059 · GOLD (XAUTUSD) OCT 8 -> NOV 28 INSTITUTIONAL BACKTEST RESULTS ($100 Start · $5.00 Max Risk · 0.01%/side Fee)")
    print("=" * 140)

    for pid, pcfg in profiles_meta.items():
        r = simulate_gold_port5059_profile(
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

    best_pid = max(results.keys(), key=lambda p: results[p]["summary"]["net_pnl_usd"])
    report = {
        "generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "runtime_sec": round(time.time() - t0, 2),
        "meta": meta,
        "best_profile_id": best_pid,
        "profiles_meta": profiles_meta,
        "results": results,
    }

    with open(OUT_JSON, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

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
        f.write(render_port5059_html(report))

    print(f"\n[6/6] Saved all Port 5059 Gold artifacts in {time.time() - t0:.2f}s:")
    print(f"      HTML   -> {OUT_HTML}")
    print(f"      JSON   -> {OUT_JSON}")
    print(f"      CSV    -> {OUT_CSV_CHAMP}")
    print(f"      DATA   -> {OUT_PARQUET}")


if __name__ == "__main__":
    main()
