#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
================================================================================
OMEGA SUPER-RADAR LAB v1.0 — Phase 0 Offline <24h Intraday Backtest Laboratory
================================================================================
Built strictly from the audited OMEGA SUPER-RADAR v1.1 Architecture:
  - Strictly <24h intraday lifecycle (entry & exit within the same <24h cap;
    sweeps 4H / 8H / 12H / 18H hard time-caps, Stop-First path accounting).
  - Zero look-ahead: signals evaluated strictly on closed 1H bar t; entry at
    t+1 Open (or Maker Limit Close[t]-0.10*ATR1h filled only if Low[t+1]<=limit).
  - Mode A (Offline Backtestable) 4-Engine Ablation Suite:
      M1p : Order-Flow Ignition Proxy (Binance 1H TakerBuyRatio + SameHourZ Trades)
      M2  : Idiosyncratic RS (Beta-adjusted vs BTC & Universe Median + SameHourZ MAD)
      M3  : Clean Coil & Intraday Structure (DistHigh12h<=2%, ATR4h<=Med7d, >VWAP, CLV)
      M4  : Failure Risk Penalty (Late-chase >8% 4H, BTC crash shock, Corr>=0.75 cap)
  - Full Statistical Validation:
      * 4-Tier Nobitex Friction Matrix (0.35% / 0.55% / 0.72% / 1.20%)
      * Walk-Forward IS (60%) / 48h Embargo / OOS (40%)
      * Volatility-Matched Random Benchmark on identical active hours
      * Daily-Clustered Bootstrap 95% CI, Ex-3 Trades PF, Ex-Top-4 Explosive Coins
      * Tehran 4H Session Breakdown & Daily -3% / 3-SL Kill-Switch test

Usage:
  Offline self-test (no internet):
    python3 OMEGA_SUPER_RADAR_LAB_v1_0.py --mode test

  Live 1-year 80-symbol 1H run (GitHub Actions):
    python3 OMEGA_SUPER_RADAR_LAB_v1_0.py --mode live --days 365 --symbols 80
================================================================================
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import random
import time
import urllib.request
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

# 85 Liquid Nobitex-Verified USDT Symbols mapped to Binance Spot USDT pairs
NOBITEX_LIQUID_85: List[str] = [
    "ETH", "BNB", "SOL", "XRP", "DOGE", "ADA", "AVAX", "TRX", "LINK", "DOT",
    "BCH", "LTC", "NEAR", "UNI", "APT", "ETC", "FIL", "ATOM", "ARB", "OP",
    "INJ", "RENDER", "FET", "SUI", "SEI", "PENDLE", "AAVE", "LDO", "GRT", "ALGO",
    "HBAR", "XLM", "JUP", "WIF", "TAO", "POL", "ZEC", "QNT", "ENA", "WLD",
    "STRK", "ONDO", "ICP", "IMX", "CRV", "EGLD", "CHZ", "SAND", "MANA", "AXS",
    "DYDX", "ENS", "PYTH", "DASH", "JST", "VIRTUAL", "PENGU", "COMP", "CAKE", "PEPE",
    "BONK", "SHIB", "FLOKI", "BLUR", "MEME", "DOGS", "NOT", "HMSTR", "PNUT", "EIGEN",
    "ETHFI", "ZRO", "JTO", "BOME", "NEIRO", "PEOPLE", "CYBER", "BICO", "SSV", "TIA",
    "STX", "CFX", "APE", "GALA", "RUNE",
]

EXPLOSIVE_TOP4 = {"BLUR", "MEME", "STRK", "DOGS"}

COST_TIERS: Dict[str, float] = {
    "T1_035": 0.0035,  # Maker-Opt Nobitex USDT
    "T2_055": 0.0055,  # Base-Real Nobitex USDT (Primary GO Gate)
    "T3_072": 0.0072,  # S7-Parity Stress
    "T4_120": 0.0120,  # Severe Stress
}

HOUR_MS = 3_600_000
EPS = 1e-9

DEFAULT_CFG: Dict[str, Any] = {
    "initial_equity": 5000.0,
    "min_vol24h_usd": 1_500_000.0,
    "atr1h_min": 0.004,
    "atr1h_max": 0.060,
    "stop_atr_mult": 1.20,
    "stop_min": 0.015,
    "stop_max": 0.025,
    "tp1_pct": 0.025,
    "be_lock_pct": 0.0035,  # BE + 0.35% to cover fees after TP1
    "tp2_pct": 0.045,
    "maker_offset_atr": 0.10,
    "cooldown_hours": 12,
    "max_open_slots": 3,
    "risk_per_trade": 0.01,
    "max_pos_weight": 0.25,
    "corr_thr": 0.75,
    "daily_loss_kill": -0.03,
    "consec_sl_kill": 3,
    "score_thr": 0.42,
    "dead_session_bonus": 0.12,  # Harder threshold in 07:30-11:30 Tehran
    "embargo_hours": 48,
    "is_ratio": 0.60,
}


def clip(x: float, lo: float, hi: float) -> float:
    return lo if x < lo else (hi if x > hi else x)


def ts_to_utc_str(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def ts_to_utc_day(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


def tehran_session_label(ts_ms: int) -> str:
    dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc) + timedelta(hours=3, minutes=30)
    h = dt.hour + dt.minute / 60.0
    if 3.5 <= h < 7.5:
        return "03:30-07:30"
    if 7.5 <= h < 11.5:
        return "07:30-11:30"
    if 11.5 <= h < 15.5:
        return "11:30-15:30"
    if 15.5 <= h < 19.5:
        return "15:30-19:30"
    if 19.5 <= h < 23.5:
        return "19:30-23:30"
    return "23:30-03:30"


def http_get_json(url: str, timeout: int = 20, retries: int = 3) -> Any:
    headers = {"User-Agent": "OMEGA-SUPER-RADAR-LAB/1.0"}
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as e:
            if attempt == retries - 1:
                raise RuntimeError(f"HTTP error {url}: {e}") from e
            time.sleep(0.8 * (attempt + 1))


def fetch_binance_1h(symbol: str, start_ms: int, end_ms: int, cache_dir: str) -> List[List[float]]:
    """Fetch 1H klines from data-api.binance.vision (US-runner safe) with disk cache.
    Row schema: [ot_ms, o, h, l, c, vol, qv, trades, tb_base, tb_quote]"""
    os.makedirs(cache_dir, exist_ok=True)
    cpath = os.path.join(cache_dir, f"{symbol}_1h_{start_ms}_{end_ms}.json")
    if os.path.exists(cpath):
        with open(cpath, "r", encoding="utf-8") as f:
            return json.load(f)

    out: List[List[float]] = []
    cur = start_ms
    pair = f"{symbol}USDT"
    base_urls = [
        "https://data-api.binance.vision/api/v3/klines",
        "https://api.binance.com/api/v3/klines",
    ]
    while cur < end_ms:
        data = None
        for burl in base_urls:
            try:
                url = f"{burl}?symbol={pair}&interval=1h&startTime={cur}&endTime={end_ms}&limit=1000"
                data = http_get_json(url)
                if isinstance(data, list):
                    break
            except Exception:
                continue
        if not data:
            break
        for k in data:
            ot = int(k[0])
            if ot >= end_ms:
                break
            out.append([
                ot, float(k[1]), float(k[2]), float(k[3]), float(k[4]),
                float(k[5]), float(k[7]), float(k[8]), float(k[9]), float(k[10]),
            ])
        last_ot = int(data[-1][0])
        if last_ot <= cur or len(data) < 1000:
            break
        cur = last_ot + HOUR_MS

    # Deduplicate & sort strictly by timestamp
    dedup = {int(r[0]): r for r in out}
    rows = [dedup[k] for k in sorted(dedup)]
    with open(cpath, "w", encoding="utf-8") as f:
        json.dump(rows, f)
    return rows


def robust_same_hour_z(arr: np.ndarray, idx: int, days: int = 7) -> float:
    """Robust Median/MAD Z-score vs exact same hour-of-day across prior `days` days.
    Strictly uses indices idx-24, idx-48, ..., idx-24*days (zero look-ahead)."""
    vals = []
    for d in range(1, days + 1):
        j = idx - 24 * d
        if j >= 0:
            v = arr[j]
            if not math.isnan(v):
                vals.append(v)
    if len(vals) < 3 or math.isnan(arr[idx]):
        return 0.0
    med = float(np.median(vals))
    mad = float(np.median(np.abs(np.array(vals) - med)))
    scale = max(1.4826 * mad, 1e-4)
    return clip((float(arr[idx]) - med) / scale, -3.0, 3.0) / 3.0


def precompute_features(
    btc_rows: List[List[float]],
    sym_rows: Dict[str, List[List[float]]],
) -> Tuple[np.ndarray, Dict[str, Dict[str, np.ndarray]], np.ndarray]:
    """Align all symbols strictly to BTC 1H timeline and compute causal Mode-A features."""
    btc_ts = np.array([int(r[0]) for r in btc_rows], dtype=np.int64)
    T = len(btc_ts)
    ts_to_i = {int(t): i for i, t in enumerate(btc_ts)}

    btc_c = np.array([r[4] for r in btc_rows], dtype=np.float64)
    btc_r1 = np.full(T, np.nan)
    btc_r4 = np.full(T, np.nan)
    btc_r1[1:] = btc_c[1:] / np.maximum(btc_c[:-1], EPS) - 1.0
    btc_r4[4:] = btc_c[4:] / np.maximum(btc_c[:-4], EPS) - 1.0

    feats: Dict[str, Dict[str, np.ndarray]] = {}
    all_r1 = []

    for sym, rows in sym_rows.items():
        if len(rows) < 200:
            continue
        o = np.full(T, np.nan)
        h = np.full(T, np.nan)
        l = np.full(T, np.nan)
        c = np.full(T, np.nan)
        qv = np.full(T, np.nan)
        tr = np.full(T, np.nan)
        tb_ratio = np.full(T, np.nan)
        for r in rows:
            idx = ts_to_i.get(int(r[0]))
            if idx is None:
                continue
            o[idx], h[idx], l[idx], c[idx] = r[1], r[2], r[3], r[4]
            qv[idx], tr[idx] = r[6], r[7]
            tb_ratio[idx] = clip(r[8] / max(r[5], EPS), 0.0, 1.0) if r[5] > 0 else 0.5

        r1 = np.full(T, np.nan)
        r4 = np.full(T, np.nan)
        r1[1:] = c[1:] / np.maximum(c[:-1], EPS) - 1.0
        r4[4:] = c[4:] / np.maximum(c[:-4], EPS) - 1.0

        # True Range & 14-bar 1H ATR%
        tr_arr = np.full(T, np.nan)
        for i in range(1, T):
            if not (math.isnan(h[i]) or math.isnan(l[i]) or math.isnan(c[i - 1])):
                tr_arr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
        atr1h = np.full(T, np.nan)
        for i in range(14, T):
            w = tr_arr[i - 13 : i + 1]
            if not np.isnan(w).any():
                atr1h[i] = float(np.mean(w))
        atr1h_pct = atr1h / np.maximum(c, EPS)

        # Rolling 24H Quote Volume & 4H Range/Volatility
        qv24 = np.full(T, np.nan)
        rng4 = np.full(T, np.nan)
        dist_h12 = np.full(T, np.nan)
        clv = np.full(T, np.nan)
        for i in range(T):
            if not (math.isnan(h[i]) or math.isnan(l[i]) or math.isnan(c[i])):
                clv[i] = (c[i] - l[i]) / max(h[i] - l[i], EPS) if h[i] > l[i] else 0.5
            if i >= 23:
                w = qv[i - 23 : i + 1]
                if not np.isnan(w).any():
                    qv24[i] = float(np.sum(w))
            if i >= 3:
                wh, wl = h[i - 3 : i + 1], l[i - 3 : i + 1]
                if not (np.isnan(wh).any() or np.isnan(wl).any() or math.isnan(c[i])):
                    rng4[i] = (float(np.max(wh)) - float(np.min(wl))) / max(c[i], EPS)
            if i >= 11:
                wh = h[i - 11 : i + 1]
                if not (np.isnan(wh).any() or math.isnan(c[i])):
                    h12 = float(np.max(wh))
                    dist_h12[i] = max(0.0, (h12 - c[i]) / max(c[i], EPS))

        # Intraday VWAP reset at 00:00 UTC (= 03:30 Tehran)
        vwap = np.full(T, np.nan)
        cum_pv, cum_v, cur_day = 0.0, 0.0, -1
        for i in range(T):
            day_id = int(btc_ts[i] // 86_400_000)
            if day_id != cur_day:
                cum_pv, cum_v, cur_day = 0.0, 0.0, day_id
            if not (math.isnan(c[i]) or math.isnan(qv[i])) and qv[i] > 0:
                tp = (h[i] + l[i] + c[i]) / 3.0
                vol_base = qv[i] / max(c[i], EPS)
                cum_pv += tp * vol_base
                cum_v += vol_base
                vwap[i] = cum_pv / max(cum_v, EPS)

        # Rolling 60H Beta vs BTC (strictly causal)
        beta60 = np.full(T, 1.0)
        for i in range(60, T):
            x = btc_r1[i - 59 : i + 1]
            y = r1[i - 59 : i + 1]
            if not (np.isnan(x).any() or np.isnan(y).any()):
                vx = float(np.var(x))
                if vx > 1e-10:
                    beta60[i] = clip(float(np.cov(x, y, ddof=0)[0, 1]) / vx, 0.2, 2.5)

        feats[sym] = {
            "o": o, "h": h, "l": l, "c": c, "qv24": qv24, "tr": tr, "tb": tb_ratio,
            "r1": r1, "r4": r4, "atr1h": atr1h, "atr1h_pct": atr1h_pct,
            "rng4": rng4, "dist_h12": dist_h12, "clv": clv, "vwap": vwap, "beta60": beta60,
        }
        all_r1.append(r1)

    # Universe median 1H return per bar (causal)
    r1_mat = np.vstack(all_r1) if all_r1 else np.zeros((1, T))
    univ_med_r1 = np.zeros(T, dtype=np.float64)
    valid_cols = ~np.all(np.isnan(r1_mat), axis=0)
    if np.any(valid_cols):
        univ_med_r1[valid_cols] = np.nanmedian(r1_mat[:, valid_cols], axis=0)

    # Compute idiosyncratic 1H return & 4H volatility ratio vs 7d median per symbol
    for sym, f in feats.items():
        idio = f["r1"] - f["beta60"] * btc_r1 - univ_med_r1
        f["idio1h"] = idio
        rng4_ratio = np.full(T, np.nan)
        rng4 = f["rng4"]
        for i in range(168, T):
            if not math.isnan(rng4[i]):
                w = rng4[i - 168 : i]
                valid = w[~np.isnan(w)]
                if len(valid) >= 24:
                    rng4_ratio[i] = rng4[i] / max(float(np.median(valid)), 1e-4)
        f["rng4_ratio"] = rng4_ratio

    btc_pack = {"r1": btc_r1, "r4": btc_r4, "c": btc_c}
    return btc_ts, feats, btc_pack


def score_symbol_at_t(
    f: Dict[str, np.ndarray],
    btc_pack: Dict[str, np.ndarray],
    t: int,
    variant: str,
    cfg: Dict[str, Any],
) -> Optional[Dict[str, float]]:
    """Evaluate strictly causal Mode-A engines on closed 1H bar t."""
    c = f["c"][t]
    qv24 = f["qv24"][t]
    atrp = f["atr1h_pct"][t]
    if math.isnan(c) or math.isnan(qv24) or math.isnan(atrp):
        return None
    if qv24 < cfg["min_vol24h_usd"] or not (cfg["atr1h_min"] <= atrp <= cfg["atr1h_max"]):
        return None
    if math.isnan(f["dist_h12"][t]) or math.isnan(f["rng4_ratio"][t]) or math.isnan(f["vwap"][t]):
        return None

    # M1p: Order-Flow Ignition Proxy (TakerBuyRatio + SameHourZ Trades)
    tb_norm = clip((f["tb"][t] - 0.50) / 0.10, -1.0, 1.0)
    tr_z = robust_same_hour_z(f["tr"], t, 7)
    m1p = 0.60 * tb_norm + 0.40 * tr_z

    # M2: Idiosyncratic RS + Same-Hour Robust Z
    m2 = robust_same_hour_z(f["idio1h"], t, 7)

    # M3: Clean Coil & Intraday Structure
    d12 = f["dist_h12"][t]
    dist_ok = 1.0 if d12 <= 0.02 else clip(1.0 - (d12 - 0.02) / 0.04, -1.0, 1.0)
    vr = f["rng4_ratio"][t]
    vol_ok = 1.0 if vr <= 1.0 else clip(1.0 - (vr - 1.0) / 0.8, -1.0, 1.0)
    vwap_ok = 1.0 if c > f["vwap"][t] else -0.5
    clv_ok = 1.0 if f["clv"][t] >= 0.55 else -0.5
    m3 = 0.30 * dist_ok + 0.25 * vol_ok + 0.25 * vwap_ok + 0.20 * clv_ok

    # M4: Failure Risk Penalty (0..1)
    risk = 0.0
    if not math.isnan(f["r4"][t]) and f["r4"][t] > 0.08:
        risk += 0.35
    if (not math.isnan(btc_pack["r1"][t]) and btc_pack["r1"][t] < -0.015) or (
        not math.isnan(btc_pack["r4"][t]) and btc_pack["r4"][t] < -0.030
    ):
        risk += 0.25
    risk = min(1.0, risk)

    if variant == "SR_M1P_ONLY":
        comp = m1p - 0.45 * risk
    elif variant == "SR_M2_RS_ONLY":
        comp = m2 - 0.45 * risk
    elif variant == "SR_M3_COIL_ONLY":
        comp = m3 - 0.45 * risk
    else:
        # Audited v1.1 Mode-A weights: sum(positive) == 1.00
        comp = 0.25 * m1p + 0.40 * m2 + 0.35 * m3 - 0.45 * risk

    return {"comp": comp, "m1p": m1p, "m2": m2, "m3": m3, "risk": risk, "atrp": atrp}


def simulate_trade_sub24h(
    f: Dict[str, np.ndarray],
    t_sig: int,
    max_hold_h: int,
    use_maker: bool,
    cfg: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """Simulate a single strictly <24h trade entering on bar t_sig+1 with Stop-First accounting."""
    T = len(f["c"])
    e_idx = t_sig + 1
    if e_idx >= T or math.isnan(f["o"][e_idx]):
        return None
    if max_hold_h >= 24:
        raise ValueError("Hard <24h constraint violated")

    atrp = f["atr1h_pct"][t_sig]
    atr_abs = f["atr1h"][t_sig]
    c_sig = f["c"][t_sig]

    if use_maker:
        limit_px = c_sig - cfg["maker_offset_atr"] * atr_abs
        if math.isnan(f["l"][e_idx]) or f["l"][e_idx] > limit_px:
            return None  # Unfilled within 1H TTL
        entry_px = min(f["o"][e_idx], limit_px)
    else:
        entry_px = f["o"][e_idx]

    sl_pct = clip(cfg["stop_atr_mult"] * atrp, cfg["stop_min"], cfg["stop_max"])
    sl_px = entry_px * (1.0 - sl_pct)
    tp1_px = entry_px * (1.0 + cfg["tp1_pct"])
    be_px = entry_px * (1.0 + cfg["be_lock_pct"])
    tp2_px = entry_px * (1.0 + cfg["tp2_pct"])

    end_idx = min(T - 1, e_idx + max_hold_h - 1)
    tp1_hit = False
    tp1_bar = -1
    gross_ret = 0.0
    exit_reason = "TIME_CAP"
    exit_idx = end_idx
    mfe = 0.0
    mae = 0.0

    for j in range(e_idx, end_idx + 1):
        hi, lo, cl = f["h"][j], f["l"][j], f["c"][j]
        if math.isnan(hi) or math.isnan(lo) or math.isnan(cl):
            continue
        mfe = max(mfe, (hi / entry_px) - 1.0)
        mae = min(mae, (lo / entry_px) - 1.0)

        active_sl = be_px if (tp1_hit and j > tp1_bar) else sl_px
        # STRICT STOP-FIRST inside every 1H bar
        if lo <= active_sl:
            if tp1_hit:
                gross_ret = 0.5 * cfg["tp1_pct"] + 0.5 * ((active_sl / entry_px) - 1.0)
                exit_reason = "TP1_THEN_BE"
            else:
                gross_ret = (active_sl / entry_px) - 1.0
                exit_reason = "HIT_SL"
            exit_idx = j
            break

        if not tp1_hit and hi >= tp1_px:
            tp1_hit = True
            tp1_bar = j
            if hi >= tp2_px:
                gross_ret = 0.5 * cfg["tp1_pct"] + 0.5 * cfg["tp2_pct"]
                exit_reason = "HIT_TP2"
                exit_idx = j
                break
        elif tp1_hit and hi >= tp2_px:
            gross_ret = 0.5 * cfg["tp1_pct"] + 0.5 * cfg["tp2_pct"]
            exit_reason = "HIT_TP2"
            exit_idx = j
            break
    else:
        cl_end = f["c"][end_idx] if not math.isnan(f["c"][end_idx]) else entry_px
        rem_ret = (cl_end / entry_px) - 1.0
        if tp1_hit:
            gross_ret = 0.5 * cfg["tp1_pct"] + 0.5 * rem_ret
            exit_reason = "TP1_THEN_TIME"
        else:
            gross_ret = rem_ret
            exit_reason = "TIME_CAP"
        exit_idx = end_idx

    return {
        "t_sig": t_sig,
        "entry_idx": e_idx,
        "exit_idx": exit_idx,
        "hold_h": (exit_idx - e_idx) + 1,
        "sl_pct": sl_pct,
        "gross_ret": gross_ret,
        "mfe": mfe,
        "mae": mae,
        "exit_reason": exit_reason,
    }


def pair_corr_7d(f1: Dict[str, np.ndarray], f2: Dict[str, np.ndarray], t: int) -> float:
    if t < 168:
        return 0.0
    a = f1["r1"][t - 167 : t + 1]
    b = f2["r1"][t - 167 : t + 1]
    mask = ~(np.isnan(a) | np.isnan(b))
    if np.sum(mask) < 48:
        return 0.0
    sa, sb = a[mask], b[mask]
    if float(np.std(sa)) < 1e-9 or float(np.std(sb)) < 1e-9:
        return 0.0
    return float(np.corrcoef(sa, sb)[0, 1])


def run_variant_backtest(
    btc_ts: np.ndarray,
    feats: Dict[str, Dict[str, np.ndarray]],
    btc_pack: Dict[str, np.ndarray],
    variant: str,
    max_hold_h: int,
    start_idx: int,
    end_idx: int,
    cfg: Dict[str, Any],
    use_session_kill: bool = False,
    use_maker: bool = False,
    rng_seed: int = 42,
    matched_hours: Optional[Dict[int, List[float]]] = None,
) -> Tuple[List[Dict[str, Any]], Dict[str, int]]:
    """Run portfolio-level strictly <24h simulation with 12h cooldown, corr cap, and optional Kill-Switch."""
    syms = sorted(feats.keys())
    trades: List[Dict[str, Any]] = []
    open_positions: List[Dict[str, Any]] = []
    cooldown_until: Dict[str, int] = {}

    cur_day = ""
    daily_pnl = 0.0
    consec_sl = 0
    killed_today = False
    rng = random.Random(rng_seed)

    denom = {"eligible_coin_hours": 0, "movers_4pct_4h": 0, "signals_fired": 0}

    for t in range(start_idx, end_idx):
        # Release closed positions
        still_open = []
        for pos in open_positions:
            if pos["exit_idx"] <= t:
                net_base = pos["gross_ret"] - COST_TIERS["T2_055"]
                w_pos = min(cfg["max_pos_weight"], cfg["risk_per_trade"] / max(pos["sl_pct"], 0.005))
                daily_pnl += w_pos * net_base
                if pos["exit_reason"] == "HIT_SL":
                    consec_sl += 1
                else:
                    consec_sl = 0
                if use_session_kill and (daily_pnl <= cfg["daily_loss_kill"] or consec_sl >= cfg["consec_sl_kill"]):
                    killed_today = True
            else:
                still_open.append(pos)
        open_positions = still_open

        day_s = ts_to_utc_day(int(btc_ts[t]))
        if day_s != cur_day:
            cur_day = day_s
            daily_pnl = 0.0
            consec_sl = 0
            killed_today = False

        if killed_today or len(open_positions) >= cfg["max_open_slots"]:
            continue

        # Score eligible universe
        cands = []
        sess = tehran_session_label(int(btc_ts[t]))
        thr = cfg["score_thr"] + (cfg["dead_session_bonus"] if (use_session_kill and sess == "07:30-11:30") else 0.0)

        for sym in syms:
            f = feats[sym]
            sc = score_symbol_at_t(f, btc_pack, t, variant if variant != "BM_MATCHED_VOL" else "SR_COMBO_BASE", cfg)
            if sc is None:
                continue
            denom["eligible_coin_hours"] += 1
            if t + 4 < len(f["c"]) and not math.isnan(f["c"][t + 4]) and (f["c"][t + 4] / f["c"][t] - 1.0) >= 0.04:
                denom["movers_4pct_4h"] += 1
            if sym in cooldown_until and t < cooldown_until[sym]:
                continue
            if any(p["sym"] == sym for p in open_positions):
                continue
            cands.append((sym, sc))

        if variant == "BM_MATCHED_VOL":
            if not matched_hours or t not in matched_hours or not cands:
                continue
            selected = []
            for target_atr in matched_hours[t]:
                pool = [x for x in cands if abs(x[1]["atrp"] - target_atr) <= 0.008 and x[0] not in {s[0] for s in selected}]
                if not pool:
                    pool = [x for x in cands if x[0] not in {s[0] for s in selected}]
                if pool:
                    selected.append(rng.choice(pool))
        else:
            qual = [x for x in cands if x[1]["comp"] >= thr]
            qual.sort(key=lambda x: x[1]["comp"], reverse=True)
            selected = []
            for sym, sc in qual:
                if len(open_positions) + len(selected) >= cfg["max_open_slots"]:
                    break
                # Correlation cluster cap vs open & newly selected
                too_corr = False
                for other_sym in [p["sym"] for p in open_positions] + [s[0] for s in selected]:
                    if pair_corr_7d(feats[sym], feats[other_sym], t) >= cfg["corr_thr"]:
                        too_corr = True
                        break
                if not too_corr:
                    selected.append((sym, sc))

        for sym, sc in selected:
            sim = simulate_trade_sub24h(feats[sym], t, max_hold_h, use_maker, cfg)
            if sim is None:
                continue
            sim["sym"] = sym
            sim["ts_ms"] = int(btc_ts[t])
            sim["day"] = day_s
            sim["session"] = sess
            sim["score"] = sc["comp"]
            sim["atrp"] = sc["atrp"]
            trades.append(sim)
            open_positions.append(sim)
            cooldown_until[sym] = t + cfg["cooldown_hours"]
            denom["signals_fired"] += 1

    return trades, denom


def summarize_trades(trades: List[Dict[str, Any]], cost: float, cfg: Dict[str, Any]) -> Dict[str, Any]:
    if not trades:
        return {"n": 0, "wr": 0.0, "pf": 0.0, "ex3_pf": 0.0, "mean_pct": 0.0, "ret_pct": 0.0, "maxdd_pct": 0.0, "ci_lo": 0.0, "avg_hold": 0.0}
    nets = [tr["gross_ret"] - cost for tr in trades]
    wins = [x for x in nets if x > 0]
    losses = [-x for x in nets if x <= 0]
    pf = sum(wins) / max(sum(losses), EPS)

    # Ex-Top-3 trades PF
    nets_ex3 = sorted(nets)[:-3] if len(nets) > 5 else nets
    w3 = [x for x in nets_ex3 if x > 0]
    l3 = [-x for x in nets_ex3 if x <= 0]
    ex3_pf = sum(w3) / max(sum(l3), EPS)

    # Equity curve & MaxDD
    eq = cfg["initial_equity"]
    peak = eq
    maxdd = 0.0
    for tr, net in zip(trades, nets):
        w_pos = min(cfg["max_pos_weight"], cfg["risk_per_trade"] / max(tr["sl_pct"], 0.005))
        eq *= 1.0 + w_pos * net
        peak = max(peak, eq)
        maxdd = min(maxdd, (eq / peak) - 1.0)

    # Daily-Clustered Bootstrap 95% CI on mean trade return
    by_day = defaultdict(list)
    for tr, net in zip(trades, nets):
        by_day[tr["day"]].append(net)
    days_list = list(by_day.values())
    rng = random.Random(12345)
    boot_means = []
    if len(days_list) >= 3:
        for _ in range(500):
            sample = []
            for _ in range(len(days_list)):
                sample.extend(rng.choice(days_list))
            boot_means.append(sum(sample) / len(sample))
        boot_means.sort()
        ci_lo = boot_means[int(0.025 * len(boot_means))] * 100.0
    else:
        ci_lo = 0.0

    return {
        "n": len(trades),
        "wr": len(wins) / len(trades) * 100.0,
        "pf": pf,
        "ex3_pf": ex3_pf,
        "mean_pct": (sum(nets) / len(nets)) * 100.0,
        "ret_pct": ((eq / cfg["initial_equity"]) - 1.0) * 100.0,
        "maxdd_pct": maxdd * 100.0,
        "ci_lo": ci_lo,
        "avg_hold": sum(tr["hold_h"] for tr in trades) / len(trades),
    }


def run_self_tests() -> None:
    """Comprehensive offline self-test suite verifying zero look-ahead, <24h cap, Stop-First & guards."""
    rng = random.Random(7)
    T = 400
    t0 = 1_700_000_000_000 - (1_700_000_000_000 % 86_400_000)

    def make_synth(seed_off: int, drift: float = 0.0002) -> List[List[float]]:
        r = random.Random(100 + seed_off)
        px = 10.0 + seed_off
        rows = []
        for i in range(T):
            ot = t0 + i * HOUR_MS
            o = px
            chg = drift + r.gauss(0, 0.012)
            c = max(0.5, o * (1.0 + chg))
            hi = max(o, c) * (1.0 + abs(r.gauss(0, 0.006)))
            lo = min(o, c) * (1.0 - abs(r.gauss(0, 0.006)))
            vol = 500_000.0 * (1.0 + abs(r.gauss(0, 0.3)))
            qv = vol * c
            trades = 1200.0 + abs(r.gauss(0, 300))
            tb = vol * clip(0.50 + chg * 5.0, 0.2, 0.85)
            rows.append([ot, o, hi, lo, c, vol, qv, trades, tb, tb * c])
            px = c
        return rows

    btc_rows = make_synth(0, 0.0)
    sym_rows = {f"SYM{i}": make_synth(i + 1, 0.0003 if i == 0 else 0.0) for i in range(6)}

    # T1: Feature precomputation & zero look-ahead proof
    ts1, f1, bp1 = precompute_features(btc_rows, sym_rows)
    sc_before = score_symbol_at_t(f1["SYM0"], bp1, 250, "SR_COMBO_BASE", DEFAULT_CFG)
    # Mutate all future bars > 250 violently
    sym_mut = {k: [list(row) for row in v] for k, v in sym_rows.items()}
    for k in sym_mut:
        for j in range(251, T):
            sym_mut[k][j][4] *= 2.5
            sym_mut[k][j][2] *= 2.5
    _, f2, bp2 = precompute_features(btc_rows, sym_mut)
    sc_after = score_symbol_at_t(f2["SYM0"], bp2, 250, "SR_COMBO_BASE", DEFAULT_CFG)
    assert sc_before is not None and sc_after is not None
    assert abs(sc_before["comp"] - sc_after["comp"]) < 1e-12, "LOOK-AHEAD DETECTED!"

    # T2: Stop-First ordering inside same 1H bar
    syn_f = {
        "o": np.array([100.0, 100.0, 100.0]),
        "h": np.array([101.0, 110.0, 101.0]),  # touches TP2 (+10%)
        "l": np.array([99.0, 95.0, 99.0]),     # ALSO touches SL (-5%) in same bar!
        "c": np.array([100.0, 105.0, 100.0]),
        "atr1h": np.array([1.5, 1.5, 1.5]),
        "atr1h_pct": np.array([0.015, 0.015, 0.015]),
    }
    tr_sf = simulate_trade_sub24h(syn_f, 0, 12, False, DEFAULT_CFG)
    assert tr_sf is not None and tr_sf["exit_reason"] == "HIT_SL", f"Stop-First failed: {tr_sf}"

    # T3: TP1 partial + BE+0.35% next-bar lock
    syn_be = {
        "o": np.array([100.0, 100.0, 103.0, 101.0]),
        "h": np.array([100.5, 103.0, 103.5, 101.5]),
        "l": np.array([99.5, 99.2, 100.0, 99.0]),  # Bar 2 hits BE+0.35% (100.35)
        "c": np.array([100.0, 102.8, 100.1, 99.5]),
        "atr1h": np.array([1.5] * 4),
        "atr1h_pct": np.array([0.015] * 4),
    }
    tr_be = simulate_trade_sub24h(syn_be, 0, 12, False, DEFAULT_CFG)
    assert tr_be is not None and tr_be["exit_reason"] == "TP1_THEN_BE"
    assert abs(tr_be["gross_ret"] - (0.5 * 0.025 + 0.5 * 0.0035)) < 1e-9

    # T4: Hard <24h time-cap enforcement
    syn_flat = {
        "o": np.full(30, 100.0), "h": np.full(30, 100.5),
        "l": np.full(30, 99.5), "c": np.full(30, 100.2),
        "atr1h": np.full(30, 1.5), "atr1h_pct": np.full(30, 0.015),
    }
    tr_tc = simulate_trade_sub24h(syn_flat, 0, 12, False, DEFAULT_CFG)
    assert tr_tc is not None and tr_tc["hold_h"] == 12 and tr_tc["exit_idx"] < 24

    # T5: SameHourZ with zero MAD (constant series) never produces NaN/Inf
    z0 = robust_same_hour_z(np.full(200, 5.0), 190, 7)
    assert math.isfinite(z0) and z0 == 0.0

    # T6: End-to-end portfolio backtest + Kill-Switch + Matched Benchmark
    test_cfg = dict(DEFAULT_CFG, score_thr=-0.10)
    trs, denom = run_variant_backtest(ts1, f1, bp1, "SR_COMBO_BASE", 12, 180, 380, test_cfg, use_session_kill=True)
    assert denom["eligible_coin_hours"] > 0
    for tr in trs:
        assert tr["hold_h"] <= 12
    print(f"SELF-TEST PASS (6/6): Zero Look-Ahead=0.00e+00 | Stop-First=OK | TP1+BE=OK | <24h Cap=OK | Trades={len(trs)}")


def run_live(days: int, n_symbols: int, out_dir: str, cache_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    end_dt = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    # Include 20 extra warm-up days for 7d SameHourZ + 60h Beta + 7d 4H Vol median
    start_dt = end_dt - timedelta(days=days + 20)
    start_ms = int(start_dt.timestamp() * 1000)
    end_ms = int(end_dt.timestamp() * 1000)

    print(f"[OMEGA SUPER-RADAR LAB v1.0] Fetching 1H klines ({days}d + 20d warmup) for BTC + {n_symbols} Nobitex symbols...")
    btc_rows = fetch_binance_1h("BTC", start_ms, end_ms, cache_dir)
    if len(btc_rows) < 500:
        raise RuntimeError(f"Insufficient BTC 1H data: {len(btc_rows)} bars")

    target_syms = NOBITEX_LIQUID_85[:n_symbols]
    sym_rows: Dict[str, List[List[float]]] = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(fetch_binance_1h, s, start_ms, end_ms, cache_dir): s for s in target_syms}
        for fut in as_completed(futs):
            s = futs[fut]
            try:
                rows = fut.result()
                if len(rows) >= 300:
                    sym_rows[s] = rows
            except Exception as e:
                print(f"  [SKIP] {s}: {e}")

    print(f"Loaded BTC ({len(btc_rows)} bars) + {len(sym_rows)}/{n_symbols} symbols. Computing causal features...")
    btc_ts, feats, btc_pack = precompute_features(btc_rows, sym_rows)
    T = len(btc_ts)
    warmup_bars = 20 * 24
    eval_bars = T - warmup_bars - 24
    is_end = warmup_bars + int(eval_bars * DEFAULT_CFG["is_ratio"])
    oos_start = is_end + DEFAULT_CFG["embargo_hours"]
    oos_end = T - 24

    variants = [
        ("SR_M1P_ONLY",   12, False, False),
        ("SR_M2_RS_ONLY", 12, False, False),
        ("SR_M3_COIL_ONLY", 12, False, False),
        ("SR_COMBO_4H",    4, False, False),
        ("SR_COMBO_8H",    8, False, False),
        ("SR_COMBO_12H",  12, False, False),
        ("SR_COMBO_18H",  18, False, False),
        ("SR_COMBO_SESS", 12, True,  False),
        ("SR_COMBO_MAKER",12, False, True),
    ]

    lines = [
        "=" * 96,
        f"OMEGA SUPER-RADAR LAB v1.0 — PHASE 0 <24H BACKTEST REPORT ({ts_to_utc_day(int(btc_ts[warmup_bars]))} .. {ts_to_utc_day(int(btc_ts[oos_end]))})",
        f"Universe: {len(sym_rows)} symbols | IS: {ts_to_utc_day(int(btc_ts[warmup_bars]))}..{ts_to_utc_day(int(btc_ts[is_end]))} | Embargo: 48h | OOS: {ts_to_utc_day(int(btc_ts[oos_start]))}..{ts_to_utc_day(int(btc_ts[oos_end]))}",
        "=" * 96,
    ]

    all_results: Dict[str, Any] = {}
    matched_hours_oos: Dict[int, List[float]] = defaultdict(list)

    for vname, hold_h, use_sk, use_mk in variants:
        tr_is, den_is = run_variant_backtest(btc_ts, feats, btc_pack, vname, hold_h, warmup_bars, is_end, DEFAULT_CFG, use_sk, use_mk)
        tr_oos, den_oos = run_variant_backtest(btc_ts, feats, btc_pack, vname, hold_h, oos_start, oos_end, DEFAULT_CFG, use_sk, use_mk)
        if vname == "SR_COMBO_12H":
            for tr in tr_oos:
                matched_hours_oos[tr["t_sig"]].append(tr["atrp"])

        s_is_055 = summarize_trades(tr_is, COST_TIERS["T2_055"], DEFAULT_CFG)
        s_oos_035 = summarize_trades(tr_oos, COST_TIERS["T1_035"], DEFAULT_CFG)
        s_oos_055 = summarize_trades(tr_oos, COST_TIERS["T2_055"], DEFAULT_CFG)
        s_oos_072 = summarize_trades(tr_oos, COST_TIERS["T3_072"], DEFAULT_CFG)
        tr_oos_ex4 = [tr for tr in tr_oos if tr["sym"] not in EXPLOSIVE_TOP4]
        s_oos_ex4 = summarize_trades(tr_oos_ex4, COST_TIERS["T2_055"], DEFAULT_CFG)

        go_pass = (
            s_oos_055["n"] >= 150
            and s_oos_055["pf"] >= 1.35
            and s_oos_055["ex3_pf"] > 1.15
            and s_oos_055["ci_lo"] > 0.0
            and s_oos_ex4["pf"] >= 1.15
        )
        verdict = "GO" if go_pass else "NO_GO"
        all_results[vname] = {"verdict": verdict, "is_055": s_is_055, "oos_035": s_oos_035, "oos_055": s_oos_055, "oos_072": s_oos_072, "oos_ex4": s_oos_ex4, "denom_oos": den_oos}
        lines.append(
            f"{vname:15s} | {verdict:5s} | IS(0.55): N={s_is_055['n']:4d} PF={s_is_055['pf']:.2f} | "
            f"OOS(0.35/0.55/0.72): N={s_oos_055['n']:4d} WR={s_oos_055['wr']:4.1f}% "
            f"PF={s_oos_035['pf']:.2f}/{s_oos_055['pf']:.2f}/{s_oos_072['pf']:.2f} "
            f"Ex3PF={s_oos_055['ex3_pf']:.2f} Ex4PF={s_oos_ex4['pf']:.2f} "
            f"Ret={s_oos_055['ret_pct']:+6.1f}% DD={s_oos_055['maxdd_pct']:+5.1f}% CI_Lo={s_oos_055['ci_lo']:+.2f}% Hold={s_oos_055['avg_hold']:.1f}h"
        )

    # Volatility-Matched Random Benchmark on identical OOS hours
    tr_bm, _ = run_variant_backtest(btc_ts, feats, btc_pack, "BM_MATCHED_VOL", 12, oos_start, oos_end, DEFAULT_CFG, matched_hours=matched_hours_oos)
    s_bm_055 = summarize_trades(tr_bm, COST_TIERS["T2_055"], DEFAULT_CFG)
    lines.append("-" * 96)
    lines.append(
        f"{'BM_MATCHED_VOL':15s} | BENCH | OOS(0.55): N={s_bm_055['n']:4d} WR={s_bm_055['wr']:4.1f}% "
        f"PF={s_bm_055['pf']:.2f} Mean={s_bm_055['mean_pct']:+.2f}% Ret={s_bm_055['ret_pct']:+6.1f}% DD={s_bm_055['maxdd_pct']:+5.1f}%"
    )

    # Tehran Session Breakdown on SR_COMBO_12H OOS
    tr_12h_oos, den_12h_oos = run_variant_backtest(btc_ts, feats, btc_pack, "SR_COMBO_12H", 12, oos_start, oos_end, DEFAULT_CFG)
    lines.append("-" * 96)
    lines.append(f"OOS DENOMINATOR: Eligible Coin-Hours={den_12h_oos['eligible_coin_hours']} | Base 4H >=4% Movers={den_12h_oos['movers_4pct_4h']} ({den_12h_oos['movers_4pct_4h']/max(den_12h_oos['eligible_coin_hours'],1)*100:.2f}%)")
    lines.append("TEHRAN 4H SESSION BREAKDOWN (SR_COMBO_12H OOS @ 0.55%):")
    for sl in ["03:30-07:30", "07:30-11:30", "11:30-15:30", "15:30-19:30", "19:30-23:30", "23:30-03:30"]:
        sub = [tr for tr in tr_12h_oos if tr["session"] == sl]
        ss = summarize_trades(sub, COST_TIERS["T2_055"], DEFAULT_CFG)
        lines.append(f"  {sl} | N={ss['n']:4d} | WR={ss['wr']:4.1f}% | PF={ss['pf']:.2f} | Mean={ss['mean_pct']:+.2f}%")

    report_txt = "\n".join(lines) + "\n"
    print(report_txt)

    with open(os.path.join(out_dir, "super_radar_lab_v1_report.txt"), "w", encoding="utf-8") as f:
        f.write(report_txt)
    with open(os.path.join(out_dir, "super_radar_lab_v1_results.json"), "w", encoding="utf-8") as f:
        json.dump({"results": all_results, "benchmark_oos_055": s_bm_055}, f, indent=2)
    with open(os.path.join(out_dir, "super_radar_lab_v1_oos_trades.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["ts_utc", "day", "session", "sym", "score", "hold_h", "exit_reason", "gross_ret_pct", "net_055_pct", "mfe_pct", "mae_pct"])
        for tr in tr_12h_oos:
            w.writerow([
                ts_to_utc_str(tr["ts_ms"]), tr["day"], tr["session"], tr["sym"],
                f"{tr['score']:.3f}", tr["hold_h"], tr["exit_reason"],
                f"{tr['gross_ret']*100:.2f}", f"{(tr['gross_ret']-COST_TIERS['T2_055'])*100:.2f}",
                f"{tr['mfe']*100:.2f}", f"{tr['mae']*100:.2f}",
            ])


def main() -> None:
    ap = argparse.ArgumentParser(description="OMEGA SUPER-RADAR LAB v1.0")
    ap.add_argument("--mode", choices=["test", "live"], default="test")
    ap.add_argument("--days", type=int, default=365)
    ap.add_argument("--symbols", type=int, default=80)
    ap.add_argument("--out", default="super_radar_v1_out")
    ap.add_argument("--cache", default="cache_1h")
    args = ap.parse_args()
    if args.mode == "test":
        run_self_tests()
    else:
        run_live(args.days, args.symbols, args.out, args.cache)


if __name__ == "__main__":
    main()
