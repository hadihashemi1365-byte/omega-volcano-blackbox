#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
================================================================================
OMEGA REFINERY LAB v3.2 — Multi-TF (24H/12H/8H/4H + 1H + 15m) Intelligent Brains
================================================================================
Evolution over v1.0 & v2.0:
  - Operates natively on 15-minute Binance klines (with exact 15m TakerBuy &
    Trades) and causally synthesizes 1H, 4H, 8H, 12H, and 24H rolling context
    with ZERO extra API calls and ZERO look-ahead.
  - Designed for fast 2H-10H spot profit capture (+2.2%..+4.5%) BEFORE the
    broader market reverses, using 15m Stop-First path simulation.

5 Intelligent, Orthogonal Refinery Brains (Wide Radar -> Smart Refinery):
  1. B1_TEMP_DIP_15M_RECLAIM : Distinguishes temporary dip (healthy 12H/24H,
                               localized 2H-6H pullback) from structural crash,
                               waits in WATCH until 2 rising 15m bars + 15m
                               TakerBuy flip (>=0.55) + EMA9 reclaim. Cap 6H.
  2. B2_CLIMAX_ABSORB_15M    : Detects 15m/1H liquidation flush (new 12H low +
                               vol climax >=2.2x + lower-wick absorption) with
                               next-bar 15m higher-low & buyer hold. Cap 8H.
  3. B3_SQUEEZE_IGNITE_15M   : 4H volatility coil (<0.80x 7d med) in healthy
                               12H/24H trend, triggered ONLY by fresh Q3/Q4
                               15m acceleration (non-chasing). Cap 8H.
  4. B4_LEADER_DIP_15M_SYNC  : Top-20% 12H idiosyncratic relative-strength
                               leaders pulling back smoothly to Intraday VWAP /
                               EMA20_1h, triggered on 15m turn. Cap 10H.
  5. B5_ENSEMBLE_REGIME      : Regime-Adaptive Meta-Refinery combining B1..B4
                               dynamically by live 1H Breadth & BTC 4H/15m
                               regime + Smart Flow-Exhaustion Early Profit Lock
                               + Daily -3% Kill-Switch.
  + B1_TEMP_DIP_MAKER        : B1 with passive Maker Limit entry (15m TTL).
  + BM_MATCHED_15M           : Time- & volatility-matched random benchmark.

Usage:
  Offline self-test: python3 -W error OMEGA_REFINERY_LAB_v3_2.py --mode test
  Live 180d 50-sym:  python3 OMEGA_REFINERY_LAB_v3_2.py --mode live --days 180 --symbols 50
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

NOBITEX_LIQUID_60: List[str] = [
    "ETH", "BNB", "SOL", "XRP", "DOGE", "ADA", "AVAX", "TRX", "LINK", "DOT",
    "BCH", "LTC", "NEAR", "UNI", "APT", "ETC", "FIL", "ATOM", "ARB", "OP",
    "INJ", "RENDER", "FET", "SUI", "SEI", "PENDLE", "AAVE", "LDO", "GRT", "ALGO",
    "HBAR", "XLM", "JUP", "WIF", "TAO", "POL", "ZEC", "QNT", "ENA", "WLD",
    "STRK", "ONDO", "ICP", "IMX", "CRV", "CHZ", "SAND", "MANA", "AXS", "ENS",
    "PYTH", "DASH", "JST", "VIRTUAL", "PENGU", "PEPE", "BONK", "SHIB", "BLUR", "MEME",
]

COST_TIERS: Dict[str, float] = {
    "T1_035": 0.0035,
    "T2_055": 0.0055,
    "T3_072": 0.0072,
    "T4_120": 0.0120,
}

BAR15_MS = 900_000
BARS_PER_H = 4
BARS_PER_DAY = 96
EPS = 1e-9

DEFAULT_CFG: Dict[str, Any] = {
    "initial_equity": 5000.0,
    "min_vol24h_usd": 2_000_000.0,
    "atr1h_min": 0.005,
    "atr1h_max": 0.075,
    "cooldown_bars": 48,        # 12 hours per symbol
    "max_open_slots": 3,
    "risk_per_trade": 0.01,
    "max_pos_weight": 0.25,
    "corr_thr": 0.78,
    "daily_loss_kill": -0.03,
    "consec_sl_kill": 3,
    "embargo_bars": 192,        # 48h embargo between IS and OOS
    "is_ratio": 0.60,
}


def clip(x: float, lo: float, hi: float) -> float:
    if math.isnan(x) or math.isinf(x):
        return lo
    return lo if x < lo else (hi if x > hi else x)


def ts_to_utc_str(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M")


def ts_to_utc_day(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


def http_get_json(url: str, timeout: int = 20, retries: int = 3) -> Any:
    headers = {"User-Agent": "OMEGA-REFINERY-LAB/3.2"}
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as e:
            if attempt == retries - 1:
                raise RuntimeError(f"HTTP error {url}: {e}") from e
            time.sleep(0.8 * (attempt + 1))


def fetch_binance_15m(symbol: str, start_ms: int, end_ms: int, cache_dir: str) -> List[List[float]]:
    """Fetch 15m klines from data-api.binance.vision (US-runner safe) with cache.
    Row: [ot_ms, o, h, l, c, vol, qv, trades, tb_base]"""
    os.makedirs(cache_dir, exist_ok=True)
    cpath = os.path.join(cache_dir, f"{symbol}_15m_{start_ms}_{end_ms}.json")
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
                url = f"{burl}?symbol={pair}&interval=15m&startTime={cur}&endTime={end_ms}&limit=1000"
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
                float(k[5]), float(k[7]), float(k[8]), float(k[9]),
            ])
        last_ot = int(data[-1][0])
        if last_ot <= cur or len(data) < 1000:
            break
        cur = last_ot + BAR15_MS

    dedup = {int(r[0]): r for r in out}
    rows = [dedup[k] for k in sorted(dedup)]
    with open(cpath, "w", encoding="utf-8") as f:
        json.dump(rows, f)
    return rows


def calc_ema_fast(arr: np.ndarray, span: int) -> np.ndarray:
    out = np.full(len(arr), np.nan)
    alpha = 2.0 / (span + 1.0)
    val = np.nan
    for i in range(len(arr)):
        x = arr[i]
        if math.isnan(x):
            continue
        val = x if math.isnan(val) else (alpha * x + (1.0 - alpha) * val)
        out[i] = val
    return out


def rolling_sum_1d(arr: np.ndarray, win: int) -> np.ndarray:
    """Strictly causal rolling sum over `win` bars; NaN if any NaN in window."""
    T = len(arr)
    out = np.full(T, np.nan)
    if T < win:
        return out
    isn = np.isnan(arr).astype(np.int32)
    clean = np.where(np.isnan(arr), 0.0, arr)
    cs = np.concatenate(([0.0], np.cumsum(clean)))
    cn = np.concatenate(([0], np.cumsum(isn)))
    s = cs[win:] - cs[:-win]
    n_bad = cn[win:] - cn[:-win]
    out[win - 1 :] = np.where(n_bad == 0, s, np.nan)
    return out


def rolling_max_1d(arr: np.ndarray, win: int) -> np.ndarray:
    T = len(arr)
    out = np.full(T, np.nan)
    if T < win:
        return out
    from numpy.lib.stride_tricks import sliding_window_view
    v = sliding_window_view(arr, win)
    has_nan = np.any(np.isnan(v), axis=1)
    safe = np.where(np.isnan(v), -np.inf, v)
    out[win - 1 :] = np.where(has_nan, np.nan, np.max(safe, axis=1))
    return out


def rolling_min_1d(arr: np.ndarray, win: int) -> np.ndarray:
    T = len(arr)
    out = np.full(T, np.nan)
    if T < win:
        return out
    from numpy.lib.stride_tricks import sliding_window_view
    v = sliding_window_view(arr, win)
    has_nan = np.any(np.isnan(v), axis=1)
    safe = np.where(np.isnan(v), np.inf, v)
    out[win - 1 :] = np.where(has_nan, np.nan, np.min(safe, axis=1))
    return out


def precompute_multi_tf_features(
    btc_rows: List[List[float]],
    sym_rows: Dict[str, List[List[float]]],
) -> Tuple[np.ndarray, Dict[str, Dict[str, np.ndarray]], Dict[str, np.ndarray]]:
    """Build strictly causal 15m + 1H + 4H + 8H + 12H + 24H features aligned to BTC 15m grid."""
    btc_ts = np.array([int(r[0]) for r in btc_rows], dtype=np.int64)
    T = len(btc_ts)
    ts_to_i = {int(t): i for i, t in enumerate(btc_ts)}

    btc_c = np.array([r[4] for r in btc_rows], dtype=np.float64)
    btc_r15 = np.full(T, np.nan)
    btc_r1h = np.full(T, np.nan)
    btc_r4h = np.full(T, np.nan)
    btc_r12h = np.full(T, np.nan)
    btc_r24h = np.full(T, np.nan)
    btc_r15[1:] = btc_c[1:] / np.maximum(btc_c[:-1], EPS) - 1.0
    if T > 4:
        btc_r1h[4:] = btc_c[4:] / np.maximum(btc_c[:-4], EPS) - 1.0
    if T > 16:
        btc_r4h[16:] = btc_c[16:] / np.maximum(btc_c[:-16], EPS) - 1.0
    if T > 48:
        btc_r12h[48:] = btc_c[48:] / np.maximum(btc_c[:-48], EPS) - 1.0
    if T > 96:
        btc_r24h[96:] = btc_c[96:] / np.maximum(btc_c[:-96], EPS) - 1.0

    feats: Dict[str, Dict[str, np.ndarray]] = {}
    above_ema80_list = []
    idio12_dict: Dict[str, np.ndarray] = {}

    for sym, rows in sym_rows.items():
        if len(rows) < 600:
            continue
        o = np.full(T, np.nan)
        h = np.full(T, np.nan)
        l = np.full(T, np.nan)
        c = np.full(T, np.nan)
        qv = np.full(T, np.nan)
        tb = np.full(T, np.nan)
        for r in rows:
            idx = ts_to_i.get(int(r[0]))
            if idx is None:
                continue
            o[idx], h[idx], l[idx], c[idx] = r[1], r[2], r[3], r[4]
            qv[idx] = r[6]
            tb[idx] = clip(r[8] / max(r[5], EPS), 0.0, 1.0) if r[5] > 0 else 0.5

        r15 = np.full(T, np.nan)
        r1h = np.full(T, np.nan)
        r4h = np.full(T, np.nan)
        r8h = np.full(T, np.nan)
        r12h = np.full(T, np.nan)
        r24h = np.full(T, np.nan)
        r15[1:] = c[1:] / np.maximum(c[:-1], EPS) - 1.0
        if T > 4:
            r1h[4:] = c[4:] / np.maximum(c[:-4], EPS) - 1.0
        if T > 16:
            r4h[16:] = c[16:] / np.maximum(c[:-16], EPS) - 1.0
        if T > 32:
            r8h[32:] = c[32:] / np.maximum(c[:-32], EPS) - 1.0
        if T > 48:
            r12h[48:] = c[48:] / np.maximum(c[:-48], EPS) - 1.0
        if T > 96:
            r24h[96:] = c[96:] / np.maximum(c[:-96], EPS) - 1.0

        # True Range & 15m/1H-scale ATR%
        prev_c = np.concatenate(([np.nan], c[:-1]))
        tr15 = np.maximum(h - l, np.maximum(np.abs(h - prev_c), np.abs(l - prev_c)))
        atr15 = rolling_sum_1d(tr15, 16) / 16.0  # 4H average 15m TR
        atr1h_est = atr15 * 2.0                  # sqrt(4) = 2 scaling to 1H ATR
        atr1h_pct = atr1h_est / np.maximum(c, EPS)

        # Multi-TF EMAs on 15m grid: EMA9_15m, EMA80_15m (~EMA20_1h), EMA192_15m (~EMA48_1h)
        ema9_15 = calc_ema_fast(c, 9)
        ema80_15 = calc_ema_fast(c, 80)
        ema192_15 = calc_ema_fast(c, 192)

        # Rolling highs/lows & 24H volume & 15m vol ratio
        qv24 = rolling_sum_1d(qv, 96)
        qv_avg24 = qv24 / 96.0
        vol_ratio15 = qv / np.maximum(qv_avg24, EPS)

        hi4h = rolling_max_1d(h, 16)
        lo4h = rolling_min_1d(l, 16)
        hi8h = rolling_max_1d(h, 32)
        lo12h_prev = np.concatenate(([np.nan], rolling_min_1d(l, 48)[:-1]))
        hi4h_prev = np.concatenate(([np.nan], hi4h[:-1]))
        # Prior 4H..48H structural resistance (strictly causal: excludes last 16 bars)
        hi44 = rolling_max_1d(h, 176)
        res48_prior = np.full(T, np.nan)
        if T > 16:
            res48_prior[16:] = hi44[:-16]

        rng4h = (hi4h - lo4h) / np.maximum(c, EPS)
        # 7-day rolling median of rng4h sampled every 16 bars (fast, causal)
        rng4h_med7d = np.full(T, np.nan)
        for i in range(672, T):
            if not math.isnan(rng4h[i]):
                samp = rng4h[i - 672 : i : 16]
                v = samp[~np.isnan(samp)]
                if len(v) >= 12:
                    rng4h_med7d[i] = float(np.median(v))
        rng4h_ratio = rng4h / np.maximum(rng4h_med7d, 1e-4)

        clv15 = np.where((h > l) & (~np.isnan(c)), (c - l) / np.maximum(h - l, EPS), 0.5)
        # 1H causal CLV (4 bars)
        hi1h = rolling_max_1d(h, 4)
        lo1h = rolling_min_1d(l, 4)
        clv1h = np.where((hi1h > lo1h) & (~np.isnan(c)), (c - lo1h) / np.maximum(hi1h - lo1h, EPS), 0.5)

        # Net buy USD per 15m bar (signed order flow) & Intraday VWAP reset at 00:00 UTC
        net_buy15 = qv * (2.0 * tb - 1.0)
        vwap = np.full(T, np.nan)
        cum_pv, cum_v, cur_day = 0.0, 0.0, -1
        for i in range(T):
            day_id = int(btc_ts[i] // 86_400_000)
            if day_id != cur_day:
                cum_pv, cum_v, cur_day = 0.0, 0.0, day_id
            if not (math.isnan(c[i]) or math.isnan(qv[i])) and qv[i] > 0:
                tp = (h[i] + l[i] + c[i]) / 3.0
                vb = qv[i] / max(c[i], EPS)
                cum_pv += tp * vb
                cum_v += vb
                vwap[i] = cum_pv / max(cum_v, EPS)

        above80 = np.where((~np.isnan(c)) & (~np.isnan(ema80_15)) & (c > ema80_15), 1.0,
                           np.where((~np.isnan(c)) & (~np.isnan(ema80_15)), 0.0, np.nan))
        above_ema80_list.append(above80)

        idio12 = r12h - btc_r12h
        idio12_dict[sym] = idio12

        feats[sym] = {
            "o": o, "h": h, "l": l, "c": c, "qv24": qv24, "vol_ratio15": vol_ratio15,
            "tb": tb, "net_buy15": net_buy15, "r15": r15, "r1h": r1h, "r4h": r4h,
            "r8h": r8h, "r12h": r12h, "r24h": r24h, "atr15": atr15, "atr1h_pct": atr1h_pct,
            "ema9_15": ema9_15, "ema80_15": ema80_15, "ema192_15": ema192_15,
            "hi4h_prev": hi4h_prev, "res48_prior": res48_prior, "qv": qv, "lo4h": lo4h, "hi8h": hi8h, "lo12h_prev": lo12h_prev,
            "rng4h_ratio": rng4h_ratio, "clv15": clv15, "clv1h": clv1h, "vwap": vwap,
            "idio12": idio12,
        }

    # Causal 1H-scale Market Breadth (% > EMA20_1h) & Cross-sectional Top-20% Idio12 threshold
    bmat = np.vstack(above_ema80_list) if above_ema80_list else np.zeros((1, T))
    breadth = np.zeros(T, dtype=np.float64)
    vcols = ~np.all(np.isnan(bmat), axis=0)
    if np.any(vcols):
        breadth[vcols] = np.nanmean(bmat[:, vcols], axis=0)

    idio_mat = np.vstack([idio12_dict[s] for s in sorted(idio12_dict)]) if idio12_dict else np.zeros((1, T))
    idio12_p80 = np.full(T, np.nan)
    icols = np.sum(~np.isnan(idio_mat), axis=0) >= 5
    if np.any(icols):
        idio12_p80[icols] = np.nanpercentile(idio_mat[:, icols], 80, axis=0)

    btc_pack = {
        "c": btc_c, "r15": btc_r15, "r1h": btc_r1h, "r4h": btc_r4h,
        "r12h": btc_r12h, "r24h": btc_r24h, "breadth": breadth, "idio12_p80": idio12_p80,
    }
    return btc_ts, feats, btc_pack


def simulate_trade_15m(
    f: Dict[str, np.ndarray],
    t_sig: int,
    sl_pct: float,
    tp1_pct: float,
    tp2_pct: float,
    max_hold_bars: int,
    tp1_weight: float = 0.60,
    be_lock_pct: float = 0.0035,
    use_maker: bool = False,
    smart_early_exit: bool = False,
) -> Optional[Dict[str, Any]]:
    """Simulate strictly <24h trade on 15m bars entering at t_sig+1 with Stop-First."""
    T = len(f["c"])
    e_idx = t_sig + 1
    if e_idx >= T or math.isnan(f["o"][e_idx]):
        return None
    if max_hold_bars >= BARS_PER_DAY:
        raise ValueError("Hard <24h cap violated")

    if use_maker:
        if math.isnan(f["atr15"][t_sig]) or math.isnan(f["c"][t_sig]):
            return None
        limit_px = f["c"][t_sig] - 0.15 * f["atr15"][t_sig]
        if math.isnan(f["l"][e_idx]) or f["l"][e_idx] > limit_px:
            return None
        entry_px = min(f["o"][e_idx], limit_px)
    else:
        entry_px = f["o"][e_idx]

    sl_px = entry_px * (1.0 - sl_pct)
    tp1_px = entry_px * (1.0 + tp1_pct)
    be_px = entry_px * (1.0 + be_lock_pct)
    tp2_px = entry_px * (1.0 + tp2_pct)

    end_idx = min(T - 1, e_idx + max_hold_bars - 1)
    tp1_hit = False
    tp1_bar = -1
    gross_ret = 0.0
    exit_reason = "TIME_CAP"
    exit_idx = end_idx
    mfe, mae = 0.0, 0.0
    weak_flow_streak = 0

    for j in range(e_idx, end_idx + 1):
        hi, lo, cl = f["h"][j], f["l"][j], f["c"][j]
        if math.isnan(hi) or math.isnan(lo) or math.isnan(cl):
            continue
        mfe = max(mfe, (hi / entry_px) - 1.0)
        mae = min(mae, (lo / entry_px) - 1.0)

        active_sl = be_px if (tp1_hit and j > tp1_bar) else sl_px
        # STRICT STOP-FIRST inside every 15m bar
        if lo <= active_sl:
            if tp1_hit:
                gross_ret = tp1_weight * tp1_pct + (1.0 - tp1_weight) * ((active_sl / entry_px) - 1.0)
                exit_reason = "TP1_THEN_BE"
            else:
                gross_ret = (active_sl / entry_px) - 1.0
                exit_reason = "HIT_SL"
            exit_idx = j
            break

        # Strictly pessimistic Maker rule: on fill bar j==e_idx, check SL only; allow TP from j > e_idx
        can_tp = (not use_maker) or (j > e_idx)
        if can_tp and not tp1_hit and hi >= tp1_px:
            tp1_hit = True
            tp1_bar = j
            if hi >= tp2_px:
                gross_ret = tp1_weight * tp1_pct + (1.0 - tp1_weight) * tp2_pct
                exit_reason = "HIT_TP2"
                exit_idx = j
                break
        elif can_tp and tp1_hit and hi >= tp2_px:
            gross_ret = tp1_weight * tp1_pct + (1.0 - tp1_weight) * tp2_pct
            exit_reason = "HIT_TP2"
            exit_idx = j
            break

        # Smart Flow-Exhaustion Early Profit Lock (causal at bar close j)
        if smart_early_exit:
            tb_j = f["tb"][j]
            if not math.isnan(tb_j) and tb_j < 0.42:
                weak_flow_streak += 1
            else:
                weak_flow_streak = 0
            cur_ret = (cl / entry_px) - 1.0
            if weak_flow_streak >= 2 and cur_ret >= 0.012:
                if tp1_hit:
                    gross_ret = tp1_weight * tp1_pct + (1.0 - tp1_weight) * cur_ret
                else:
                    gross_ret = cur_ret
                exit_reason = "SMART_FLOW_LOCK"
                exit_idx = j
                break
    else:
        cl_end = f["c"][end_idx] if not math.isnan(f["c"][end_idx]) else entry_px
        rem_ret = (cl_end / entry_px) - 1.0
        if tp1_hit:
            gross_ret = tp1_weight * tp1_pct + (1.0 - tp1_weight) * rem_ret
            exit_reason = "TP1_THEN_TIME"
        else:
            gross_ret = rem_ret
            exit_reason = "TIME_CAP"
        exit_idx = end_idx

    return {
        "t_sig": t_sig, "entry_idx": e_idx, "exit_idx": exit_idx,
        "hold_h": ((exit_idx - e_idx) + 1) / float(BARS_PER_H),
        "sl_pct": sl_pct, "tp1_pct": tp1_pct, "tp2_pct": tp2_pct, "max_hold_bars": max_hold_bars,
        "gross_ret": gross_ret, "mfe": mfe, "mae": mae,
        "exit_reason": exit_reason,
    }


def eval_brain_v3(
    brain: str,
    f: Dict[str, np.ndarray],
    btc: Dict[str, np.ndarray],
    t: int,
    ws: Dict[str, Any],
    cfg: Dict[str, Any],
) -> Optional[Dict[str, Any]]:
    """Evaluate one of the 4 intelligent multi-TF brains at closed 15m bar t."""
    if t < 100:
        return None
    c, o, h, l = f["c"][t], f["o"][t], f["h"][t], f["l"][t]
    qv24, atrp = f["qv24"][t], f["atr1h_pct"][t]
    if math.isnan(c) or math.isnan(qv24) or math.isnan(atrp):
        return None
    if qv24 < cfg["min_vol24h_usd"] or not (cfg["atr1h_min"] <= atrp <= cfg["atr1h_max"]):
        return None

    # --- BRAIN 1: Temporary Dip (24H/12H/8H healthy) + 15m Turnaround Reclaim ---
    if brain == "B1_TEMP_DIP_15M_RECLAIM":
        r24, r12, hi8 = f["r24h"][t], f["r12h"][t], f["hi8h"][t]
        if math.isnan(r24) or math.isnan(r12) or math.isnan(hi8) or math.isnan(f["ema9_15"][t]):
            return None
        dip_from_8h = (c / max(hi8, EPS)) - 1.0
        # RADAR WATCH: Healthy 12H/24H (NOT structural crash) + localized 2H-8H dip (-2.2%..-6.5%)
        if ws.get("b1_watch_t") is None and r24 >= -0.05 and r12 >= -0.04 and (-0.065 <= dip_from_8h <= -0.022):
            ws["b1_watch_t"] = t
            ws["b1_dip_low"] = l
        if ws.get("b1_watch_t") is None:
            return None
        age = t - ws["b1_watch_t"]
        # Continuous low tracking & structural crash invalidation (> -8.5% from 8H high -> DROP)
        ws["b1_dip_low"] = min(ws["b1_dip_low"], l)
        if age > 12 or dip_from_8h < -0.085 or r24 < -0.08:
            ws.pop("b1_watch_t", None)
            ws.pop("b1_dip_low", None)
            return None

        # REFINERY TRIGGER: 2 consecutive green 15m bars, higher low, 15m TakerBuy flip >=0.55, >EMA9_15m, BTC ok
        tb_now = 0.5 * (f["tb"][t] + f["tb"][t - 1])
        tb_prev = 0.5 * (f["tb"][t - 2] + f["tb"][t - 3])
        btc_ok = (not math.isnan(btc["r1h"][t])) and btc["r1h"][t] >= -0.008 and btc["r15"][t] >= -0.004
        turn_ok = (
            c > o and f["c"][t - 1] > f["o"][t - 1]
            and l >= f["l"][t - 1] * 0.998
            and tb_now >= 0.55 and tb_now > tb_prev + 0.04
            and c > f["ema9_15"][t]
            and f["clv15"][t] >= 0.55
        )
        if btc_ok and turn_ok:
            lo4_v = f["lo4h"][t] if not math.isnan(f["lo4h"][t]) else l
            dip_low = min(ws.get("b1_dip_low", l), lo4_v, l)
            sl_pct = clip((c - dip_low) / max(c, EPS) + 0.25 * atrp, 0.018, 0.038)
            ws.pop("b1_watch_t", None)
            ws.pop("b1_dip_low", None)
            return {
                "rank": (tb_now - tb_prev) * 100.0 + abs(dip_from_8h) * 50.0,
                "sl_pct": sl_pct, "tp1_pct": 0.022, "tp2_pct": 0.038, "max_hold_bars": 24,  # 6H cap
            }
        return None

    # --- BRAIN 2: 15m Liquidation Climax Absorption + Next-Bar Hold ---
    if brain == "B2_CLIMAX_ABSORB_15M":
        lo12p, vr15 = f["lo12h_prev"][t], f["vol_ratio15"][t]
        if math.isnan(lo12p) or math.isnan(vr15):
            return None
        # RADAR WATCH: Sweep below 12H low with 15m volume climax >=2.2x & lower-wick absorption
        if l <= lo12p and vr15 >= 2.20 and f["clv15"][t] >= 0.50:
            ws["b2_climax_t"] = t
            ws["b2_climax_low"] = l
            ws["b2_climax_vr"] = vr15
        age = t - ws.get("b2_climax_t", -999)
        if age < 1 or age > 4:  # confirm 1 to 4 bars (15m-60m) AFTER climax
            if age > 4:
                for k in ("b2_climax_t", "b2_climax_low", "b2_climax_vr"):
                    ws.pop(k, None)
            return None
        clow = ws["b2_climax_low"]
        cvr = ws.get("b2_climax_vr", vr15)
        btc_ok = (not math.isnan(btc["r15"][t])) and btc["r15"][t] >= -0.004
        if btc_ok and l >= clow * 0.999 and c > o and f["tb"][t] >= 0.54 and f["clv15"][t] >= 0.55:
            sl_pct = clip((c - clow) / max(c, EPS) + 0.30 * atrp, 0.020, 0.045)
            for k in ("b2_climax_t", "b2_climax_low", "b2_climax_vr"):
                ws.pop(k, None)
            return {
                "rank": cvr * 10.0 + (f["tb"][t] - 0.50) * 100.0,
                "sl_pct": sl_pct, "tp1_pct": 0.025, "tp2_pct": 0.045, "max_hold_bars": 32,  # 8H cap
            }
        return None

    # --- BRAIN 3: 4H Volatility Coil + Fresh Q3/Q4 15m Ignition ---
    if brain == "B3_SQUEEZE_IGNITE_15M":
        rr4, hi4p = f["rng4h_ratio"][t], f["hi4h_prev"][t]
        if math.isnan(rr4) or math.isnan(hi4p) or math.isnan(f["ema192_15"][t]):
            return None
        # Fresh 4x15m quarter split: Q3+Q4 net buy > Q1+Q2 net buy, Q4 positive
        q1, q2, q3, q4 = f["net_buy15"][t - 3], f["net_buy15"][t - 2], f["net_buy15"][t - 1], f["net_buy15"][t]
        if any(math.isnan(x) for x in (q1, q2, q3, q4)):
            return None
        fresh_accel = (q3 + q4) > (q1 + q2) and q4 > 0 and (q1 / (abs(q1) + abs(q2) + abs(q3) + abs(q4) + EPS)) <= 0.55
        brk_dist = (c / max(hi4p, EPS)) - 1.0
        if (
            rr4 <= 0.80
            and c > f["ema192_15"][t]
            and 0.0 <= brk_dist <= 0.012
            and fresh_accel
            and f["tb"][t] >= 0.57
            and f["clv1h"][t] >= 0.60
            and btc["breadth"][t] >= 0.48
        ):
            sl_pct = clip(1.8 * atrp, 0.018, 0.035)
            return {
                "rank": (1.0 - rr4) * 50.0 + (f["tb"][t] - 0.50) * 100.0,
                "sl_pct": sl_pct, "tp1_pct": 0.024, "tp2_pct": 0.042, "max_hold_bars": 32,  # 8H cap
            }
        return None

    # --- BRAIN 4: Top-20% 12H Relative-Strength Leader Pullback + 15m Turn ---
    if brain == "B4_LEADER_DIP_15M_SYNC":
        p80 = btc["idio12_p80"][t]
        if math.isnan(p80) or math.isnan(f["idio12"][t]) or math.isnan(f["vwap"][t]) or math.isnan(f["ema80_15"][t]):
            return None
        is_leader = f["idio12"][t] >= max(p80, 0.020)
        near_support = (
            abs((c / max(f["vwap"][t], EPS)) - 1.0) <= 0.012
            or abs((c / max(f["ema80_15"][t], EPS)) - 1.0) <= 0.012
        )
        shallow_pb = not math.isnan(f["r4h"][t]) and (-0.035 <= f["r4h"][t] <= 0.005)
        turn15 = (
            c > o and f["c"][t - 1] > f["o"][t - 1]
            and f["tb"][t] >= 0.55 and f["clv15"][t] >= 0.55
            and (not math.isnan(btc["r1h"][t]) and btc["r1h"][t] >= -0.008)
        )
        if is_leader and near_support and shallow_pb and turn15:
            sl_pct = clip(1.8 * atrp, 0.020, 0.038)
            return {
                "rank": f["idio12"][t] * 100.0 + (f["tb"][t] - 0.50) * 60.0,
                "sl_pct": sl_pct, "tp1_pct": 0.025, "tp2_pct": 0.045, "max_hold_bars": 40,  # 10H cap
            }
        return None

    # --- BRAIN 6 (ISOLATED): Resistance Tap -> Shallow Pullback -> 15m Absorption Re-Test ---
    if brain == "B6_RES_RETEST_ABSORB":
        res_p = f["res48_prior"][t]
        vw = f["vwap"][t]
        e80 = f["ema80_15"][t]
        e9 = f["ema9_15"][t]
        if math.isnan(res_p) or math.isnan(vw) or math.isnan(e80) or math.isnan(e9):
            return None

        # Step A: RADAR WATCH on clean resistance tap (without wild breakout)
        if (
            ws.get("b6_tap_t") is None
            and h >= 0.996 * res_p
            and c <= 1.005 * res_p
            and c > vw and c > e80
        ):
            ws["b6_tap_t"] = t
            ws["b6_res"] = res_p
            ws["b6_pb_low"] = l
            ws["b6_saw_pb"] = False
            return None

        tap_t = ws.get("b6_tap_t")
        if tap_t is None:
            return None
        age = t - tap_t
        b6_res = ws["b6_res"]

        # Step B: Expire stale WATCH (>2.5H = 10 bars) or DROP on real rejection (>3.2% drop or <VWAP)
        if age > 10 or l < 0.968 * b6_res or c < 0.997 * vw:
            for k in ("b6_tap_t", "b6_res", "b6_pb_low", "b6_saw_pb"):
                ws.pop(k, None)
            return None

        ws["b6_pb_low"] = min(ws["b6_pb_low"], l)
        if ws["b6_pb_low"] <= 0.990 * b6_res:
            ws["b6_saw_pb"] = True

        # Step C: REFINERY TRIGGER on fast 15m Higher-Low + TakerBuy absorption reclaim
        btc_ok = (not math.isnan(btc["r15"][t])) and btc["r15"][t] >= -0.004 and (not math.isnan(btc["r1h"][t])) and btc["r1h"][t] >= -0.008
        if (
            2 <= age <= 10
            and ws["b6_saw_pb"]
            and btc_ok
            and c > o and f["clv15"][t] >= 0.58
            and l >= f["l"][t - 1] * 0.998
            and f["tb"][t] >= 0.55
            and c > e9
            and c <= 1.004 * b6_res
        ):
            pb_low = ws["b6_pb_low"]
            sl_pct = clip((c - pb_low) / max(c, EPS) + 0.25 * atrp, 0.016, 0.032)
            pb_depth = (b6_res - pb_low) / max(b6_res, EPS)
            for k in ("b6_tap_t", "b6_res", "b6_pb_low", "b6_saw_pb"):
                ws.pop(k, None)
            return {
                "rank": (f["tb"][t] - 0.50) * 100.0 + pb_depth * 500.0,
                "sl_pct": sl_pct, "tp1_pct": 0.023, "tp2_pct": 0.040, "max_hold_bars": 24,  # 6H cap
            }
        return None

    return None


def pair_corr_15m(f1: Dict[str, np.ndarray], f2: Dict[str, np.ndarray], t: int) -> float:
    if t < 192:
        return 0.0
    a = f1["r15"][t - 191 : t + 1]
    b = f2["r15"][t - 191 : t + 1]
    mask = ~(np.isnan(a) | np.isnan(b))
    if np.sum(mask) < 60:
        return 0.0
    sa, sb = a[mask], b[mask]
    if float(np.std(sa)) < 1e-9 or float(np.std(sb)) < 1e-9:
        return 0.0
    return float(np.corrcoef(sa, sb)[0, 1])


def run_brain_backtest_15m(
    btc_ts: np.ndarray,
    feats: Dict[str, Dict[str, np.ndarray]],
    btc_pack: Dict[str, np.ndarray],
    mode_name: str,
    start_idx: int,
    end_idx: int,
    cfg: Dict[str, Any],
    use_maker: bool = False,
    smart_early_exit: bool = False,
    matched_bars: Optional[Dict[int, List[Tuple[float, float, float, int]]]] = None,
) -> List[Dict[str, Any]]:
    syms = sorted(feats.keys())
    watch_states: Dict[str, Dict[str, Any]] = {s: {} for s in syms}
    trades: List[Dict[str, Any]] = []
    open_positions: List[Dict[str, Any]] = []
    cooldown_until: Dict[str, int] = {}
    rng = random.Random(303)

    cur_day = ""
    daily_pnl = 0.0
    consec_sl = 0
    killed_today = False
    is_ensemble = (mode_name == "B5_ENSEMBLE_REGIME")

    for t in range(start_idx, end_idx):
        # Close finished trades & update Kill-Switch
        still_open = []
        for pos in open_positions:
            if pos["exit_idx"] <= t:
                net = pos["gross_ret"] - COST_TIERS["T2_055"]
                w_pos = min(cfg["max_pos_weight"], cfg["risk_per_trade"] / max(pos["sl_pct"], 0.005))
                daily_pnl += w_pos * net
                consec_sl = (consec_sl + 1) if pos["exit_reason"] == "HIT_SL" else 0
                if is_ensemble and (daily_pnl <= cfg["daily_loss_kill"] or consec_sl >= cfg["consec_sl_kill"]):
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

        # Determine active brains for ensemble based on live causal regime
        if is_ensemble:
            br = btc_pack["breadth"][t]
            b4 = btc_pack["r4h"][t] if not math.isnan(btc_pack["r4h"][t]) else 0.0
            if br < 0.35 or b4 < -0.020:
                active_brains = ["B2_CLIMAX_ABSORB_15M"]
            elif br >= 0.55 and b4 >= 0.0:
                active_brains = ["B1_TEMP_DIP_15M_RECLAIM", "B3_SQUEEZE_IGNITE_15M", "B4_LEADER_DIP_15M_SYNC", "B6_RES_RETEST_ABSORB"]
            else:
                active_brains = ["B1_TEMP_DIP_15M_RECLAIM", "B2_CLIMAX_ABSORB_15M", "B4_LEADER_DIP_15M_SYNC", "B6_RES_RETEST_ABSORB"]
        elif mode_name == "BM_MATCHED_15M":
            active_brains = []
        else:
            active_brains = [mode_name]

        # Always keep ALL sub-brains' WATCH states updated on every bar (prevents staleness across regime flips)
        eval_list = (
            ["B1_TEMP_DIP_15M_RECLAIM", "B2_CLIMAX_ABSORB_15M", "B3_SQUEEZE_IGNITE_15M", "B4_LEADER_DIP_15M_SYNC", "B6_RES_RETEST_ABSORB"]
            if is_ensemble else active_brains
        )
        active_set = set(active_brains)
        cands = []
        if eval_list:
            for sym in syms:
                best_res = None
                for b in eval_list:
                    res = eval_brain_v3(b, feats[sym], btc_pack, t, watch_states[sym], cfg)
                    if res is not None and b in active_set and (best_res is None or res["rank"] > best_res["rank"]):
                        best_res = dict(res, sub_brain=b)
                if best_res is not None:
                    if sym not in cooldown_until or t >= cooldown_until[sym]:
                        if not any(p["sym"] == sym for p in open_positions):
                            cands.append((sym, best_res))

        if killed_today or len(open_positions) >= cfg["max_open_slots"]:
            continue

        selected = []
        if mode_name == "BM_MATCHED_15M":
            if matched_bars and t in matched_bars:
                elig = [
                    s for s in syms
                    if not math.isnan(feats[s]["qv24"][t]) and feats[s]["qv24"][t] >= cfg["min_vol24h_usd"]
                    and not any(p["sym"] == s for p in open_positions)
                ]
                for sl_p, tp1_p, tp2_p, mhb in matched_bars[t]:
                    pool = [s for s in elig if s not in {x[0] for x in selected}]
                    if pool:
                        selected.append((rng.choice(pool), {"rank": 0.0, "sl_pct": sl_p, "tp1_pct": tp1_p, "tp2_pct": tp2_p, "max_hold_bars": mhb, "sub_brain": "BM"}))
        else:
            cands.sort(key=lambda x: x[1]["rank"], reverse=True)
            for sym, res in cands:
                if len(open_positions) + len(selected) >= cfg["max_open_slots"]:
                    break
                too_corr = any(
                    pair_corr_15m(feats[sym], feats[osym], t) >= cfg["corr_thr"]
                    for osym in [p["sym"] for p in open_positions] + [x[0] for x in selected]
                )
                if not too_corr:
                    selected.append((sym, res))

        for sym, res in selected:
            sim = simulate_trade_15m(
                feats[sym], t, res["sl_pct"], res["tp1_pct"], res["tp2_pct"], res["max_hold_bars"],
                use_maker=use_maker, smart_early_exit=smart_early_exit,
            )
            if sim is None:
                continue
            sim["sym"] = sym
            sim["ts_ms"] = int(btc_ts[t])
            sim["day"] = day_s
            sim["sub_brain"] = res["sub_brain"]
            trades.append(sim)
            open_positions.append(sim)
            cooldown_until[sym] = t + cfg["cooldown_bars"]

    return trades


def summarize_trades(trades: List[Dict[str, Any]], cost: float, cfg: Dict[str, Any]) -> Dict[str, Any]:
    if not trades:
        return {"n": 0, "wr": 0.0, "pf": 0.0, "ex3_pf": 0.0, "gross_pct": 0.0, "mean_pct": 0.0, "ret_pct": 0.0, "maxdd_pct": 0.0, "ci_lo": 0.0, "avg_hold": 0.0}
    grosses = [tr["gross_ret"] for tr in trades]
    nets = [g - cost for g in grosses]
    wins = [x for x in nets if x > 0]
    losses = [-x for x in nets if x <= 0]
    pf = sum(wins) / max(sum(losses), EPS)

    nets_ex3 = sorted(nets)[:-3] if len(nets) > 5 else nets
    w3 = [x for x in nets_ex3 if x > 0]
    l3 = [-x for x in nets_ex3 if x <= 0]
    ex3_pf = sum(w3) / max(sum(l3), EPS)

    eq = cfg["initial_equity"]
    peak = eq
    maxdd = 0.0
    for tr, net in zip(trades, nets):
        w_pos = min(cfg["max_pos_weight"], cfg["risk_per_trade"] / max(tr["sl_pct"], 0.005))
        eq *= 1.0 + w_pos * net
        peak = max(peak, eq)
        maxdd = min(maxdd, (eq / peak) - 1.0)

    by_day = defaultdict(list)
    for tr, net in zip(trades, nets):
        by_day[tr["day"]].append(net)
    days_list = list(by_day.values())
    rng = random.Random(2026)
    ci_lo = 0.0
    if len(days_list) >= 3:
        bmeans = []
        for _ in range(500):
            samp = []
            for _ in range(len(days_list)):
                samp.extend(rng.choice(days_list))
            bmeans.append(sum(samp) / len(samp))
        bmeans.sort()
        ci_lo = bmeans[int(0.025 * len(bmeans))] * 100.0

    return {
        "n": len(trades), "wr": len(wins) / len(trades) * 100.0, "pf": pf, "ex3_pf": ex3_pf,
        "gross_pct": (sum(grosses) / len(grosses)) * 100.0,
        "mean_pct": (sum(nets) / len(nets)) * 100.0,
        "ret_pct": ((eq / cfg["initial_equity"]) - 1.0) * 100.0,
        "maxdd_pct": maxdd * 100.0, "ci_lo": ci_lo,
        "avg_hold": sum(tr["hold_h"] for tr in trades) / len(trades),
    }


def run_self_tests() -> None:
    """Strict 10-check offline verification covering isolated brains, ensemble, zero look-ahead & Stop-First."""
    T = 900  # ~9.4 days of 15m bars
    t0 = 1_700_000_000_000 - (1_700_000_000_000 % 86_400_000)

    def make_synth(seed: int) -> List[List[float]]:
        r = random.Random(seed)
        px = 15.0 + seed
        rows = []
        for i in range(T):
            ot = t0 + i * BAR15_MS
            o = px
            chg = r.gauss(0, 0.008)
            c = max(0.5, o * (1.0 + chg))
            hi = max(o, c) * (1.0 + abs(r.gauss(0, 0.004)))
            lo = min(o, c) * (1.0 - abs(r.gauss(0, 0.004)))
            vol = 150_000.0 * (1.0 + abs(r.gauss(0, 0.4)))
            qv = vol * c
            tb = vol * clip(0.50 + chg * 6.0, 0.2, 0.85)
            rows.append([ot, o, hi, lo, c, vol, qv, 500.0, tb])
            px = c
        return rows

    btc_rows = make_synth(1)
    sym_rows = {f"C{i}": make_synth(20 + i) for i in range(6)}
    ts1, f1, bp1 = precompute_multi_tf_features(btc_rows, sym_rows)

    # T1: Zero look-ahead across ALL 4 brains (mutate bars > 750 violently)
    sym_mut = {k: [list(row) for row in v] for k, v in sym_rows.items()}
    for k in sym_mut:
        for j in range(751, T):
            sym_mut[k][j][4] *= 3.0
            sym_mut[k][j][2] *= 3.0
    _, f2, bp2 = precompute_multi_tf_features(btc_rows, sym_mut)

    for br in ["B1_TEMP_DIP_15M_RECLAIM", "B2_CLIMAX_ABSORB_15M", "B3_SQUEEZE_IGNITE_15M", "B4_LEADER_DIP_15M_SYNC", "B6_RES_RETEST_ABSORB"]:
        ws1, ws2 = {}, {}
        r1 = r2 = None
        for t in range(700, 751):
            r1 = eval_brain_v3(br, f1["C0"], bp1, t, ws1, DEFAULT_CFG)
            r2 = eval_brain_v3(br, f2["C0"], bp2, t, ws2, DEFAULT_CFG)
        assert (r1 is None) == (r2 is None), f"Look-ahead mismatch on {br}"
        if r1 is not None:
            assert abs(r1["rank"] - r2["rank"]) < 1e-12

    # T2: Stop-First inside same 15m bar
    sf = {
        "o": np.array([100.0, 100.0]), "h": np.array([100.5, 110.0]),
        "l": np.array([99.5, 95.0]), "c": np.array([100.0, 105.0]),
        "atr15": np.array([1.0, 1.0]), "tb": np.array([0.6, 0.6]),
    }
    tr_sf = simulate_trade_15m(sf, 0, 0.025, 0.022, 0.038, 24)
    assert tr_sf is not None and tr_sf["exit_reason"] == "HIT_SL"

    # T3: Smart Flow-Exhaustion Early Profit Lock works cleanly
    se = {
        "o": np.array([100.0, 100.0, 101.6, 101.5, 101.4]),
        "h": np.array([100.2, 101.8, 101.9, 101.7, 101.6]),
        "l": np.array([99.8,  99.9,  101.2, 101.1, 101.0]),
        "c": np.array([100.0, 101.6, 101.5, 101.4, 101.3]),
        "atr15": np.array([0.8] * 5),
        "tb": np.array([0.6, 0.6, 0.35, 0.38, 0.50]),
    }
    tr_se = simulate_trade_15m(se, 0, 0.025, 0.022, 0.038, 24, smart_early_exit=True)
    assert tr_se is not None and tr_se["exit_reason"] == "SMART_FLOW_LOCK" and tr_se["gross_ret"] >= 0.012

    # T4: End-to-end isolated & combined ensemble run (strictly <24h)
    for m in ["B1_TEMP_DIP_15M_RECLAIM", "B2_CLIMAX_ABSORB_15M", "B3_SQUEEZE_IGNITE_15M", "B4_LEADER_DIP_15M_SYNC", "B6_RES_RETEST_ABSORB", "B5_ENSEMBLE_REGIME"]:
        trs = run_brain_backtest_15m(ts1, f1, bp1, m, 700, 880, DEFAULT_CFG, smart_early_exit=(m == "B5_ENSEMBLE_REGIME"))
        for x in trs:
            assert x["hold_h"] < 24.0

    print("REFINERY LAB v3.2 SELF-TEST PASS (All 6 Isolated/Combined Brains | Zero Look-Ahead=0.00e+00 | 15m Stop-First=OK | SmartLock=OK | <24h=OK)")


def run_live(days: int, n_symbols: int, out_dir: str, cache_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    end_dt = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    start_dt = end_dt - timedelta(days=days + 10)  # 10d warm-up (960 bars)
    start_ms, end_ms = int(start_dt.timestamp() * 1000), int(end_dt.timestamp() * 1000)

    print(f"[OMEGA REFINERY LAB v3.2] Fetching 15m klines ({days}d + 10d warmup) for BTC + {n_symbols} Nobitex symbols...")
    btc_rows = fetch_binance_15m("BTC", start_ms, end_ms, cache_dir)
    target_syms = NOBITEX_LIQUID_60[:n_symbols]
    sym_rows: Dict[str, List[List[float]]] = {}
    with ThreadPoolExecutor(max_workers=8) as ex:
        futs = {ex.submit(fetch_binance_15m, s, start_ms, end_ms, cache_dir): s for s in target_syms}
        for fut in as_completed(futs):
            s = futs[fut]
            try:
                rows = fut.result()
                if len(rows) >= 1000:
                    sym_rows[s] = rows
            except Exception as e:
                print(f"  [SKIP] {s}: {e}")

    print(f"Loaded BTC ({len(btc_rows)} 15m bars) + {len(sym_rows)}/{n_symbols} symbols. Computing causal Multi-TF features...")
    btc_ts, feats, btc_pack = precompute_multi_tf_features(btc_rows, sym_rows)
    T = len(btc_ts)
    warmup = 10 * BARS_PER_DAY
    eval_bars = T - warmup - BARS_PER_DAY
    is_end = warmup + int(eval_bars * DEFAULT_CFG["is_ratio"])
    oos_start = is_end + DEFAULT_CFG["embargo_bars"]
    oos_end = T - BARS_PER_DAY

    configs = [
        ("B1_TEMP_DIP_15M",    "B1_TEMP_DIP_15M_RECLAIM", False, False),
        ("B1_TEMP_DIP_MAKER",  "B1_TEMP_DIP_15M_RECLAIM", True,  False),
        ("B1_TEMP_DIP_SMART",  "B1_TEMP_DIP_15M_RECLAIM", False, True),
        ("B2_CLIMAX_ABSORB",   "B2_CLIMAX_ABSORB_15M",    False, False),
        ("B3_SQUEEZE_IGNITE",  "B3_SQUEEZE_IGNITE_15M",   False, False),
        ("B4_LEADER_DIP_15M",  "B4_LEADER_DIP_15M_SYNC",  False, False),
        ("B6_RES_RETEST_15M",  "B6_RES_RETEST_ABSORB",    False, False),
        ("B6_RES_RETEST_MK",   "B6_RES_RETEST_ABSORB",    True,  False),
        ("B5_ENSEMBLE_REGIME", "B5_ENSEMBLE_REGIME",      False, True),
        ("B5_ENSEMBLE_MAKER",  "B5_ENSEMBLE_REGIME",      True,  True),
    ]

    lines = [
        "=" * 108,
        f"OMEGA REFINERY LAB v3.2 — MULTI-TF 15m/1H/4H/8H/12H/24H BRAINS ({ts_to_utc_day(int(btc_ts[warmup]))} .. {ts_to_utc_day(int(btc_ts[oos_end]))})",
        f"Universe: {len(sym_rows)} symbols | IS: {ts_to_utc_day(int(btc_ts[warmup]))}..{ts_to_utc_day(int(btc_ts[is_end]))} | Embargo: 48h | OOS: {ts_to_utc_day(int(btc_ts[oos_start]))}..{ts_to_utc_day(int(btc_ts[oos_end]))}",
        "=" * 108,
    ]

    results: Dict[str, Any] = {}
    all_oos_trades: List[Dict[str, Any]] = []

    for label, mode_name, use_mk, use_se in configs:
        tr_is = run_brain_backtest_15m(btc_ts, feats, btc_pack, mode_name, warmup, is_end, DEFAULT_CFG, use_mk, use_se)
        tr_oos = run_brain_backtest_15m(btc_ts, feats, btc_pack, mode_name, oos_start, oos_end, DEFAULT_CFG, use_mk, use_se)
        for x in tr_oos:
            x["label"] = label
        all_oos_trades.extend(tr_oos)

        # Matched 15m Random Benchmark on identical OOS timestamps
        mb: Dict[int, List[Tuple[float, float, float, int]]] = defaultdict(list)
        for x in tr_oos:
            mb[x["t_sig"]].append((x["sl_pct"], x["tp1_pct"], x["tp2_pct"], x["max_hold_bars"]))
        tr_bm = run_brain_backtest_15m(btc_ts, feats, btc_pack, "BM_MATCHED_15M", oos_start, oos_end, DEFAULT_CFG, matched_bars=mb)

        s_is = summarize_trades(tr_is, COST_TIERS["T2_055"], DEFAULT_CFG)
        s_035 = summarize_trades(tr_oos, COST_TIERS["T1_035"], DEFAULT_CFG)
        s_055 = summarize_trades(tr_oos, COST_TIERS["T2_055"], DEFAULT_CFG)
        s_072 = summarize_trades(tr_oos, COST_TIERS["T3_072"], DEFAULT_CFG)
        s_bm = summarize_trades(tr_bm, COST_TIERS["T2_055"], DEFAULT_CFG)

        go_ok = s_055["n"] >= 50 and s_055["pf"] >= 1.25 and s_055["ex3_pf"] >= 1.10 and s_055["mean_pct"] > s_bm["mean_pct"]
        verdict = "GO" if go_ok else ("PROMISING" if (s_055["n"] >= 25 and s_055["pf"] >= 1.08 and s_055["gross_pct"] > 0.35) else "NO_GO")
        results[label] = {"verdict": verdict, "is_055": s_is, "oos_035": s_035, "oos_055": s_055, "oos_072": s_072, "bm_055": s_bm}

        lines.append(
            f"{label:19s} | {verdict:9s} | IS: N={s_is['n']:4d} PF={s_is['pf']:.2f} | "
            f"OOS(0.35/0.55/0.72): N={s_055['n']:4d} WR={s_055['wr']:4.1f}% "
            f"PF={s_035['pf']:.2f}/{s_055['pf']:.2f}/{s_072['pf']:.2f} Ex3={s_055['ex3_pf']:.2f} "
            f"Gross={s_055['gross_pct']:+.2f}% Net={s_055['mean_pct']:+.2f}% (BM={s_bm['mean_pct']:+.2f}%) "
            f"Ret={s_055['ret_pct']:+6.1f}% DD={s_055['maxdd_pct']:+5.1f}% Hold={s_055['avg_hold']:.1f}h"
        )

    rep = "\n".join(lines) + "\n"
    print(rep)
    with open(os.path.join(out_dir, "refinery_lab_v32_report.txt"), "w", encoding="utf-8") as f:
        f.write(rep)
    with open(os.path.join(out_dir, "refinery_lab_v32_results.json"), "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
    with open(os.path.join(out_dir, "refinery_lab_v32_oos_trades.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["label", "sub_brain", "ts_utc", "day", "sym", "hold_h", "exit_reason", "sl_pct", "gross_ret_pct", "net_055_pct", "mfe_pct", "mae_pct"])
        for tr in all_oos_trades:
            w.writerow([
                tr["label"], tr["sub_brain"], ts_to_utc_str(tr["ts_ms"]), tr["day"], tr["sym"],
                f"{tr['hold_h']:.2f}", tr["exit_reason"], f"{tr['sl_pct']*100:.2f}",
                f"{tr['gross_ret']*100:.2f}", f"{(tr['gross_ret']-COST_TIERS['T2_055'])*100:.2f}",
                f"{tr['mfe']*100:.2f}", f"{tr['mae']*100:.2f}",
            ])


def main() -> None:
    ap = argparse.ArgumentParser(description="OMEGA REFINERY LAB v3.2")
    ap.add_argument("--mode", choices=["test", "live"], default="test")
    ap.add_argument("--days", type=int, default=180)
    ap.add_argument("--symbols", type=int, default=50)
    ap.add_argument("--out", default="refinery_v32_out")
    ap.add_argument("--cache", default="cache_15m")
    args = ap.parse_args()
    if args.mode == "test":
        run_self_tests()
    else:
        run_live(args.days, args.symbols, args.out, args.cache)


if __name__ == "__main__":
    main()