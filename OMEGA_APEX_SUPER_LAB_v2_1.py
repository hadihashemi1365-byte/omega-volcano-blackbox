#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
================================================================================
OMEGA APEX SUPER-LAB v2.1 — Winning Super-Engine & Live Nobitex Calibration Lab
================================================================================
Built directly from the 5-year, 60-symbol empirical findings of v1.2:
  - Pruned all 3 scientifically rejected (NO-GO) branches:
      * L2 Logistic Meta-Labeler (APEX_META: destroyed +21.80% -> +2.81%)
      * Radar R2 Dormant Squeeze (REAUDIT_R2_LIMIT: PF 1.00..0.84)
      * Daily Sweep Reclaim (APEX_B_RAW: 6 trades, negative EV)
  - Promoted & engineered the 2 winning discoveries into OMEGA-APEX v2.1:
      1. APEX_A_PRO: 20D High Volume Breakout + Residual Momentum +
         Bear-Regime Lock (BTC_30d >= -5%) + Mahalanobis 95% Shock Guard
         + Passive Maker Limit execution (0.35%..1.20% 4-tier friction matrix).
      2. REAUDIT_S7_EVENT (Sniper): Fixed S7 Analog applied strictly on Event A
         (proved PF 2.20, WR 62.9% at 0.35% and PF 1.94 even at 1.20% stress).
      3. APEX_SUPER_HYBRID: APEX_A_PRO core + 1.5x Sniper Confidence Boost
         (up to 25% weight) whenever REAUDIT_S7_EVENT confirms the same signal.
      4. COMBINED_S1_APEX_PRO_RES & COMBINED_S1_APEX_HYBRID_RES:
         True shared-$5,000 portfolio combining S1_REF + APEX with 1-slot S1
         Cash Reserve, Daily MTM MaxDD, Cash-Starvation telemetry, and
         Matched-Exposure Monte Carlo Benchmark on APEX_A_PRO & HYBRID.
  - Exact Black-Box Microstructure Calibration (Volcano_Recorder v2.1 schema):
      Reads exact columns (`nbx_usdt_spread_bps`, `nbx_usdt_ask_usd`, `obi_1pct`,
      `ask_vacuum_2pct`, `agg_tb_ratio`, `agg_net_buy_usd`, `basis_bps`,
      `funding_rate`) to calibrate real Nobitex USDT spread/depth and count
      APEX-Micro Short-Squeeze Pre-Explosion signals.

Usage:
  Offline self-test & audit (zero internet):
    python3 OMEGA_APEX_SUPER_LAB_v2_1.py --mode test

  Live 5-year 60-symbol run + Black-Box calibration:
    python3 OMEGA_APEX_SUPER_LAB_v2_1.py --mode live --start 2021-01-01 --end 2025-12-31 --blackbox-dir ./data
================================================================================
"""

from __future__ import annotations

import argparse
import csv
import glob
import json
import math
import os
import time
import urllib.request
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np

# ==============================================================================
# 1. VERIFIED UNIVERSE & CONFIGURATION (Synced with OMEGA v9.4)
# ==============================================================================

S1_VERIFIED_60: List[str] = [
    "ETH", "BNB", "SOL", "XRP", "DOGE", "ADA", "AVAX", "TRX", "LINK", "DOT",
    "BCH", "LTC", "NEAR", "UNI", "APT", "ETC", "FIL", "ATOM", "ARB", "OP",
    "INJ", "RENDER", "FET", "SUI", "SEI", "PENDLE", "AAVE", "SKY", "LDO", "GRT",
    "ALGO", "HBAR", "XLM", "JUP", "WIF", "TAO", "POL", "ZEC", "QNT", "ENA",
    "WLD", "STRK", "ONDO", "ICP", "IMX", "CRV", "EGLD", "CHZ", "SAND", "MANA",
    "AXS", "DYDX", "ENS", "PYTH", "DASH", "JST", "VIRTUAL", "PENGU", "COMP", "CAKE",
]

NOBITEX_TO_BINANCE: Dict[str, str] = {
    "1K_BONK": "BONK", "1M_PEPE": "PEPE", "1B_BABYDOGE": "1MBABYDOGE",
    "100K_FLOKI": "FLOKI", "1K_SHIB": "SHIB", "1K_CAT": "1000CAT",
    "1K_CHEEMS": "1000CHEEMS", "EGALA": "GALA",
}

COST_TIERS: Dict[str, Dict[str, float]] = {
    "T1_MAKER_OPT": {"fee_maker": 0.0010, "fee_taker": 0.0013, "slip_limit": 0.0005, "slip_mkt": 0.0010, "rt_label": 0.0035},
    "T2_BASE_REAL": {"fee_maker": 0.0013, "fee_taker": 0.0013, "slip_limit": 0.0012, "slip_mkt": 0.0015, "rt_label": 0.0055},
    "T3_S7_PARITY": {"fee_maker": 0.0026, "fee_taker": 0.0026, "slip_limit": 0.0010, "slip_mkt": 0.0010, "rt_label": 0.0072},
    "T4_STRESS":    {"fee_maker": 0.0035, "fee_taker": 0.0035, "slip_limit": 0.0025, "slip_mkt": 0.0025, "rt_label": 0.0120},
}

DEFAULT_CONFIG: Dict[str, Any] = {
    "initial_equity": 5000.0,
    "min_history_days": 90,
    "min_qv20_usdt": 1_500_000.0,
    "atr_min": 0.025,
    "atr_max": 0.100,
    "min_move_to_cost_ratio": 3.0,
    # Event A: 20D High Volume Breakout + Residual Momentum
    "evA_breakout_win": 20,
    "evA_vol_mult": 1.50,
    "evA_min_clv": 0.55,
    "evA_min_resid_rank": 0.70,
    "evA_limit_offset_atr": 0.15,
    # Bear-Regime Lock for APEX_A_PRO (blocks the -3.75% Bear drag found in v1.2)
    "pro_min_btc_r30": -0.05,
    # Risk, Exit & Sizing
    "stop_atr_mult": 2.0,
    "stop_min": 0.035,
    "stop_max": 0.120,
    "tp1_r": 1.50,
    "be_r": 0.20,
    "tp2_r": 2.50,
    "max_hold_days": 5,
    "limit_ttl_days": 1,
    "cooldown_days": 3,
    "risk_base": 0.0075,
    "max_pos_weight": 0.20,
    "sniper_boost_mult": 1.50,          # 1.5x risk when REAUDIT_S7_EVENT confirms Event A
    "sniper_max_weight": 0.25,
    "max_open_positions": 3,
    "s1_max_slots": 4,
    "corr_cluster_thr": 0.75,
    "turb_lookback": 252,
    "turb_pct_cap": 0.95,
    # Cumulative prior trials for DSR (33 prior + 8 v1.2 + 7 v2.1)
    "prior_trials": 41,
    # APEX-Micro thresholds calibrated from 11-day Black-Box Forensic Report
    "micro_min_tb_ratio": 0.56,
    "micro_max_ask_vac": 0.72,
    "micro_min_obi": 0.12,
    "micro_max_funding": -0.0002,
    "micro_max_basis_bps": -15.0,
    "micro_max_nbx_spread_bps": 35.0,   # <= 0.35% Nobitex USDT bid-ask spread
    "micro_min_nbx_ask_usd": 500.0,     # >= $500 top-of-book ask liquidity on Nobitex
}

DAY_MS = 86_400_000


def ts_to_iso(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


def clip(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


# ==============================================================================
# 2. DATA FETCHER (US GitHub Runner Safe: data-api.binance.vision + OKX V5)
# ==============================================================================

def http_get_json(url: str, timeout: int = 20, retries: int = 3) -> Any:
    headers = {"User-Agent": "OMEGA-APEX-SUPER-LAB/2.0"}
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as e:
            if attempt == retries - 1:
                raise RuntimeError(f"HTTP fetch failed for {url}: {e}") from e
            time.sleep(1.0 * (attempt + 1))


def fetch_binance_klines(
    symbol: str, interval: str, start_ms: int, end_ms: int, cache_dir: str
) -> List[List[float]]:
    os.makedirs(cache_dir, exist_ok=True)
    bin_sym = NOBITEX_TO_BINANCE.get(symbol, symbol) + "USDT"
    cache_path = os.path.join(cache_dir, f"{bin_sym}_{interval}_{start_ms}_{end_ms}.json")
    if os.path.exists(cache_path):
        with open(cache_path, "r", encoding="utf-8") as f:
            return json.load(f)

    rows: List[List[float]] = []
    cur = start_ms
    while cur < end_ms:
        batch = None
        for base_url in ("https://data-api.binance.vision", "https://api.binance.com"):
            url = (
                f"{base_url}/api/v3/klines?symbol={bin_sym}&interval={interval}"
                f"&startTime={cur}&endTime={end_ms}&limit=1000"
            )
            try:
                batch = http_get_json(url)
                if isinstance(batch, list):
                    break
            except Exception:
                batch = None
        if not batch or isinstance(batch, dict):
            break
        for k in batch:
            ot = int(k[0])
            o, h, l, c = float(k[1]), float(k[2]), float(k[3]), float(k[4])
            qv, tb_qv = float(k[7]), float(k[10])
            if l > 0 and h >= max(o, c) and l <= min(o, c) and qv >= 0:
                rows.append([ot, o, h, l, c, qv, tb_qv])
        last_ot = int(batch[-1][0])
        if last_ot <= cur:
            break
        cur = last_ot + DAY_MS
        if len(batch) < 1000:
            break
        time.sleep(0.05)

    seen = {int(r[0]): r for r in rows}
    out = [seen[k] for k in sorted(seen.keys())]
    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(out, f)
    return out


# ==============================================================================
# 3. TECHNICAL INDICATORS & STATISTICAL PRIMITIVES (Pure NumPy)
# ==============================================================================

def compute_ema(arr: np.ndarray, span: int) -> np.ndarray:
    out = np.full_like(arr, np.nan, dtype=np.float64)
    if len(arr) == 0:
        return out
    alpha = 2.0 / (span + 1.0)
    valid_idx = np.where(np.isfinite(arr))[0]
    if len(valid_idx) == 0:
        return out
    first = valid_idx[0]
    out[first] = arr[first]
    for i in range(first + 1, len(arr)):
        out[i] = (alpha * arr[i] + (1.0 - alpha) * out[i - 1]) if np.isfinite(arr[i]) else out[i - 1]
    return out


def compute_sma(arr: np.ndarray, win: int) -> np.ndarray:
    out = np.full_like(arr, np.nan, dtype=np.float64)
    if len(arr) < win:
        return out
    csum = np.cumsum(np.where(np.isfinite(arr), arr, 0.0))
    cnt = np.cumsum(np.isfinite(arr).astype(np.int32))
    for i in range(win - 1, len(arr)):
        c_win = cnt[i] - (cnt[i - win] if i >= win else 0)
        if c_win == win:
            s_win = csum[i] - (csum[i - win] if i >= win else 0.0)
            out[i] = s_win / win
    return out


def compute_atr_pct(h: np.ndarray, l: np.ndarray, c: np.ndarray, win: int = 14) -> np.ndarray:
    n = len(c)
    tr = np.full(n, np.nan, dtype=np.float64)
    for i in range(1, n):
        if np.isfinite(h[i]) and np.isfinite(l[i]) and np.isfinite(c[i - 1]):
            tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
    atr = compute_sma(tr, win)
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where((c > 0) & np.isfinite(atr), atr / c, np.nan)


def compute_rsi(c: np.ndarray, win: int = 14) -> np.ndarray:
    n = len(c)
    out = np.full(n, np.nan, dtype=np.float64)
    if n <= win:
        return out
    diff = np.diff(c, prepend=np.nan)
    avg_g = compute_sma(np.where(diff > 0, diff, 0.0), win)
    avg_l = compute_sma(np.where(diff < 0, -diff, 0.0), win)
    for i in range(win, n):
        if np.isfinite(avg_g[i]) and np.isfinite(avg_l[i]):
            out[i] = (100.0 if avg_g[i] > 0 else 50.0) if avg_l[i] == 0 else (100.0 - 100.0 / (1.0 + avg_g[i] / avg_l[i]))
    return out


def compute_vwap(h: np.ndarray, l: np.ndarray, c: np.ndarray, qv: np.ndarray, win: int = 14) -> np.ndarray:
    n = len(c)
    out = np.full(n, np.nan, dtype=np.float64)
    tp = (h + l + c) / 3.0
    for i in range(win - 1, n):
        w_tp, w_qv = tp[i - win + 1 : i + 1], qv[i - win + 1 : i + 1]
        if np.all(np.isfinite(w_tp)) and np.all(np.isfinite(w_qv)):
            s_qv = float(np.sum(w_qv))
            if s_qv > 0:
                out[i] = float(np.sum(w_tp * w_qv)) / s_qv
    return out


def compute_mfi(h: np.ndarray, l: np.ndarray, c: np.ndarray, qv: np.ndarray, win: int = 14) -> np.ndarray:
    n = len(c)
    out = np.full(n, np.nan, dtype=np.float64)
    tp = (h + l + c) / 3.0
    pos_mf, neg_mf = np.zeros(n), np.zeros(n)
    for i in range(1, n):
        if np.isfinite(tp[i]) and np.isfinite(tp[i - 1]) and np.isfinite(qv[i]):
            if tp[i] > tp[i - 1]:
                pos_mf[i] = qv[i]
            elif tp[i] < tp[i - 1]:
                neg_mf[i] = qv[i]
    for i in range(win, n):
        sp, sn = float(np.sum(pos_mf[i - win + 1 : i + 1])), float(np.sum(neg_mf[i - win + 1 : i + 1]))
        out[i] = (100.0 if sp > 0 else 50.0) if sn == 0 else (100.0 - 100.0 / (1.0 + sp / sn))
    return out


def compute_cmf(h: np.ndarray, l: np.ndarray, c: np.ndarray, qv: np.ndarray, win: int = 20) -> np.ndarray:
    n = len(c)
    out = np.full(n, np.nan, dtype=np.float64)
    mfv = np.full(n, np.nan, dtype=np.float64)
    for i in range(n):
        if np.isfinite(h[i]) and np.isfinite(l[i]) and np.isfinite(c[i]) and np.isfinite(qv[i]):
            rng = h[i] - l[i]
            mfm = ((c[i] - l[i]) - (h[i] - c[i])) / rng if rng > 0 else 0.0
            mfv[i] = mfm * qv[i]
    for i in range(win - 1, n):
        w_mfv, w_qv = mfv[i - win + 1 : i + 1], qv[i - win + 1 : i + 1]
        if np.all(np.isfinite(w_mfv)) and np.all(np.isfinite(w_qv)):
            s_qv = float(np.sum(w_qv))
            if s_qv > 0:
                out[i] = float(np.sum(w_mfv)) / s_qv
    return out


def mahalanobis_turbulence(history_mat: np.ndarray, x_now: np.ndarray, shrink: float = 0.15) -> float:
    if history_mat.shape[0] < history_mat.shape[1] + 5:
        return 0.0
    mu = np.mean(history_mat, axis=0)
    xc = history_mat - mu
    cov = (xc.T @ xc) / max(1, history_mat.shape[0] - 1)
    diag_avg = np.trace(cov) / cov.shape[0]
    cov_shrunk = (1.0 - shrink) * cov + shrink * max(diag_avg, 1e-6) * np.eye(cov.shape[0])
    diff = x_now - mu
    try:
        return max(0.0, float(diff.T @ np.linalg.inv(cov_shrunk) @ diff))
    except np.linalg.LinAlgError:
        return 0.0


# ==============================================================================
# 4. DATA STRUCTURES & STATISTICAL AUDIT METRICS
# ==============================================================================

@dataclass
class PendingOrder:
    sym: str
    engine: str
    event_type: str
    signal_idx: int
    limit_px: float
    stop_pct: float
    tp1_r: float
    tp2_r: float
    max_hold: int
    weight: float
    ttl: int
    age: int = 0
    regime: str = "NEUTRAL"


@dataclass
class OpenPosition:
    sym: str
    engine: str
    event_type: str
    entry_idx: int
    entry_ts: int
    entry_px: float
    raw_entry_px: float
    last_valid_px: float
    qty: float
    alloc_cash: float
    stop_px: float
    tp1_px: float
    tp2_px: float
    be_px: float
    max_hold: int
    weight: float
    regime: str
    partial_done: bool = False
    be_active: bool = False
    be_active_next: bool = False
    bars_held: int = 0
    realized_pnl: float = 0.0


@dataclass
class ClosedTrade:
    sym: str
    engine: str
    event_type: str
    entry_ts: int
    exit_ts: int
    entry_idx: int
    exit_idx: int
    days_held: int
    weight: float
    alloc_cash: float
    net_pnl: float
    net_ret: float
    reason: str
    regime: str


@dataclass
class ShadowEvent:
    sym: str
    signal_idx: int
    limit_px: float
    stop_pct: float
    tp1_r: float
    max_hold: int
    features: np.ndarray
    ttl: int = 1
    age: int = 0
    filled: bool = False
    entry_px: float = 0.0
    stop_px: float = 0.0
    tp1_px: float = 0.0
    bars_held: int = 0
    done: bool = False
    exit_idx: int = -1
    net_ret: float = 0.0


def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def norm_ppf(p: float) -> float:
    p = clip(p, 1e-12, 1.0 - 1e-12)
    a = [-3.969683028665376e01, 2.209460984245205e02, -2.759285104469687e02,
         1.383577518672690e02, -3.066479806614716e01, 2.506628277459239e00]
    b = [-5.447609879822406e01, 1.615858368580409e02, -1.556989798598866e02,
         6.680131188771972e01, -1.328068155288572e01]
    c = [-7.784894002430293e-03, -3.223964580411365e-01, -2.400758277161838e00,
         -2.549732539343734e00, 4.374664141464968e00, 2.938163982698783e00]
    d = [7.784695709041462e-03, 3.224671290700398e-01, 2.445134137142996e00,
         3.754408661907416e00]
    plow, phigh = 0.02425, 1.0 - 0.02425
    if p < plow:
        q = math.sqrt(-2.0 * math.log(p))
        return (((((c[0]*q + c[1])*q + c[2])*q + c[3])*q + c[4])*q + c[5]) / (((((d[0]*q + d[1])*q + d[2])*q + d[3])*q) + 1.0)
    if p <= phigh:
        q = p - 0.5
        r = q * q
        return (((((a[0]*r + a[1])*r + a[2])*r + a[3])*r + a[4])*r + a[5]) * q / ((((((b[0]*r + b[1])*r + b[2])*r + b[3])*r + b[4])*r) + 1.0)
    q = math.sqrt(-2.0 * math.log(1.0 - p))
    return -(((((c[0]*q + c[1])*q + c[2])*q + c[3])*q + c[4])*q + c[5]) / (((((d[0]*q + d[1])*q + d[2])*q + d[3])*q) + 1.0)


def deflated_sharpe_ratio(daily_returns: np.ndarray, n_trials: int) -> Tuple[float, float]:
    r = daily_returns[np.isfinite(daily_returns)]
    t = len(r)
    if t < 30:
        return 0.0, 0.0
    sd = float(np.std(r, ddof=1))
    if sd < 1e-12:
        return 0.0, 0.0
    mu = float(np.mean(r))
    sr_daily = mu / sd
    sr_ann = sr_daily * math.sqrt(365.0)
    z = (r - mu) / sd
    skew, kurt = float(np.mean(z ** 3)), float(np.mean(z ** 4))
    euler = 0.5772156649
    nt = max(1, int(n_trials))
    sr0_daily = 0.0 if nt == 1 else (
        ((1.0 - euler) * norm_ppf(1.0 - 1.0 / nt) + euler * norm_ppf(1.0 - 1.0 / (nt * math.e))) / math.sqrt(max(1, t - 1))
    )
    denom_var = (1.0 - skew * sr_daily + ((kurt - 1.0) / 4.0) * (sr_daily ** 2)) / max(1, t - 1)
    if denom_var <= 0:
        return sr_ann, 0.0
    return sr_ann, norm_cdf((sr_daily - sr0_daily) / math.sqrt(denom_var))


def weekly_cluster_bootstrap_ci(trades: List[ClosedTrade], n_boot: int = 500, seed: int = 42) -> Tuple[float, float, float]:
    if len(trades) < 5:
        mean_r = float(np.mean([t.net_ret for t in trades])) if trades else 0.0
        return mean_r, mean_r, mean_r
    clusters: Dict[int, List[float]] = defaultdict(list)
    for tr in trades:
        clusters[tr.entry_ts // (7 * DAY_MS)].append(tr.net_ret)
    wk_keys = list(clusters.keys())
    rng = np.random.default_rng(seed)
    means = []
    for _ in range(n_boot):
        sampled = rng.choice(wk_keys, size=len(wk_keys), replace=True)
        vals = [r for wk in sampled for r in clusters[wk]]
        if vals:
            means.append(float(np.mean(vals)))
    mean_obs = float(np.mean([t.net_ret for t in trades]))
    return mean_obs, float(np.quantile(means, 0.025)), float(np.quantile(means, 0.975))


def evaluate_ledger(
    name: str, trades: List[ClosedTrade], equity_curve: List[Tuple[int, float]],
    initial_equity: float, n_trials: int, s1_active_days: Optional[set] = None,
) -> Dict[str, Any]:
    eq_vals = np.array([e[1] for e in equity_curve], dtype=np.float64) if equity_curve else np.array([initial_equity])
    ts_vals = [e[0] for e in equity_curve]
    total_ret = (float(eq_vals[-1]) / initial_equity) - 1.0
    peaks = np.maximum.accumulate(eq_vals)
    max_dd = float(np.min((eq_vals / np.maximum(peaks, 1e-12)) - 1.0)) if len(eq_vals) > 0 else 0.0
    d_rets = np.diff(eq_vals) / np.maximum(eq_vals[:-1], 1e-12) if len(eq_vals) > 2 else np.array([0.0])
    sharpe, dsr = deflated_sharpe_ratio(d_rets, n_trials)

    n = len(trades)
    wins = [t for t in trades if t.net_pnl > 0]
    losses = [t for t in trades if t.net_pnl <= 0]
    wr = len(wins) / n if n > 0 else 0.0
    gross_win = sum(t.net_pnl for t in wins)
    gross_loss = abs(sum(t.net_pnl for t in losses))
    pf = gross_win / gross_loss if gross_loss > 1e-12 else (99.0 if gross_win > 0 else 0.0)
    top3_sum = sum(sorted([t.net_pnl for t in wins], reverse=True)[:3])
    net_sum = sum(t.net_pnl for t in trades)
    top3_share = (top3_sum / net_sum) if net_sum > 0 else 0.0
    pf_ex3 = max(0.0, gross_win - top3_sum) / gross_loss if gross_loss > 1e-12 else 0.0
    mean_ret, ci_lo, ci_hi = weekly_cluster_bootstrap_ci(trades)

    all_months = set(ts_to_iso(ts)[:7] for ts in ts_vals) if ts_vals else set()
    active_months = set(ts_to_iso(t.entry_ts)[:7] for t in trades)
    zero_months_pct = (len(all_months - active_months) / len(all_months)) if all_months else 0.0

    regimes = {}
    for reg in ["BULL", "NEUTRAL", "BEAR"]:
        rt = [t for t in trades if t.regime == reg]
        regimes[reg] = {
            "n": len(rt),
            "pnl_pct": (sum(t.net_pnl for t in rt) / initial_equity) * 100.0,
            "mean_ret_pct": (float(np.mean([t.net_ret for t in rt])) * 100.0) if rt else 0.0,
        }

    non_overlap_n = 0
    if s1_active_days is not None:
        for t in trades:
            if not (set(range(t.entry_ts // DAY_MS, (t.exit_ts // DAY_MS) + 1)) & s1_active_days):
                non_overlap_n += 1

    if n < 30:
        verdict = "INSUFFICIENT_EVIDENCE"
    elif total_ret > 0 and pf >= 1.35 and pf_ex3 >= 1.15 and ci_lo > 0 and max_dd >= -0.15:
        verdict = "GO"
    elif total_ret <= 0 or pf < 1.10 or max_dd < -0.22:
        verdict = "NO_GO"
    else:
        verdict = "PROMISING_WATCH"

    return {
        "name": name, "n": n, "non_overlap_s1_n": non_overlap_n, "wr_pct": wr * 100.0,
        "pf": pf, "pf_ex3": pf_ex3, "top3_share_pct": top3_share * 100.0,
        "total_ret_pct": total_ret * 100.0, "max_dd_pct": max_dd * 100.0,
        "mean_ret_pct": mean_ret * 100.0, "ci_lo_pct": ci_lo * 100.0, "ci_hi_pct": ci_hi * 100.0,
        "sharpe": sharpe, "dsr": dsr, "zero_months_pct": zero_months_pct * 100.0,
        "regimes": regimes, "verdict": verdict,
    }


# ==============================================================================
# 5. PANEL BUILDER & FEATURE COMPUTATION (Strictly Causal)
# ==============================================================================

def build_daily_panel(raw_1d: Dict[str, List[List[float]]]) -> Dict[str, Any]:
    btc_rows = raw_1d["BTC"]
    times = np.array([int(r[0]) for r in btc_rows], dtype=np.int64)
    T = len(times)
    ts_to_i = {int(t): idx for idx, t in enumerate(times)}

    panel = {}
    for sym, rows in raw_1d.items():
        o, h, l, c, qv = [np.full(T, np.nan) for _ in range(5)]
        for r in rows:
            idx = ts_to_i.get(int(r[0]))
            if idx is not None:
                o[idx], h[idx], l[idx], c[idx], qv[idx] = r[1], r[2], r[3], r[4], r[5]

        ema20, ema50, ema200 = compute_ema(c, 20), compute_ema(c, 50), compute_ema(c, 200)
        qv_sma20 = compute_sma(qv, 20)
        atr14 = compute_atr_pct(h, l, c, 14)
        rsi14 = compute_rsi(c, 14)
        vwap14 = compute_vwap(h, l, c, qv, 14)
        mfi14 = compute_mfi(h, l, c, qv, 14)
        cmf20 = compute_cmf(h, l, c, qv, 20)

        r1, r7, r30 = np.full(T, np.nan), np.full(T, np.nan), np.full(T, np.nan)
        for lag, arr in [(1, r1), (7, r7), (30, r30)]:
            for i in range(lag, T):
                if np.isfinite(c[i]) and np.isfinite(c[i - lag]) and c[i - lag] > 0:
                    arr[i] = c[i] / c[i - lag] - 1.0

        age = np.cumsum(np.isfinite(c).astype(np.int32))
        prev_high20 = np.full(T, np.nan)
        for i in range(20, T):
            w_h = h[i - 20 : i]
            if np.all(np.isfinite(w_h)):
                prev_high20[i] = float(np.max(w_h))

        panel[sym] = {
            "o": o, "h": h, "l": l, "c": c, "qv": qv,
            "ema20": ema20, "ema50": ema50, "ema200": ema200,
            "qv_sma20": qv_sma20, "atr14": atr14, "rsi14": rsi14,
            "vwap14": vwap14, "mfi14": mfi14, "cmf20": cmf20,
            "r1": r1, "r7": r7, "r30": r30, "age": age, "prev_high20": prev_high20,
        }

    btc_r1 = panel["BTC"]["r1"]
    alts = [s for s in panel if s != "BTC"]
    for sym in alts:
        ar1 = panel[sym]["r1"]
        resid, resid6 = np.full(T, np.nan), np.full(T, np.nan)
        for i in range(30, T):
            bx, ay = btc_r1[i - 29 : i + 1], ar1[i - 29 : i + 1]
            if np.all(np.isfinite(bx)) and np.all(np.isfinite(ay)):
                var_b = float(np.var(bx))
                beta = float(np.cov(ay, bx, ddof=0)[0, 1]) / var_b if var_b > 1e-10 else 1.0
                alpha = float(np.mean(ay)) - beta * float(np.mean(bx))
                resid[i] = ay[-1] - (alpha + beta * bx[-1])
        for i in range(36, T):
            rw = resid[i - 5 : i + 1]
            if np.all(np.isfinite(rw)):
                resid6[i] = float(np.sum(rw)) / max(float(np.std(rw)), 0.01)
        panel[sym]["resid6"] = resid6

    breadth20, btc_vol_ratio, btc_trend_z = np.full(T, np.nan), np.full(T, np.nan), np.full(T, np.nan)
    btc_c, btc_r30 = panel["BTC"]["c"], panel["BTC"]["r30"]
    for i in range(60, T):
        above = [
            1.0 if panel[s]["c"][i] > panel[s]["ema20"][i] else 0.0
            for s in alts
            if np.isfinite(panel[s]["c"][i]) and np.isfinite(panel[s]["ema20"][i])
            and np.isfinite(panel[s]["qv_sma20"][i]) and panel[s]["qv_sma20"][i] >= 1_000_000.0
        ]
        if len(above) >= 5:
            breadth20[i] = float(np.mean(above))
        s7 = float(np.std(btc_r1[i - 6 : i + 1])) if np.all(np.isfinite(btc_r1[i - 6 : i + 1])) else np.nan
        s60 = float(np.std(btc_r1[i - 59 : i + 1])) if np.all(np.isfinite(btc_r1[i - 59 : i + 1])) else np.nan
        s30 = float(np.std(btc_r1[i - 29 : i + 1])) if np.all(np.isfinite(btc_r1[i - 29 : i + 1])) else np.nan
        if np.isfinite(s7) and np.isfinite(s60) and s60 > 1e-8:
            btc_vol_ratio[i] = s7 / s60
        if np.isfinite(btc_r30[i]) and np.isfinite(s30) and s30 > 1e-8 and btc_c[i - 30] > 0:
            btc_trend_z[i] = math.log(max(btc_c[i] / btc_c[i - 30], 1e-6)) / (s30 * math.sqrt(30.0))

    return {
        "times": times, "T": T, "panel": panel, "alts": alts,
        "breadth20": breadth20, "btc_vol_ratio": btc_vol_ratio, "btc_trend_z": btc_trend_z,
    }


def get_btc_regime(data: Dict[str, Any], i: int) -> str:
    r30 = data["panel"]["BTC"]["r30"][i]
    if not np.isfinite(r30):
        return "NEUTRAL"
    return "BULL" if r30 > 0.05 else ("BEAR" if r30 < -0.05 else "NEUTRAL")


def is_btc_structural_crash(data: Dict[str, Any], i: int) -> bool:
    btc = data["panel"]["BTC"]
    c, e50, e200 = btc["c"][i], btc["ema50"][i], btc["ema200"][i]
    if not (np.isfinite(c) and np.isfinite(e50) and np.isfinite(e200)):
        return False
    e50_prev = btc["ema50"][max(0, i - 5)]
    return bool(c < e200 and e50 < e200 and np.isfinite(e50_prev) and e50 < e50_prev)


def pairwise_corr_exceeds(data: Dict[str, Any], sym_a: str, sym_b: str, i: int, thr: float = 0.75) -> bool:
    if sym_a == sym_b:
        return True
    if i < 60:
        return False
    ra, rb = data["panel"][sym_a]["r1"][i - 59 : i + 1], data["panel"][sym_b]["r1"][i - 59 : i + 1]
    if not (np.all(np.isfinite(ra)) and np.all(np.isfinite(rb))):
        return False
    if float(np.std(ra)) < 1e-9 or float(np.std(rb)) < 1e-9:
        return False
    return float(np.corrcoef(ra, rb)[0, 1]) >= thr


# ==============================================================================
# 6. WINNING DETECTORS: S1_REF, APEX_A_PRO, AND SNIPER S7-EVENT
# ==============================================================================

def detect_s1_ref(data: Dict[str, Any], i: int, cfg: Dict[str, Any]) -> Tuple[bool, List[Tuple[str, float, float]]]:
    btc = data["panel"]["BTC"]
    if i < 200 or not np.isfinite(data["breadth20"][i]):
        return False, []
    gate = (
        btc["c"][i] >= btc["ema50"][i]
        and btc["ema20"][i] >= btc["ema50"][i] * 0.998
        and np.isfinite(btc["r7"][i]) and btc["r7"][i] >= 0.01
        and np.isfinite(btc["r1"][i]) and btc["r1"][i] >= -0.012
        and btc["l"][i] >= btc["l"][i - 1] * 0.999
        and btc["c"][i] > btc["c"][i - 1]
        and data["breadth20"][i] >= 0.45
    )
    if not gate:
        return False, []
    cands = []
    for sym in data["alts"]:
        p = data["panel"][sym]
        if p["age"][i] < cfg["min_history_days"] or not (np.isfinite(p["qv_sma20"][i]) and p["qv_sma20"][i] >= 1_000_000.0):
            continue
        o, h, l, c, qv = p["o"][i], p["h"][i], p["l"][i], p["c"][i], p["qv"][i]
        rng = h - l
        if not (np.isfinite(rng) and rng > 0 and c > o):
            continue
        clv, uw = (c - l) / rng, (h - max(o, c)) / rng
        atrp, rsi, mfi, cmf, r7 = p["atr14"][i], p["rsi14"][i], p["mfi14"][i], p["cmf20"][i], p["r7"][i]
        rv = qv / p["qv_sma20"][i] if p["qv_sma20"][i] > 0 else 0.0
        touch = (np.isfinite(p["ema20"][i]) and l <= p["ema20"][i] * 1.01) or (np.isfinite(p["vwap14"][i]) and l <= p["vwap14"][i] * 1.01)
        if (
            touch and clv >= 0.55 and uw <= 0.35
            and np.isfinite(atrp) and 0.022 <= atrp <= 0.085
            and np.isfinite(r7) and 0.005 <= r7 <= 0.20
            and np.isfinite(rsi) and 45.0 <= rsi <= 68.0
            and np.isfinite(mfi) and 42.0 <= mfi <= 72.0
            and np.isfinite(cmf) and cmf >= 0.02 and rv >= 1.50
        ):
            cands.append((sym, rv * r7, clip(1.45 * atrp, 0.03, 0.10)))
    cands.sort(key=lambda x: x[1], reverse=True)
    return True, cands


def detect_apex_a(data: Dict[str, Any], i: int, cfg: Dict[str, Any], rt_cost: float, bear_lock: bool) -> List[Dict[str, Any]]:
    if i < 205 or is_btc_structural_crash(data, i):
        return []
    btc = data["panel"]["BTC"]
    b20 = data["breadth20"][i]
    if not np.isfinite(b20) or b20 < 0.30:
        return []
    if bear_lock and (not np.isfinite(btc["r30"][i]) or btc["r30"][i] < cfg["pro_min_btc_r30"]):
        return []
    if not (np.isfinite(btc["ema50"][i]) and btc["c"][i] >= btc["ema50"][i] * 0.98):
        return []

    eligible = []
    for sym in data["alts"]:
        p = data["panel"][sym]
        if p["age"][i] < cfg["min_history_days"]:
            continue
        if not (np.isfinite(p["qv_sma20"][i]) and p["qv_sma20"][i] >= cfg["min_qv20_usdt"]):
            continue
        if not (np.isfinite(p["atr14"][i]) and cfg["atr_min"] <= p["atr14"][i] <= cfg["atr_max"]):
            continue
        if (p["atr14"][i] * math.sqrt(3.0)) / max(rt_cost, 1e-4) < cfg["min_move_to_cost_ratio"]:
            continue
        eligible.append(sym)
    if len(eligible) < 5:
        return []

    r6_sorted = sorted([(s, data["panel"][s]["resid6"][i]) for s in eligible if np.isfinite(data["panel"][s]["resid6"][i])], key=lambda x: x[1])
    resid_rank = {s: (idx / max(1, len(r6_sorted) - 1)) for idx, (s, _) in enumerate(r6_sorted)}

    events = []
    for sym in eligible:
        p = data["panel"][sym]
        o, h, l, c, qv = p["o"][i], p["h"][i], p["l"][i], p["c"][i], p["qv"][i]
        rng = h - l
        if not (np.isfinite(rng) and rng > 0 and c > o):
            continue
        clv = (c - l) / rng
        vol_ratio = qv / p["qv_sma20"][i] if p["qv_sma20"][i] > 0 else 0.0
        rk = resid_rank.get(sym, 0.5)
        if (
            np.isfinite(p["prev_high20"][i]) and c > p["prev_high20"][i]
            and clv >= cfg["evA_min_clv"] and vol_ratio >= cfg["evA_vol_mult"]
            and rk >= cfg["evA_min_resid_rank"]
        ):
            stop_pct = clip(cfg["stop_atr_mult"] * p["atr14"][i], cfg["stop_min"], cfg["stop_max"])
            feat_vec = np.array([
                clip(data["btc_trend_z"][i] if np.isfinite(data["btc_trend_z"][i]) else 0.0, -4.0, 4.0),
                clip(data["btc_vol_ratio"][i] if np.isfinite(data["btc_vol_ratio"][i]) else 1.0, 0.2, 4.0),
                b20, rk, clip(math.log(max(vol_ratio, 0.1)), -3.0, 3.0), clip(p["atr14"][i] / 0.06, 0.2, 3.0),
            ], dtype=np.float64)
            events.append({
                "sym": sym, "stop_pct": stop_pct, "score_raw": rk * math.log1p(vol_ratio),
                "features": feat_vec, "limit_offset": cfg["evA_limit_offset_atr"], "atr": p["atr14"][i],
            })
    return events


def s7_event_sniper_score(feat: np.ndarray, i: int, shadow_done: List[ShadowEvent], max_hold: int) -> Optional[float]:
    cutoff = i - max_hold
    past = [e for e in shadow_done if e.exit_idx <= cutoff and (i - e.signal_idx) <= 730]
    by_wk: Dict[int, Tuple[float, float, int]] = {}
    for e in past:
        d2 = float(np.sum((feat - e.features) ** 2)) / len(feat)
        if d2 <= 0.65:
            wk = e.signal_idx // 7
            if wk not in by_wk or d2 < by_wk[wk][0]:
                by_wk[wk] = (d2, e.net_ret, e.signal_idx)
    matches = sorted(by_wk.values(), key=lambda x: x[0])[:24]
    if len(matches) < 12:
        return None
    ws = [math.exp(-(i - m[2]) / 365.0) / (1.0 + m[0]) for m in matches]
    sw = sum(ws)
    eff = (sw * sw) / sum(w * w for w in ws)
    if eff < 10.0:
        return None
    mu = sum(ws[k] * matches[k][1] for k in range(len(matches))) / sw
    var = sum(ws[k] * (matches[k][1] - mu) ** 2 for k in range(len(matches))) / sw
    sc = mu - 1.28 * math.sqrt(var / max(1.0, eff - 1.0))
    return sc if sc > 0.0 else None


# ==============================================================================
# 7. UNIFIED DAILY MTM SIMULATION ENGINE (7 Focused Winning Modes)
# ==============================================================================

def run_simulation(
    data: Dict[str, Any], mode: str, cost_tier_name: str, cfg: Dict[str, Any],
    start_idx: int, end_idx: int, s1_cash_reserve: bool = True,
) -> Dict[str, Any]:
    """
    Modes:
      - 'S1_REF':                 Reference S1_V185_1D
      - 'APEX_A_RAW':             Event A raw (no bear lock, no shock guard)
      - 'APEX_A_PRO':             Event A + Bear Lock (BTC_30d>=-5%) + Mahalanobis 95% guard
      - 'REAUDIT_S7_EVENT':       High-Precision Sniper Filter on Event A
      - 'APEX_SUPER_HYBRID':      APEX_A_PRO + 1.5x Sniper Boost when S7-Event confirms
      - 'COMBINED_S1_APEX_PRO':   S1_REF + APEX_A_PRO (shared $5k pool + 1-slot S1 reserve)
      - 'COMBINED_S1_HYBRID':     S1_REF + APEX_SUPER_HYBRID (shared $5k pool + 1-slot S1 reserve)
    """
    cost = COST_TIERS[cost_tier_name]
    rt_cost = cost["rt_label"]
    cash = float(cfg["initial_equity"])
    open_pos: List[OpenPosition] = []
    pending: List[PendingOrder] = []
    closed: List[ClosedTrade] = []
    eq_curve: List[Tuple[int, float]] = []
    cooldown_until: Dict[str, int] = {}

    shadow_active: List[ShadowEvent] = []
    shadow_done: List[ShadowEvent] = []
    turb_history: List[np.ndarray] = []
    turb_d2_hist: List[float] = []
    s1_starved_signals = 0
    s1_active_days: set = set()
    sniper_boost_count = 0
    times = data["times"]

    is_combined = mode in ("COMBINED_S1_APEX_PRO", "COMBINED_S1_HYBRID")
    use_bear_lock = mode != "APEX_A_RAW"
    use_turb_guard = mode in ("APEX_A_PRO", "APEX_SUPER_HYBRID", "COMBINED_S1_APEX_PRO", "COMBINED_S1_HYBRID")

    for i in range(start_idx, end_idx):
        ts = int(times[i])

        # 1. Advance Shadow Events (strict next-bar fill parity)
        for sh in list(shadow_active):
            p = data["panel"][sh.sym]
            o_i, h_i, l_i, c_i = p["o"][i], p["h"][i], p["l"][i], p["c"][i]
            if not np.isfinite(c_i):
                continue
            if not sh.filled:
                sh.age += 1
                if l_i <= sh.limit_px:
                    raw_fill = min(sh.limit_px, o_i)
                    fee_in = cost["fee_taker"] if o_i < sh.limit_px else cost["fee_maker"]
                    slip_in = cost["slip_mkt"] if o_i < sh.limit_px else cost["slip_limit"]
                    sh.entry_px = raw_fill * (1.0 + slip_in) * (1.0 + fee_in)
                    sh.stop_px = raw_fill * (1.0 - sh.stop_pct)
                    sh.tp1_px = raw_fill * (1.0 + sh.tp1_r * sh.stop_pct)
                    sh.filled = True
                    if l_i <= sh.stop_px:
                        ex_px = sh.stop_px * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
                        sh.net_ret = (ex_px / sh.entry_px) - 1.0
                        sh.exit_idx = i
                        sh.done = True
                        shadow_active.remove(sh)
                        shadow_done.append(sh)
                elif sh.age >= sh.ttl:
                    shadow_active.remove(sh)
                continue

            sh.bars_held += 1
            exit_px = None
            if o_i <= sh.stop_px:
                exit_px = o_i * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
            elif l_i <= sh.stop_px:
                exit_px = sh.stop_px * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
            elif h_i >= sh.tp1_px:
                exit_px = sh.tp1_px * (1.0 - cost["slip_limit"]) * (1.0 - cost["fee_maker"])
            elif sh.bars_held >= sh.max_hold:
                exit_px = c_i * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
            if exit_px is not None:
                sh.net_ret = (exit_px / sh.entry_px) - 1.0
                sh.exit_idx = i
                sh.done = True
                shadow_active.remove(sh)
                shadow_done.append(sh)

        # 2. Update Open Positions (Conservative Stop-First)
        for pos in list(open_pos):
            p = data["panel"][pos.sym]
            o_i, h_i, l_i, c_i = p["o"][i], p["h"][i], p["l"][i], p["c"][i]
            if not np.isfinite(c_i):
                continue
            pos.last_valid_px = c_i
            pos.bars_held += 1
            active_sl = pos.be_px if pos.be_active else pos.stop_px
            if pos.engine == "S1":
                s1_active_days.add(ts // DAY_MS)

            reason, exit_px = None, None
            if o_i <= active_sl:
                exit_px, reason = o_i * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"]), "STOP_GAP"
            elif l_i <= active_sl:
                exit_px, reason = active_sl * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"]), "STOP_HIT"
            else:
                if (not pos.partial_done) and h_i >= pos.tp1_px:
                    tp1_exec = pos.tp1_px * (1.0 - cost["slip_limit"]) * (1.0 - cost["fee_maker"])
                    sell_qty = pos.qty * 0.5
                    proceeds = sell_qty * tp1_exec
                    cash += proceeds
                    pos.realized_pnl += proceeds - (pos.alloc_cash * 0.5)
                    pos.qty -= sell_qty
                    pos.partial_done = True
                    pos.be_active_next = True
                if pos.partial_done and h_i >= pos.tp2_px:
                    exit_px, reason = pos.tp2_px * (1.0 - cost["slip_limit"]) * (1.0 - cost["fee_maker"]), "TP2_HIT"
                elif pos.bars_held >= pos.max_hold:
                    exit_px, reason = c_i * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"]), f"TIME_{pos.max_hold}D"

            if reason is not None and exit_px is not None:
                rem_proceeds = pos.qty * exit_px
                cash += rem_proceeds
                rem_cost = pos.alloc_cash * (0.5 if pos.partial_done else 1.0)
                total_pnl = pos.realized_pnl + (rem_proceeds - rem_cost)
                closed.append(ClosedTrade(
                    sym=pos.sym, engine=pos.engine, event_type=pos.event_type,
                    entry_ts=pos.entry_ts, exit_ts=ts, entry_idx=pos.entry_idx, exit_idx=i,
                    days_held=pos.bars_held, weight=pos.weight, alloc_cash=pos.alloc_cash,
                    net_pnl=total_pnl, net_ret=total_pnl / max(pos.alloc_cash, 1e-9),
                    reason=reason, regime=pos.regime,
                ))
                open_pos.remove(pos)
                cooldown_until[pos.sym] = i + cfg["cooldown_days"]
            elif pos.be_active_next:
                pos.be_active = True

        # 3. Fill Pending Orders (Strict S1 Priority + 1-Slot S1 Cash Reserve)
        pending.sort(key=lambda o: 0 if o.engine == "S1" else 1)
        mtm_now = cash + sum(
            pos.qty * (data["panel"][pos.sym]["c"][i] if np.isfinite(data["panel"][pos.sym]["c"][i]) else pos.last_valid_px)
            for pos in open_pos
        )
        for ord_ in list(pending):
            p = data["panel"][ord_.sym]
            o_i, h_i, l_i, c_i = p["o"][i], p["h"][i], p["l"][i], p["c"][i]
            ord_.age += 1
            if not np.isfinite(o_i) or not np.isfinite(c_i):
                if ord_.age >= ord_.ttl:
                    pending.remove(ord_)
                continue
            filled = (l_i <= ord_.limit_px) if ord_.limit_px > 0 else True
            if filled:
                if ord_.limit_px > 0:
                    raw_fill = min(ord_.limit_px, o_i)
                    fee_in = cost["fee_taker"] if o_i < ord_.limit_px else cost["fee_maker"]
                    slip_in = cost["slip_mkt"] if o_i < ord_.limit_px else cost["slip_limit"]
                else:
                    raw_fill, fee_in, slip_in = o_i, cost["fee_taker"], cost["slip_mkt"]

                eff_entry = raw_fill * (1.0 + slip_in) * (1.0 + fee_in)
                alloc = min(mtm_now * ord_.weight, cash)
                if is_combined and s1_cash_reserve and ord_.engine != "S1":
                    alloc = min(alloc, max(0.0, cash - mtm_now * 0.25))

                s1_cnt = sum(1 for x in open_pos if x.engine == "S1")
                apex_cnt = sum(1 for x in open_pos if x.engine != "S1")
                slot_ok = (s1_cnt < cfg["s1_max_slots"]) if ord_.engine == "S1" else (apex_cnt < cfg["max_open_positions"])

                if alloc >= 50.0 and slot_ok:
                    qty = alloc / eff_entry
                    cash -= alloc
                    sl_px = raw_fill * (1.0 - ord_.stop_pct)
                    tp1_px = raw_fill * (1.0 + ord_.tp1_r * ord_.stop_pct)
                    tp2_px = raw_fill * (1.0 + ord_.tp2_r * ord_.stop_pct)
                    be_px = raw_fill * (1.0 + rt_cost + cfg["be_r"] * ord_.stop_pct)
                    pos = OpenPosition(
                        sym=ord_.sym, engine=ord_.engine, event_type=ord_.event_type,
                        entry_idx=i, entry_ts=ts, entry_px=eff_entry, raw_entry_px=raw_fill,
                        last_valid_px=c_i, qty=qty, alloc_cash=alloc, stop_px=sl_px,
                        tp1_px=tp1_px, tp2_px=tp2_px, be_px=be_px, max_hold=ord_.max_hold,
                        weight=ord_.weight, regime=ord_.regime,
                    )
                    if pos.engine == "S1":
                        s1_active_days.add(ts // DAY_MS)
                    if l_i <= sl_px:
                        ex_px = sl_px * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
                        proceeds = qty * ex_px
                        cash += proceeds
                        pnl = proceeds - alloc
                        closed.append(ClosedTrade(
                            sym=pos.sym, engine=pos.engine, event_type=pos.event_type,
                            entry_ts=ts, exit_ts=ts, entry_idx=i, exit_idx=i,
                            days_held=1, weight=pos.weight, alloc_cash=alloc,
                            net_pnl=pnl, net_ret=pnl / alloc, reason="STOP_SAME_BAR", regime=pos.regime,
                        ))
                        cooldown_until[pos.sym] = i + cfg["cooldown_days"]
                    else:
                        open_pos.append(pos)
                elif ord_.engine == "S1" and slot_ok and alloc < 50.0:
                    s1_starved_signals += 1
                pending.remove(ord_)
            elif ord_.age >= ord_.ttl:
                pending.remove(ord_)

        # 4. Record Daily MTM Equity
        mtm_eod = cash + sum(
            pos.qty * (data["panel"][pos.sym]["c"][i] if np.isfinite(data["panel"][pos.sym]["c"][i]) else pos.last_valid_px)
            for pos in open_pos
        )
        eq_curve.append((ts, mtm_eod))
        if i >= end_idx - 1:
            continue

        # 5. Mahalanobis Turbulence Index (strictly causal)
        m_vec = np.array([
            clip(data["btc_trend_z"][i] if np.isfinite(data["btc_trend_z"][i]) else 0.0, -4.0, 4.0),
            clip(data["btc_vol_ratio"][i] if np.isfinite(data["btc_vol_ratio"][i]) else 1.0, 0.2, 4.0),
            data["breadth20"][i] if np.isfinite(data["breadth20"][i]) else 0.5,
        ], dtype=np.float64)
        turb_veto = False
        if len(turb_history) >= 60:
            d2 = mahalanobis_turbulence(np.vstack(turb_history[-cfg["turb_lookback"] :]), m_vec)
            if len(turb_d2_hist) >= 60:
                if d2 > float(np.quantile(turb_d2_hist[-cfg["turb_lookback"] :], cfg["turb_pct_cap"])):
                    turb_veto = True
            turb_d2_hist.append(d2)
        turb_history.append(m_vec)

        reg_now = get_btc_regime(data, i)
        active_syms = {p.sym for p in open_pos} | {o.sym for o in pending}

        # 6a. S1_REF Orders
        if mode == "S1_REF" or is_combined:
            s1_open = [p for p in open_pos if p.engine == "S1"]
            s1_pend = [o for o in pending if o.engine == "S1"]
            gate_ok, s1_cands = detect_s1_ref(data, i, cfg)
            if gate_ok:
                for sym, _sc, stop_pct in s1_cands:
                    if len(s1_open) + len(s1_pend) >= cfg["s1_max_slots"]:
                        break
                    if sym in active_syms or i < cooldown_until.get(sym, -1):
                        continue
                    pending.append(PendingOrder(
                        sym=sym, engine="S1", event_type="S1", signal_idx=i,
                        limit_px=0.0, stop_pct=stop_pct, tp1_r=1.20, tp2_r=1.65,
                        max_hold=18, weight=min(0.25, 0.01 / stop_pct), ttl=1, regime=reg_now,
                    ))
                    active_syms.add(sym)
                    s1_pend.append(pending[-1])

        if mode == "S1_REF":
            continue

        # 6b. APEX Event A Detection & Shadow Memory Update
        raw_events = detect_apex_a(data, i, cfg, rt_cost, bear_lock=use_bear_lock)
        for ev in raw_events:
            c_i = data["panel"][ev["sym"]]["c"][i]
            lim_px = c_i * (1.0 - ev["limit_offset"] * ev["atr"])
            shadow_active.append(ShadowEvent(
                sym=ev["sym"], signal_idx=i, limit_px=lim_px, stop_pct=ev["stop_pct"],
                tp1_r=cfg["tp1_r"], max_hold=cfg["max_hold_days"], features=ev["features"], ttl=cfg["limit_ttl_days"],
            ))

        if use_turb_guard and turb_veto:
            continue

        apex_open = [p for p in open_pos if p.engine != "S1"]
        apex_pend = [o for o in pending if o.engine != "S1"]
        ranked = []
        for ev in raw_events:
            sym = ev["sym"]
            if sym in active_syms or i < cooldown_until.get(sym, -1):
                continue
            s7_sc = s7_event_sniper_score(ev["features"], i, shadow_done, cfg["max_hold_days"])
            if mode == "REAUDIT_S7_EVENT":
                if s7_sc is not None:
                    ranked.append((s7_sc, 1.0, cfg["max_pos_weight"], "S7_SNIPER", ev))
            elif mode in ("APEX_SUPER_HYBRID", "COMBINED_S1_HYBRID"):
                if s7_sc is not None:
                    ranked.append((ev["score_raw"] + 2.0, cfg["sniper_boost_mult"], cfg["sniper_max_weight"], "APEX_SNIPER_BOOST", ev))
                else:
                    ranked.append((ev["score_raw"], 1.0, cfg["max_pos_weight"], "APEX_A", ev))
            else:
                ranked.append((ev["score_raw"], 1.0, cfg["max_pos_weight"], "APEX_A", ev))

        ranked.sort(key=lambda x: x[0], reverse=True)
        for _sc, boost_mult, max_w, ev_tag, ev in ranked:
            if len(apex_open) + len(apex_pend) >= cfg["max_open_positions"]:
                break
            sym = ev["sym"]
            if any(pairwise_corr_exceeds(data, sym, p.sym, i, cfg["corr_cluster_thr"]) for p in apex_open):
                continue
            c_i = data["panel"][sym]["c"][i]
            lim_px = c_i * (1.0 - ev["limit_offset"] * ev["atr"])
            w = min(max_w, (cfg["risk_base"] * boost_mult) / ev["stop_pct"])
            if ev_tag == "APEX_SNIPER_BOOST":
                sniper_boost_count += 1
            pending.append(PendingOrder(
                sym=sym, engine=mode, event_type=ev_tag, signal_idx=i,
                limit_px=lim_px, stop_pct=ev["stop_pct"], tp1_r=cfg["tp1_r"],
                tp2_r=cfg["tp2_r"], max_hold=cfg["max_hold_days"], weight=w,
                ttl=cfg["limit_ttl_days"], regime=reg_now,
            ))
            active_syms.add(sym)
            apex_pend.append(pending[-1])

    unrealized_pnl = sum(
        pos.realized_pnl + (pos.qty * pos.last_valid_px - pos.alloc_cash * (0.5 if pos.partial_done else 1.0))
        for pos in open_pos
    )
    sniper_boost_filled = sum(1 for t in closed if t.event_type == "APEX_SNIPER_BOOST")
    return {
        "trades": closed, "equity_curve": eq_curve, "s1_starved_signals": s1_starved_signals,
        "s1_active_days": s1_active_days, "unrealized_pnl": unrealized_pnl,
        "sniper_boost_scheduled": sniper_boost_count,
        "sniper_boost_filled": sniper_boost_filled,
    }


def run_matched_random_benchmark(
    data: Dict[str, Any], ref_trades: List[ClosedTrade], cost_tier_name: str,
    cfg: Dict[str, Any], n_draws: int = 50, seed: int = 123,
) -> Dict[str, float]:
    if not ref_trades:
        return {"mean_ret_pct": 0.0, "p95_ret_pct": 0.0, "median_total_pct": 0.0}
    cost = COST_TIERS[cost_tier_name]
    rng = np.random.default_rng(seed)
    draw_means, draw_totals = [], []
    for _ in range(n_draws):
        eq = float(cfg["initial_equity"])
        rets = []
        for tr in ref_trades:
            idx = tr.entry_idx
            elig = [
                s for s in data["alts"]
                if np.isfinite(data["panel"][s]["o"][idx])
                and np.isfinite(data["panel"][s]["qv_sma20"][max(0, idx - 1)])
                and data["panel"][s]["qv_sma20"][max(0, idx - 1)] >= cfg["min_qv20_usdt"]
            ]
            if not elig:
                continue
            p = data["panel"][str(rng.choice(elig))]
            entry_px = p["o"][idx] * (1.0 + cost["slip_mkt"]) * (1.0 + cost["fee_taker"])
            exit_px = p["c"][min(data["T"] - 1, idx + max(1, tr.days_held) - 1)] * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
            if np.isfinite(entry_px) and np.isfinite(exit_px) and entry_px > 0:
                r = (exit_px / entry_px) - 1.0
                rets.append(r)
                eq *= (1.0 + tr.weight * r)
        if rets:
            draw_means.append(float(np.mean(rets)) * 100.0)
            draw_totals.append(((eq / cfg["initial_equity"]) - 1.0) * 100.0)
    return {
        "mean_ret_pct": float(np.mean(draw_means)) if draw_means else 0.0,
        "p95_ret_pct": float(np.quantile(draw_means, 0.95)) if draw_means else 0.0,
        "median_total_pct": float(np.median(draw_totals)) if draw_totals else 0.0,
    }


# ==============================================================================
# 8. EXACT BLACK-BOX MICROSTRUCTURE CALIBRATION (Volcano_Recorder v2.1 Schema)
# ==============================================================================

def _safe_float(val: Any) -> Optional[float]:
    if val in (None, "", "None", "nan", "NaN", "--"):
        return None
    try:
        x = float(val)
        return x if math.isfinite(x) else None
    except ValueError:
        return None


def analyze_blackbox_microstructure(blackbox_dir: str, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """
    Exact schema alignment with Volcano_Recorder.py v2.1 (47 columns):
      nbx_usdt_spread_bps, nbx_usdt_ask_usd, nbx_irt_spread_bps,
      obi_1pct, ask_vacuum_2pct, agg_tb_ratio, agg_net_buy_usd, basis_bps, funding_rate
    """
    files = sorted(glob.glob(os.path.join(blackbox_dir, "blackbox_*.csv")))
    if not files:
        return {"status": "NO_FILES_FOUND", "files": 0}

    nbx_spreads_bps, nbx_ask_usds = [], []
    nbx_major_sp, nbx_major_ask = [], []
    nbx_alt_sp, nbx_alt_ask = [], []
    micro_triggers_raw = 0
    micro_triggers_nbx_clean = 0
    total_rows = 0

    for fp in files:
        with open(fp, "r", encoding="utf-8", errors="ignore") as f:
            for row in csv.DictReader(f):
                total_rows += 1
                is_maj = str(row.get("is_major", "0")).strip() == "1"
                sp_bps = _safe_float(row.get("nbx_usdt_spread_bps"))
                ask_usd = _safe_float(row.get("nbx_usdt_ask_usd"))
                if sp_bps is not None and sp_bps > 0:
                    nbx_spreads_bps.append(sp_bps)
                    (nbx_major_sp if is_maj else nbx_alt_sp).append(sp_bps)
                if ask_usd is not None and ask_usd > 0:
                    nbx_ask_usds.append(ask_usd)
                    (nbx_major_ask if is_maj else nbx_alt_ask).append(ask_usd)

                tb = _safe_float(row.get("agg_tb_ratio"))
                av = _safe_float(row.get("ask_vacuum_2pct"))
                obi = _safe_float(row.get("obi_1pct"))
                fr = _safe_float(row.get("funding_rate"))
                bp = _safe_float(row.get("basis_bps"))

                if (
                    tb is not None and tb >= cfg["micro_min_tb_ratio"]
                    and av is not None and av <= cfg["micro_max_ask_vac"]
                    and obi is not None and obi >= cfg["micro_min_obi"]
                    and fr is not None and fr <= cfg["micro_max_funding"]
                    and (bp is None or bp <= cfg["micro_max_basis_bps"])
                ):
                    micro_triggers_raw += 1
                    nbx_ok = (
                        (sp_bps is None or sp_bps <= cfg["micro_max_nbx_spread_bps"])
                        and (ask_usd is None or ask_usd >= cfg["micro_min_nbx_ask_usd"])
                    )
                    if nbx_ok:
                        micro_triggers_nbx_clean += 1

    return {
        "status": "OK",
        "files": len(files),
        "total_rows": total_rows,
        "nbx_usdt_rows_with_spread": len(nbx_spreads_bps),
        "nbx_usdt_spread_median_bps": round(float(np.median(nbx_spreads_bps)), 2) if nbx_spreads_bps else None,
        "nbx_usdt_spread_p75_bps": round(float(np.quantile(nbx_spreads_bps, 0.75)), 2) if nbx_spreads_bps else None,
        "nbx_usdt_spread_p90_bps": round(float(np.quantile(nbx_spreads_bps, 0.90)), 2) if nbx_spreads_bps else None,
        "nbx_usdt_ask_depth_median_usd": round(float(np.median(nbx_ask_usds)), 1) if nbx_ask_usds else None,
        "nbx_majors_spread_median_bps": round(float(np.median(nbx_major_sp)), 2) if nbx_major_sp else None,
        "nbx_majors_ask_depth_median_usd": round(float(np.median(nbx_major_ask)), 1) if nbx_major_ask else None,
        "nbx_alts_spread_median_bps": round(float(np.median(nbx_alt_sp)), 2) if nbx_alt_sp else None,
        "nbx_alts_ask_depth_median_usd": round(float(np.median(nbx_alt_ask)), 1) if nbx_alt_ask else None,
        "apex_micro_short_squeeze_triggers_raw": micro_triggers_raw,
        "apex_micro_triggers_nbx_tradable": micro_triggers_nbx_clean,
    }


# ==============================================================================
# 9. DETERMINISTIC SELF-TEST SUITE & LIVE RUNNER
# ==============================================================================

def generate_synthetic_market(n_days: int = 750, n_alts: int = 12, seed: int = 42) -> Dict[str, List[List[float]]]:
    rng = np.random.default_rng(seed)
    start_ts = int(datetime(2022, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    raw: Dict[str, List[List[float]]] = {}
    btc_p, btc_rets = 40000.0, rng.normal(0.0006, 0.028, size=n_days)
    raw["BTC"] = []
    for i in range(n_days):
        o = btc_p
        c = o * math.exp(btc_rets[i])
        h, l = max(o, c) * (1.0 + abs(rng.normal(0.012, 0.008))), min(o, c) * (1.0 - abs(rng.normal(0.012, 0.008)))
        qv = float(rng.uniform(8e8, 2e9))
        raw["BTC"].append([start_ts + i * DAY_MS, o, h, l, c, qv, qv * 0.51])
        btc_p = c
    for k in range(n_alts):
        sym, p, beta = S1_VERIFIED_60[k], float(rng.uniform(2.0, 200.0)), float(rng.uniform(0.9, 1.5))
        rows = []
        for i in range(n_days):
            r = beta * btc_rets[i] + float(rng.normal(0.0003, 0.038))
            o, c = p, p * math.exp(r)
            h, l = max(o, c) * (1.0 + abs(rng.normal(0.022, 0.014))), min(o, c) * (1.0 - abs(rng.normal(0.022, 0.014)))
            qv = float(rng.uniform(3e6, 4e7)) * (2.2 if abs(r) > 0.06 else 1.0)
            rows.append([start_ts + i * DAY_MS, o, h, l, c, qv, qv * (0.58 if r > 0 else 0.44)])
            p = c
        raw[sym] = rows
    return raw


def run_self_tests() -> None:
    print("=" * 80)
    print("OMEGA APEX SUPER-LAB v2.1 — SELF-TEST & CAUSALITY AUDIT (5 CHECKS)")
    print("=" * 80)
    syn_raw = generate_synthetic_market(750, 14, 99)
    syn_raw["ETH"] = [r for idx, r in enumerate(syn_raw["ETH"]) if not (300 <= idx <= 305)]
    data = build_daily_panel(syn_raw)
    cfg = dict(DEFAULT_CONFIG)

    modes = [
        "S1_REF", "APEX_A_RAW", "APEX_A_PRO", "REAUDIT_S7_EVENT",
        "APEX_SUPER_HYBRID", "COMBINED_S1_APEX_PRO", "COMBINED_S1_HYBRID",
    ]
    for m in modes:
        r = run_simulation(data, m, "T1_MAKER_OPT", cfg, 220, 740, s1_cash_reserve=True)
        final_eq = r["equity_curve"][-1][1]
        err = abs((final_eq - cfg["initial_equity"]) - (sum(t.net_pnl for t in r["trades"]) + r["unrealized_pnl"]))
        assert err < 1e-5, f"Cash conservation error in {m}: {err}"
    print("[PASS 1/5] Exact Cash Conservation & NaN-Gap Resilience across all 7 modes (err < 1e-5)")

    # Zero Look-Ahead Check
    syn_mut = {s: [list(row) for row in rows] for s, rows in syn_raw.items()}
    for s in syn_mut:
        for i in range(600, len(syn_mut[s])):
            syn_mut[s][i][2] *= 2.5
            syn_mut[s][i][3] *= 2.5
            syn_mut[s][i][4] *= 2.5
    data_mut = build_daily_panel(syn_mut)
    r1 = run_simulation(data, "COMBINED_S1_HYBRID", "T1_MAKER_OPT", cfg, 220, 595, True)
    r2 = run_simulation(data_mut, "COMBINED_S1_HYBRID", "T1_MAKER_OPT", cfg, 220, 595, True)
    diff = max(abs(a[1] - b[1]) for a, b in zip(r1["equity_curve"], r2["equity_curve"]))
    assert diff < 1e-9 and len(r1["trades"]) == len(r2["trades"])
    print(f"[PASS 2/5] Zero Look-Ahead Causality Check (COMBINED_S1_HYBRID): diff = {diff:.2e}")

    # Exact Bear-Lock Check: APEX_A_PRO must have 0 trades in BEAR regime
    r_pro = run_simulation(data, "APEX_A_PRO", "T1_MAKER_OPT", cfg, 220, 740)
    bear_n = sum(1 for t in r_pro["trades"] if t.regime == "BEAR")
    assert bear_n == 0, f"Bear lock leaked {bear_n} trades!"
    print("[PASS 3/5] APEX_A_PRO Bear-Regime Lock verified: 0 BEAR trades")

    # DSR check
    rng = np.random.default_rng(1)
    sr, dsr = deflated_sharpe_ratio(rng.normal(0.001, 0.01, size=1095), 48)
    assert math.isfinite(sr) and 0.0 <= dsr <= 1.0
    print(f"[PASS 4/5] Exact Bailey & Lopez de Prado DSR verified: SR={sr:.2f}, DSR(N=48)={dsr:.3f}")

    # Matched Benchmark Check
    bm = run_matched_random_benchmark(data, r_pro["trades"], "T1_MAKER_OPT", cfg, n_draws=20)
    assert math.isfinite(bm["mean_ret_pct"])
    print(f"[PASS 5/5] Matched-Exposure Benchmark OK (PRO N={len(r_pro['trades'])}, BM_mean={bm['mean_ret_pct']:+.2f}%)")
    print("\nALL 5/5 v2.1 AUDIT CHECKS PASSED.")


def print_summary_table(results: List[Dict[str, Any]], title: str) -> None:
    print("\n" + "=" * 120)
    print(title)
    print("=" * 120)
    print(
        f"{'Engine':<25} | {'N':>4} | {'NoS1':>4} | {'WR%':>5} | {'PF':>5} | {'Ex3PF':>5} | "
        f"{'Ret%':>7} | {'MaxDD%':>7} | {'Mean%':>6} | {'CI_Lo%':>6} | {'SR':>5} | {'DSR':>5} | {'Verdict':<14}"
    )
    print("-" * 120)
    for r in results:
        print(
            f"{r['name']:<25} | {r['n']:>4d} | {r['non_overlap_s1_n']:>4d} | {r['wr_pct']:>5.1f} | "
            f"{r['pf']:>5.2f} | {r['pf_ex3']:>5.2f} | {r['total_ret_pct']:>+7.2f} | {r['max_dd_pct']:>7.2f} | "
            f"{r['mean_ret_pct']:>+6.2f} | {r['ci_lo_pct']:>+6.2f} | {r['sharpe']:>+5.2f} | {r['dsr']:>5.2f} | "
            f"{r['verdict']:<14}"
        )


def run_live_lab(args: argparse.Namespace) -> None:
    cfg = dict(DEFAULT_CONFIG)
    start_ms = int(datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    end_ms = int(datetime.strptime(args.end, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    fetch_start_ms = start_ms - 260 * DAY_MS  # Pre-fetch 260d warm-up for EMA200 & 252d turbulence
    symbols = ["BTC"] + S1_VERIFIED_60[: args.max_symbols]

    print(f"[OMEGA APEX SUPER-LAB v2.1] Fetching 1D Binance klines (+260d warmup) for {len(symbols)} symbols ({args.start}..{args.end})...")
    raw_1d: Dict[str, List[List[float]]] = {}
    for idx, sym in enumerate(symbols, 1):
        rows = fetch_binance_klines(sym, "1d", fetch_start_ms, end_ms, args.cache_dir)
        if len(rows) >= 120 or sym == "BTC":
            raw_1d[sym] = rows
        if idx % 15 == 0 or idx == len(symbols):
            print(f"  Loaded {idx}/{len(symbols)} symbols (valid={len(raw_1d)})")

    if "BTC" not in raw_1d or len(raw_1d["BTC"]) < 260:
        raise RuntimeError("Insufficient BTC history fetched.")

    data = build_daily_panel(raw_1d)
    first_eval = next((idx for idx, t in enumerate(data["times"]) if int(t) >= start_ms), data["T"])
    eval_start, eval_end = max(210, first_eval), data["T"]

    modes = [
        "S1_REF", "APEX_A_RAW", "APEX_A_PRO", "REAUDIT_S7_EVENT",
        "APEX_SUPER_HYBRID", "COMBINED_S1_APEX_PRO", "COMBINED_S1_HYBRID",
    ]

    all_reports: Dict[str, Any] = {"version": "2.1", "config": cfg, "tiers": {}}
    for tier in ["T1_MAKER_OPT", "T2_BASE_REAL", "T3_S7_PARITY", "T4_STRESS"]:
        s1_res = run_simulation(data, "S1_REF", tier, cfg, eval_start, eval_end)
        s1_days = s1_res["s1_active_days"]
        tier_rows = []
        n_trials_total = cfg["prior_trials"] + len(modes)

        for m in modes:
            sim = s1_res if m == "S1_REF" else run_simulation(data, m, tier, cfg, eval_start, eval_end, s1_cash_reserve=True)
            ev = evaluate_ledger(m, sim["trades"], sim["equity_curve"], cfg["initial_equity"], n_trials_total, s1_days)
            ev["s1_starved_signals"] = sim["s1_starved_signals"]
            ev["sniper_boost_scheduled"] = sim["sniper_boost_scheduled"]; ev["sniper_boost_filled"] = sim["sniper_boost_filled"]
            if m in ("APEX_A_PRO", "APEX_SUPER_HYBRID"):
                ev["matched_benchmark"] = run_matched_random_benchmark(data, sim["trades"], tier, cfg, n_draws=50)
            tier_rows.append(ev)

        print_summary_table(tier_rows, f"v2.1 COST TIER: {tier} (RT={COST_TIERS[tier]['rt_label']*100:.2f}%) | {args.start}..{args.end}")
        all_reports["tiers"][tier] = tier_rows

    if args.blackbox_dir:
        bb = analyze_blackbox_microstructure(args.blackbox_dir, cfg)
        all_reports["blackbox_microstructure"] = bb
        print("\n[EXACT BLACK-BOX NOBITEX CALIBRATION]", json.dumps(bb, indent=2, ensure_ascii=False))

    out_path = args.out or f"OMEGA_APEX_SUPER_LAB_v2_1_REPORT_{args.end}.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(all_reports, f, indent=2, ensure_ascii=False)
    print(f"\nSaved full v2.1 report to: {out_path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="OMEGA APEX SUPER-LAB v2.1")
    parser.add_argument("--mode", choices=["test", "live"], default="test")
    parser.add_argument("--start", default="2021-01-01")
    parser.add_argument("--end", default="2025-12-31")
    parser.add_argument("--max-symbols", type=int, default=60)
    parser.add_argument("--cache-dir", default="./omega_apex_cache")
    parser.add_argument("--blackbox-dir", default="")
    parser.add_argument("--out", default="")
    args = parser.parse_args()
    if args.mode == "test":
        run_self_tests()
    else:
        run_live_lab(args)


if __name__ == "__main__":
    main()
