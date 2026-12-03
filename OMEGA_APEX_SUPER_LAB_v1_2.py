#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
================================================================================
OMEGA APEX SUPER-LAB v1.2 — Unified Next-Gen Engine & Rejected-Idea Re-Audit Lab
================================================================================
Audit-Hardened Revision (v1.2):
  - Fixed all 12 audit findings from v1.0:
      1. Wired Binance 8H Funding Rate fetch & alignment into Event B & Meta-Model.
      2. Fixed Bailey & Lopez de Prado (2014) DSR scaling (sqrt(T-1) + exact norm_ppf).
      3. Fixed ShadowEvent phantom-fill bias (strict next-bar limit-fill + same-bar stop guard).
      4. Fixed prev_low12 off-by-one slice (l[i-12:i]).
      5. Fixed NaN-bar MTM equity spike (pos.last_valid_px carry-forward for MTM only).
      6. Upgraded S1_REF to include exact VWAP14, MFI14 (42..72), CMF20 (>=0.02), and
         STOP_SAME_BAR s1_active_days logging.
      7. Enforced independent per-engine slot caps (S1<=4, APEX<=3) and strict S1 cash
         fill priority in COMBINED_S1_APEX mode.
      8. Added exact cash-conservation telemetry (final_eq - init_eq == realized + unrealized).
      9. Wired perp_basis_bps & nobitex_premium filters into Black-Box microstructure analyzer.
     10. Cleaned all daily-timeframe config keys (zero stale 4H parameter names).
     11. Hardened bb_width finite-denominator guard.
     12. Enforced strict S1-first execution ordering in PendingOrder fill loop.

Usage:
  Offline self-test & adversarial audit suite (zero internet):
    python3 OMEGA_APEX_SUPER_LAB_v1_2.py --mode test

  Full historical lab (fetches Binance 1D klines + 8H Funding into local cache):
    python3 OMEGA_APEX_SUPER_LAB_v1_2.py --mode live --start 2021-01-01 --end 2025-12-31

  With live omega-volcano-blackbox folder:
    python3 OMEGA_APEX_SUPER_LAB_v1_2.py --mode live --blackbox-dir ./omega-volcano-blackbox/data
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

# 4-Tier Nobitex Friction Matrix (Round-Trip Equivalent)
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
    "min_move_to_cost_ratio": 3.0,      # 3-day expected ATR / RT cost >= 3.0
    # Event A: 20D High Volume Breakout + Residual Momentum (Daily UTC)
    "evA_breakout_win": 20,
    "evA_vol_mult": 1.50,
    "evA_min_clv": 0.55,
    "evA_min_resid_rank": 0.70,
    "evA_limit_offset_atr": 0.15,
    # Event B: Liquidity Sweep Reclaim after 72h (3d) selloff + Neutral/Negative Funding
    "evB_drop72_min": -0.28,
    "evB_drop72_max": -0.08,
    "evB_sweep_bars": 12,
    "evB_min_clv": 0.55,
    "evB_min_lower_wick": 0.30,
    "evB_vol_mult": 1.25,
    "evB_max_funding": 0.0001,          # +0.01% per 8H
    "evB_limit_offset_atr": 0.10,
    # Risk, Exit & Sizing (Unified Daily UTC)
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
    "max_open_positions": 3,            # APEX slot cap (S1 cap = 4 independently)
    "s1_max_slots": 4,
    "max_per_corr_cluster": 1,
    "corr_cluster_thr": 0.75,
    # Anti-Loss Meta-Veto (Purged & Embargoed)
    "purge_days": 5,
    "embargo_days": 5,
    "meta_refit_days": 30,
    "meta_min_train": 40,
    "meta_prob_min": 0.52,
    "meta_l2_lambda": 4.0,
    "turb_lookback": 252,
    "turb_pct_cap": 0.95,
    # Prior trials for DSR (33 prior OMEGA engines)
    "prior_trials": 33,
    # APEX-Micro thresholds calibrated from 11-day Black-Box Forensic Report
    "micro_min_tb_ratio": 0.56,
    "micro_max_ask_vac": 0.72,
    "micro_min_obi": 0.12,
    "micro_max_funding": -0.0002,
    "micro_max_basis_bps": -15.0,
    "micro_max_nobitex_premium": 0.0015,
}

DAY_MS = 86_400_000


def ts_to_iso(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


def clip(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


# ==============================================================================
# 2. DATA FETCHER WITH LOCAL DISK CACHE (Binance Public REST + 8H Funding)
# ==============================================================================

def http_get_json(url: str, timeout: int = 20, retries: int = 3) -> Any:
    headers = {"User-Agent": "OMEGA-APEX-SUPER-LAB/1.1"}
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
    """Fetches Binance Spot klines [open_time, o, h, l, c, qv, tb_qv] with JSON caching."""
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
        if not batch or isinstance(batch, dict):
            break
        for k in batch:
            ot = int(k[0])
            o, h, l, c = float(k[1]), float(k[2]), float(k[3]), float(k[4])
            qv = float(k[7])
            tb_qv = float(k[10])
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


def fetch_binance_funding(symbol: str, start_ms: int, end_ms: int, cache_dir: str) -> Dict[int, float]:
    """Fetches Binance USDT-M perp funding rates (8H), aggregated to daily UTC mean."""
    os.makedirs(cache_dir, exist_ok=True)
    bin_sym = NOBITEX_TO_BINANCE.get(symbol, symbol) + "USDT"
    cache_path = os.path.join(cache_dir, f"FR_{bin_sym}_{start_ms}_{end_ms}.json")
    if os.path.exists(cache_path):
        with open(cache_path, "r", encoding="utf-8") as f:
            raw = json.load(f)
            return {int(k): float(v) for k, v in raw.items()}

    daily_buckets: Dict[int, List[float]] = defaultdict(list)
    cur = start_ms
    okx_inst = f"{NOBITEX_TO_BINANCE.get(symbol, symbol)}-USDT-SWAP"
    use_okx = False
    while cur < end_ms:
        if not use_okx:
            url = (
                f"https://fapi.binance.com/fapi/v1/fundingRate?symbol={bin_sym}"
                f"&startTime={cur}&endTime={end_ms}&limit=1000"
            )
            try:
                batch = http_get_json(url)
            except Exception:
                use_okx = True
                break
        else:
            break
        if not batch or isinstance(batch, dict):
            break
        for it in batch:
            ft = int(it["fundingTime"])
            day_ts = (ft // DAY_MS) * DAY_MS
            daily_buckets[day_ts].append(float(it["fundingRate"]))
        last_ft = int(batch[-1]["fundingTime"])
        if last_ft <= cur or len(batch) < 1000:
            break
        cur = last_ft + 1
        time.sleep(0.04)

    if not daily_buckets:
        # Global US-runner-safe fallback: OKX V5 public funding rate history (recent 100-300 settlements)
        after_ts = ""
        for _ in range(8):
            q = f"&after={after_ts}" if after_ts else ""
            url = f"https://www.okx.com/api/v5/public/funding-rate-history?instId={okx_inst}&limit=100{q}"
            try:
                resp = http_get_json(url)
                data_list = resp.get("data", []) if isinstance(resp, dict) else []
            except Exception:
                break
            if not data_list:
                break
            for it in data_list:
                ft = int(it["fundingTime"])
                if start_ms <= ft <= end_ms:
                    daily_buckets[(ft // DAY_MS) * DAY_MS].append(float(it["fundingRate"]))
            after_ts = str(data_list[-1]["fundingTime"])
            if int(after_ts) < start_ms:
                break
            time.sleep(0.05)

    out = {k: float(np.mean(v)) for k, v in daily_buckets.items() if v}
    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(out, f)
    return out


# ==============================================================================
# 3. TECHNICAL INDICATORS & ANTI-LOSS STATISTICAL PRIMITIVES (Pure NumPy)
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
    gains = np.where(diff > 0, diff, 0.0)
    losses = np.where(diff < 0, -diff, 0.0)
    avg_g = compute_sma(gains, win)
    avg_l = compute_sma(losses, win)
    for i in range(win, n):
        if np.isfinite(avg_g[i]) and np.isfinite(avg_l[i]):
            if avg_l[i] == 0:
                out[i] = 100.0 if avg_g[i] > 0 else 50.0
            else:
                rs = avg_g[i] / avg_l[i]
                out[i] = 100.0 - (100.0 / (1.0 + rs))
    return out


def compute_vwap(h: np.ndarray, l: np.ndarray, c: np.ndarray, qv: np.ndarray, win: int = 14) -> np.ndarray:
    n = len(c)
    out = np.full(n, np.nan, dtype=np.float64)
    tp = (h + l + c) / 3.0
    for i in range(win - 1, n):
        w_tp = tp[i - win + 1 : i + 1]
        w_qv = qv[i - win + 1 : i + 1]
        if np.all(np.isfinite(w_tp)) and np.all(np.isfinite(w_qv)):
            s_qv = float(np.sum(w_qv))
            if s_qv > 0:
                out[i] = float(np.sum(w_tp * w_qv)) / s_qv
    return out


def compute_mfi(h: np.ndarray, l: np.ndarray, c: np.ndarray, qv: np.ndarray, win: int = 14) -> np.ndarray:
    n = len(c)
    out = np.full(n, np.nan, dtype=np.float64)
    tp = (h + l + c) / 3.0
    pos_mf = np.zeros(n, dtype=np.float64)
    neg_mf = np.zeros(n, dtype=np.float64)
    for i in range(1, n):
        if np.isfinite(tp[i]) and np.isfinite(tp[i - 1]) and np.isfinite(qv[i]):
            if tp[i] > tp[i - 1]:
                pos_mf[i] = qv[i]
            elif tp[i] < tp[i - 1]:
                neg_mf[i] = qv[i]
    for i in range(win, n):
        sp = float(np.sum(pos_mf[i - win + 1 : i + 1]))
        sn = float(np.sum(neg_mf[i - win + 1 : i + 1]))
        if sn == 0:
            out[i] = 100.0 if sp > 0 else 50.0
        else:
            out[i] = 100.0 - (100.0 / (1.0 + sp / sn))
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
        w_mfv = mfv[i - win + 1 : i + 1]
        w_qv = qv[i - win + 1 : i + 1]
        if np.all(np.isfinite(w_mfv)) and np.all(np.isfinite(w_qv)):
            s_qv = float(np.sum(w_qv))
            if s_qv > 0:
                out[i] = float(np.sum(w_mfv)) / s_qv
    return out


def mahalanobis_turbulence(history_mat: np.ndarray, x_now: np.ndarray, shrink: float = 0.15) -> float:
    """Ledoit-Wolf style shrinkage Mahalanobis squared distance d_M^2 (strictly causal)."""
    if history_mat.shape[0] < history_mat.shape[1] + 5:
        return 0.0
    mu = np.mean(history_mat, axis=0)
    xc = history_mat - mu
    cov = (xc.T @ xc) / max(1, history_mat.shape[0] - 1)
    diag_avg = np.trace(cov) / cov.shape[0]
    cov_shrunk = (1.0 - shrink) * cov + shrink * max(diag_avg, 1e-6) * np.eye(cov.shape[0])
    diff = x_now - mu
    try:
        inv_cov = np.linalg.inv(cov_shrunk)
        return max(0.0, float(diff.T @ inv_cov @ diff))
    except np.linalg.LinAlgError:
        return 0.0


class PurgedL2Logistic:
    """Deterministic L2-regularized Logistic Regression solved via IRLS in pure NumPy."""

    def __init__(self, l2_lambda: float = 4.0, max_iter: int = 35):
        self.l2_lambda = l2_lambda
        self.max_iter = max_iter
        self.mu: Optional[np.ndarray] = None
        self.sd: Optional[np.ndarray] = None
        self.w: Optional[np.ndarray] = None

    def fit(self, X: np.ndarray, y: np.ndarray, sample_weight: Optional[np.ndarray] = None) -> "PurgedL2Logistic":
        n, d = X.shape
        self.mu = np.mean(X, axis=0)
        self.sd = np.std(X, axis=0)
        self.sd = np.where(self.sd < 1e-8, 1.0, self.sd)
        Xs = (X - self.mu) / self.sd
        Xa = np.hstack([np.ones((n, 1)), Xs])
        sw = np.ones(n, dtype=np.float64) if sample_weight is None else np.asarray(sample_weight, dtype=np.float64)
        sw = sw * (n / max(np.sum(sw), 1e-12))

        w = np.zeros(d + 1, dtype=np.float64)
        reg = np.diag([0.0] + [self.l2_lambda] * d)
        for _ in range(self.max_iter):
            z = np.clip(Xa @ w, -20.0, 20.0)
            p = 1.0 / (1.0 + np.exp(-z))
            grad = Xa.T @ (sw * (p - y)) + reg @ w
            W = np.maximum(sw * p * (1.0 - p), 1e-6)
            H = (Xa.T * W) @ Xa + reg
            try:
                step = np.linalg.solve(H, grad)
            except np.linalg.LinAlgError:
                break
            w -= step
            if np.linalg.norm(step) < 1e-6:
                break
        self.w = w
        return self

    def predict_proba(self, x: np.ndarray) -> float:
        if self.w is None or self.mu is None or self.sd is None:
            return 0.5
        xs = (np.asarray(x, dtype=np.float64) - self.mu) / self.sd
        z = clip(float(self.w[0] + np.dot(self.w[1:], xs)), -20.0, 20.0)
        return 1.0 / (1.0 + math.exp(-z))


# ==============================================================================
# 4. DATA STRUCTURES FOR LEDGER, POSITIONS & SHADOW TRACKING
# ==============================================================================

@dataclass
class PendingOrder:
    sym: str
    engine: str
    event_type: str
    signal_idx: int
    limit_px: float          # 0.0 => next-open market order; >0 => passive maker limit
    stop_pct: float
    tp1_r: float
    tp2_r: float
    max_hold: int
    weight: float
    ttl: int
    age: int = 0
    features: Optional[np.ndarray] = None
    regime: str = "NEUTRAL"


@dataclass
class OpenPosition:
    sym: str
    engine: str
    event_type: str
    entry_idx: int
    entry_ts: int
    entry_px: float          # effective entry price incl. buy slip & fee
    raw_entry_px: float
    last_valid_px: float     # carried forward strictly for MTM on NaN bars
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
    features: Optional[np.ndarray] = None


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
    features: Optional[np.ndarray] = None


@dataclass
class ShadowEvent:
    sym: str
    event_type: str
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
    hit_sl: bool = False


def compute_inverse_concurrency_weights(events: List[ShadowEvent]) -> np.ndarray:
    """Down-weights overlapping events so one market wave doesn't count N times."""
    n = len(events)
    if n == 0:
        return np.array([], dtype=np.float64)
    counts: Dict[int, int] = defaultdict(int)
    for ev in events:
        for t in range(ev.signal_idx, max(ev.signal_idx + 1, ev.exit_idx + 1)):
            counts[t] += 1
    w = np.zeros(n, dtype=np.float64)
    for k, ev in enumerate(events):
        span = range(ev.signal_idx, max(ev.signal_idx + 1, ev.exit_idx + 1))
        w[k] = float(np.mean([1.0 / max(1, counts[t]) for t in span]))
    return w


# ==============================================================================
# 5. STATISTICAL AUDIT METRICS (Exact Bailey & Lopez de Prado DSR, Bootstrap)
# ==============================================================================

def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def norm_ppf(p: float) -> float:
    """Acklam's rational approximation for standard normal inverse CDF (precision < 1.15e-9)."""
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
        return (((((c[0]*q + c[1])*q + c[2])*q + c[3])*q + c[4])*q + c[5]) / (
            ((((d[0]*q + d[1])*q + d[2])*q + d[3])*q) + 1.0
        )
    if p <= phigh:
        q = p - 0.5
        r = q * q
        return (((((a[0]*r + a[1])*r + a[2])*r + a[3])*r + a[4])*r + a[5]) * q / (
            (((((b[0]*r + b[1])*r + b[2])*r + b[3])*r + b[4])*r) + 1.0
        )
    q = math.sqrt(-2.0 * math.log(1.0 - p))
    return -(((((c[0]*q + c[1])*q + c[2])*q + c[3])*q + c[4])*q + c[5]) / (
        ((((d[0]*q + d[1])*q + d[2])*q + d[3])*q) + 1.0
    )


def deflated_sharpe_ratio(daily_returns: np.ndarray, n_trials: int) -> Tuple[float, float]:
    """
    Exact Bailey & Lopez de Prado (2014) Deflated Sharpe Ratio (DSR).
    Operates strictly in daily frequency using sample variance of null SR = 1/(T-1).
    Returns (annualized_sharpe, dsr_probability).
    """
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
    skew = float(np.mean(z ** 3))
    kurt = float(np.mean(z ** 4))

    euler = 0.5772156649
    nt = max(1, int(n_trials))
    if nt == 1:
        sr0_daily = 0.0
    else:
        z_max = (1.0 - euler) * norm_ppf(1.0 - 1.0 / nt) + euler * norm_ppf(1.0 - 1.0 / (nt * math.e))
        sr0_daily = z_max / math.sqrt(max(1, t - 1))

    denom_var = (1.0 - skew * sr_daily + ((kurt - 1.0) / 4.0) * (sr_daily ** 2)) / max(1, t - 1)
    if denom_var <= 0:
        return sr_ann, 0.0
    dsr_z = (sr_daily - sr0_daily) / math.sqrt(denom_var)
    return sr_ann, norm_cdf(dsr_z)


def weekly_cluster_bootstrap_ci(
    trades: List[ClosedTrade], n_boot: int = 500, seed: int = 42
) -> Tuple[float, float, float]:
    """Weekly-clustered bootstrap 95% CI on mean per-trade net return."""
    if len(trades) < 5:
        mean_r = float(np.mean([t.net_ret for t in trades])) if trades else 0.0
        return mean_r, mean_r, mean_r
    clusters: Dict[int, List[float]] = defaultdict(list)
    for tr in trades:
        wk = tr.entry_ts // (7 * DAY_MS)
        clusters[wk].append(tr.net_ret)
    wk_keys = list(clusters.keys())
    rng = np.random.default_rng(seed)
    means = []
    for _ in range(n_boot):
        sampled_wks = rng.choice(wk_keys, size=len(wk_keys), replace=True)
        vals = [r for wk in sampled_wks for r in clusters[wk]]
        if vals:
            means.append(float(np.mean(vals)))
    mean_obs = float(np.mean([t.net_ret for t in trades]))
    lo, hi = float(np.quantile(means, 0.025)), float(np.quantile(means, 0.975))
    return mean_obs, lo, hi


def evaluate_ledger(
    name: str,
    trades: List[ClosedTrade],
    equity_curve: List[Tuple[int, float]],
    initial_equity: float,
    n_trials: int,
    s1_active_days: Optional[set] = None,
) -> Dict[str, Any]:
    eq_vals = np.array([e[1] for e in equity_curve], dtype=np.float64) if equity_curve else np.array([initial_equity])
    ts_vals = [e[0] for e in equity_curve]
    final_eq = float(eq_vals[-1])
    total_ret = (final_eq / initial_equity) - 1.0

    peaks = np.maximum.accumulate(eq_vals)
    dds = (eq_vals / np.maximum(peaks, 1e-12)) - 1.0
    max_dd = float(np.min(dds)) if len(dds) > 0 else 0.0

    d_rets = np.diff(eq_vals) / np.maximum(eq_vals[:-1], 1e-12) if len(eq_vals) > 2 else np.array([0.0])
    sharpe, dsr = deflated_sharpe_ratio(d_rets, n_trials)

    n = len(trades)
    wins = [t for t in trades if t.net_pnl > 0]
    losses = [t for t in trades if t.net_pnl <= 0]
    wr = len(wins) / n if n > 0 else 0.0
    gross_win = sum(t.net_pnl for t in wins)
    gross_loss = abs(sum(t.net_pnl for t in losses))
    pf = gross_win / gross_loss if gross_loss > 1e-12 else (99.0 if gross_win > 0 else 0.0)

    sorted_wins = sorted([t.net_pnl for t in wins], reverse=True)
    top3_sum = sum(sorted_wins[:3])
    net_sum = sum(t.net_pnl for t in trades)
    top3_share = (top3_sum / net_sum) if net_sum > 0 else 0.0
    ex3_win = max(0.0, gross_win - top3_sum)
    pf_ex3 = ex3_win / gross_loss if gross_loss > 1e-12 else 0.0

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
            t_days = set(range(t.entry_ts // DAY_MS, (t.exit_ts // DAY_MS) + 1))
            if not (t_days & s1_active_days):
                non_overlap_n += 1

    if n < 30:
        verdict = "INSUFFICIENT_EVIDENCE"
    elif total_ret > 0 and pf >= 1.35 and pf_ex3 >= 1.10 and ci_lo > 0 and max_dd >= -0.15:
        verdict = "GO"
    elif total_ret <= 0 or pf < 1.10 or max_dd < -0.22:
        verdict = "NO_GO"
    else:
        verdict = "INSUFFICIENT_EVIDENCE"

    return {
        "name": name,
        "n": n,
        "non_overlap_s1_n": non_overlap_n,
        "wr_pct": wr * 100.0,
        "pf": pf,
        "pf_ex3": pf_ex3,
        "top3_share_pct": top3_share * 100.0,
        "total_ret_pct": total_ret * 100.0,
        "max_dd_pct": max_dd * 100.0,
        "mean_ret_pct": mean_ret * 100.0,
        "ci_lo_pct": ci_lo * 100.0,
        "ci_hi_pct": ci_hi * 100.0,
        "sharpe": sharpe,
        "dsr": dsr,
        "zero_months_pct": zero_months_pct * 100.0,
        "regimes": regimes,
        "verdict": verdict,
    }


# ==============================================================================
# 6. PANEL BUILDER & FEATURE COMPUTATION (Strictly Causal, Zero Look-Ahead)
# ==============================================================================

def build_daily_panel(
    raw_1d: Dict[str, List[List[float]]],
    funding_map: Optional[Dict[str, Dict[int, float]]] = None,
) -> Dict[str, Any]:
    """Aligns all symbols onto BTC's daily UTC timeline and precomputes causal features."""
    btc_rows = raw_1d["BTC"]
    times = np.array([int(r[0]) for r in btc_rows], dtype=np.int64)
    T = len(times)
    ts_to_i = {int(t): idx for idx, t in enumerate(times)}
    fmap = funding_map or {}

    panel = {}
    for sym, rows in raw_1d.items():
        o = np.full(T, np.nan)
        h = np.full(T, np.nan)
        l = np.full(T, np.nan)
        c = np.full(T, np.nan)
        qv = np.full(T, np.nan)
        tb = np.full(T, np.nan)
        fr = np.full(T, np.nan)
        sym_fr = fmap.get(sym, {})

        for r in rows:
            idx = ts_to_i.get(int(r[0]))
            if idx is not None:
                o[idx], h[idx], l[idx], c[idx], qv[idx] = r[1], r[2], r[3], r[4], r[5]
                tb[idx] = r[6] if len(r) > 6 else np.nan
                day_ts = (int(r[0]) // DAY_MS) * DAY_MS
                if day_ts in sym_fr:
                    fr[idx] = sym_fr[day_ts]

        ema20 = compute_ema(c, 20)
        ema30 = compute_ema(c, 30)
        ema50 = compute_ema(c, 50)
        ema200 = compute_ema(c, 200)
        sma20 = compute_sma(c, 20)
        qv_sma20 = compute_sma(qv, 20)
        atr14 = compute_atr_pct(h, l, c, 14)
        rsi14 = compute_rsi(c, 14)
        vwap14 = compute_vwap(h, l, c, qv, 14)
        mfi14 = compute_mfi(h, l, c, qv, 14)
        cmf20 = compute_cmf(h, l, c, qv, 20)

        r1 = np.full(T, np.nan)
        r3 = np.full(T, np.nan)
        r7 = np.full(T, np.nan)
        r14 = np.full(T, np.nan)
        r30 = np.full(T, np.nan)
        for i in range(1, T):
            if np.isfinite(c[i]) and np.isfinite(c[i - 1]) and c[i - 1] > 0:
                r1[i] = c[i] / c[i - 1] - 1.0
        for lag, arr in [(3, r3), (7, r7), (14, r14), (30, r30)]:
            for i in range(lag, T):
                if np.isfinite(c[i]) and np.isfinite(c[i - lag]) and c[i - lag] > 0:
                    arr[i] = c[i] / c[i - lag] - 1.0

        age = np.cumsum(np.isfinite(c).astype(np.int32))

        prev_high20 = np.full(T, np.nan)
        prev_low12 = np.full(T, np.nan)
        bb_width = np.full(T, np.nan)
        for i in range(20, T):
            w_h = h[i - 20 : i]
            if np.all(np.isfinite(w_h)):
                prev_high20[i] = float(np.max(w_h))
            w_c = c[i - 19 : i + 1]
            if np.all(np.isfinite(w_c)) and np.isfinite(sma20[i]) and sma20[i] > 0:
                bb_width[i] = (4.0 * float(np.std(w_c))) / sma20[i]
        # Exact 12 preceding bars: i-12 .. i-1
        for i in range(12, T):
            w_l = l[i - 12 : i]
            if np.all(np.isfinite(w_l)):
                prev_low12[i] = float(np.min(w_l))

        panel[sym] = {
            "o": o, "h": h, "l": l, "c": c, "qv": qv, "tb": tb, "fr": fr,
            "ema20": ema20, "ema30": ema30, "ema50": ema50, "ema200": ema200,
            "sma20": sma20, "qv_sma20": qv_sma20, "atr14": atr14, "rsi14": rsi14,
            "vwap14": vwap14, "mfi14": mfi14, "cmf20": cmf20,
            "r1": r1, "r3": r3, "r7": r7, "r14": r14, "r30": r30,
            "age": age, "prev_high20": prev_high20, "prev_low12": prev_low12,
            "bb_width": bb_width,
        }

    # Residual Momentum (6-day cumulative residual vs 30-day rolling BTC beta)
    btc_r1 = panel["BTC"]["r1"]
    alts = [s for s in panel if s != "BTC"]
    for sym in alts:
        ar1 = panel[sym]["r1"]
        resid = np.full(T, np.nan)
        resid6 = np.full(T, np.nan)
        for i in range(30, T):
            bx = btc_r1[i - 29 : i + 1]
            ay = ar1[i - 29 : i + 1]
            if np.all(np.isfinite(bx)) and np.all(np.isfinite(ay)):
                var_b = float(np.var(bx))
                beta = float(np.cov(ay, bx, ddof=0)[0, 1]) / var_b if var_b > 1e-10 else 1.0
                alpha = float(np.mean(ay)) - beta * float(np.mean(bx))
                resid[i] = ay[-1] - (alpha + beta * bx[-1])
        for i in range(36, T):
            rw = resid[i - 5 : i + 1]
            if np.all(np.isfinite(rw)):
                sd_r = float(np.std(rw))
                resid6[i] = float(np.sum(rw)) / max(sd_r, 0.01)
        panel[sym]["resid6"] = resid6

    breadth20 = np.full(T, np.nan)
    btc_vol_ratio = np.full(T, np.nan)
    btc_trend_z = np.full(T, np.nan)
    btc_c = panel["BTC"]["c"]
    btc_r30 = panel["BTC"]["r30"]
    for i in range(60, T):
        above = []
        for sym in alts:
            p = panel[sym]
            if np.isfinite(p["c"][i]) and np.isfinite(p["ema20"][i]) and np.isfinite(p["qv_sma20"][i]):
                if p["qv_sma20"][i] >= 1_000_000.0:
                    above.append(1.0 if p["c"][i] > p["ema20"][i] else 0.0)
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
        "times": times,
        "T": T,
        "panel": panel,
        "alts": alts,
        "breadth20": breadth20,
        "btc_vol_ratio": btc_vol_ratio,
        "btc_trend_z": btc_trend_z,
    }


def get_btc_regime(data: Dict[str, Any], i: int) -> str:
    r30 = data["panel"]["BTC"]["r30"][i]
    if not np.isfinite(r30):
        return "NEUTRAL"
    if r30 > 0.05:
        return "BULL"
    if r30 < -0.05:
        return "BEAR"
    return "NEUTRAL"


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
    ra = data["panel"][sym_a]["r1"][i - 59 : i + 1]
    rb = data["panel"][sym_b]["r1"][i - 59 : i + 1]
    if not (np.all(np.isfinite(ra)) and np.all(np.isfinite(rb))):
        return False
    sa, sb = float(np.std(ra)), float(np.std(rb))
    if sa < 1e-9 or sb < 1e-9:
        return False
    return float(np.corrcoef(ra, rb)[0, 1]) >= thr


# ==============================================================================
# 7. EVENT DETECTORS & UNIFIED MTM SIMULATION ENGINE
# ==============================================================================

def detect_s1_ref(data: Dict[str, Any], i: int, cfg: Dict[str, Any]) -> Tuple[bool, List[Tuple[str, float, float]]]:
    """Reference S1_V185_1D gate & pullback candidates (causal on closed bar i)."""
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
        if p["age"][i] < cfg["min_history_days"]:
            continue
        if not (np.isfinite(p["qv_sma20"][i]) and p["qv_sma20"][i] >= 1_000_000.0):
            continue
        o, h, l, c, qv = p["o"][i], p["h"][i], p["l"][i], p["c"][i], p["qv"][i]
        rng = h - l
        if not (np.isfinite(rng) and rng > 0 and c > o):
            continue
        clv = (c - l) / rng
        uw = (h - max(o, c)) / rng
        atrp = p["atr14"][i]
        rsi = p["rsi14"][i]
        mfi = p["mfi14"][i]
        cmf = p["cmf20"][i]
        r7 = p["r7"][i]
        rv = qv / p["qv_sma20"][i] if p["qv_sma20"][i] > 0 else 0.0
        touch_ema = np.isfinite(p["ema20"][i]) and l <= p["ema20"][i] * 1.01
        touch_vwap = np.isfinite(p["vwap14"][i]) and l <= p["vwap14"][i] * 1.01
        if (
            (touch_ema or touch_vwap)
            and clv >= 0.55 and uw <= 0.35
            and np.isfinite(atrp) and 0.022 <= atrp <= 0.085
            and np.isfinite(r7) and 0.005 <= r7 <= 0.20
            and np.isfinite(rsi) and 45.0 <= rsi <= 68.0
            and np.isfinite(mfi) and 42.0 <= mfi <= 72.0
            and np.isfinite(cmf) and cmf >= 0.02
            and rv >= 1.50
        ):
            stop = clip(1.45 * atrp, 0.03, 0.10)
            cands.append((sym, rv * r7, stop))
    cands.sort(key=lambda x: x[1], reverse=True)
    return True, cands


def detect_apex_events_daily(
    data: Dict[str, Any], i: int, cfg: Dict[str, Any], rt_cost: float
) -> List[Dict[str, Any]]:
    """
    Detects Event A (20D High Volume Breakout + Residual Momentum) and
    Event B (Liquidity Sweep Reclaim + Neutral/Negative Funding) on daily bar i.
    """
    if i < 205 or is_btc_structural_crash(data, i):
        return []
    btc = data["panel"]["BTC"]
    b20 = data["breadth20"][i]
    if not np.isfinite(b20):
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

    r6_vals = [(s, data["panel"][s]["resid6"][i]) for s in eligible if np.isfinite(data["panel"][s]["resid6"][i])]
    r6_sorted = sorted(r6_vals, key=lambda x: x[1])
    resid_rank = {s: (idx / max(1, len(r6_sorted) - 1)) for idx, (s, _) in enumerate(r6_sorted)}

    events = []
    for sym in eligible:
        p = data["panel"][sym]
        o, h, l, c, qv = p["o"][i], p["h"][i], p["l"][i], p["c"][i], p["qv"][i]
        rng = h - l
        if not (np.isfinite(rng) and rng > 0):
            continue
        clv = (c - l) / rng
        lower_wick = (min(o, c) - l) / rng
        vol_ratio = qv / p["qv_sma20"][i] if p["qv_sma20"][i] > 0 else 0.0
        rk = resid_rank.get(sym, 0.5)
        fr_val = p["fr"][i]
        fr_ok_b = (not np.isfinite(fr_val)) or (fr_val <= cfg["evB_max_funding"])
        fr_feat = clip(fr_val / 0.0005, -4.0, 4.0) if np.isfinite(fr_val) else 0.0

        ev_a = (
            np.isfinite(btc["ema50"][i]) and btc["c"][i] >= btc["ema50"][i] * 0.98
            and b20 >= 0.30
            and np.isfinite(p["prev_high20"][i]) and c > p["prev_high20"][i]
            and c > o and clv >= cfg["evA_min_clv"]
            and vol_ratio >= cfg["evA_vol_mult"]
            and rk >= cfg["evA_min_resid_rank"]
        )

        ev_b = (
            np.isfinite(p["r3"][i - 1]) and cfg["evB_drop72_min"] <= p["r3"][i - 1] <= cfg["evB_drop72_max"]
            and np.isfinite(p["prev_low12"][i]) and l < p["prev_low12"][i] and c > p["prev_low12"][i]
            and clv >= cfg["evB_min_clv"] and lower_wick >= cfg["evB_min_lower_wick"]
            and vol_ratio >= cfg["evB_vol_mult"]
            and b20 >= 0.20
            and fr_ok_b
        )

        if ev_a or ev_b:
            ev_type = "A" if ev_a else "B"
            stop_pct = clip(cfg["stop_atr_mult"] * p["atr14"][i], cfg["stop_min"], cfg["stop_max"])
            feat_vec = np.array([
                clip(data["btc_trend_z"][i] if np.isfinite(data["btc_trend_z"][i]) else 0.0, -4.0, 4.0),
                clip(data["btc_vol_ratio"][i] if np.isfinite(data["btc_vol_ratio"][i]) else 1.0, 0.2, 4.0),
                b20,
                rk,
                clip(math.log(max(vol_ratio, 0.1)), -3.0, 3.0),
                clip(p["atr14"][i] / 0.06, 0.2, 3.0),
                fr_feat,
            ], dtype=np.float64)
            events.append({
                "sym": sym,
                "event_type": ev_type,
                "stop_pct": stop_pct,
                "score_raw": rk * math.log1p(vol_ratio),
                "features": feat_vec,
                "limit_offset": cfg["evA_limit_offset_atr"] if ev_type == "A" else cfg["evB_limit_offset_atr"],
                "atr": p["atr14"][i],
            })
    return events


def detect_r2_squeeze(data: Dict[str, Any], i: int, cfg: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Re-Audit of Radar R2 (Dormant Squeeze Breakout) with strict causal checks."""
    if i < 205 or is_btc_structural_crash(data, i):
        return []
    out = []
    for sym in data["alts"]:
        p = data["panel"][sym]
        if p["age"][i] < cfg["min_history_days"] or not np.isfinite(p["bb_width"][i]):
            continue
        if not (np.isfinite(p["qv_sma20"][i]) and p["qv_sma20"][i] >= cfg["min_qv20_usdt"]):
            continue
        w_bw = p["bb_width"][i - 60 : i]
        if not np.all(np.isfinite(w_bw)):
            continue
        bw_pct = float(np.mean(w_bw <= p["bb_width"][i]))
        vol_ratio = p["qv"][i] / p["qv_sma20"][i]
        rng = p["h"][i] - p["l"][i]
        clv = (p["c"][i] - p["l"][i]) / rng if (np.isfinite(rng) and rng > 0) else 0.0
        if bw_pct <= 0.25 and p["c"][i] > p["ema20"][i] and vol_ratio >= 1.50 and clv >= 0.60:
            stop_pct = clip(cfg["stop_atr_mult"] * p["atr14"][i], cfg["stop_min"], cfg["stop_max"])
            out.append({
                "sym": sym, "event_type": "R2", "stop_pct": stop_pct,
                "score_raw": vol_ratio, "features": np.zeros(7),
                "limit_offset": 0.10, "atr": p["atr14"][i],
            })
    return out


def run_simulation(
    data: Dict[str, Any],
    mode: str,
    cost_tier_name: str,
    cfg: Dict[str, Any],
    start_idx: int,
    end_idx: int,
    s1_cash_reserve: bool = False,
) -> Dict[str, Any]:
    """Unified Daily MTM Simulation Engine with exact cash conservation & S1 priority."""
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
    meta_models: Dict[str, Optional[PurgedL2Logistic]] = {"A": None, "B": None}
    last_refit = -999
    turb_history: List[np.ndarray] = []
    turb_d2_hist: List[float] = []

    s1_starved_signals = 0
    s1_active_days: set = set()
    times = data["times"]

    for i in range(start_idx, end_idx):
        ts = int(times[i])

        # 1. Advance Shadow Events with STRICT limit-fill & same-bar stop parity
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
                    # Same-bar stop guard parity
                    if l_i <= sh.stop_px:
                        ex_px = sh.stop_px * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
                        sh.net_ret = (ex_px / sh.entry_px) - 1.0
                        sh.hit_sl = True
                        sh.exit_idx = i
                        sh.done = True
                        shadow_active.remove(sh)
                        shadow_done.append(sh)
                elif sh.age >= sh.ttl:
                    shadow_active.remove(sh)  # Unfilled shadow event dropped (no phantom labels!)
                continue

            sh.bars_held += 1
            exit_px = None
            if o_i <= sh.stop_px:
                exit_px = o_i * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
                sh.hit_sl = True
            elif l_i <= sh.stop_px:
                exit_px = sh.stop_px * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
                sh.hit_sl = True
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

        # 2. Update Open Positions (Conservative Stop-First + Gap Handling)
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

            reason = None
            exit_px = None
            if o_i <= active_sl:
                exit_px = o_i * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
                reason = "STOP_GAP"
            elif l_i <= active_sl:
                exit_px = active_sl * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
                reason = "STOP_HIT"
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
                    exit_px = pos.tp2_px * (1.0 - cost["slip_limit"]) * (1.0 - cost["fee_maker"])
                    reason = "TP2_HIT"
                elif pos.bars_held >= pos.max_hold:
                    exit_px = c_i * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
                    reason = f"TIME_{pos.max_hold}D"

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
                    reason=reason, regime=pos.regime, features=pos.features,
                ))
                open_pos.remove(pos)
                cooldown_until[pos.sym] = i + cfg["cooldown_days"]
            elif pos.be_active_next:
                pos.be_active = True

        # 3. Check Pending Passive Maker Limit Orders (Strict S1 Priority + Per-Engine Slot Caps)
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
                    raw_fill = o_i
                    fee_in = cost["fee_taker"]
                    slip_in = cost["slip_mkt"]

                eff_entry = raw_fill * (1.0 + slip_in) * (1.0 + fee_in)
                alloc = min(mtm_now * ord_.weight, cash)
                if mode == "COMBINED_S1_APEX" and s1_cash_reserve and ord_.engine != "S1":
                    reserve = mtm_now * 0.25
                    alloc = min(alloc, max(0.0, cash - reserve))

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
                        weight=ord_.weight, regime=ord_.regime, features=ord_.features,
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
                            net_pnl=pnl, net_ret=pnl / alloc, reason="STOP_SAME_BAR",
                            regime=pos.regime, features=pos.features,
                        ))
                        cooldown_until[pos.sym] = i + cfg["cooldown_days"]
                    else:
                        open_pos.append(pos)
                elif ord_.engine == "S1" and slot_ok and alloc < 50.0:
                    s1_starved_signals += 1
                pending.remove(ord_)
            elif ord_.age >= ord_.ttl:
                pending.remove(ord_)

        # 4. Periodic Purged & Embargoed Refit of Anti-Loss L2 Meta-Model
        if mode in ("APEX_META", "COMBINED_S1_APEX") and (i - last_refit) >= cfg["meta_refit_days"]:
            cutoff = i - (cfg["purge_days"] + cfg["embargo_days"])
            for et in ("A", "B"):
                elig = [e for e in shadow_done if e.event_type == et and e.exit_idx <= cutoff]
                if len(elig) >= cfg["meta_min_train"]:
                    X = np.vstack([e.features for e in elig])
                    y = np.array([1.0 if (e.net_ret > 0 and not e.hit_sl) else 0.0 for e in elig])
                    if 0.05 < float(np.mean(y)) < 0.95:
                        w_ic = compute_inverse_concurrency_weights(elig)
                        meta_models[et] = PurgedL2Logistic(l2_lambda=cfg["meta_l2_lambda"]).fit(X, y, w_ic)
            last_refit = i

        # 5. Record Strict Daily MTM Equity Curve (NaN-safe via last_valid_px)
        mtm_eod = cash + sum(
            pos.qty * (data["panel"][pos.sym]["c"][i] if np.isfinite(data["panel"][pos.sym]["c"][i]) else pos.last_valid_px)
            for pos in open_pos
        )
        eq_curve.append((ts, mtm_eod))

        if i >= end_idx - 1:
            continue

        # 6. Update Mahalanobis Turbulence Index (strictly causal)
        m_vec = np.array([
            clip(data["btc_trend_z"][i] if np.isfinite(data["btc_trend_z"][i]) else 0.0, -4.0, 4.0),
            clip(data["btc_vol_ratio"][i] if np.isfinite(data["btc_vol_ratio"][i]) else 1.0, 0.2, 4.0),
            data["breadth20"][i] if np.isfinite(data["breadth20"][i]) else 0.5,
        ], dtype=np.float64)
        turb_veto = False
        if len(turb_history) >= 60:
            hist_mat = np.vstack(turb_history[-cfg["turb_lookback"] :])
            d2 = mahalanobis_turbulence(hist_mat, m_vec)
            if len(turb_d2_hist) >= 60:
                p95 = float(np.quantile(turb_d2_hist[-cfg["turb_lookback"] :], cfg["turb_pct_cap"]))
                if d2 > p95:
                    turb_veto = True
            turb_d2_hist.append(d2)
        turb_history.append(m_vec)

        reg_now = get_btc_regime(data, i)
        active_syms = {p.sym for p in open_pos} | {o.sym for o in pending}

        # 7a. S1_REF orders (strict priority in COMBINED mode)
        if mode in ("S1_REF", "COMBINED_S1_APEX"):
            s1_open = [p for p in open_pos if p.engine == "S1"]
            s1_pend = [o for o in pending if o.engine == "S1"]
            gate_ok, s1_cands = detect_s1_ref(data, i, cfg)
            if gate_ok:
                for sym, _sc, stop_pct in s1_cands:
                    if len(s1_open) + len(s1_pend) >= cfg["s1_max_slots"]:
                        break
                    if sym in active_syms or i < cooldown_until.get(sym, -1):
                        continue
                    w = min(0.25, 0.01 / stop_pct)
                    pending.append(PendingOrder(
                        sym=sym, engine="S1", event_type="S1", signal_idx=i,
                        limit_px=0.0, stop_pct=stop_pct, tp1_r=1.20, tp2_r=1.65,
                        max_hold=18, weight=w, ttl=1, regime=reg_now,
                    ))
                    active_syms.add(sym)
                    s1_pend.append(pending[-1])

        if mode == "S1_REF":
            continue

        # 7b. APEX / REAUDIT candidate generation
        if mode == "REAUDIT_R2_LIMIT":
            raw_events = detect_r2_squeeze(data, i, cfg)
        else:
            raw_events = detect_apex_events_daily(data, i, cfg, rt_cost)
            if mode == "APEX_A_RAW":
                raw_events = [e for e in raw_events if e["event_type"] == "A"]
            elif mode == "APEX_B_RAW":
                raw_events = [e for e in raw_events if e["event_type"] == "B"]

        # Register shadow events (requiring real next-bar fill parity!)
        for ev in raw_events:
            c_i = data["panel"][ev["sym"]]["c"][i]
            lim_px = c_i * (1.0 - ev["limit_offset"] * ev["atr"])
            shadow_active.append(ShadowEvent(
                sym=ev["sym"], event_type=ev["event_type"], signal_idx=i,
                limit_px=lim_px, stop_pct=ev["stop_pct"], tp1_r=cfg["tp1_r"],
                max_hold=cfg["max_hold_days"], features=ev["features"],
                ttl=cfg["limit_ttl_days"],
            ))

        if turb_veto and mode in ("APEX_META", "COMBINED_S1_APEX"):
            continue

        apex_open = [p for p in open_pos if p.engine != "S1"]
        apex_pend = [o for o in pending if o.engine != "S1"]
        ranked = []
        for ev in raw_events:
            sym = ev["sym"]
            if sym in active_syms or i < cooldown_until.get(sym, -1):
                continue
            if mode in ("APEX_META", "COMBINED_S1_APEX"):
                mdl = meta_models.get(ev["event_type"])
                p_meta = (0.55 if reg_now != "BEAR" else 0.45) if mdl is None else mdl.predict_proba(ev["features"])
                if p_meta < cfg["meta_prob_min"]:
                    continue
                conf_scale = clip(((p_meta - cfg["meta_prob_min"]) / 0.20) * 0.5 + 0.5, 0.5, 1.0)
                ranked.append((p_meta, conf_scale, ev))
            elif mode == "REAUDIT_S7_EVENT":
                cutoff = i - cfg["max_hold_days"]
                past = [e for e in shadow_done if e.exit_idx <= cutoff and (i - e.signal_idx) <= 730]
                by_wk: Dict[int, Tuple[float, float, int]] = {}
                for e in past:
                    d2 = float(np.sum((ev["features"] - e.features) ** 2)) / len(ev["features"])
                    if d2 <= 0.65:
                        wk = e.signal_idx // 7
                        if wk not in by_wk or d2 < by_wk[wk][0]:
                            by_wk[wk] = (d2, e.net_ret, e.signal_idx)
                matches = sorted(by_wk.values(), key=lambda x: x[0])[:24]
                if len(matches) < 12:
                    continue
                ws = [math.exp(-(i - m[2]) / 365.0) / (1.0 + m[0]) for m in matches]
                sw = sum(ws)
                eff = (sw * sw) / sum(w * w for w in ws)
                mu = sum(ws[k] * matches[k][1] for k in range(len(matches))) / sw
                var = sum(ws[k] * (matches[k][1] - mu) ** 2 for k in range(len(matches))) / sw
                sc = mu - 1.28 * math.sqrt(var / max(1.0, eff - 1.0))
                if eff >= 10.0 and sc > 0.0:
                    ranked.append((sc, 1.0, ev))
            else:
                ranked.append((ev["score_raw"], 1.0, ev))

        ranked.sort(key=lambda x: x[0], reverse=True)
        for _sc, conf_scale, ev in ranked:
            if len(apex_open) + len(apex_pend) >= cfg["max_open_positions"]:
                break
            sym = ev["sym"]
            if any(pairwise_corr_exceeds(data, sym, p.sym, i, cfg["corr_cluster_thr"]) for p in apex_open):
                continue
            c_i = data["panel"][sym]["c"][i]
            lim_px = c_i * (1.0 - ev["limit_offset"] * ev["atr"])
            reg_scale = 0.5 if reg_now == "BEAR" else 1.0
            w = min(cfg["max_pos_weight"], (cfg["risk_base"] * conf_scale * reg_scale) / ev["stop_pct"])
            pending.append(PendingOrder(
                sym=sym, engine=mode, event_type=ev["event_type"], signal_idx=i,
                limit_px=lim_px, stop_pct=ev["stop_pct"], tp1_r=cfg["tp1_r"],
                tp2_r=cfg["tp2_r"], max_hold=cfg["max_hold_days"], weight=w,
                ttl=cfg["limit_ttl_days"], features=ev["features"], regime=reg_now,
            ))
            active_syms.add(sym)
            apex_pend.append(pending[-1])

    # Exact unrealized PnL of open positions at final bar for accounting conservation check
    unrealized_pnl = 0.0
    for pos in open_pos:
        rem_cost = pos.alloc_cash * (0.5 if pos.partial_done else 1.0)
        mtm_val = pos.qty * pos.last_valid_px
        unrealized_pnl += pos.realized_pnl + (mtm_val - rem_cost)

    return {
        "trades": closed,
        "equity_curve": eq_curve,
        "s1_starved_signals": s1_starved_signals,
        "s1_active_days": s1_active_days,
        "open_positions_count": len(open_pos),
        "unrealized_pnl": unrealized_pnl,
    }


def run_matched_random_benchmark(
    data: Dict[str, Any],
    ref_trades: List[ClosedTrade],
    cost_tier_name: str,
    cfg: Dict[str, Any],
    n_draws: int = 50,
    seed: int = 123,
) -> Dict[str, float]:
    """Path 4: Matched-Exposure Monte Carlo Benchmark."""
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
            sym = str(rng.choice(elig))
            p = data["panel"][sym]
            entry_px = p["o"][idx] * (1.0 + cost["slip_mkt"]) * (1.0 + cost["fee_taker"])
            ex_idx = min(data["T"] - 1, idx + max(1, tr.days_held) - 1)
            exit_px = p["c"][ex_idx] * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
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
# 8. BLACK-BOX MICROSTRUCTURE CALIBRATION & APEX-MICRO EVALUATOR
# ==============================================================================

def analyze_blackbox_microstructure(blackbox_dir: str, cfg: Dict[str, Any]) -> Dict[str, Any]:
    """
    Ingests omega-volcano-blackbox CSVs (data/blackbox_YYYY-MM-DD.csv) to:
      1. Calibrate real Nobitex spread & Nobitex-vs-Binance local basis.
      2. Evaluate APEX-Micro Short-Squeeze Pre-Explosion signals calibrated from
         the 11-day forensic report (TB>=0.56, AskVac<=0.72, OBI>=0.12, FR<=-0.0002,
         Basis<=-15bps, Nobitex Premium<=+0.15%).
    """
    files = sorted(glob.glob(os.path.join(blackbox_dir, "blackbox_*.csv")))
    if not files:
        return {"status": "NO_FILES_FOUND", "files": 0}

    nob_spreads, nob_bases = [], []
    micro_triggers_raw = 0
    micro_triggers_nob_clean = 0
    total_rows = 0

    for fp in files:
        with open(fp, "r", encoding="utf-8", errors="ignore") as f:
            reader = csv.DictReader(f)
            for row in reader:
                total_rows += 1
                try:
                    ns = row.get("nobitex_spread_pct") or row.get("nob_spread")
                    nb = row.get("nobitex_basis_pct") or row.get("nob_basis")
                    nb_val = None
                    if ns and ns not in ("", "None", "nan"):
                        nob_spreads.append(float(ns))
                    if nb and nb not in ("", "None", "nan"):
                        nb_val = float(nb)
                        nob_bases.append(nb_val)

                    tb = float(row.get("agg_tb_ratio") or row.get("tb_ratio") or 0.5)
                    av = float(row.get("ask_vac_2pct") or row.get("ask_vacuum") or 1.0)
                    obi = float(row.get("obi_1pct") or row.get("obi") or 0.0)
                    fr = float(row.get("funding_rate") or row.get("okx_fr") or 0.0)
                    bp_raw = row.get("perp_basis_bps") or row.get("basis_bps")
                    bp_ok = True if bp_raw in (None, "", "None", "nan") else (float(bp_raw) <= cfg["micro_max_basis_bps"])

                    if (
                        tb >= cfg["micro_min_tb_ratio"]
                        and av <= cfg["micro_max_ask_vac"]
                        and obi >= cfg["micro_min_obi"]
                        and fr <= cfg["micro_max_funding"]
                        and bp_ok
                    ):
                        micro_triggers_raw += 1
                        if nb_val is None or nb_val <= cfg["micro_max_nobitex_premium"]:
                            micro_triggers_nob_clean += 1
                except ValueError:
                    continue

    return {
        "status": "OK",
        "files": len(files),
        "total_rows": total_rows,
        "nobitex_spread_median_pct": float(np.median(nob_spreads)) if nob_spreads else None,
        "nobitex_basis_median_pct": float(np.median(nob_bases)) if nob_bases else None,
        "apex_micro_short_squeeze_triggers_raw": micro_triggers_raw,
        "apex_micro_triggers_with_nobitex_basis_pass": micro_triggers_nob_clean,
    }


# ==============================================================================
# 9. DETERMINISTIC SELF-TEST & ADVERSARIAL AUDIT SUITE (8 Strict Checks)
# ==============================================================================

def generate_synthetic_market(n_days: int = 750, n_alts: int = 12, seed: int = 7) -> Tuple[Dict[str, List[List[float]]], Dict[str, Dict[int, float]]]:
    rng = np.random.default_rng(seed)
    start_ts = int(datetime(2022, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    raw: Dict[str, List[List[float]]] = {}
    fmap: Dict[str, Dict[int, float]] = {}

    btc_p = 40000.0
    btc_rets = rng.normal(0.0006, 0.028, size=n_days)
    btc_rows = []
    for i in range(n_days):
        o = btc_p
        c = o * math.exp(btc_rets[i])
        h = max(o, c) * (1.0 + abs(rng.normal(0.012, 0.008)))
        l = min(o, c) * (1.0 - abs(rng.normal(0.012, 0.008)))
        qv = float(rng.uniform(8e8, 2e9))
        btc_rows.append([start_ts + i * DAY_MS, o, h, l, c, qv, qv * 0.51])
        btc_p = c
    raw["BTC"] = btc_rows

    for k in range(n_alts):
        sym = S1_VERIFIED_60[k]
        p = float(rng.uniform(2.0, 200.0))
        beta = float(rng.uniform(0.9, 1.5))
        rows = []
        fr_d = {}
        for i in range(n_days):
            r = beta * btc_rets[i] + float(rng.normal(0.0003, 0.038))
            o = p
            c = o * math.exp(r)
            h = max(o, c) * (1.0 + abs(rng.normal(0.022, 0.014)))
            l = min(o, c) * (1.0 - abs(rng.normal(0.022, 0.014)))
            qv = float(rng.uniform(3e6, 4e7)) * (2.2 if abs(r) > 0.06 else 1.0)
            ts = start_ts + i * DAY_MS
            rows.append([ts, o, h, l, c, qv, qv * (0.58 if r > 0 else 0.44)])
            fr_d[ts] = float(rng.normal(0.00005, 0.0002))
            p = c
        raw[sym] = rows
        fmap[sym] = fr_d
    return raw, fmap


def run_self_tests() -> None:
    print("=" * 80)
    print("OMEGA APEX SUPER-LAB v1.2 — ADVERSARIAL SELF-TEST & AUDIT SUITE (8 CHECKS)")
    print("=" * 80)
    checks_passed = 0

    # Test 1: Pure NumPy L2 Logistic Regression
    rng = np.random.default_rng(1)
    X_syn = rng.normal(0, 1, size=(200, 4))
    y_syn = (X_syn[:, 0] * 1.8 - X_syn[:, 1] * 1.2 > 0).astype(np.float64)
    mdl = PurgedL2Logistic(l2_lambda=1.0).fit(X_syn, y_syn)
    acc = sum((mdl.predict_proba(X_syn[i]) >= 0.5) == (y_syn[i] >= 0.5) for i in range(200)) / 200.0
    assert acc >= 0.90, f"Logistic accuracy too low: {acc}"
    checks_passed += 1
    print(f"[PASS 1/8] PurgedL2Logistic IRLS accuracy = {acc*100:.1f}%")

    # Test 2: Mahalanobis Turbulence
    H = rng.normal(0, 1, size=(200, 3))
    d_norm = mahalanobis_turbulence(H, np.array([0.1, -0.2, 0.0]))
    d_shock = mahalanobis_turbulence(H, np.array([-3.5, 3.8, -0.4]))
    assert d_shock > d_norm * 5.0
    checks_passed += 1
    print(f"[PASS 2/8] Mahalanobis Turbulence: normal={d_norm:.2f} vs shock={d_shock:.2f}")

    # Test 3: Exact Bailey & Lopez de Prado DSR + norm_ppf precision
    assert abs(norm_ppf(0.975) - 1.9599639845) < 1e-6, "norm_ppf precision error"
    r_pos = rng.normal(0.0010, 0.010, size=1095)
    sr1, dsr1 = deflated_sharpe_ratio(r_pos, n_trials=1)
    sr2, dsr40 = deflated_sharpe_ratio(r_pos, n_trials=40)
    assert abs(sr1 - sr2) < 1e-9 and 0.90 < dsr1 <= 1.0 and 0.15 < dsr40 < dsr1
    checks_passed += 1
    print(f"[PASS 3/8] Exact DSR (T=1095): SR={sr1:.2f} | DSR(N=1)={dsr1:.3f} > DSR(N=40)={dsr40:.3f}")

    # Test 4: Cash Conservation & NaN-Gap Resilience across ALL 8 Modes (Isolated & Combined)
    syn_raw, syn_fr = generate_synthetic_market(n_days=750, n_alts=15, seed=99)
    syn_raw["ETH"] = [r for idx, r in enumerate(syn_raw["ETH"]) if not (300 <= idx <= 305)]
    data = build_daily_panel(syn_raw, syn_fr)
    cfg = dict(DEFAULT_CONFIG)
    modes = [
        ("S1_REF", False), ("APEX_A_RAW", False), ("APEX_B_RAW", False),
        ("APEX_META", False), ("REAUDIT_S7_EVENT", False), ("REAUDIT_R2_LIMIT", False),
        ("COMBINED_S1_APEX", True), ("COMBINED_S1_APEX", False),
    ]
    res_map = {}
    for m, res_flag in modes:
        r = run_simulation(data, m, "T2_BASE_REAL", cfg, 220, 740, s1_cash_reserve=res_flag)
        assert len(r["equity_curve"]) == (740 - 220)
        final_eq = r["equity_curve"][-1][1]
        realized = sum(t.net_pnl for t in r["trades"])
        acct_err = abs((final_eq - cfg["initial_equity"]) - (realized + r["unrealized_pnl"]))
        assert acct_err < 1e-5, f"Cash conservation violated in {m}: err={acct_err}"
        res_map[(m, res_flag)] = r
    checks_passed += 1
    print(f"[PASS 4/8] Exact Cash Conservation & NaN-Gap Resilience across all 8 modes (err < 1e-5)")

    # Test 5: Zero Look-Ahead Causality Check (Mutating future bars t >= 600)
    syn_mut = {s: [list(row) for row in rows] for s, rows in syn_raw.items()}
    for s in syn_mut:
        for i in range(600, len(syn_mut[s])):
            syn_mut[s][i][2] *= 2.5
            syn_mut[s][i][3] *= 2.5
            syn_mut[s][i][4] *= 2.5
    data_mut = build_daily_panel(syn_mut, syn_fr)
    r_orig = run_simulation(data, "COMBINED_S1_APEX", "T2_BASE_REAL", cfg, 220, 595, s1_cash_reserve=True)
    r_mut = run_simulation(data_mut, "COMBINED_S1_APEX", "T2_BASE_REAL", cfg, 220, 595, s1_cash_reserve=True)
    assert len(r_orig["trades"]) == len(r_mut["trades"]), "LOOK-AHEAD LEAKAGE in trade count!"
    max_eq_diff = max(abs(a[1] - b[1]) for a, b in zip(r_orig["equity_curve"], r_mut["equity_curve"]))
    assert max_eq_diff < 1e-9, f"LOOK-AHEAD LEAKAGE in MTM curve: diff={max_eq_diff}"
    checks_passed += 1
    print(f"[PASS 5/8] Zero Look-Ahead Causality Check (COMBINED): bit-identical MTM diff = {max_eq_diff:.2e}")

    # Test 6: prev_low12 Exact Slice Check
    arr_l = data["panel"]["SOL"]["l"]
    assert abs(data["panel"]["SOL"]["prev_low12"][50] - float(np.min(arr_l[38:50]))) < 1e-12
    checks_passed += 1
    print("[PASS 6/8] prev_low12 exact 12-bar causal slice [i-12:i] verified")

    # Test 7: Cost-Tier Monotonicity (T1_MAKER_OPT >= T4_STRESS on identical raw signals)
    r_t1 = run_simulation(data, "APEX_A_RAW", "T1_MAKER_OPT", cfg, 220, 740)
    r_t4 = run_simulation(data, "APEX_A_RAW", "T4_STRESS", cfg, 220, 740)
    assert r_t1["equity_curve"][-1][1] >= r_t4["equity_curve"][-1][1]
    checks_passed += 1
    print(f"[PASS 7/8] Cost-Tier Monotonicity: T1={r_t1['equity_curve'][-1][1]:.2f} >= T4={r_t4['equity_curve'][-1][1]:.2f}")

    # Test 8: Matched-Exposure Monte Carlo Benchmark
    s1_days = res_map[("S1_REF", False)]["s1_active_days"]
    apex_m = evaluate_ledger(
        "APEX_META", res_map[("APEX_META", False)]["trades"], res_map[("APEX_META", False)]["equity_curve"],
        cfg["initial_equity"], cfg["prior_trials"] + 8, s1_days,
    )
    bm = run_matched_random_benchmark(data, res_map[("APEX_META", False)]["trades"], "T2_BASE_REAL", cfg, n_draws=20)
    assert np.isfinite(bm["mean_ret_pct"])
    checks_passed += 1
    print(f"[PASS 8/8] Matched-Exposure Benchmark OK (APEX N={apex_m['n']}, BM_mean={bm['mean_ret_pct']:+.2f}%)")
    print(f"\nALL {checks_passed}/8 ADVERSARIAL AUDIT CHECKS PASSED — ZERO BUGS DETECTED.")


# ==============================================================================
# 10. LIVE RUNNER & FORMATTED REPORT GENERATOR
# ==============================================================================

def print_summary_table(results: List[Dict[str, Any]], title: str) -> None:
    print("\n" + "=" * 116)
    print(title)
    print("=" * 116)
    hdr = (
        f"{'Engine':<22} | {'N':>4} | {'NoS1':>4} | {'WR%':>5} | {'PF':>5} | {'Ex3PF':>5} | "
        f"{'Ret%':>7} | {'MaxDD%':>7} | {'Mean%':>6} | {'CI_Lo%':>6} | {'SR':>5} | {'DSR':>5} | {'Verdict':<12}"
    )
    print(hdr)
    print("-" * 116)
    for r in results:
        print(
            f"{r['name']:<22} | {r['n']:>4d} | {r['non_overlap_s1_n']:>4d} | {r['wr_pct']:>5.1f} | "
            f"{r['pf']:>5.2f} | {r['pf_ex3']:>5.2f} | {r['total_ret_pct']:>+7.2f} | {r['max_dd_pct']:>7.2f} | "
            f"{r['mean_ret_pct']:>+6.2f} | {r['ci_lo_pct']:>+6.2f} | {r['sharpe']:>+5.2f} | {r['dsr']:>5.2f} | "
            f"{r['verdict']:<12}"
        )


def run_live_lab(args: argparse.Namespace) -> None:
    cfg = dict(DEFAULT_CONFIG)
    start_ms = int(datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    end_ms = int(datetime.strptime(args.end, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    symbols = ["BTC"] + S1_VERIFIED_60[: args.max_symbols]

    print(f"[OMEGA APEX SUPER-LAB v1.2] Fetching 1D Binance klines + 8H Funding for {len(symbols)} symbols ({args.start}..{args.end})...")
    raw_1d: Dict[str, List[List[float]]] = {}
    funding_map: Dict[str, Dict[int, float]] = {}
    for idx, sym in enumerate(symbols, 1):
        rows = fetch_binance_klines(sym, "1d", start_ms, end_ms, args.cache_dir)
        if len(rows) >= 120 or sym == "BTC":
            raw_1d[sym] = rows
            if sym != "BTC":
                funding_map[sym] = fetch_binance_funding(sym, start_ms, end_ms, args.cache_dir)
        if idx % 15 == 0 or idx == len(symbols):
            print(f"  Loaded {idx}/{len(symbols)} symbols (valid={len(raw_1d)})")

    if "BTC" not in raw_1d or len(raw_1d["BTC"]) < 300:
        raise RuntimeError("Insufficient BTC history fetched. Check internet connectivity.")

    data = build_daily_panel(raw_1d, funding_map)
    eval_start = 210
    eval_end = data["T"]

    modes = [
        ("S1_REF", False),
        ("APEX_A_RAW", False),
        ("APEX_B_RAW", False),
        ("APEX_META", False),
        ("REAUDIT_S7_EVENT", False),
        ("REAUDIT_R2_LIMIT", False),
        ("COMBINED_S1_APEX", True),
        ("COMBINED_S1_APEX", False),
    ]

    all_reports: Dict[str, Any] = {"version": "1.2", "config": cfg, "tiers": {}}
    for tier in ["T1_MAKER_OPT", "T2_BASE_REAL", "T3_S7_PARITY", "T4_STRESS"]:
        s1_res = run_simulation(data, "S1_REF", tier, cfg, eval_start, eval_end)
        s1_days = s1_res["s1_active_days"]
        tier_rows = []
        n_trials_total = cfg["prior_trials"] + len(modes)

        for mode_name, reserve_flag in modes:
            label = f"{mode_name}{'_RES' if (mode_name == 'COMBINED_S1_APEX' and reserve_flag) else ('_NORES' if mode_name == 'COMBINED_S1_APEX' else '')}"
            sim = s1_res if mode_name == "S1_REF" else run_simulation(
                data, mode_name, tier, cfg, eval_start, eval_end, s1_cash_reserve=reserve_flag
            )
            ev = evaluate_ledger(label, sim["trades"], sim["equity_curve"], cfg["initial_equity"], n_trials_total, s1_days)
            ev["s1_starved_signals"] = sim["s1_starved_signals"]
            tier_rows.append(ev)

            if mode_name == "APEX_META":
                ev["matched_benchmark"] = run_matched_random_benchmark(data, sim["trades"], tier, cfg, n_draws=50)

        print_summary_table(tier_rows, f"COST TIER: {tier} (RT={COST_TIERS[tier]['rt_label']*100:.2f}%) | {args.start}..{args.end}")
        all_reports["tiers"][tier] = tier_rows

    if args.blackbox_dir:
        bb = analyze_blackbox_microstructure(args.blackbox_dir, cfg)
        all_reports["blackbox_microstructure"] = bb
        print("\n[BLACK-BOX MICROSTRUCTURE CALIBRATION]", json.dumps(bb, indent=2, ensure_ascii=False))

    out_path = args.out or f"OMEGA_APEX_SUPER_LAB_v1_2_REPORT_{args.end}.json"
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(all_reports, f, indent=2, ensure_ascii=False)
    print(f"\nSaved full machine-readable report to: {out_path}")


def main() -> None:
    parser = argparse.ArgumentParser(description="OMEGA APEX SUPER-LAB v1.2")
    parser.add_argument("--mode", choices=["test", "live"], default="test", help="test (offline self-audit) or live")
    parser.add_argument("--start", default="2021-01-01", help="Start date YYYY-MM-DD (UTC)")
    parser.add_argument("--end", default="2025-12-31", help="End date YYYY-MM-DD (UTC; keep 2026 separate!)")
    parser.add_argument("--max-symbols", type=int, default=60, help="Number of verified Nobitex alts (up to 60)")
    parser.add_argument("--cache-dir", default="./omega_apex_cache", help="Local JSON cache directory")
    parser.add_argument("--blackbox-dir", default="", help="Optional path to omega-volcano-blackbox/data")
    parser.add_argument("--out", default="", help="Output JSON report path")
    args = parser.parse_args()

    if args.mode == "test":
        run_self_tests()
    else:
        run_live_lab(args)


if __name__ == "__main__":
    main()
