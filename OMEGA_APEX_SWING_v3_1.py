#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
================================================================================
OMEGA APEX SWING LAB v3.1 — Isolated 1D Swing Super-Engine (Timing vs Selection)
================================================================================
Built strictly from the v2.1 5-year 60-symbol empirical breakthrough:
  - Kept the Gold Risk-On Timing Gate (BTC >= EMA50*0.98, BTC_30d >= -5% Bear-Lock,
    Breadth20 >= 30%, and >=1 symbol firing a 20D-high volume breakout ignition).
  - Dropped Mahalanobis 95% (cut -11% of Bull gains) & retired S7 k-NN (NO-GO).
  - Tests 3 orthogonal Symbol Selectors on the EXACT same Risk-On Ignition days
    to beat the +1.86%/trade Matched-Exposure Random Benchmark:
      1. APEX_V2_BREAKOUT_BL:  Original 20D-high breakout + Bear-Lock only
      2. APEX_V3_FRESH_COIL:   Non-extended fresh leaders near EMA20 (0%..+6%
                               above EMA20, green CLV>=0.55, vol>=1.15x, top resid)
      3. APEX_V3_UNEXT_ROT:    Unextended relative-volume leaders (C > EMA20,
                               3-day gain <= +8%, highest VolRatio * ResidRank)
  - Evaluates S1_REF + COMBINED_S1_V3_FRESH + COMBINED_S1_V3_ROT on shared $5,000
    Daily MTM ledger with 1-slot S1 Cash Reserve across 4 Nobitex cost tiers.

Usage:
  Offline self-test:
    python3 OMEGA_APEX_SWING_v3_1.py --mode test

  Live 5-year 60-symbol run:
    python3 OMEGA_APEX_SWING_v3_1.py --mode live --start 2021-01-01 --end 2025-12-31
================================================================================
"""

from __future__ import annotations

import argparse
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
    "bear_lock_btc_r30": -0.05,
    "min_breadth20": 0.30,
    # Risk, Exit & Sizing
    "stop_atr_mult": 2.0,
    "stop_min": 0.035,
    "stop_max": 0.120,
    "tp1_r": 1.50,
    "be_r": 0.20,
    "tp2_r": 2.50,
    "max_hold_days": 5,
    "limit_ttl_days": 1,
    "limit_offset_atr": 0.12,
    "cooldown_days": 3,
    "risk_base": 0.0075,
    "max_pos_weight": 0.20,
    "max_open_positions": 3,
    "s1_max_slots": 4,
    "corr_cluster_thr": 0.75,
    "prior_trials": 48,
}

DAY_MS = 86_400_000


def ts_to_iso(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")


def clip(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def http_get_json(url: str, timeout: int = 20, retries: int = 3) -> Any:
    headers = {"User-Agent": "OMEGA-APEX-SWING/3.0"}
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except Exception as e:
            if attempt == retries - 1:
                raise RuntimeError(f"HTTP fetch failed for {url}: {e}") from e
            time.sleep(1.0 * (attempt + 1))


def fetch_binance_klines(symbol: str, interval: str, start_ms: int, end_ms: int, cache_dir: str) -> List[List[float]]:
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
            url = f"{base_url}/api/v3/klines?symbol={bin_sym}&interval={interval}&startTime={cur}&endTime={end_ms}&limit=1000"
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
            o, h, l, c, qv = float(k[1]), float(k[2]), float(k[3]), float(k[4]), float(k[7])
            if l > 0 and h >= max(o, c) and l <= min(o, c) and qv >= 0:
                rows.append([ot, o, h, l, c, qv])
        last_ot = int(batch[-1][0])
        if last_ot <= cur or len(batch) < 1000:
            break
        cur = last_ot + DAY_MS
        time.sleep(0.05)
    seen = {int(r[0]): r for r in rows}
    out = [seen[k] for k in sorted(seen.keys())]
    with open(cache_path, "w", encoding="utf-8") as f:
        json.dump(out, f)
    return out


# --- Indicators ---
def compute_ema(arr: np.ndarray, span: int) -> np.ndarray:
    out = np.full_like(arr, np.nan, dtype=np.float64)
    valid = np.where(np.isfinite(arr))[0]
    if len(valid) == 0:
        return out
    alpha = 2.0 / (span + 1.0)
    out[valid[0]] = arr[valid[0]]
    for i in range(valid[0] + 1, len(arr)):
        out[i] = (alpha * arr[i] + (1.0 - alpha) * out[i - 1]) if np.isfinite(arr[i]) else out[i - 1]
    return out


def compute_sma(arr: np.ndarray, win: int) -> np.ndarray:
    out = np.full_like(arr, np.nan, dtype=np.float64)
    if len(arr) < win:
        return out
    csum = np.cumsum(np.where(np.isfinite(arr), arr, 0.0))
    cnt = np.cumsum(np.isfinite(arr).astype(np.int32))
    for i in range(win - 1, len(arr)):
        if (cnt[i] - (cnt[i - win] if i >= win else 0)) == win:
            out[i] = (csum[i] - (csum[i - win] if i >= win else 0.0)) / win
    return out


def compute_atr_pct(h: np.ndarray, l: np.ndarray, c: np.ndarray, win: int = 14) -> np.ndarray:
    tr = np.full(len(c), np.nan, dtype=np.float64)
    for i in range(1, len(c)):
        if np.isfinite(h[i]) and np.isfinite(l[i]) and np.isfinite(c[i - 1]):
            tr[i] = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
    atr = compute_sma(tr, win)
    with np.errstate(divide="ignore", invalid="ignore"):
        return np.where((c > 0) & np.isfinite(atr), atr / c, np.nan)


def compute_rsi(c: np.ndarray, win: int = 14) -> np.ndarray:
    out = np.full(len(c), np.nan, dtype=np.float64)
    if len(c) <= win:
        return out
    diff = np.diff(c, prepend=np.nan)
    ag, al = compute_sma(np.where(diff > 0, diff, 0.0), win), compute_sma(np.where(diff < 0, -diff, 0.0), win)
    for i in range(win, len(c)):
        if np.isfinite(ag[i]) and np.isfinite(al[i]):
            out[i] = (100.0 if ag[i] > 0 else 50.0) if al[i] == 0 else (100.0 - 100.0 / (1.0 + ag[i] / al[i]))
    return out


def compute_vwap(h: np.ndarray, l: np.ndarray, c: np.ndarray, qv: np.ndarray, win: int = 14) -> np.ndarray:
    out, tp = np.full(len(c), np.nan, dtype=np.float64), (h + l + c) / 3.0
    for i in range(win - 1, len(c)):
        wt, wq = tp[i - win + 1 : i + 1], qv[i - win + 1 : i + 1]
        if np.all(np.isfinite(wt)) and np.all(np.isfinite(wq)) and float(np.sum(wq)) > 0:
            out[i] = float(np.sum(wt * wq)) / float(np.sum(wq))
    return out


def compute_mfi(h: np.ndarray, l: np.ndarray, c: np.ndarray, qv: np.ndarray, win: int = 14) -> np.ndarray:
    n = len(c)
    out, tp = np.full(n, np.nan, dtype=np.float64), (h + l + c) / 3.0
    pos, neg = np.zeros(n), np.zeros(n)
    for i in range(1, n):
        if np.isfinite(tp[i]) and np.isfinite(tp[i - 1]) and np.isfinite(qv[i]):
            if tp[i] > tp[i - 1]:
                pos[i] = qv[i]
            elif tp[i] < tp[i - 1]:
                neg[i] = qv[i]
    for i in range(win, n):
        sp, sn = float(np.sum(pos[i - win + 1 : i + 1])), float(np.sum(neg[i - win + 1 : i + 1]))
        out[i] = (100.0 if sp > 0 else 50.0) if sn == 0 else (100.0 - 100.0 / (1.0 + sp / sn))
    return out


def compute_cmf(h: np.ndarray, l: np.ndarray, c: np.ndarray, qv: np.ndarray, win: int = 20) -> np.ndarray:
    n = len(c)
    out, mfv = np.full(n, np.nan, dtype=np.float64), np.full(n, np.nan, dtype=np.float64)
    for i in range(n):
        if np.isfinite(h[i]) and np.isfinite(l[i]) and np.isfinite(c[i]) and np.isfinite(qv[i]):
            rng = h[i] - l[i]
            mfv[i] = ((((c[i] - l[i]) - (h[i] - c[i])) / rng) if rng > 0 else 0.0) * qv[i]
    for i in range(win - 1, n):
        wm, wq = mfv[i - win + 1 : i + 1], qv[i - win + 1 : i + 1]
        if np.all(np.isfinite(wm)) and np.all(np.isfinite(wq)) and float(np.sum(wq)) > 0:
            out[i] = float(np.sum(wm)) / float(np.sum(wq))
    return out


# --- Data Structures & Metrics ---
@dataclass
class PendingOrder:
    sym: str
    engine: str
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
    entry_idx: int
    entry_ts: int
    entry_px: float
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
    if p < 0.02425:
        q = math.sqrt(-2.0 * math.log(p))
        return (((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q+c[5]) / (((((d[0]*q+d[1])*q+d[2])*q+d[3])*q)+1.0)
    if p <= 0.97575:
        q = p - 0.5; r = q * q
        return (((((a[0]*r+a[1])*r+a[2])*r+a[3])*r+a[4])*r+a[5])*q / ((((((b[0]*r+b[1])*r+b[2])*r+b[3])*r+b[4])*r)+1.0)
    q = math.sqrt(-2.0 * math.log(1.0 - p))
    return -(((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q+c[5]) / (((((d[0]*q+d[1])*q+d[2])*q+d[3])*q)+1.0)


def deflated_sharpe_ratio(daily_returns: np.ndarray, n_trials: int) -> Tuple[float, float]:
    r = daily_returns[np.isfinite(daily_returns)]
    t = len(r)
    if t < 30:
        return 0.0, 0.0
    sd = float(np.std(r, ddof=1))
    if sd < 1e-12:
        return 0.0, 0.0
    mu = float(np.mean(r))
    sr_d = mu / sd
    z = (r - mu) / sd
    skew, kurt = float(np.mean(z ** 3)), float(np.mean(z ** 4))
    euler, nt = 0.5772156649, max(1, int(n_trials))
    sr0_d = 0.0 if nt == 1 else (((1.0 - euler) * norm_ppf(1.0 - 1.0 / nt) + euler * norm_ppf(1.0 - 1.0 / (nt * math.e))) / math.sqrt(max(1, t - 1)))
    dv = (1.0 - skew * sr_d + ((kurt - 1.0) / 4.0) * (sr_d ** 2)) / max(1, t - 1)
    return sr_d * math.sqrt(365.0), (norm_cdf((sr_d - sr0_d) / math.sqrt(dv)) if dv > 0 else 0.0)


def weekly_cluster_bootstrap_ci(trades: List[ClosedTrade], n_boot: int = 500, seed: int = 42) -> Tuple[float, float, float]:
    if len(trades) < 5:
        m = float(np.mean([t.net_ret for t in trades])) if trades else 0.0
        return m, m, m
    clusters: Dict[int, List[float]] = defaultdict(list)
    for tr in trades:
        clusters[tr.entry_ts // (7 * DAY_MS)].append(tr.net_ret)
    wk_keys = list(clusters.keys())
    rng = np.random.default_rng(seed)
    means = [float(np.mean([r for wk in rng.choice(wk_keys, size=len(wk_keys), replace=True) for r in clusters[wk]])) for _ in range(n_boot)]
    return float(np.mean([t.net_ret for t in trades])), float(np.quantile(means, 0.025)), float(np.quantile(means, 0.975))


def evaluate_ledger(name: str, trades: List[ClosedTrade], eq_curve: List[Tuple[int, float]], init_eq: float, n_trials: int, s1_days: Optional[set] = None) -> Dict[str, Any]:
    eq_v = np.array([e[1] for e in eq_curve], dtype=np.float64) if eq_curve else np.array([init_eq])
    ts_v = [e[0] for e in eq_curve]
    total_ret = (float(eq_v[-1]) / init_eq) - 1.0
    max_dd = float(np.min((eq_v / np.maximum(np.maximum.accumulate(eq_v), 1e-12)) - 1.0)) if len(eq_v) > 0 else 0.0
    d_rets = np.diff(eq_v) / np.maximum(eq_v[:-1], 1e-12) if len(eq_v) > 2 else np.array([0.0])
    sharpe, dsr = deflated_sharpe_ratio(d_rets, n_trials)
    n = len(trades)
    wins, losses = [t for t in trades if t.net_pnl > 0], [t for t in trades if t.net_pnl <= 0]
    gw, gl = sum(t.net_pnl for t in wins), abs(sum(t.net_pnl for t in losses))
    pf = gw / gl if gl > 1e-12 else (99.0 if gw > 0 else 0.0)
    top3 = sum(sorted([t.net_pnl for t in wins], reverse=True)[:3])
    net_sum = sum(t.net_pnl for t in trades)
    pf_ex3 = max(0.0, gw - top3) / gl if gl > 1e-12 else 0.0
    mean_r, ci_lo, ci_hi = weekly_cluster_bootstrap_ci(trades)
    all_mo = set(ts_to_iso(ts)[:7] for ts in ts_v)
    act_mo = set(ts_to_iso(t.entry_ts)[:7] for t in trades)
    zero_mo = (len(all_mo - act_mo) / len(all_mo)) if all_mo else 0.0
    no_s1 = sum(1 for t in trades if s1_days is not None and not (set(range(t.entry_ts // DAY_MS, (t.exit_ts // DAY_MS) + 1)) & s1_days))
    regimes = {
        rg: {"n": len([t for t in trades if t.regime == rg]), "pnl_pct": (sum(t.net_pnl for t in trades if t.regime == rg) / init_eq) * 100.0}
        for rg in ["BULL", "NEUTRAL", "BEAR"]
    }
    if n < 30:
        verdict = "INSUFFICIENT"
    elif total_ret > 0 and pf >= 1.35 and pf_ex3 >= 1.15 and ci_lo > 0 and max_dd >= -0.15:
        verdict = "GO"
    elif total_ret <= 0 or pf < 1.10 or max_dd < -0.22:
        verdict = "NO_GO"
    else:
        verdict = "PROMISING"
    return {
        "name": name, "n": n, "non_overlap_s1_n": no_s1, "wr_pct": (len(wins) / n * 100.0) if n else 0.0,
        "pf": pf, "pf_ex3": pf_ex3, "top3_share_pct": (top3 / net_sum * 100.0) if net_sum > 0 else 0.0,
        "total_ret_pct": total_ret * 100.0, "max_dd_pct": max_dd * 100.0,
        "mean_ret_pct": mean_r * 100.0, "ci_lo_pct": ci_lo * 100.0, "ci_hi_pct": ci_hi * 100.0,
        "sharpe": sharpe, "dsr": dsr, "zero_months_pct": zero_mo * 100.0, "regimes": regimes, "verdict": verdict,
    }


# --- Panel & Detectors ---
def build_daily_panel(raw_1d: Dict[str, List[List[float]]]) -> Dict[str, Any]:
    times = np.array([int(r[0]) for r in raw_1d["BTC"]], dtype=np.int64)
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
        atr14, rsi14 = compute_atr_pct(h, l, c, 14), compute_rsi(c, 14)
        vwap14, mfi14, cmf20 = compute_vwap(h, l, c, qv, 14), compute_mfi(h, l, c, qv, 14), compute_cmf(h, l, c, qv, 20)
        r1, r3, r7, r30 = [np.full(T, np.nan) for _ in range(4)]
        for lag, arr in [(1, r1), (3, r3), (7, r7), (30, r30)]:
            for i in range(lag, T):
                if np.isfinite(c[i]) and np.isfinite(c[i - lag]) and c[i - lag] > 0:
                    arr[i] = c[i] / c[i - lag] - 1.0
        age = np.cumsum(np.isfinite(c).astype(np.int32))
        prev_high20 = np.full(T, np.nan)
        for i in range(20, T):
            wh = h[i - 20 : i]
            if np.all(np.isfinite(wh)):
                prev_high20[i] = float(np.max(wh))
        panel[sym] = {
            "o": o, "h": h, "l": l, "c": c, "qv": qv, "ema20": ema20, "ema50": ema50, "ema200": ema200,
            "qv_sma20": qv_sma20, "atr14": atr14, "rsi14": rsi14, "vwap14": vwap14, "mfi14": mfi14, "cmf20": cmf20,
            "r1": r1, "r3": r3, "r7": r7, "r30": r30, "age": age, "prev_high20": prev_high20,
        }
    btc_r1 = panel["BTC"]["r1"]
    alts = [s for s in panel if s != "BTC"]
    for sym in alts:
        ar1 = panel[sym]["r1"]
        resid, resid6 = np.full(T, np.nan), np.full(T, np.nan)
        for i in range(30, T):
            bx, ay = btc_r1[i - 29 : i + 1], ar1[i - 29 : i + 1]
            if np.all(np.isfinite(bx)) and np.all(np.isfinite(ay)):
                vb = float(np.var(bx))
                beta = float(np.cov(ay, bx, ddof=0)[0, 1]) / vb if vb > 1e-10 else 1.0
                resid[i] = ay[-1] - ((float(np.mean(ay)) - beta * float(np.mean(bx))) + beta * bx[-1])
        for i in range(36, T):
            rw = resid[i - 5 : i + 1]
            if np.all(np.isfinite(rw)):
                resid6[i] = float(np.sum(rw)) / max(float(np.std(rw)), 0.01)
        panel[sym]["resid6"] = resid6
    breadth20 = np.full(T, np.nan)
    for i in range(60, T):
        ab = [1.0 if panel[s]["c"][i] > panel[s]["ema20"][i] else 0.0 for s in alts
              if np.isfinite(panel[s]["c"][i]) and np.isfinite(panel[s]["ema20"][i])
              and np.isfinite(panel[s]["qv_sma20"][i]) and panel[s]["qv_sma20"][i] >= 1_000_000.0]
        if len(ab) >= 5:
            breadth20[i] = float(np.mean(ab))
    return {"times": times, "T": T, "panel": panel, "alts": alts, "breadth20": breadth20}


def get_btc_regime(data: Dict[str, Any], i: int) -> str:
    r30 = data["panel"]["BTC"]["r30"][i]
    return "NEUTRAL" if not np.isfinite(r30) else ("BULL" if r30 > 0.05 else ("BEAR" if r30 < -0.05 else "NEUTRAL"))


def is_btc_structural_crash(data: Dict[str, Any], i: int) -> bool:
    b = data["panel"]["BTC"]
    c, e50, e200, e50p = b["c"][i], b["ema50"][i], b["ema200"][i], b["ema50"][max(0, i - 5)]
    return bool(np.isfinite(c) and np.isfinite(e50) and np.isfinite(e200) and np.isfinite(e50p) and c < e200 and e50 < e200 and e50 < e50p)


def pairwise_corr_exceeds(data: Dict[str, Any], a: str, b: str, i: int, thr: float = 0.75) -> bool:
    if a == b:
        return True
    if i < 60:
        return False
    ra, rb = data["panel"][a]["r1"][i - 59 : i + 1], data["panel"][b]["r1"][i - 59 : i + 1]
    if not (np.all(np.isfinite(ra)) and np.all(np.isfinite(rb))):
        return False
    return (float(np.corrcoef(ra, rb)[0, 1]) >= thr) if (float(np.std(ra)) > 1e-9 and float(np.std(rb)) > 1e-9) else False


def detect_s1_ref(data: Dict[str, Any], i: int, cfg: Dict[str, Any]) -> Tuple[bool, List[Tuple[str, float, float]]]:
    b = data["panel"]["BTC"]
    if i < 200 or not np.isfinite(data["breadth20"][i]):
        return False, []
    if not (b["c"][i] >= b["ema50"][i] and b["ema20"][i] >= b["ema50"][i] * 0.998
            and np.isfinite(b["r7"][i]) and b["r7"][i] >= 0.01 and np.isfinite(b["r1"][i]) and b["r1"][i] >= -0.012
            and b["l"][i] >= b["l"][i - 1] * 0.999 and b["c"][i] > b["c"][i - 1] and data["breadth20"][i] >= 0.45):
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
        if (touch and clv >= 0.55 and uw <= 0.35 and np.isfinite(atrp) and 0.022 <= atrp <= 0.085
                and np.isfinite(r7) and 0.005 <= r7 <= 0.20 and np.isfinite(rsi) and 45.0 <= rsi <= 68.0
                and np.isfinite(mfi) and 42.0 <= mfi <= 72.0 and np.isfinite(cmf) and cmf >= 0.02 and rv >= 1.50):
            cands.append((sym, rv * r7, clip(1.45 * atrp, 0.03, 0.10)))
    cands.sort(key=lambda x: x[1], reverse=True)
    return True, cands


def detect_apex_v3(data: Dict[str, Any], i: int, cfg: Dict[str, Any], rt_cost: float, selector: str) -> List[Dict[str, Any]]:
    """
    Gold Risk-On Timing Gate (BTC >= EMA50*0.98, Bear-Lock BTC_30d >= -5%,
    Breadth20 >= 30%, and >=1 symbol firing 20D-high volume breakout ignition)
    paired with 3 clean Symbol Selectors:
      - 'BREAKOUT_BL': stretched 20D-high breakout symbol (v2 baseline w/o Mahalanobis)
      - 'FRESH_COIL':  non-extended fresh leaders (0%..+6% above EMA20, green CLV>=0.55, vol>=1.15x)
      - 'UNEXT_ROT':   unextended relative-volume leaders (C > EMA20, r3 <= +8%, highest VolRatio * ResidRank)
    """
    if i < 205 or is_btc_structural_crash(data, i):
        return []
    b = data["panel"]["BTC"]
    b20 = data["breadth20"][i]
    if not (np.isfinite(b20) and b20 >= cfg["min_breadth20"]):
        return []
    if not (np.isfinite(b["r30"][i]) and b["r30"][i] >= cfg["bear_lock_btc_r30"]):
        return []
    if not (np.isfinite(b["ema50"][i]) and b["c"][i] >= b["ema50"][i] * 0.98):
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

    # Check market-wide 20D-high breakout ignition (Gold Timing Gate!)
    ignition_syms = []
    for sym in eligible:
        p = data["panel"][sym]
        rng = p["h"][i] - p["l"][i]
        if not (np.isfinite(rng) and rng > 0 and p["c"][i] > p["o"][i]):
            continue
        clv = (p["c"][i] - p["l"][i]) / rng
        vr = p["qv"][i] / p["qv_sma20"][i] if p["qv_sma20"][i] > 0 else 0.0
        rk = resid_rank.get(sym, 0.5)
        if np.isfinite(p["prev_high20"][i]) and p["c"][i] > p["prev_high20"][i] and clv >= 0.55 and vr >= 1.50 and rk >= 0.70:
            ignition_syms.append((sym, vr, rk))

    if not ignition_syms:
        return []

    out = []
    if selector == "BREAKOUT_BL":
        for sym, vr, rk in ignition_syms:
            p = data["panel"][sym]
            out.append({"sym": sym, "score": rk * math.log1p(vr), "stop_pct": clip(cfg["stop_atr_mult"] * p["atr14"][i], cfg["stop_min"], cfg["stop_max"]), "atr": p["atr14"][i]})
        return out

    # Non-extended selectors on the EXACT same Gold Risk-On Ignition days
    for sym in eligible:
        p = data["panel"][sym]
        o, h, l, c, qv = p["o"][i], p["h"][i], p["l"][i], p["c"][i], p["qv"][i]
        rng = h - l
        if not (np.isfinite(rng) and rng > 0 and np.isfinite(p["ema20"][i]) and p["ema20"][i] > 0):
            continue
        dist_ema20 = (c / p["ema20"][i]) - 1.0
        clv = (c - l) / rng
        vr = qv / p["qv_sma20"][i] if p["qv_sma20"][i] > 0 else 0.0
        rk = resid_rank.get(sym, 0.5)
        r3 = p["r3"][i] if np.isfinite(p["r3"][i]) else 0.0

        if selector == "FRESH_COIL":
            if 0.0 <= dist_ema20 <= 0.06 and c > o and clv >= 0.55 and vr >= 1.15 and rk >= 0.45:
                out.append({"sym": sym, "score": rk * math.log1p(vr), "stop_pct": clip(cfg["stop_atr_mult"] * p["atr14"][i], cfg["stop_min"], cfg["stop_max"]), "atr": p["atr14"][i]})
        elif selector == "UNEXT_ROT":
            if dist_ema20 > 0.0 and dist_ema20 <= 0.09 and r3 <= 0.08 and c >= o and vr >= 1.05:
                # Favor unextended coins with rising volume and moderate-to-high residual momentum
                out.append({"sym": sym, "score": (0.4 + rk) * math.log1p(vr) / (1.0 + max(0.0, dist_ema20) * 10.0), "stop_pct": clip(cfg["stop_atr_mult"] * p["atr14"][i], cfg["stop_min"], cfg["stop_max"]), "atr": p["atr14"][i]})
    return out


def run_simulation(data: Dict[str, Any], mode: str, tier: str, cfg: Dict[str, Any], start_idx: int, end_idx: int) -> Dict[str, Any]:
    cost = COST_TIERS[tier]
    rt_cost = cost["rt_label"]
    cash = float(cfg["initial_equity"])
    open_pos: List[OpenPosition] = []
    pending: List[PendingOrder] = []
    closed: List[ClosedTrade] = []
    eq_curve: List[Tuple[int, float]] = []
    cooldown: Dict[str, int] = {}
    s1_starved, s1_days = 0, set()
    times = data["times"]

    is_comb = mode.startswith("COMBINED_")
    sel_map = {
        "APEX_V2_BREAKOUT_BL": "BREAKOUT_BL",
        "APEX_V3_FRESH_COIL": "FRESH_COIL",
        "APEX_V3_UNEXT_ROT": "UNEXT_ROT",
        "COMBINED_S1_V3_FRESH": "FRESH_COIL",
        "COMBINED_S1_V3_ROT": "UNEXT_ROT",
    }

    for i in range(start_idx, end_idx):
        ts = int(times[i])
        for pos in list(open_pos):
            p = data["panel"][pos.sym]
            o_i, h_i, l_i, c_i = p["o"][i], p["h"][i], p["l"][i], p["c"][i]
            if not np.isfinite(c_i):
                continue
            pos.last_valid_px = c_i
            pos.bars_held += 1
            sl = pos.be_px if pos.be_active else pos.stop_px
            if pos.engine == "S1":
                s1_days.add(ts // DAY_MS)
            reason, ex_px = None, None
            if o_i <= sl:
                ex_px, reason = o_i * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"]), "STOP_GAP"
            elif l_i <= sl:
                ex_px, reason = sl * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"]), "STOP_HIT"
            else:
                if (not pos.partial_done) and h_i >= pos.tp1_px:
                    tp1_ex = pos.tp1_px * (1.0 - cost["slip_limit"]) * (1.0 - cost["fee_maker"])
                    sq = pos.qty * 0.5
                    pr = sq * tp1_ex
                    cash += pr
                    pos.realized_pnl += pr - pos.alloc_cash * 0.5
                    pos.qty -= sq
                    pos.partial_done = True
                    pos.be_active_next = True
                if pos.partial_done and h_i >= pos.tp2_px:
                    ex_px, reason = pos.tp2_px * (1.0 - cost["slip_limit"]) * (1.0 - cost["fee_maker"]), "TP2_HIT"
                elif pos.bars_held >= pos.max_hold:
                    ex_px, reason = c_i * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"]), f"TIME_{pos.max_hold}D"
            if reason is not None and ex_px is not None:
                rem_pr = pos.qty * ex_px
                cash += rem_pr
                pnl = pos.realized_pnl + (rem_pr - pos.alloc_cash * (0.5 if pos.partial_done else 1.0))
                closed.append(ClosedTrade(pos.sym, pos.engine, pos.entry_ts, ts, pos.entry_idx, i, pos.bars_held, pos.weight, pos.alloc_cash, pnl, pnl / max(pos.alloc_cash, 1e-9), reason, pos.regime))
                open_pos.remove(pos)
                cooldown[pos.sym] = i + cfg["cooldown_days"]
            elif pos.be_active_next:
                pos.be_active = True

        pending.sort(key=lambda o: 0 if o.engine == "S1" else 1)
        mtm_now = cash + sum(pos.qty * (data["panel"][pos.sym]["c"][i] if np.isfinite(data["panel"][pos.sym]["c"][i]) else pos.last_valid_px) for pos in open_pos)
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
                    rf = min(ord_.limit_px, o_i)
                    fi, si = (cost["fee_taker"], cost["slip_mkt"]) if o_i < ord_.limit_px else (cost["fee_maker"], cost["slip_limit"])
                else:
                    rf, fi, si = o_i, cost["fee_taker"], cost["slip_mkt"]
                eff_en = rf * (1.0 + si) * (1.0 + fi)
                alloc = min(mtm_now * ord_.weight, cash)
                if is_comb and ord_.engine != "S1":
                    alloc = min(alloc, max(0.0, cash - mtm_now * 0.25))  # 1-slot S1 Cash Reserve
                s1_c = sum(1 for x in open_pos if x.engine == "S1")
                ap_c = sum(1 for x in open_pos if x.engine != "S1")
                slot_ok = (s1_c < cfg["s1_max_slots"]) if ord_.engine == "S1" else (ap_c < cfg["max_open_positions"])
                if alloc >= 50.0 and slot_ok:
                    qty = alloc / eff_en
                    cash -= alloc
                    sl_px = rf * (1.0 - ord_.stop_pct)
                    pos = OpenPosition(ord_.sym, ord_.engine, i, ts, eff_en, c_i, qty, alloc, sl_px, rf * (1.0 + ord_.tp1_r * ord_.stop_pct), rf * (1.0 + ord_.tp2_r * ord_.stop_pct), rf * (1.0 + rt_cost + cfg["be_r"] * ord_.stop_pct), ord_.max_hold, ord_.weight, ord_.regime)
                    if pos.engine == "S1":
                        s1_days.add(ts // DAY_MS)
                    if l_i <= sl_px:
                        pr = qty * (sl_px * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"]))
                        cash += pr
                        pnl = pr - alloc
                        closed.append(ClosedTrade(pos.sym, pos.engine, ts, ts, i, i, 1, pos.weight, alloc, pnl, pnl / alloc, "STOP_SAME_BAR", pos.regime))
                        cooldown[pos.sym] = i + cfg["cooldown_days"]
                    else:
                        open_pos.append(pos)
                elif ord_.engine == "S1" and slot_ok and alloc < 50.0:
                    s1_starved += 1
                pending.remove(ord_)
            elif ord_.age >= ord_.ttl:
                pending.remove(ord_)

        mtm_eod = cash + sum(pos.qty * (data["panel"][pos.sym]["c"][i] if np.isfinite(data["panel"][pos.sym]["c"][i]) else pos.last_valid_px) for pos in open_pos)
        eq_curve.append((ts, mtm_eod))
        if i >= end_idx - 1:
            continue

        reg_now = get_btc_regime(data, i)
        active = {p.sym for p in open_pos} | {o.sym for o in pending}
        if mode == "S1_REF" or is_comb:
            s1_open = [p for p in open_pos if p.engine == "S1"]
            s1_pend = [o for o in pending if o.engine == "S1"]
            ok, s1_cands = detect_s1_ref(data, i, cfg)
            if ok:
                for sym, _sc, stp in s1_cands:
                    if len(s1_open) + len(s1_pend) >= cfg["s1_max_slots"]:
                        break
                    if sym in active or i < cooldown.get(sym, -1):
                        continue
                    pending.append(PendingOrder(sym, "S1", i, 0.0, stp, 1.20, 1.65, 18, min(0.25, 0.01 / stp), 1, regime=reg_now))
                    active.add(sym)
                    s1_pend.append(pending[-1])
        if mode == "S1_REF":
            continue

        cands = detect_apex_v3(data, i, cfg, rt_cost, sel_map[mode])
        cands.sort(key=lambda x: x["score"], reverse=True)
        ap_open = [p for p in open_pos if p.engine != "S1"]
        ap_pend = [o for o in pending if o.engine != "S1"]
        for ev in cands:
            if len(ap_open) + len(ap_pend) >= cfg["max_open_positions"]:
                break
            sym = ev["sym"]
            if sym in active or i < cooldown.get(sym, -1):
                continue
            if any(pairwise_corr_exceeds(data, sym, p.sym, i, cfg["corr_cluster_thr"]) for p in ap_open):
                continue
            lim_px = data["panel"][sym]["c"][i] * (1.0 - cfg["limit_offset_atr"] * ev["atr"])
            w = min(cfg["max_pos_weight"], cfg["risk_base"] / ev["stop_pct"])
            pending.append(PendingOrder(sym, mode, i, lim_px, ev["stop_pct"], cfg["tp1_r"], cfg["tp2_r"], cfg["max_hold_days"], w, cfg["limit_ttl_days"], regime=reg_now))
            active.add(sym)
            ap_pend.append(pending[-1])

    unrealized = sum(pos.realized_pnl + (pos.qty * pos.last_valid_px - pos.alloc_cash * (0.5 if pos.partial_done else 1.0)) for pos in open_pos)
    return {"trades": closed, "equity_curve": eq_curve, "s1_starved": s1_starved, "s1_days": s1_days, "unrealized": unrealized}


def run_matched_benchmark(data: Dict[str, Any], ref_trades: List[ClosedTrade], tier: str, cfg: Dict[str, Any], n_draws: int = 50, seed: int = 123) -> Dict[str, float]:
    if not ref_trades:
        return {"mean_ret_pct": 0.0, "p95_ret_pct": 0.0, "median_total_pct": 0.0}
    cost = COST_TIERS[tier]
    rng = np.random.default_rng(seed)
    dm, dt = [], []
    for _ in range(n_draws):
        eq, rets = float(cfg["initial_equity"]), []
        for tr in ref_trades:
            idx = tr.entry_idx
            elig = [s for s in data["alts"] if np.isfinite(data["panel"][s]["o"][idx]) and np.isfinite(data["panel"][s]["qv_sma20"][max(0, idx - 1)]) and data["panel"][s]["qv_sma20"][max(0, idx - 1)] >= cfg["min_qv20_usdt"]]
            if not elig:
                continue
            p = data["panel"][str(rng.choice(elig))]
            en = p["o"][idx] * (1.0 + cost["slip_mkt"]) * (1.0 + cost["fee_taker"])
            ex = p["c"][min(data["T"] - 1, idx + max(1, tr.days_held) - 1)] * (1.0 - cost["slip_mkt"]) * (1.0 - cost["fee_taker"])
            if np.isfinite(en) and np.isfinite(ex) and en > 0:
                r = ex / en - 1.0
                rets.append(r)
                eq *= (1.0 + tr.weight * r)
        if rets:
            dm.append(float(np.mean(rets)) * 100.0)
            dt.append((eq / cfg["initial_equity"] - 1.0) * 100.0)
    return {"mean_ret_pct": float(np.mean(dm)) if dm else 0.0, "p95_ret_pct": float(np.quantile(dm, 0.95)) if dm else 0.0, "median_total_pct": float(np.median(dt)) if dt else 0.0}


def run_self_tests() -> None:
    print("=" * 78)
    print("OMEGA APEX SWING LAB v3.1 — SELF-TEST & CAUSALITY AUDIT (4 CHECKS)")
    print("=" * 78)
    rng = np.random.default_rng(99)
    start_ts = int(datetime(2022, 1, 1, tzinfo=timezone.utc).timestamp() * 1000)
    raw = {"BTC": []}
    bp, br = 40000.0, rng.normal(0.0007, 0.026, size=750)
    for i in range(750):
        o, c = bp, bp * math.exp(br[i])
        raw["BTC"].append([start_ts + i * DAY_MS, o, max(o, c) * 1.015, min(o, c) * 0.985, c, 1e9])
        bp = c
    for k in range(14):
        p, beta, rows = float(rng.uniform(5, 100)), float(rng.uniform(0.9, 1.4)), []
        for i in range(750):
            r = beta * br[i] + float(rng.normal(0.0003, 0.036))
            o, c = p, p * math.exp(r)
            rows.append([start_ts + i * DAY_MS, o, max(o, c) * 1.025, min(o, c) * 0.975, c, float(rng.uniform(3e6, 3e7)) * (2.2 if abs(r) > 0.05 else 1.0)])
            p = c
        raw[S1_VERIFIED_60[k]] = rows
    data = build_daily_panel(raw)
    cfg = dict(DEFAULT_CONFIG)
    modes = ["S1_REF", "APEX_V2_BREAKOUT_BL", "APEX_V3_FRESH_COIL", "APEX_V3_UNEXT_ROT", "COMBINED_S1_V3_FRESH", "COMBINED_S1_V3_ROT"]
    for m in modes:
        r = run_simulation(data, m, "T1_MAKER_OPT", cfg, 220, 740)
        err = abs((r["equity_curve"][-1][1] - cfg["initial_equity"]) - (sum(t.net_pnl for t in r["trades"]) + r["unrealized"]))
        assert err < 1e-5, f"Cash err in {m}: {err}"
    print("[PASS 1/4] Exact Cash Conservation across all 6 modes (err < 1e-5)")

    # Zero Look-Ahead
    raw_m = {s: [list(row) for row in rows] for s, rows in raw.items()}
    for s in raw_m:
        for i in range(600, len(raw_m[s])):
            raw_m[s][i][2] *= 2.5; raw_m[s][i][4] *= 2.5
    dm = build_daily_panel(raw_m)
    r1 = run_simulation(data, "COMBINED_S1_V3_ROT", "T1_MAKER_OPT", cfg, 220, 595)
    r2 = run_simulation(dm, "COMBINED_S1_V3_ROT", "T1_MAKER_OPT", cfg, 220, 595)
    diff = max(abs(a[1] - b[1]) for a, b in zip(r1["equity_curve"], r2["equity_curve"]))
    assert diff == 0.0 and len(r1["trades"]) == len(r2["trades"])
    print(f"[PASS 2/4] Zero Look-Ahead Causality Check: diff = {diff:.2e}")

    # Bear Lock Check
    r_fc = run_simulation(data, "APEX_V3_FRESH_COIL", "T1_MAKER_OPT", cfg, 220, 740)
    assert sum(1 for t in r_fc["trades"] if t.regime == "BEAR") == 0
    print(f"[PASS 3/4] Bear-Lock verified (0 BEAR trades, FRESH_COIL N={len(r_fc['trades'])})")

    bm = run_matched_benchmark(data, r_fc["trades"], "T1_MAKER_OPT", cfg, n_draws=20)
    assert math.isfinite(bm["mean_ret_pct"])
    print(f"[PASS 4/4] Matched-Exposure Benchmark OK (BM_mean={bm['mean_ret_pct']:+.2f}%)")
    print("\nALL 4/4 SWING v3.1 CHECKS PASSED.")


def print_table(rows: List[Dict[str, Any]], title: str) -> None:
    print("\n" + "=" * 122)
    print(title)
    print("=" * 122)
    print(f"{'Engine':<22} | {'N':>4} | {'NoS1':>4} | {'WR%':>5} | {'PF':>5} | {'Ex3PF':>5} | {'Ret%':>7} | {'MaxDD%':>7} | {'Mean%':>6} | {'CI_Lo%':>6} | {'SR':>5} | {'BM_Mean':>7} | {'Verdict':<11}")
    print("-" * 122)
    for r in rows:
        bm_s = f"{r['matched_benchmark']['mean_ret_pct']:+6.2f}%" if "matched_benchmark" in r else "   --  "
        print(f"{r['name']:<22} | {r['n']:>4d} | {r['non_overlap_s1_n']:>4d} | {r['wr_pct']:>5.1f} | {r['pf']:>5.2f} | {r['pf_ex3']:>5.2f} | {r['total_ret_pct']:>+7.2f} | {r['max_dd_pct']:>7.2f} | {r['mean_ret_pct']:>+6.2f} | {r['ci_lo_pct']:>+6.2f} | {r['sharpe']:>+5.2f} | {bm_s:>7} | {r['verdict']:<11}")


def main() -> None:
    ap = argparse.ArgumentParser(description="OMEGA APEX SWING LAB v3.1")
    ap.add_argument("--mode", choices=["test", "live"], default="test")
    ap.add_argument("--start", default="2021-01-01")
    ap.add_argument("--end", default="2025-12-31")
    ap.add_argument("--max-symbols", type=int, default=60)
    ap.add_argument("--cache-dir", default="./omega_apex_cache")
    ap.add_argument("--out", default="OMEGA_APEX_SWING_v3_1_REPORT.json")
    args = ap.parse_args()
    if args.mode == "test":
        run_self_tests()
        return

    cfg = dict(DEFAULT_CONFIG)
    start_ms = int(datetime.strptime(args.start, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    end_ms = int(datetime.strptime(args.end, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    fetch_start_ms = start_ms - 260 * DAY_MS
    symbols = ["BTC"] + S1_VERIFIED_60[: args.max_symbols]
    print(f"[OMEGA APEX SWING v3.1] Fetching 1D klines (+260d warmup) for {len(symbols)} symbols ({args.start}..{args.end})...")
    raw_1d = {}
    for idx, sym in enumerate(symbols, 1):
        rows = fetch_binance_klines(sym, "1d", fetch_start_ms, end_ms, args.cache_dir)
        if len(rows) >= 120 or sym == "BTC":
            raw_1d[sym] = rows
        if idx % 15 == 0 or idx == len(symbols):
            print(f"  Loaded {idx}/{len(symbols)} (valid={len(raw_1d)})")

    data = build_daily_panel(raw_1d)
    eval_start = max(210, next((idx for idx, t in enumerate(data["times"]) if int(t) >= start_ms), data["T"]))
    eval_end = data["T"]
    modes = ["S1_REF", "APEX_V2_BREAKOUT_BL", "APEX_V3_FRESH_COIL", "APEX_V3_UNEXT_ROT", "COMBINED_S1_V3_FRESH", "COMBINED_S1_V3_ROT"]

    report = {"version": "3.1", "period": f"{args.start}..{args.end}", "tiers": {}}
    for tier in ["T1_MAKER_OPT", "T2_BASE_REAL", "T3_S7_PARITY", "T4_STRESS"]:
        s1_r = run_simulation(data, "S1_REF", tier, cfg, eval_start, eval_end)
        rows_out = []
        for m in modes:
            sim = s1_r if m == "S1_REF" else run_simulation(data, m, tier, cfg, eval_start, eval_end)
            ev = evaluate_ledger(m, sim["trades"], sim["equity_curve"], cfg["initial_equity"], cfg["prior_trials"] + len(modes), s1_r["s1_days"])
            ev["s1_starved"] = sim["s1_starved"]
            if m in ("APEX_V2_BREAKOUT_BL", "APEX_V3_FRESH_COIL", "APEX_V3_UNEXT_ROT"):
                ev["matched_benchmark"] = run_matched_benchmark(data, sim["trades"], tier, cfg, n_draws=50)
            rows_out.append(ev)
        print_table(rows_out, f"SWING v3.1 | {tier} (RT={COST_TIERS[tier]['rt_label']*100:.2f}%) | {args.start}..{args.end}")
        report["tiers"][tier] = rows_out

    with open(args.out, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2, ensure_ascii=False)
    print(f"\nSaved Swing v3.1 report to: {args.out}")


if __name__ == "__main__":
    main()
