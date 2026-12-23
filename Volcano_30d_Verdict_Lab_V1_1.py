#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
===============================================================================
OMEGA VOLCANO 30-DAY BLACK-BOX VERDICT LAB (v1.1)
===============================================================================
Forensic Out-of-Sample & Execution-Realistic Backtest on 31-Day Microstructure
CSVs recorded by Volcano_Recorder.py v2.0 (data/blackbox_YYYY-MM-DD.csv).

Tests whether the 4 confirmed Tape/Flow precursors (Vol Surge, Trades Surge,
aggTrades TB Ratio, Net Buy USD) + Short-Squeeze pressure (Negative Funding &
Perp Basis) produce tradeable positive net expectancy after realistic Nobitex
round-trip costs (0.35% / 0.55% / 0.75%), or whether the Volcano short-horizon
explosion thesis should be formally closed (NO-GO).

v1.1 Hardening:
  - Added empty/corrupt CSV dataset guard before timestamp min/max.
  - Aligned Profile-A SL/TP & 4H MFE/MAE window upper bound (270m) with fwd_4h.
  - Added clean fpct/fbps formatters (no trailing 'N/A %' or 'N/A bps').

Zero external dependencies (Python 3.11+ standard library only).
===============================================================================
"""

import csv
import glob
import math
import os
import statistics
from collections import defaultdict
from datetime import datetime, timezone

VERSION = "1.1"
DATA_DIR = os.environ.get("VOLCANO_DATA_DIR", "data")
REPORT_OUT = os.environ.get("VOLCANO_REPORT_OUT", "VOLCANO_30D_VERDICT_REPORT.txt")

COOLDOWN_MINUTES = 240  # 4H per-symbol cooldown to avoid double-counting same pump


def sfloat(val, default=math.nan) -> float:
    if val is None or val == "":
        return default
    try:
        x = float(val)
        return x if math.isfinite(x) else default
    except Exception:
        return default


def parse_ts(ts_str: str) -> float:
    """Parse ISO-8601 UTC timestamp to epoch seconds."""
    if not ts_str:
        return math.nan
    s = ts_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s).timestamp()
    except Exception:
        return math.nan


def is_valid(x) -> bool:
    return isinstance(x, (int, float)) and math.isfinite(x)


def load_blackbox_data(data_dir: str):
    """Load and deduplicate all blackbox_YYYY-MM-DD.csv files."""
    patterns = [
        os.path.join(data_dir, "blackbox_*.csv"),
        os.path.join(".", "blackbox_*.csv"),
    ]
    files = []
    for pat in patterns:
        found = sorted(glob.glob(pat))
        if found:
            files = found
            break

    if not files:
        raise FileNotFoundError(
            f"No blackbox_*.csv files found in '{data_dir}' or current directory."
        )

    by_symbol = defaultdict(list)
    seen = set()
    total_raw = 0
    bad_rows = 0

    for fp in files:
        with open(fp, "r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                total_raw += 1
                sym = (row.get("symbol") or "").strip().upper()
                ts_str = (row.get("ts_utc") or "").strip()
                ts = parse_ts(ts_str)
                px = sfloat(row.get("spot_px"))
                if not sym or not is_valid(ts) or not (is_valid(px) and px > 0):
                    bad_rows += 1
                    continue

                key = (sym, int(ts))
                if key in seen:
                    continue
                seen.add(key)

                rec = {
                    "ts": ts,
                    "ts_utc": ts_str,
                    "symbol": sym,
                    "is_major": int(sfloat(row.get("is_major"), 0.0) == 1.0),
                    "spot_px": px,
                    "ret_15m_pct": sfloat(row.get("ret_15m_pct")),
                    "ret_1h_pct": sfloat(row.get("ret_1h_pct")),
                    "ret_4h_pct": sfloat(row.get("ret_4h_pct")),
                    "ret_24h_pct": sfloat(row.get("ret_24h_pct")),
                    "idiosync_1h_pct": sfloat(row.get("idiosync_1h_pct")),
                    "bar15m_clv": sfloat(row.get("bar15m_clv")),
                    "bar15m_uwick": sfloat(row.get("bar15m_uwick")),
                    "bar15m_rng_pct": sfloat(row.get("bar15m_rng_pct")),
                    "vol_15m_usd": sfloat(row.get("vol_15m_usd")),
                    "vol_15m_surge_x": sfloat(row.get("vol_15m_surge_x")),
                    "tb_15m_ratio": sfloat(row.get("tb_15m_ratio")),
                    "trd_15m_cnt": sfloat(row.get("trd_15m_cnt")),
                    "trd_15m_surge_x": sfloat(row.get("trd_15m_surge_x")),
                    "qv_24h_usd": sfloat(row.get("qv_24h_usd")),
                    "spread_bps": sfloat(row.get("spread_bps")),
                    "obi_05pct": sfloat(row.get("obi_05pct")),
                    "obi_1pct": sfloat(row.get("obi_1pct")),
                    "ask_vacuum_2pct": sfloat(row.get("ask_vacuum_2pct")),
                    "agg_tb_ratio": sfloat(row.get("agg_tb_ratio")),
                    "agg_net_buy_usd": sfloat(row.get("agg_net_buy_usd")),
                    "whale_5k_cnt": sfloat(row.get("whale_5k_cnt")),
                    "bot_repeat_ratio": sfloat(row.get("bot_repeat_ratio")),
                    "basis_bps": sfloat(row.get("basis_bps")),
                    "funding_rate": sfloat(row.get("funding_rate")),
                    "nbx_usdt_spread_bps": sfloat(row.get("nbx_usdt_spread_bps")),
                    "nbx_usdt_ask_usd": sfloat(row.get("nbx_usdt_ask_usd")),
                }
                by_symbol[sym].append(rec)

    for sym in by_symbol:
        by_symbol[sym].sort(key=lambda r: r["ts"])

    return files, by_symbol, total_raw, bad_rows


def attach_btc_context(by_symbol):
    """Attach nearest BTC ret_1h_pct and ret_4h_pct (within +-10m) to every row."""
    btc_rows = by_symbol.get("BTCUSDT", [])
    if not btc_rows:
        return
    btc_ts = [r["ts"] for r in btc_rows]
    n_btc = len(btc_ts)

    for sym, rows in by_symbol.items():
        bi = 0
        for r in rows:
            t = r["ts"]
            while bi + 1 < n_btc and abs(btc_ts[bi + 1] - t) <= abs(btc_ts[bi] - t):
                bi += 1
            if abs(btc_ts[bi] - t) <= 600:
                r["btc_ret_1h"] = btc_rows[bi]["ret_1h_pct"]
                r["btc_ret_4h"] = btc_rows[bi]["ret_4h_pct"]
            else:
                r["btc_ret_1h"] = math.nan
                r["btc_ret_4h"] = math.nan


def compute_forward_outcomes(rows):
    """
    Strictly causal forward returns & path-realistic SL/TP outcomes for a symbol's
    sorted 15m snapshot series.
    """
    n = len(rows)
    for i in range(n):
        r = rows[i]
        t0 = r["ts"]
        p0 = r["spot_px"]

        best_15m = (1e9, math.nan)
        best_1h = (1e9, math.nan)
        best_2h = (1e9, math.nan)
        best_4h = (1e9, math.nan)
        mfe_4h = -1e9
        mae_4h = 1e9
        has_4h_path = False

        # Path-realistic SL/TP simulations:
        # Profile A: SL -3.0% / TP +6.0% (2R, max hold 4H <= 270m)
        # Profile B: SL -4.0% / TP +8.0% (2R, max hold 8H <= 495m)
        sim_a_ret = math.nan
        sim_a_reason = None
        sim_b_ret = math.nan
        sim_b_reason = None

        j = i + 1
        while j < n:
            dt_min = (rows[j]["ts"] - t0) / 60.0
            if dt_min > 495.0:  # > 8.25h
                break
            pj = rows[j]["spot_px"]
            ret = ((pj - p0) / p0) * 100.0

            if 10.0 <= dt_min <= 22.0 and abs(dt_min - 15.0) < best_15m[0]:
                best_15m = (abs(dt_min - 15.0), ret)
            if 48.0 <= dt_min <= 72.0 and abs(dt_min - 60.0) < best_1h[0]:
                best_1h = (abs(dt_min - 60.0), ret)
            if 105.0 <= dt_min <= 135.0 and abs(dt_min - 120.0) < best_2h[0]:
                best_2h = (abs(dt_min - 120.0), ret)
            if 210.0 <= dt_min <= 270.0 and abs(dt_min - 240.0) < best_4h[0]:
                best_4h = (abs(dt_min - 240.0), ret)

            if dt_min <= 270.0:
                has_4h_path = True
                if ret > mfe_4h:
                    mfe_4h = ret
                if ret < mae_4h:
                    mae_4h = ret

            # Profile A: SL -3% / TP +6% within 4H (aligned to 270m)
            if sim_a_reason is None and dt_min <= 270.0:
                if ret <= -3.0:
                    sim_a_ret = ret  # realistic gap-through fill
                    sim_a_reason = "SL"
                elif ret >= 6.0:
                    sim_a_ret = ret
                    sim_a_reason = "TP"

            # Profile B: SL -4% / TP +8% within 8H
            if sim_b_reason is None and dt_min <= 495.0:
                if ret <= -4.0:
                    sim_b_ret = ret
                    sim_b_reason = "SL"
                elif ret >= 8.0:
                    sim_b_ret = ret
                    sim_b_reason = "TP"

            j += 1

        if sim_a_reason is None and is_valid(best_4h[1]):
            sim_a_ret = best_4h[1]
            sim_a_reason = "TIME_4H"

        if sim_b_reason is None:
            last_8h = math.nan
            k = i + 1
            while k < n and (rows[k]["ts"] - t0) / 60.0 <= 495.0:
                if (rows[k]["ts"] - t0) / 60.0 >= 360.0:
                    last_8h = ((rows[k]["spot_px"] - p0) / p0) * 100.0
                k += 1
            if is_valid(last_8h):
                sim_b_ret = last_8h
                sim_b_reason = "TIME_8H"

        r["fwd_15m"] = best_15m[1]
        r["fwd_1h"] = best_1h[1]
        r["fwd_2h"] = best_2h[1]
        r["fwd_4h"] = best_4h[1]
        r["fwd_mfe_4h"] = mfe_4h if has_4h_path else math.nan
        r["fwd_mae_4h"] = mae_4h if has_4h_path else math.nan
        r["sim_a_ret"] = sim_a_ret
        r["sim_a_reason"] = sim_a_reason
        r["sim_b_ret"] = sim_b_ret
        r["sim_b_reason"] = sim_b_reason
        # True explosion label: +5% in 1H OR +8% in 4H
        r["is_hit_explosion"] = (
            (is_valid(best_1h[1]) and best_1h[1] >= 5.0)
            or (is_valid(best_4h[1]) and best_4h[1] >= 8.0)
        )


def build_models():
    """12 hypothesis-driven microstructure models + 2 controls + matched benchmark."""

    def has_tape_basic(r):
        return (
            is_valid(r["vol_15m_surge_x"]) and r["vol_15m_surge_x"] >= 1.5
            and is_valid(r["trd_15m_surge_x"]) and r["trd_15m_surge_x"] >= 1.5
            and is_valid(r["agg_tb_ratio"]) and r["agg_tb_ratio"] >= 0.55
            and is_valid(r["agg_net_buy_usd"]) and r["agg_net_buy_usd"] >= 2000.0
        )

    def has_squeeze(r):
        fr_neg = is_valid(r["funding_rate"]) and r["funding_rate"] < 0.0
        bs_neg = is_valid(r["basis_bps"]) and r["basis_bps"] <= -15.0
        return fr_neg or bs_neg

    def is_early(r):
        return is_valid(r["ret_1h_pct"]) and (-1.0 <= r["ret_1h_pct"] <= 2.5)

    def is_clean_bar(r):
        return (
            is_valid(r["bar15m_clv"]) and r["bar15m_clv"] >= 0.65
            and is_valid(r["bar15m_uwick"]) and r["bar15m_uwick"] <= 0.30
        )

    return [
        ("BM_RANDOM_ALL", "Matched Benchmark (All Non-Major Snapshots)", lambda r: True),
        ("M01_TAPE_BASIC", "VolX>=1.5 & TrdX>=1.5 & TB>=55% & NetBuy>=$2K", has_tape_basic),
        (
            "M02_TAPE_STRONG",
            "VolX>=2.5 & TrdX>=2.0 & TB>=58% & NetBuy>=$5K",
            lambda r: (
                is_valid(r["vol_15m_surge_x"]) and r["vol_15m_surge_x"] >= 2.5
                and is_valid(r["trd_15m_surge_x"]) and r["trd_15m_surge_x"] >= 2.0
                and is_valid(r["agg_tb_ratio"]) and r["agg_tb_ratio"] >= 0.58
                and is_valid(r["agg_net_buy_usd"]) and r["agg_net_buy_usd"] >= 5000.0
            ),
        ),
        (
            "M03_TAPE_EARLY",
            "M01 + Early Window (-1% <= ret_1h <= +2.5%)",
            lambda r: has_tape_basic(r) and is_early(r),
        ),
        (
            "M04_TAPE_SQUEEZE",
            "M01 + Short-Squeeze (FR<0 or Basis<=-15bps)",
            lambda r: has_tape_basic(r) and has_squeeze(r),
        ),
        (
            "M05_TAPE_SQZ_EARLY",
            "M01 + Early + Short-Squeeze",
            lambda r: has_tape_basic(r) and is_early(r) and has_squeeze(r),
        ),
        (
            "M06_TAPE_CLEAN_BAR",
            "M03 + Clean 15m Bar (CLV>=0.65, UWick<=0.30)",
            lambda r: has_tape_basic(r) and is_early(r) and is_clean_bar(r),
        ),
        (
            "M07_SQZ_EARLY_CLEAN",
            "M05 + Clean 15m Bar (CLV>=0.65, UWick<=0.30)",
            lambda r: has_tape_basic(r) and is_early(r) and has_squeeze(r) and is_clean_bar(r),
        ),
        (
            "M08_NBX_LIQ_SQZ",
            "M05 + Nobitex Liquid (Spread<=60bps, Ask>=$500)",
            lambda r: (
                has_tape_basic(r) and is_early(r) and has_squeeze(r)
                and is_valid(r["nbx_usdt_spread_bps"]) and r["nbx_usdt_spread_bps"] <= 60.0
                and is_valid(r["nbx_usdt_ask_usd"]) and r["nbx_usdt_ask_usd"] >= 500.0
            ),
        ),
        (
            "M09_HEAVY_FLOW",
            "VolX>=3.0 & TB>=60% & NetBuy>=$10K & ret_1h<=3%",
            lambda r: (
                is_valid(r["vol_15m_surge_x"]) and r["vol_15m_surge_x"] >= 3.0
                and is_valid(r["agg_tb_ratio"]) and r["agg_tb_ratio"] >= 0.60
                and is_valid(r["agg_net_buy_usd"]) and r["agg_net_buy_usd"] >= 10000.0
                and is_valid(r["ret_1h_pct"]) and r["ret_1h_pct"] <= 3.0
            ),
        ),
        (
            "M10_PURE_SQUEEZE",
            "FR<=-0.01% & Basis<=-15bps & TB>=53% & NetBuy>=$1.5K & ret_1h<=2.5%",
            lambda r: (
                is_valid(r["funding_rate"]) and r["funding_rate"] <= -0.0001
                and is_valid(r["basis_bps"]) and r["basis_bps"] <= -15.0
                and is_valid(r["agg_tb_ratio"]) and r["agg_tb_ratio"] >= 0.53
                and is_valid(r["agg_net_buy_usd"]) and r["agg_net_buy_usd"] >= 1500.0
                and is_valid(r["ret_1h_pct"]) and r["ret_1h_pct"] <= 2.5
            ),
        ),
        (
            "M11_SQZ_BTC_SHIELD",
            "M05 + BTC 1H >= -0.3% (No BTC Crash)",
            lambda r: (
                has_tape_basic(r) and is_early(r) and has_squeeze(r)
                and is_valid(r.get("btc_ret_1h")) and r["btc_ret_1h"] >= -0.3
            ),
        ),
        (
            "M12_LOW_BOT_FLOW",
            "M03 + Low Bot Repeat (<=0.14)",
            lambda r: (
                has_tape_basic(r) and is_early(r)
                and is_valid(r["bot_repeat_ratio"]) and r["bot_repeat_ratio"] <= 0.14
            ),
        ),
        (
            "M13_CHASE_CONTROL",
            "[CONTROL] Already Pumped (ret_1h>=4% & VolX>=2.0)",
            lambda r: (
                is_valid(r["ret_1h_pct"]) and r["ret_1h_pct"] >= 4.0
                and is_valid(r["vol_15m_surge_x"]) and r["vol_15m_surge_x"] >= 2.0
            ),
        ),
        (
            "M14_OB_MYTH_CONTROL",
            "[CONTROL] Orderbook Myth (OBI_1%>=0.35 & AskVac<=0.60)",
            lambda r: (
                is_valid(r["obi_1pct"]) and r["obi_1pct"] >= 0.35
                and is_valid(r["ask_vacuum_2pct"]) and r["ask_vacuum_2pct"] <= 0.60
            ),
        ),
    ]


def collect_trades(by_symbol, predicate, use_cooldown=True):
    """Collect triggered trades with optional 4H per-symbol cooldown."""
    trades = []
    for sym, rows in by_symbol.items():
        if not rows or rows[0]["is_major"] == 1:
            continue
        last_entry_ts = -1e18
        for r in rows:
            if not is_valid(r.get("fwd_4h")):
                continue
            if use_cooldown and (r["ts"] - last_entry_ts) < COOLDOWN_MINUTES * 60:
                continue
            if predicate(r):
                trades.append(r)
                last_entry_ts = r["ts"]
    trades.sort(key=lambda r: r["ts"])
    return trades


def calc_stats(trades, ret_key="fwd_4h", cost_pct=0.55):
    vals = [r[ret_key] for r in trades if is_valid(r.get(ret_key))]
    n = len(vals)
    if n == 0:
        return {
            "n": 0, "gross_mean": math.nan, "net_mean": math.nan,
            "net_med": math.nan, "win_rate": math.nan, "pf": math.nan,
            "cum_net": math.nan, "exp_hit_rate": math.nan,
            "mfe": math.nan, "mae": math.nan,
        }
    nets = [v - cost_pct for v in vals]
    wins = [x for x in nets if x > 0]
    losses = [abs(x) for x in nets if x < 0]
    pf = (sum(wins) / sum(losses)) if losses else (99.9 if wins else 0.0)
    exp_hits = sum(1 for r in trades if is_valid(r.get(ret_key)) and r["is_hit_explosion"])
    mfes = [r["fwd_mfe_4h"] for r in trades if is_valid(r.get("fwd_mfe_4h"))]
    maes = [r["fwd_mae_4h"] for r in trades if is_valid(r.get("fwd_mae_4h"))]
    return {
        "n": n,
        "gross_mean": sum(vals) / n,
        "net_mean": sum(nets) / n,
        "net_med": statistics.median(nets),
        "win_rate": (len(wins) / n) * 100.0,
        "pf": pf,
        "cum_net": sum(nets),
        "exp_hit_rate": (exp_hits / n) * 100.0,
        "mfe": (sum(mfes) / len(mfes)) if mfes else math.nan,
        "mae": (sum(maes) / len(maes)) if maes else math.nan,
    }


def fnum(x, d=2, sign=False, width=6):
    if not is_valid(x):
        return f"{'N/A':>{width}}"
    s = f"{x:{'+' if sign else ''}.{d}f}"
    return f"{s:>{width}}"


def fpct(x, d=2, sign=False, width=7):
    if not is_valid(x):
        return f"{'N/A':>{width}}"
    s = f"{x:{'+' if sign else ''}.{d}f}%"
    return f"{s:>{width}}"


def fbps(x, d=1, width=9):
    if not is_valid(x):
        return f"{'N/A':>{width}}"
    s = f"{x:.{d}f}bps"
    return f"{s:>{width}}"


def run_verdict_lab():
    files, by_symbol, total_raw, bad_rows = load_blackbox_data(DATA_DIR)
    all_ts = [r["ts"] for sym, rows in by_symbol.items() for r in rows]
    if not all_ts:
        raise RuntimeError(
            f"Loaded {len(files)} CSV file(s) ({total_raw} rows), but 0 valid rows remained."
        )

    attach_btc_context(by_symbol)
    for sym, rows in by_symbol.items():
        compute_forward_outcomes(rows)

    min_ts, max_ts = min(all_ts), max(all_ts)
    mid_ts = (min_ts + max_ts) / 2.0
    start_dt = datetime.fromtimestamp(min_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    end_dt = datetime.fromtimestamp(max_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    mid_dt = datetime.fromtimestamp(mid_ts, tz=timezone.utc).strftime("%Y-%m-%d %H:%M UTC")

    non_major_rows = sum(
        len(rows) for sym, rows in by_symbol.items() if rows and rows[0]["is_major"] == 0
    )
    valid_4h_rows = sum(
        1 for sym, rows in by_symbol.items()
        if rows and rows[0]["is_major"] == 0
        for r in rows if is_valid(r.get("fwd_4h"))
    )
    exp_rows = sum(
        1 for sym, rows in by_symbol.items()
        if rows and rows[0]["is_major"] == 0
        for r in rows if is_valid(r.get("fwd_4h")) and r["is_hit_explosion"]
    )
    base_rate = (exp_rows / valid_4h_rows * 100.0) if valid_4h_rows else 0.0

    lines = []
    lines.append("=" * 98)
    lines.append(f"OMEGA VOLCANO 30-DAY BLACK-BOX VERDICT LAB v{VERSION}")
    lines.append("=" * 98)
    lines.append(f"Files Loaded      : {len(files)} ({os.path.basename(files[0])} -> {os.path.basename(files[-1])})")
    lines.append(f"Date Span         : {start_dt} -> {end_dt}")
    lines.append(f"Walk-Forward Split: First Half (IS) < {mid_dt} <= Second Half (OOS)")
    lines.append(f"Symbols           : {len(by_symbol)} total | Non-Major Rows: {non_major_rows:,} | Valid 4H Outcomes: {valid_4h_rows:,}")
    lines.append(f"Raw Rows / Bad    : {total_raw:,} / {bad_rows:,} | Cooldown: {COOLDOWN_MINUTES}m per symbol")
    lines.append(f"True Explosion Rate (+5% in 1H OR +8% in 4H): {exp_rows:,} / {valid_4h_rows:,} ({base_rate:.3f}%)")
    lines.append("")

    models = build_models()

    bm_name, bm_desc, bm_fn = models[0]
    bm_trades = collect_trades(by_symbol, bm_fn, use_cooldown=False)
    bm_4h_055 = calc_stats(bm_trades, "fwd_4h", 0.55)
    bm_a_055 = calc_stats(bm_trades, "sim_a_ret", 0.55)

    # 1) MAIN TABLE: 4H FIXED HOLD AT 0.55% RT COST
    lines.append("1) 4H FIXED-HOLD PERFORMANCE (Round-Trip Cost = 0.55%, Cooldown = 4H/Symbol)")
    lines.append("-" * 98)
    lines.append(
        f"{'Model':<21} | {'N':>5} | {'ExpHit%':>7} | {'Gross4H':>8} | {'Net4H':>8} | "
        f"{'Win%':>6} | {'PF':>5} | {'MFE4H':>7} | {'MAE4H':>7} | {'IS/OOS Net':>13}"
    )
    lines.append("-" * 98)

    model_results = []
    for name, desc, fn in models:
        use_cd = name != "BM_RANDOM_ALL"
        trades = collect_trades(by_symbol, fn, use_cooldown=use_cd)
        st_4h = calc_stats(trades, "fwd_4h", 0.55)
        st_a = calc_stats(trades, "sim_a_ret", 0.55)
        st_b = calc_stats(trades, "sim_b_ret", 0.55)

        is_tr = [r for r in trades if r["ts"] < mid_ts]
        oos_tr = [r for r in trades if r["ts"] >= mid_ts]
        st_is_4h = calc_stats(is_tr, "fwd_4h", 0.55)
        st_oos_4h = calc_stats(oos_tr, "fwd_4h", 0.55)
        st_is_a = calc_stats(is_tr, "sim_a_ret", 0.55)
        st_oos_a = calc_stats(oos_tr, "sim_a_ret", 0.55)

        model_results.append({
            "name": name, "desc": desc, "trades": trades,
            "st_4h": st_4h, "st_a": st_a, "st_b": st_b,
            "st_is_4h": st_is_4h, "st_oos_4h": st_oos_4h,
            "st_is_a": st_is_a, "st_oos_a": st_oos_a,
        })

        isoos_str = f"{fnum(st_is_4h['net_mean'],2,True,6)}/{fnum(st_oos_4h['net_mean'],2,True,6)}"
        lines.append(
            f"{name:<21} | {st_4h['n']:>5} | {fpct(st_4h['exp_hit_rate'],2,False,7)} | "
            f"{fpct(st_4h['gross_mean'],2,True,8)} | {fpct(st_4h['net_mean'],2,True,8)} | "
            f"{fpct(st_4h['win_rate'],1,False,6)} | {fnum(st_4h['pf'],2,False,5)} | "
            f"{fpct(st_4h['mfe'],2,True,7)} | {fpct(st_4h['mae'],2,True,7)} | {isoos_str:>13}"
        )
    lines.append("")

    # 2) PATH-REALISTIC SL/TP TABLE
    lines.append("2) PATH-REALISTIC SL/TP EXECUTION (Cost = 0.55% RT | Includes Gap-Through Fills)")
    lines.append("-" * 98)
    lines.append(
        f"{'Model':<21} | {'A:N':>4} | {'A:Net%':>7} | {'A:PF':>5} | {'A:IS/OOS':>13} | "
        f"{'B:Net%':>7} | {'B:PF':>5} | {'0.35%':>7} | {'0.75%':>7}"
    )
    lines.append("-" * 98)

    go_models = []
    hyp_count = sum(1 for nm, _, _ in models if nm.startswith("M") and "CONTROL" not in nm)

    for mr in model_results:
        name = mr["name"]
        trades = mr["trades"]
        st_a = mr["st_a"]
        st_b = mr["st_b"]
        st_a_035 = calc_stats(trades, "sim_a_ret", 0.35)
        st_a_075 = calc_stats(trades, "sim_a_ret", 0.75)
        isoos_a = f"{fnum(mr['st_is_a']['net_mean'],2,True,6)}/{fnum(mr['st_oos_a']['net_mean'],2,True,6)}"
        lines.append(
            f"{name:<21} | {st_a['n']:>4} | {fpct(st_a['net_mean'],2,True,7)} | {fnum(st_a['pf'],2,False,5)} | "
            f"{isoos_a:>13} | {fpct(st_b['net_mean'],2,True,7)} | {fnum(st_b['pf'],2,False,5)} | "
            f"{fpct(st_a_035['net_mean'],2,True,7)} | {fpct(st_a_075['net_mean'],2,True,7)}"
        )

        if name.startswith("M") and "CONTROL" not in name:
            pass_4h = (
                mr["st_4h"]["n"] >= 25
                and is_valid(mr["st_4h"]["net_mean"]) and mr["st_4h"]["net_mean"] > 0.0
                and is_valid(mr["st_4h"]["pf"]) and mr["st_4h"]["pf"] >= 1.25
                and is_valid(mr["st_is_4h"]["net_mean"]) and mr["st_is_4h"]["net_mean"] > 0.0
                and is_valid(mr["st_oos_4h"]["net_mean"]) and mr["st_oos_4h"]["net_mean"] > 0.0
                and is_valid(bm_4h_055["net_mean"])
                and (mr["st_4h"]["net_mean"] - bm_4h_055["net_mean"]) >= 0.50
            )
            pass_a = (
                st_a["n"] >= 25
                and is_valid(st_a["net_mean"]) and st_a["net_mean"] > 0.0
                and is_valid(st_a["pf"]) and st_a["pf"] >= 1.25
                and is_valid(mr["st_is_a"]["net_mean"]) and mr["st_is_a"]["net_mean"] > 0.0
                and is_valid(mr["st_oos_a"]["net_mean"]) and mr["st_oos_a"]["net_mean"] > 0.0
                and is_valid(bm_a_055["net_mean"])
                and (st_a["net_mean"] - bm_a_055["net_mean"]) >= 0.50
            )
            if pass_4h or pass_a:
                go_models.append((name, pass_4h, pass_a))
    lines.append("")

    # 3) MULTI-HORIZON GROSS RETURN DECAY & NOBITEX SPREAD
    lines.append("3) MULTI-HORIZON GROSS RETURN DECAY (15m -> 1H -> 2H -> 4H) & NOBITEX SPREAD")
    lines.append("-" * 98)
    lines.append(
        f"{'Model':<21} | {'15m%':>7} | {'1H%':>7} | {'2H%':>7} | {'4H%':>7} | "
        f"{'MedNBXSpr':>9} | {'BTC+4H':>8} | {'BTC-4H':>8}"
    )
    lines.append("-" * 98)
    for mr in model_results:
        tr = mr["trades"]
        g15 = calc_stats(tr, "fwd_15m", 0.0)["gross_mean"]
        g1h = calc_stats(tr, "fwd_1h", 0.0)["gross_mean"]
        g2h = calc_stats(tr, "fwd_2h", 0.0)["gross_mean"]
        g4h = calc_stats(tr, "fwd_4h", 0.0)["gross_mean"]
        sprs = [r["nbx_usdt_spread_bps"] for r in tr if is_valid(r.get("nbx_usdt_spread_bps"))]
        med_spr = statistics.median(sprs) if sprs else math.nan
        btc_pos = [r for r in tr if is_valid(r.get("btc_ret_4h")) and r["btc_ret_4h"] >= 0.0]
        btc_neg = [r for r in tr if is_valid(r.get("btc_ret_4h")) and r["btc_ret_4h"] < 0.0]
        g_bp = calc_stats(btc_pos, "fwd_4h", 0.55)["net_mean"]
        g_bn = calc_stats(btc_neg, "fwd_4h", 0.55)["net_mean"]
        lines.append(
            f"{mr['name']:<21} | {fpct(g15,2,True,7)} | {fpct(g1h,2,True,7)} | "
            f"{fpct(g2h,2,True,7)} | {fpct(g4h,2,True,7)} | "
            f"{fbps(med_spr,1,9)} | {fpct(g_bp,2,True,8)} | {fpct(g_bn,2,True,8)}"
        )
    lines.append("")

    # 4) FINAL INSTITUTIONAL VERDICT
    lines.append("4) OFFICIAL 30-DAY VERDICT (GO GATES: N>=25, Net@0.55%>0, PF>=1.25, IS>0 & OOS>0, Alpha>=+0.50%)")
    lines.append("=" * 98)
    if go_models:
        lines.append(f"VERDICT: GO CANDIDATE(S) FOUND ({len(go_models)}/{hyp_count} passed all strict gates)")
        for nm, p4, pa in go_models:
            tags = []
            if p4:
                tags.append("4H-Hold")
            if pa:
                tags.append("SL-3%/TP+6%")
            lines.append(f"  - PASS: {nm} [{', '.join(tags)}]")
    else:
        lines.append(f"VERDICT: NO-GO / STAND DOWN (0/{hyp_count} hypothesis models passed all strict institutional gates)")
        lines.append("  - Recommendation: Close Volcano 15m spot-explosion engine research and disable the 15m cronjob")
        lines.append("    unless a specific high-alpha subset above justifies further investigation.")
    lines.append("=" * 98)

    report_text = "\n".join(lines) + "\n"
    with open(REPORT_OUT, "w", encoding="utf-8") as out_f:
        out_f.write(report_text)

    print(report_text)


if __name__ == "__main__":
    run_verdict_lab()