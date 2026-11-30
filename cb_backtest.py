"""Level-1 opportunity screening engine for 0%-maker pegged pairs (CEX-only or CEX vs Base).

This is a lightweight opportunity screener, NOT an execution simulator. Cross-venue
results are theoretical (inventory depletion and bridging/rebalancing are not modeled).

Two modes, both enforcing strict chronology, no-lookahead, and conservative fill rules:

1. --mode cex   Single-exchange 0%-maker rotation (e.g. Coinbase USDT-USDC).
   Uses 1-minute OHLCV candles from candles.sqlite.
   - Signal at minute i uses rolling z-score of log(last_close) against the window
     BEFORE minute i. Signals are suppressed when the current candle is missing/stale
     beyond --max-stale-min (default 0: current candle required).
   - Resting BUY fills on minute j >= i + delay ONLY IF candle low < limit_px (strict)
     AND candle notional volume >= vol_mult * size_usd (default 3x).
   - Forced exits (max-hold / end) model taker execution with explicit spread and
     slippage assumptions, flagged 'estimated_forced_exit' when BBO is unavailable.
   - Return conventions: 'cheap' book holds quote (B) at rest and reports return in B;
     'rich' book holds base (A) at rest and reports return in home token A (consistent
     with backtest.py), approximated in USD via size_usd.

2. --mode cross Cross-venue: rest 0%-maker on CEX, hedge on Base deep pools.
   Uses arb_scanner_snapshot.sqlite (cex_quotes + deep-pool pegged_quotes) AND
   candles.sqlite (1-minute CEX candles).
   - Explicit venue, path, and product filtering on cex_quotes (fails clearly if schema
     lacks required identity columns).
   - Deterministic Base quote provenance: keeps only the latest recorder round per
     floored minute (not guaranteed complete if a pool failed or was parked) and preserves
     per-side winning pool and collection-start timestamp (quotes from different pools in
     one round share collection-start ts, not necessarily the same Base block).
   - Strict chronological 3-state machine per side: IDLE -> PENDING_ORDER -> UNHEDGED -> IDLE.
     Two reproducible cross-venue order models via cross_order_ttl:
       * order_ttl = 1 (P0 one-candle model): order rests for 1 candle, then expires.
       * order_ttl > 1 (continuous resting-order model, e.g. predetermined TTL = 5 min):
         order remains active across consecutive eligible candles at its ORIGINAL limit
         price (never silently repriced), up to order_ttl candles. If the existing limit
         price's edge vs Base deteriorates below min_edge_bp on minute i, cancellation is
         scheduled for the end of candle i (causal: order remains exposed during candle i
         and cancels at i+1:00 if unfilled). Continuous resting reduces dead minutes but
         does not guarantee 100% coverage or eliminate all phase sensitivity.
   - Hedge timing: requires hedge_delay >= 1 and base_quote_ts >= fill_candle_end +
     min_hedge_buffer_s (predetermined primary assumption: 2.0s; collection-start ts is a
     lower bound on subsequent RPC timing, not actual execution time). Missing or too-early
     Base quotes NEVER erase a fill; the position stays UNHEDGED until a valid quote arrives
     ('hedged_delayed') or remains 'unhedged' at end of test.
   - Quantity-consistent cash-flow P&L: both buy_cb and sell_cb compute exact quote-USD
     cash flow on fill_qty = size_usd / (cb_px * quote_usd), using a fixed quote_usd
     conversion and nominal dollar-sized Base quotes ($100 or $1,000).

Fixed Level-1 screening verdict rules (pre-registered, not tuned):
  INVALID_DATA         any timestamp-causality or schema integrity violation
  UNRESOLVED_EXPOSURE  any unhedged fill remaining at end of test (distinct from INVALID_DATA)
  CANDIDATE_FOR_SIM    >= 7 days, >= 10 completed trades, >= ceil(6/7 * days) positive days,
                       mean daily bp > 2 * SE
  REJECTED_BY_SCREEN   >= 7 days, >= 10 completed trades, >= ceil(6/7 * days) negative days,
                       mean daily bp < -2 * SE
  INSUFFICIENT_EVIDENCE  everything else (default)
"""
from __future__ import annotations

import argparse
import math
from dataclasses import dataclass

import numpy as np
import pandas as pd

import backtest as bt
import candles
import config
import load
import stats

DEFAULT_DEEP_POOLS = ("aero1-ts1", "aerov3-ts1", "univ3-100")
DEFAULT_HEDGE_BUFFER_S = 2.0    # predetermined primary screening assumption (research assumption)
MIN_SCREEN_DAYS = 7             # fixed minimum calendar days for CANDIDATE_FOR_SIM / REJECTED_BY_SCREEN
MIN_SCREEN_TRADES = 10          # fixed minimum completed trades for screening verdict
SCREEN_DAY_FRAC = 6 / 7         # fixed positive/negative day consistency bar
SCREEN_MIN_TSTAT = 2.0          # fixed mean / SE threshold


@dataclass
class CexTrade:
    book: str               # "cheap" (home B: buy then sell) or "rich" (home A: sell then buy)
    entry_time: object
    exit_time: object
    entry_px: float
    exit_px: float
    hold_min: float
    gross_bp: float
    fee_bp: float
    net_bp: float
    net_usd: float          # exact in B for cheap; approx USD via size_usd for rich (home A)
    reason: str             # "revert", "max hold", or "end"
    markout_5m: float | None = None
    markout_15m: float | None = None
    markout_60m: float | None = None
    slippage_bp: float = 0.0
    flags: str = ""


@dataclass
class CrossTrade:
    trade_id: int
    side: str                         # "buy_cb" or "sell_cb"
    signal_time: object               # floored minute of signal observation
    fill_candle_start: object         # start of 1m fill candle [start, end)
    fill_candle_end: object           # end of 1m fill candle (modeled fill recognition; intraminute time unknown)
    modeled_hedge_time: object | None # UTC Timestamp from hedge_quote_ts when hedged, else None
    cb_px: float
    base_signal_px: float
    base_hedge_px: float | None
    signal_bp: float                  # expected net bp at signal minute (same quantity cash-flow basis)
    net_bp: float | None              # realized modeled net bp at hedge (None if unhedged)
    adverse_bp: float | None          # net_bp - signal_bp (None if unhedged)
    net_usd: float | None
    status: str = "hedged"            # "hedged", "hedged_delayed", or "unhedged"
    size_usd: float = 1000.0
    fill_qty: float = 0.0
    unhedged_qty: float = 0.0
    unhedged_usd: float = 0.0
    fill_vol: float = 0.0
    hedge_delay: int = 1              # minutes from fill candle to modeled hedge minute
    cb_quote_ts: float | None = None  # recorder collection-start ts for CEX BBO
    cb_fetch_s: float | None = None   # Coinbase HTTP duration
    hedge_quote_ts: float | None = None  # recorder collection-start ts of winning Base pool
    hedge_pool: str = ""              # winning Base pool label
    base_hedge_bid: float | None = None
    base_hedge_ask: float | None = None
    gross_bp: float | None = None
    gross_usd: float | None = None
    fee_bp: float = 0.0
    slippage_bp: float = 0.0
    flags: str = ""

    @property
    def fill_time(self):
        return self.fill_candle_end

    @property
    def hedge_time(self):
        return self.modeled_hedge_time


def _vol_ok(vol, close, quote_usd, size_usd, vol_mult):
    if vol_mult <= 0:
        return True
    if math.isnan(vol) or math.isnan(close):
        return False
    return vol * close * quote_usd >= vol_mult * size_usd


def _buy_filled(low, limit_px, strict):
    if math.isnan(low):
        return False
    return low < limit_px if strict else low <= limit_px


def _sell_filled(high, limit_px, strict):
    if math.isnan(high):
        return False
    return high > limit_px if strict else high >= limit_px


def _markout(ref_px, i, h, entry_px, book):
    j = i + h
    if j >= len(ref_px) or math.isnan(ref_px[j]):
        return None
    if book == "cheap":
        return float((ref_px[j] / entry_px - 1.0) * 1e4)
    return float((entry_px / ref_px[j] - 1.0) * 1e4)


def _forced_exit_px(book, i, close, bid, ask, exit_spread_bp, exit_slippage_bp):
    """Executable taker exit price for max-hold / end forced exits.

    Uses bid (for cheap sell) or ask (for rich buy) when available on bars, plus
    exit_slippage_bp. When only candle close is available, penalizes close by
    (exit_spread_bp + exit_slippage_bp) and flags 'estimated_forced_exit'.
    """
    if book == "cheap":
        if bid is not None and not math.isnan(bid[i]):
            px = bid[i] * (1.0 - exit_slippage_bp / 1e4)
            return float(px), float(exit_slippage_bp), ""
        if not math.isnan(close[i]):
            total_pen = exit_spread_bp + exit_slippage_bp
            px = close[i] * (1.0 - total_pen / 1e4)
            return float(px), float(total_pen), "estimated_forced_exit"
    else:
        if ask is not None and not math.isnan(ask[i]):
            px = ask[i] * (1.0 + exit_slippage_bp / 1e4)
            return float(px), float(exit_slippage_bp), ""
        if not math.isnan(close[i]):
            total_pen = exit_spread_bp + exit_slippage_bp
            px = close[i] * (1.0 + total_pen / 1e4)
            return float(px), float(total_pen), "estimated_forced_exit"
    return None, 0.0, ""


def simulate_cex(bars, window=240, entry_z=2.0, exit_z=0.0, side="both",
                 size_usd=1000.0, maker_bp=0.0, taker_bp=1.0, offset_bp=0.0,
                 delay=1, order_ttl=30, max_hold=1440, vol_mult=3.0,
                 strict=True, quote_usd=1.0, exit_spread_bp=1.0,
                 exit_slippage_bp=0.5, max_stale_min=0):
    """Single-exchange 0%-maker rotation over 1-minute OHLCV bars.

    max_stale_min: maximum minutes since the last real candle to allow a new signal
    (0 = require an actual candle on minute i; suppresses signals on quiet/missing bars).
    """
    if entry_z <= exit_z:
        raise ValueError("entry_z must be greater than exit_z")
    if delay < 1:
        raise ValueError("delay must be >= 1 minute for resting limit orders")
    if side not in ("both", "cheap", "rich"):
        raise ValueError("side must be both, cheap, or rich")
    if max_stale_min < 0:
        raise ValueError("max_stale_min cannot be negative")
    if bars.empty:
        return []

    high = bars["high"].to_numpy(float)
    low = bars["low"].to_numpy(float)
    close = bars["close"].to_numpy(float)
    vol = bars["volume"].to_numpy(float)
    bid = bars["bid"].to_numpy(float) if "bid" in bars.columns else None
    ask = bars["ask"].to_numpy(float) if "ask" in bars.columns else None
    times = bars.index
    n = len(bars)

    ref_series = bars["close"].ffill()
    ref_px = ref_series.to_numpy(float)
    stale_min = np.full(n, np.inf)
    last_real = -1
    for i in range(n):
        if not math.isnan(close[i]):
            last_real = i
        if last_real >= 0:
            stale_min[i] = i - last_real

    log_bp = np.log(ref_series) * 1e4
    mp = max(2, math.ceil(window * 0.8)) if window >= 3 else window
    z = stats.rolling_zscore(log_bp, window, min_periods=mp).to_numpy(float)

    trades = []
    for book in ("cheap", "rich"):
        if side != "both" and side != book:
            continue
        holding = False
        entry_i = None
        entry_px = None
        pending = None  # (due_i, expire_i, limit_px, is_exit, reason)

        for i in range(n):
            if pending is not None:
                due_i, expire_i, limit_px, is_exit, reason = pending
                if i >= due_i:
                    if not is_exit and expire_i is not None and i > expire_i:
                        pending = None
                    else:
                        want_buy = (book == "cheap" and not is_exit) or (book == "rich" and is_exit)
                        hit = _buy_filled(low[i], limit_px, strict) if want_buy else _sell_filled(high[i], limit_px, strict)
                        if hit and _vol_ok(vol[i], close[i], quote_usd, size_usd, vol_mult):
                            if not is_exit:
                                holding = True
                                entry_i = i
                                entry_px = limit_px
                            else:
                                gross = ((limit_px / entry_px - 1.0) if book == "cheap"
                                         else (entry_px / limit_px - 1.0)) * 1e4
                                fee = 2.0 * maker_bp
                                net = gross - fee
                                hold = (times[i] - times[entry_i]).total_seconds() / 60.0
                                trades.append(CexTrade(
                                    book, times[entry_i], times[i], float(entry_px), float(limit_px),
                                    hold, float(gross), float(fee), float(net),
                                    float(net / 1e4 * size_usd), reason,
                                    _markout(ref_px, entry_i, 5, entry_px, book),
                                    _markout(ref_px, entry_i, 15, entry_px, book),
                                    _markout(ref_px, entry_i, 60, entry_px, book),
                                    0.0, "",
                                ))
                                holding = False
                                entry_i = entry_px = None
                            pending = None

            if holding and max_hold is not None and i - entry_i >= max_hold:
                exit_px, pen_bp, flag = _forced_exit_px(
                    book, i, close, bid, ask, exit_spread_bp, exit_slippage_bp)
                if exit_px is not None:
                    gross = ((exit_px / entry_px - 1.0) if book == "cheap"
                             else (entry_px / exit_px - 1.0)) * 1e4
                    fee = maker_bp + taker_bp
                    net = gross - fee
                    hold = (times[i] - times[entry_i]).total_seconds() / 60.0
                    trades.append(CexTrade(
                        book, times[entry_i], times[i], float(entry_px), float(exit_px),
                        hold, float(gross), float(fee), float(net),
                        float(net / 1e4 * size_usd), "max hold",
                        _markout(ref_px, entry_i, 5, entry_px, book),
                        _markout(ref_px, entry_i, 15, entry_px, book),
                        _markout(ref_px, entry_i, 60, entry_px, book),
                        pen_bp, flag,
                    ))
                    holding = False
                    entry_i = entry_px = None
                    pending = None
                continue

            if (pending is not None or math.isnan(z[i]) or math.isnan(ref_px[i])
                    or stale_min[i] > max_stale_min):
                continue
            stretched = z[i] < -entry_z if book == "cheap" else z[i] > entry_z
            normal = z[i] >= -exit_z if book == "cheap" else z[i] <= exit_z
            if not holding and stretched:
                px = ref_px[i] * (1.0 - offset_bp / 1e4) if book == "cheap" else ref_px[i] * (1.0 + offset_bp / 1e4)
                exp = i + delay + order_ttl - 1 if order_ttl else None
                pending = (i + delay, exp, px, False, None)
            elif holding and normal:
                px = ref_px[i] * (1.0 + offset_bp / 1e4) if book == "cheap" else ref_px[i] * (1.0 - offset_bp / 1e4)
                pending = (i + delay, None, px, True, "revert")

        if holding:
            valid = np.flatnonzero(~np.isnan(close))
            if valid.size and valid[-1] >= entry_i:
                j = int(valid[-1])
                exit_px, pen_bp, flag = _forced_exit_px(
                    book, j, close, bid, ask, exit_spread_bp, exit_slippage_bp)
                if exit_px is not None:
                    gross = ((exit_px / entry_px - 1.0) if book == "cheap"
                             else (entry_px / exit_px - 1.0)) * 1e4
                    fee = maker_bp + taker_bp
                    net = gross - fee
                    hold = (times[j] - times[entry_i]).total_seconds() / 60.0
                    trades.append(CexTrade(
                        book, times[entry_i], times[j], float(entry_px), float(exit_px),
                        hold, float(gross), float(fee), float(net),
                        float(net / 1e4 * size_usd), "end",
                        _markout(ref_px, entry_i, 5, entry_px, book),
                        _markout(ref_px, entry_i, 15, entry_px, book),
                        _markout(ref_px, entry_i, 60, entry_px, book),
                        pen_bp, flag,
                    ))

    return sorted(trades, key=lambda t: t.entry_time)


def equity_risk_metrics(trades, bars, size_usd=1000.0):
    """Compute realized-only drawdown AND minute-by-minute mark-to-market drawdown
    (including open positions and unrealized P&L)."""
    realized_ordered = sorted(trades, key=lambda t: t.exit_time)
    r_eq, r_peak, r_mdd = 0.0, 0.0, 0.0
    for t in realized_ordered:
        r_eq += t.net_bp
        if r_eq > r_peak:
            r_peak = r_eq
        if r_eq - r_peak < r_mdd:
            r_mdd = r_eq - r_peak

    if bars.empty or not trades:
        return {
            "realized_max_dd_bp": r_mdd,
            "realized_max_dd_usd": r_mdd / 1e4 * size_usd,
            "mtm_max_dd_bp": r_mdd,
            "mtm_max_dd_usd": r_mdd / 1e4 * size_usd,
            "realized_bp": r_eq,
            "realized_usd": r_eq / 1e4 * size_usd,
            "unrealized_bp": 0.0,
            "unrealized_usd": 0.0,
        }

    times = bars.index
    mark = bars["close"].ffill().to_numpy(float)
    pos_map = {ts: idx for idx, ts in enumerate(times)}

    realized_delta = np.zeros(len(times), dtype=float)
    intervals = []
    for t in trades:
        ei = pos_map.get(t.entry_time)
        xi = pos_map.get(t.exit_time)
        if xi is not None:
            realized_delta[xi] += t.net_bp
        if ei is not None and xi is not None:
            intervals.append((ei, xi, t.book, t.entry_px))

    cum_realized = np.cumsum(realized_delta)
    unrealized = np.zeros(len(times), dtype=float)
    for ei, xi, book, entry_px in intervals:
        if xi > ei:
            sl = mark[ei:xi]
            valid = ~np.isnan(sl)
            u = np.zeros_like(sl)
            if book == "cheap":
                u[valid] = (sl[valid] / entry_px - 1.0) * 1e4
            else:
                u[valid] = (entry_px / sl[valid] - 1.0) * 1e4
            unrealized[ei:xi] += u

    mtm = cum_realized + unrealized
    peaks = np.maximum.accumulate(np.maximum(0.0, mtm))
    mtm_mdd = float(np.min(mtm - peaks)) if len(mtm) else 0.0
    final_u = float(unrealized[-1]) if len(unrealized) else 0.0

    return {
        "realized_max_dd_bp": float(r_mdd),
        "realized_max_dd_usd": float(r_mdd / 1e4 * size_usd),
        "mtm_max_dd_bp": mtm_mdd,
        "mtm_max_dd_usd": float(mtm_mdd / 1e4 * size_usd),
        "realized_bp": float(r_eq),
        "realized_usd": float(r_eq / 1e4 * size_usd),
        "unrealized_bp": final_u,
        "unrealized_usd": float(final_u / 1e4 * size_usd),
    }


def load_cross_frame(snapshot_path, candles_path, base_pair, cb_product,
                     pools=DEFAULT_DEEP_POOLS, size_usd=1000.0, source="coinbase"):
    """Join CEX BBO (cex_quotes), Base deep-pool quotes (pegged_quotes), and 1-minute CEX
    OHLCV (candles.sqlite) on a regular 1-minute UTC grid.

    P0-A (Identity): requires venue, path, and product columns on cex_quotes and filters
    explicitly by (source, base_pair, cb_product). Raises ValueError on older schemas
    lacking required identity columns rather than silently falling back to path-only.

    P0-B (Provenance): when multiple Base recording rounds fall inside the same floored
    UTC minute, deterministically keeps only the latest recorder round (ts == max(ts) per
    minute; not guaranteed complete if any pool failed or was parked) so bid and ask never mix across rounds, and preserves per-side winning pool
    and collection-start timestamp (base_bid_ts, base_bid_pool, base_ask_ts, base_ask_pool).
    Missing bid or ask sides remain NaN. Note: pools in the same round share collection-start
    ts, which does not imply they executed on the same Base block.
    """
    conn = load.connect_snapshot(snapshot_path)
    try:
        cx_cols = {r[1] for r in conn.execute("PRAGMA table_info(cex_quotes)")}
        missing_id = {"venue", "path", "product"} - cx_cols
        if missing_id:
            raise ValueError(
                f"cex_quotes table is missing required identity column(s): {sorted(missing_id)}. "
                "Refusing ambiguous path-only filtering."
            )
        fetch_col = "fetch_s AS cb_fetch_s" if "fetch_s" in cx_cols else "NULL AS cb_fetch_s"
        cx = pd.read_sql(
            f"SELECT ts, ts AS cb_ts, {fetch_col}, bid AS cb_bid, ask AS cb_ask"
            f" FROM cex_quotes WHERE venue = ? AND path = ? AND product = ? ORDER BY ts",
            conn, params=(source, base_pair, cb_product))
        placeholders = ",".join("?" for _ in pools)
        pg = pd.read_sql(
            f"SELECT ts, pool, bid, ask, depth_usd, depth_bid, depth_ask FROM pegged_quotes"
            f" WHERE pair = ? AND pool IN ({placeholders}) ORDER BY ts",
            conn, params=(base_pair, *pools))
    finally:
        conn.close()

    num_cols = ["cb_bid", "cb_ask", "cb_ts", "cb_fetch_s",
                "base_bid", "base_bid_ts", "base_ask", "base_ask_ts",
                "open", "high", "low", "close", "volume"]
    str_cols = ["base_bid_pool", "base_ask_pool"]
    all_cols = ["cb_bid", "cb_ask", "cb_ts", "cb_fetch_s",
                "base_bid", "base_bid_ts", "base_bid_pool",
                "base_ask", "base_ask_ts", "base_ask_pool",
                "open", "high", "low", "close", "volume"]
    if cx.empty or pg.empty:
        return pd.DataFrame(columns=all_cols)

    cx.index = pd.to_datetime(cx.pop("ts"), unit="s", utc=True)
    cx = cx.astype(float).resample("1min").last()

    pg["time"] = pd.to_datetime(pg["ts"], unit="s", utc=True).dt.floor("1min")
    if size_usd <= config.QUOTE_SIZE_USD:
        b_col, a_col = "bid", "ask"
    else:
        at_size = np.isclose(pg["depth_usd"].astype(float), size_usd)
        pg = pg[at_size].copy()
        b_col, a_col = "depth_bid", "depth_ask"

    if pg.empty:
        return pd.DataFrame(columns=all_cols)

    # Deterministic round-selection: keep only the latest recorder round per minute
    # (not guaranteed complete if any pool failed or was parked in that round)
    pg["ts"] = pg["ts"].astype(float)
    latest_ts = pg.groupby("time")["ts"].transform("max")
    pg = pg[pg["ts"] == latest_ts].copy()

    pg[b_col] = pg[b_col].astype(float)
    pg[a_col] = pg[a_col].astype(float)

    # Per-side winning row selection preserving exact price, timestamp, and pool identity
    valid_b = pg.dropna(subset=[b_col])
    if valid_b.empty:
        bid_df = pd.DataFrame(columns=["base_bid", "base_bid_ts", "base_bid_pool"])
    else:
        b_idx = valid_b.groupby("time")[b_col].idxmax()
        bid_df = valid_b.loc[b_idx, ["time", b_col, "ts", "pool"]].set_index("time").rename(
            columns={b_col: "base_bid", "ts": "base_bid_ts", "pool": "base_bid_pool"})

    valid_a = pg.dropna(subset=[a_col])
    if valid_a.empty:
        ask_df = pd.DataFrame(columns=["base_ask", "base_ask_ts", "base_ask_pool"])
    else:
        a_idx = valid_a.groupby("time")[a_col].idxmin()
        ask_df = valid_a.loc[a_idx, ["time", a_col, "ts", "pool"]].set_index("time").rename(
            columns={a_col: "base_ask", "ts": "base_ask_ts", "pool": "base_ask_pool"})

    base_df = bid_df.join(ask_df, how="outer")

    ohlcv = candles.load_ohlcv(candles_path, cb_product, interval=1, source=source)
    # Outer join from first CEX quote onward so missing Base minutes remain visible as NaN
    df = cx.join(base_df, how="outer")
    df = df[df.index >= cx.index.min()].join(ohlcv, how="left")
    df = df.resample("1min").last()
    for c in num_cols:
        if c not in df.columns:
            df[c] = np.nan
        df[c] = df[c].astype(float)
    for c in str_cols:
        if c not in df.columns:
            df[c] = None
    return df[all_cols]


def _ts_or_none(arr, i):
    if arr is None or i >= len(arr):
        return None
    v = arr[i]
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    return float(v)


def _str_or_empty(arr, i):
    if arr is None or i >= len(arr):
        return ""
    v = arr[i]
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return ""
    return str(v)


def _cross_cashflow(side, size_usd, cb_px, base_px, quote_usd, fee_usd):
    """Quantity-consistent cash-flow P&L in quote USD for both cross-mode directions.

    fill_qty = size_usd / (cb_px * quote_usd) base units.
      buy_cb:  spend size_usd on CEX for fill_qty, sell fill_qty on Base at base_px
               -> gross_usd = fill_qty * base_px * quote_usd - size_usd
      sell_cb: sell fill_qty on CEX for size_usd, buy fill_qty on Base at base_px
               -> gross_usd = size_usd - fill_qty * base_px * quote_usd
    Returns (fill_qty, gross_usd, gross_bp, net_usd, net_bp).
    """
    fill_qty = size_usd / (cb_px * quote_usd)
    if side == "buy_cb":
        gross_usd = fill_qty * base_px * quote_usd - size_usd
    else:
        gross_usd = size_usd - fill_qty * base_px * quote_usd
    gross_bp = gross_usd / size_usd * 1e4
    net_usd = gross_usd - fee_usd
    net_bp = net_usd / size_usd * 1e4
    return fill_qty, gross_usd, gross_bp, net_usd, net_bp


def simulate_cross(df, min_edge_bp=1.0, size_usd=1000.0, gas_usd=0.001,
                   maker_bp=0.0, hedge_delay=1, vol_mult=3.0, strict=True,
                   quote_usd=1.0, cooldown_min=1,
                   min_hedge_buffer_s=DEFAULT_HEDGE_BUFFER_S,
                   order_ttl=1):
    """Chronological Level-1 cross-venue screener (IDLE -> PENDING_ORDER -> UNHEDGED -> IDLE).

    - order_ttl = 1 (default): P0 one-candle model (order rests for 1 candle, then expires).
    - order_ttl > 1: continuous resting-order model. Order stays active across consecutive
      eligible candles [sig_i+1 .. sig_i+order_ttl] at its ORIGINAL limit price (never
      silently repriced). If the existing limit price's edge vs Base deteriorates below
      min_edge_bp (or Base quote is missing) at minute i, cancellation is scheduled for
      the end of candle i (causal: remains exposed during candle i, cancels at i+1:00 if
      unfilled).
    - Requires hedge_delay >= 1, min_hedge_buffer_s >= 0, and order_ttl >= 1.
    - Future candle i + 1 is never inspected during iteration i.
    """
    if hedge_delay < 1:
        raise ValueError("hedge_delay must be >= 1 minute (0-delay is not causal with minute-floored quotes)")
    if min_hedge_buffer_s < 0:
        raise ValueError("min_hedge_buffer_s cannot be negative")
    if order_ttl < 1:
        raise ValueError("order_ttl must be >= 1 minute")
    if df.empty:
        return [], {
            "eligible_signals": 0, "signals": 0, "orders_placed": 0,
            "resting_minutes": 0, "resting_coverage_pct": 0.0,
            "fills": 0, "hedged_fills": 0, "delayed_hedges": 0,
            "unhedged_fills": 0, "unhedged_usd": 0.0,
            "cancelled_orders": 0, "expired_orders": 0, "avg_resting_min": None,
            "rejected_order_resting": 0, "rejected_while_unhedged": 0,
            "invalid_data_count": 0, "fill_rate": None,
        }

    cb_bid = df["cb_bid"].to_numpy(float)
    cb_ask = df["cb_ask"].to_numpy(float)
    base_bid = df["base_bid"].to_numpy(float)
    base_ask = df["base_ask"].to_numpy(float)
    cb_ts = df["cb_ts"].to_numpy(float) if "cb_ts" in df.columns else None
    cb_fetch_s = df["cb_fetch_s"].to_numpy(float) if "cb_fetch_s" in df.columns else None
    base_bid_ts = (df["base_bid_ts"].to_numpy(float) if "base_bid_ts" in df.columns
                   else (df["base_ts"].to_numpy(float) if "base_ts" in df.columns else None))
    base_ask_ts = (df["base_ask_ts"].to_numpy(float) if "base_ask_ts" in df.columns
                   else (df["base_ts"].to_numpy(float) if "base_ts" in df.columns else None))
    base_bid_pool = df["base_bid_pool"].to_numpy(object) if "base_bid_pool" in df.columns else None
    base_ask_pool = df["base_ask_pool"].to_numpy(object) if "base_ask_pool" in df.columns else None
    high = df["high"].to_numpy(float)
    low = df["low"].to_numpy(float)
    close = df["close"].to_numpy(float)
    vol = df["volume"].to_numpy(float)
    times = df.index
    n = len(df)
    maker_fee_usd = (maker_bp / 1e4) * size_usd
    total_fee_usd = maker_fee_usd + gas_usd
    fee_bp = total_fee_usd / size_usd * 1e4

    trades = []
    next_id = 1
    eligible_signals = 0
    orders_placed = 0
    resting_minutes = 0
    cancelled_orders = 0
    expired_orders = 0
    resting_durations = []
    rejected_order_resting = 0
    rejected_while_unhedged = 0
    invalid_data_count = 0
    next_allowed = {"buy_cb": 0, "sell_cb": 0}
    pending = {"buy_cb": None, "sell_cb": None}
    open_unhedged = {"buy_cb": None, "sell_cb": None}

    def _resolve_completed_candle(f_i):
        """Evaluate any PENDING_ORDER whose eligible candle f_i has just completed."""
        nonlocal next_id, resting_minutes, cancelled_orders, expired_orders
        for side in ("buy_cb", "sell_cb"):
            order = pending[side]
            if order is None:
                continue
            if f_i < order["first_candle_i"] or f_i > order["last_candle_i"]:
                continue
            order["candles_rested"] += 1
            resting_minutes += 1
            c_px = order["cb_px"]
            hit = (_buy_filled(low[f_i], c_px, strict) if side == "buy_cb"
                   else _sell_filled(high[f_i], c_px, strict))
            if hit and _vol_ok(vol[f_i], close[f_i], quote_usd, size_usd, vol_mult):
                resting_durations.append(order["candles_rested"])
                pending[side] = None
                fill_start = times[f_i]
                fill_end = fill_start + pd.Timedelta(seconds=60)
                fill_qty = size_usd / (c_px * quote_usd) if (c_px * quote_usd) > 0 else 0.0
                open_unhedged[side] = {
                    "trade_id": next_id,
                    "sig_i": order["sig_i"],
                    "f_i": f_i,
                    "fill_start": fill_start,
                    "fill_end": fill_end,
                    "target_h_i": f_i + hedge_delay,
                    "cb_px": c_px,
                    "base_sig_px": order["base_sig_px"],
                    "sig_bp": order["sig_bp"],
                    "fill_qty": float(fill_qty),
                    "fill_vol": float(vol[f_i]),
                    "cb_quote_ts": order["cb_quote_ts"],
                    "cb_fetch_s": order["cb_fetch_s"],
                    "flags": list(order["flags"]),
                }
                next_id += 1
            elif order["cancel_after_candle"] is not None and f_i >= order["cancel_after_candle"]:
                cancelled_orders += 1
                resting_durations.append(order["candles_rested"])
                pending[side] = None
            elif f_i >= order["last_candle_i"]:
                expired_orders += 1
                resting_durations.append(order["candles_rested"])
                pending[side] = None

    def _try_hedge_unhedged(i):
        """Attempt to hedge any UNHEDGED position at minute i if Base quote is valid and causal."""
        for side in ("buy_cb", "sell_cb"):
            pos = open_unhedged[side]
            if pos is None or i < pos["target_h_i"]:
                continue
            b_px = base_bid[i] if side == "buy_cb" else base_ask[i]
            b_ts = _ts_or_none(base_bid_ts if side == "buy_cb" else base_ask_ts, i)
            b_pool = _str_or_empty(base_bid_pool if side == "buy_cb" else base_ask_pool, i)
            if math.isnan(b_px):
                if "missing_base_hedge" not in pos["flags"]:
                    pos["flags"].append("missing_base_hedge")
                continue
            if b_ts is None:
                if "missing_base_hedge_ts" not in pos["flags"]:
                    pos["flags"].append("missing_base_hedge_ts")
                continue
            fill_end_ts = pos["fill_end"].timestamp()
            if b_ts < fill_end_ts + min_hedge_buffer_s:
                if "hedge_quote_too_early" not in pos["flags"]:
                    pos["flags"].append("hedge_quote_too_early")
                continue

            delayed = i > pos["target_h_i"]
            flags = list(pos["flags"])
            if delayed and "delayed_hedge" not in flags:
                flags.append("delayed_hedge")
            fill_qty, gross_usd, gross_bp, net_usd, net_bp = _cross_cashflow(
                side, size_usd, pos["cb_px"], b_px, quote_usd, total_fee_usd)
            trades.append(CrossTrade(
                trade_id=pos["trade_id"],
                side=side,
                signal_time=times[pos["sig_i"]],
                fill_candle_start=pos["fill_start"],
                fill_candle_end=pos["fill_end"],
                modeled_hedge_time=pd.Timestamp(b_ts, unit="s", tz="UTC"),
                cb_px=float(pos["cb_px"]),
                base_signal_px=float(pos["base_sig_px"]),
                base_hedge_px=float(b_px),
                signal_bp=float(pos["sig_bp"]),
                net_bp=float(net_bp),
                adverse_bp=float(net_bp - pos["sig_bp"]),
                net_usd=float(net_usd),
                status="hedged_delayed" if delayed else "hedged",
                size_usd=float(size_usd),
                fill_qty=float(fill_qty),
                unhedged_qty=0.0,
                unhedged_usd=0.0,
                fill_vol=float(pos["fill_vol"]),
                hedge_delay=int(i - pos["f_i"]),
                cb_quote_ts=pos["cb_quote_ts"],
                cb_fetch_s=pos["cb_fetch_s"],
                hedge_quote_ts=b_ts,
                hedge_pool=b_pool,
                base_hedge_bid=_ts_or_none(base_bid, i),
                base_hedge_ask=_ts_or_none(base_ask, i),
                gross_bp=float(gross_bp),
                gross_usd=float(gross_usd),
                fee_bp=float(fee_bp),
                slippage_bp=0.0,
                flags=",".join(flags),
            ))
            open_unhedged[side] = None
            next_allowed[side] = i + cooldown_min

    for i in range(n):
        # 1) Candle i - 1 has now completed at times[i]; recognize fills / cancellations / expiries
        if i >= 1:
            _resolve_completed_candle(i - 1)

        # 2) Attempt to hedge any unhedged positions eligible at minute i
        _try_hedge_unhedged(i)

        # 3) Signal-deterioration check on any STILL-RESTING order (never reprices original limit_px).
        #    Causal timing: cancel scheduled at minute i takes effect at the END of candle i.
        if order_ttl > 1:
            for side in ("buy_cb", "sell_cb"):
                order = pending[side]
                if order is None or order["cancel_after_candle"] is not None:
                    continue
                if i < order["first_candle_i"] or i >= order["last_candle_i"]:
                    continue
                b_cur = base_bid[i] if side == "buy_cb" else base_ask[i]
                if math.isnan(b_cur):
                    order["cancel_after_candle"] = i
                else:
                    _, _, _, _, cur_bp = _cross_cashflow(
                        side, size_usd, order["cb_px"], b_cur, quote_usd, total_fee_usd)
                    if cur_bp < min_edge_bp:
                        order["cancel_after_candle"] = i

        # 4) Evaluate new signal at minute i (requires candle i + 1 to exist for resting order)
        if i >= n - 1:
            continue

        for side in ("buy_cb", "sell_cb"):
            c_px = cb_bid[i] if side == "buy_cb" else cb_ask[i]
            b_sig = base_bid[i] if side == "buy_cb" else base_ask[i]
            if math.isnan(c_px) or math.isnan(b_sig):
                continue
            _, _, _, _, sig_bp = _cross_cashflow(side, size_usd, c_px, b_sig, quote_usd, total_fee_usd)
            if sig_bp < min_edge_bp:
                continue
            eligible_signals += 1
            if pending[side] is not None:
                rejected_order_resting += 1
                continue
            if open_unhedged[side] is not None:
                rejected_while_unhedged += 1
                continue
            if i < next_allowed[side]:
                continue
            orders_placed += 1
            flags = []
            c_ts = _ts_or_none(cb_ts, i)
            if c_ts is not None and (c_ts % 60.0) >= 50.0:
                flags.append("cb_quote_late_in_min")
            pending[side] = {
                "sig_i": i,
                "first_candle_i": i + 1,
                "last_candle_i": i + order_ttl,
                "cancel_after_candle": None,
                "candles_rested": 0,
                "cb_px": float(c_px),
                "base_sig_px": float(b_sig),
                "sig_bp": float(sig_bp),
                "cb_quote_ts": c_ts,
                "cb_fetch_s": _ts_or_none(cb_fetch_s, i),
                "flags": flags,
            }

    # Resolve any pending order whose eligible candle was the final bar n - 1
    if n >= 1:
        _resolve_completed_candle(n - 1)
    # Any order still pending after the final bar (dataset ended before TTL) counts as expired
    for side in ("buy_cb", "sell_cb"):
        order = pending[side]
        if order is not None:
            expired_orders += 1
            resting_durations.append(order["candles_rested"])
            pending[side] = None

    # Record all unresolved unhedged positions explicitly (NEVER discard)
    for side in ("buy_cb", "sell_cb"):
        pos = open_unhedged[side]
        if pos is None:
            continue
        flags = list(pos["flags"])
        if not any(f in flags for f in ("missing_base_hedge", "missing_base_hedge_ts", "hedge_quote_too_early")):
            flags.append("missing_base_hedge")
        flags.append("unhedged_exposure")
        if "missing_base_hedge_ts" in flags:
            invalid_data_count += 1
        trades.append(CrossTrade(
            trade_id=pos["trade_id"],
            side=side,
            signal_time=times[pos["sig_i"]],
            fill_candle_start=pos["fill_start"],
            fill_candle_end=pos["fill_end"],
            modeled_hedge_time=None,
            cb_px=pos["cb_px"],
            base_signal_px=pos["base_sig_px"],
            base_hedge_px=None,
            signal_bp=pos["sig_bp"],
            net_bp=None,
            adverse_bp=None,
            net_usd=None,
            status="unhedged",
            size_usd=float(size_usd),
            fill_qty=pos["fill_qty"],
            unhedged_qty=pos["fill_qty"],
            unhedged_usd=float(size_usd),
            fill_vol=pos["fill_vol"],
            hedge_delay=int(hedge_delay),
            cb_quote_ts=pos["cb_quote_ts"],
            cb_fetch_s=pos["cb_fetch_s"],
            hedge_quote_ts=None,
            hedge_pool="",
            base_hedge_bid=None,
            base_hedge_ask=None,
            gross_bp=None,
            gross_usd=None,
            fee_bp=float(maker_bp),
            slippage_bp=0.0,
            flags=",".join(flags),
        ))

    trades.sort(key=lambda t: (t.fill_candle_end, t.trade_id))
    hedged = [t for t in trades if t.status != "unhedged"]
    delayed = [t for t in trades if t.status == "hedged_delayed"]
    unhedged = [t for t in trades if t.status == "unhedged"]
    fill_rate = (100.0 * len(trades) / orders_placed) if orders_placed else None
    avg_rest = (sum(resting_durations) / len(resting_durations)) if resting_durations else None
    return trades, {
        "eligible_signals": eligible_signals,
        "signals": orders_placed,
        "orders_placed": orders_placed,
        "resting_minutes": resting_minutes,
        "resting_coverage_pct": (100.0 * resting_minutes / n) if n else 0.0,
        "fills": len(trades),
        "hedged_fills": len(hedged),
        "delayed_hedges": len(delayed),
        "unhedged_fills": len(unhedged),
        "unhedged_usd": sum(t.unhedged_usd for t in unhedged),
        "cancelled_orders": cancelled_orders,
        "expired_orders": expired_orders,
        "avg_resting_min": avg_rest,
        "rejected_order_resting": rejected_order_resting,
        "rejected_while_unhedged": rejected_while_unhedged,
        "invalid_data_count": invalid_data_count,
        "fill_rate": fill_rate,
    }


def daily_stats(trades, index, time_attr="exit_time", unhedged_fills=0,
                invalid_data_count=0, min_days=MIN_SCREEN_DAYS,
                min_trades=MIN_SCREEN_TRADES):
    """Daily net bp series across local calendar days + Level-1 screening verdict.

    Fixed verdict priority (pre-registered):
      1. INVALID_DATA         if invalid_data_count > 0 or any trade flagged timestamp_order_suspect
      2. UNRESOLVED_EXPOSURE  if unhedged_fills > 0 (distinct from INVALID_DATA)
      3. CANDIDATE_FOR_SIM    days >= min_days, completed >= min_trades, pos_days >= ceil(6/7 * days),
                              mean > 2 * SE
      4. REJECTED_BY_SCREEN   days >= min_days, completed >= min_trades, neg_days >= ceil(6/7 * days),
                              mean < -2 * SE
      5. INSUFFICIENT_EVIDENCE  everything else.
    """
    if len(index) == 0:
        return {"days": 0, "pos_days": 0, "completed_trades": 0, "mean_bp": None,
                "se_bp": None, "verdict": "INSUFFICIENT_EVIDENCE"}
    all_days = sorted({t.tz_convert(bt.LOCAL_TZ).strftime("%Y-%m-%d") for t in index})
    by_day = {d: 0.0 for d in all_days}
    completed = 0
    suspect_ts = invalid_data_count
    unhedged = unhedged_fills
    for tr in trades:
        flags = getattr(tr, "flags", "") or ""
        if "timestamp_order_suspect" in flags or "missing_base_hedge_ts" in flags:
            suspect_ts += 1
        if getattr(tr, "status", None) == "unhedged":
            if unhedged_fills == 0:
                unhedged += 1
            continue
        ts = getattr(tr, time_attr)
        if ts is None or tr.net_bp is None:
            continue
        completed += 1
        d = ts.tz_convert(bt.LOCAL_TZ).strftime("%Y-%m-%d")
        if d in by_day:
            by_day[d] += tr.net_bp
    vals = np.array([by_day[d] for d in all_days], dtype=float)
    n = len(vals)
    pos = int(np.sum(vals > 0))
    neg = int(np.sum(vals < 0))
    mean = float(np.mean(vals))
    se = float(np.std(vals, ddof=1) / math.sqrt(n)) if n >= 2 else None
    need = math.ceil(SCREEN_DAY_FRAC * n)

    if suspect_ts > 0:
        verdict = "INVALID_DATA"
    elif unhedged > 0:
        verdict = "UNRESOLVED_EXPOSURE"
    elif n >= min_days and completed >= min_trades and se is not None and se > 0:
        if pos >= need and mean > SCREEN_MIN_TSTAT * se:
            verdict = "CANDIDATE_FOR_SIM"
        elif neg >= need and mean < -SCREEN_MIN_TSTAT * se:
            verdict = "REJECTED_BY_SCREEN"
        else:
            verdict = "INSUFFICIENT_EVIDENCE"
    else:
        verdict = "INSUFFICIENT_EVIDENCE"
    return {"days": n, "pos_days": pos, "completed_trades": completed,
            "mean_bp": mean, "se_bp": se, "verdict": verdict}


def _avg(vals):
    clean = [v for v in vals if v is not None]
    return sum(clean) / len(clean) if clean else None


def _f(v, spec):
    return "-" if v is None else format(v, spec)


def print_cex_report(trades, bars, args):
    days = (bars.index[-1] - bars.index[0]).total_seconds() / 86400 if len(bars) > 1 else 0.0
    active = int(bars["close"].notna().sum())
    print(f"CEX 0%-MAKER SCREEN  {args.source} {args.pair}  window {args.window}m  "
          f"entry |z|>{args.entry}  exit {args.exit}  offset {args.offset}bp  "
          f"size ${args.size:,.0f}/book  vol>={args.vol_mult}x  strict={args.strict}  "
          f"max_stale={args.max_stale_min}m")
    print(f"forced-exit assumptions: taker={args.taker_bp}bp, spread={args.exit_spread_bp}bp, "
          f"slippage={args.exit_slippage_bp}bp (flagged 'estimated_forced_exit' when BBO unavailable)")
    print("return basis: cheap book in quote (B), rich book in home token (A, approx USD via size)")
    print(f"data {days:.1f} days ({active:,} active 1m candles / {len(bars):,} minutes)")
    print(f"{'book':<7}{'trades':>7}{'win %':>7}{'avg bp':>9}{'total bp':>10}{'total $':>10}"
          f"{'hold m':>8}{'mk+5m':>8}{'mk+15m':>8}{'mk+60m':>8}{'max-h':>7}")
    for name in ("cheap", "rich", "all"):
        sub = trades if name == "all" else [t for t in trades if t.book == name]
        if name != "all" and args.side not in ("both", name):
            continue
        s = bt.summarize(sub)
        m5 = _avg([t.markout_5m for t in sub])
        m15 = _avg([t.markout_15m for t in sub])
        m60 = _avg([t.markout_60m for t in sub])
        print(f"{name:<7}{s['trades']:>7}{_f(s['win_pct'], '.0f'):>7}{_f(s['avg_net_bp'], '+.2f'):>9}"
              f"{s['total_bp']:>+10.2f}{s['total_usd']:>+10.2f}{_f(s['avg_hold_min'], '.0f'):>8}"
              f"{_f(m5, '+.2f'):>8}{_f(m15, '+.2f'):>8}{_f(m60, '+.2f'):>8}{s['max_hold_exits']:>7}")
    risk = equity_risk_metrics(trades, bars, args.size)
    est = sum(1 for t in trades if "estimated_forced_exit" in t.flags)
    print(f"risk (both books combined): realized_dd {risk['realized_max_dd_bp']:+.2f} bp "
          f"(${risk['realized_max_dd_usd']:+.2f}) | "
          f"mtm_dd (incl. open) {risk['mtm_max_dd_bp']:+.2f} bp "
          f"(${risk['mtm_max_dd_usd']:+.2f}) | "
          f"realized ${risk['realized_usd']:+.2f}, unrealized ${risk['unrealized_usd']:+.2f} | "
          f"estimated_forced_exits={est}")
    ds = daily_stats(trades, bars.index, time_attr="exit_time")
    print(f"daily: {ds['pos_days']}/{ds['days']} days > 0 | "
          f"mean {_f(ds['mean_bp'], '+.2f')} bp/day (SE {_f(ds['se_bp'], '.2f')}) | "
          f"screen verdict: {ds['verdict']}")


def print_cross_report(trades, st, df, args):
    days = (df.index[-1] - df.index[0]).total_seconds() / 86400 if len(df) > 1 else 0.0
    hedged = [t for t in trades if t.status != "unhedged"]
    unhedged = [t for t in trades if t.status == "unhedged"]
    print(f"CROSS-VENUE 0%-MAKER SCREEN (THEORETICAL, NO INVENTORY MODEL)  "
          f"{args.source} {args.pair} <-> Base {args.base_pair}  "
          f"min_edge {args.min_edge}bp  size ${args.size:,.0f}  hedge_delay {args.hedge_delay}m  "
          f"buffer>={args.hedge_buffer_s}s  order_ttl={args.cross_order_ttl}m  "
          f"vol>={args.vol_mult}x  strict={args.strict}")
    print(f"data {days:.1f} days ({len(df):,} minutes) | elig_sigs {st['eligible_signals']:,} | "
          f"orders {st['orders_placed']:,} | resting {st['resting_minutes']:,}m "
          f"({st['resting_coverage_pct']:.1f}%, avg {_f(st['avg_resting_min'], '.2f')}m) | "
          f"fills {st['fills']:,} ({_f(st['fill_rate'], '.1f')}%) | "
          f"cancels {st['cancelled_orders']} | expired {st['expired_orders']} | "
          f"hedged {st['hedged_fills']} (delayed {st['delayed_hedges']}) | "
          f"unhedged {st['unhedged_fills']} (${st['unhedged_usd']:,.2f}) | "
          f"rej_resting {st['rejected_order_resting']} | rej_unhedged {st['rejected_while_unhedged']}")
    print(f"{'side':<9}{'hedged':>7}{'win %':>7}{'sig bp':>9}{'net bp':>9}{'adv bp':>9}"
          f"{'total bp':>10}{'total $':>10}")
    for name in ("buy_cb", "sell_cb", "all"):
        sub = hedged if name == "all" else [t for t in hedged if t.side == name]
        if not sub:
            print(f"{name:<9}{0:>7}{'-':>7}{'-':>9}{'-':>9}{'-':>9}{0.0:>+10.2f}{0.0:>+10.2f}")
            continue
        wins = sum(1 for t in sub if t.net_bp > 0)
        print(f"{name:<9}{len(sub):>7}{100 * wins / len(sub):>7.0f}"
              f"{_avg([t.signal_bp for t in sub]):>+9.2f}"
              f"{_avg([t.net_bp for t in sub]):>+9.2f}"
              f"{_avg([t.adverse_bp for t in sub]):>+9.2f}"
              f"{sum(t.net_bp for t in sub):>+10.2f}"
              f"{sum(t.net_usd for t in sub):>+10.2f}")
    if unhedged:
        print(f"UNHEDGED EXPOSURE (excluded from realized P&L above): {len(unhedged)} fills, "
              f"total ${sum(t.unhedged_usd for t in unhedged):,.2f}")
    ds = daily_stats(trades, df.index, time_attr="modeled_hedge_time",
                     unhedged_fills=st["unhedged_fills"],
                     invalid_data_count=st["invalid_data_count"])
    print(f"daily (hedged only): {ds['pos_days']}/{ds['days']} days > 0 | "
          f"mean {_f(ds['mean_bp'], '+.2f')} bp/day (SE {_f(ds['se_bp'], '.2f')}) | "
          f"screen verdict: {ds['verdict']}")


def main(argv=None):
    ap = argparse.ArgumentParser(description="Level-1 0%-maker opportunity screener (CEX or CEX vs Base).")
    ap.add_argument("--mode", choices=["cex", "cross"], default="cex")
    ap.add_argument("--source", default="coinbase")
    ap.add_argument("--pair", default="USDT-USDC", help="CEX product in candles.sqlite")
    ap.add_argument("--base-pair", default="USDT/USDC", help="Base pair in snapshot (cross mode)")
    ap.add_argument("--candles", default=config.CANDLES_PATH)
    ap.add_argument("--snapshot", default=config.SNAPSHOT_PATH)
    ap.add_argument("--pools", default=",".join(DEFAULT_DEEP_POOLS))
    ap.add_argument("--window", type=int, default=240)
    ap.add_argument("--entry", type=float, default=2.0)
    ap.add_argument("--exit", type=float, default=0.0)
    ap.add_argument("--offset", type=float, default=0.0, help="passive limit offset in bp")
    ap.add_argument("--side", choices=["both", "cheap", "rich"], default="both")
    ap.add_argument("--size", type=float, default=1000.0)
    ap.add_argument("--maker-bp", type=float, default=0.0)
    ap.add_argument("--taker-bp", type=float, default=1.0)
    ap.add_argument("--exit-spread-bp", type=float, default=1.0, help="forced-exit spread penalty when BBO unavailable")
    ap.add_argument("--exit-slippage-bp", type=float, default=0.5, help="forced-exit slippage penalty in bp")
    ap.add_argument("--max-stale-min", type=int, default=0, help="max minutes since last candle to allow signals")
    ap.add_argument("--gas", type=float, default=config.BT_GAS_USD)
    ap.add_argument("--delay", type=int, default=1)
    ap.add_argument("--order-ttl", type=int, default=30)
    ap.add_argument("--max-hold", type=int, default=1440)
    ap.add_argument("--min-edge", type=float, default=1.0, help="min signal net bp (cross mode)")
    ap.add_argument("--hedge-delay", type=int, default=1, help="minutes after fill candle to hedge on Base (>= 1)")
    ap.add_argument("--hedge-buffer-s", type=float, default=DEFAULT_HEDGE_BUFFER_S,
                    help="min seconds after fill_candle_end required for base_quote_ts (default 2.0)")
    ap.add_argument("--cross-order-ttl", type=int, default=1,
                    help="cross mode order TTL in candles (1 = P0 one-candle model, >1 = continuous resting)")
    ap.add_argument("--vol-mult", type=float, default=3.0, help="min candle notional / size_usd")
    ap.add_argument("--quote-usd", type=float, default=1.0, help="USD per quote token (1 for USDC, ~ETH price for ETH)")
    ap.add_argument("--non-strict", action="store_true", help="allow <= / >= touch fills instead of strict cross-through")
    ap.add_argument("--since", help="start, local time: 2026-11-17 or '2026-11-17 20:31'")
    ap.add_argument("--until", help="end (not included), local time")
    ap.add_argument("--sweep", action="store_true", help="cex mode: sweep window x entry")
    args = ap.parse_args(argv)
    args.strict = not args.non_strict

    since, until = bt.parse_local(args.since), bt.parse_local(args.until)
    if args.mode == "cex":
        bars = bt.window_bars(candles.load_ohlcv(args.candles, args.pair, 1, args.source), since, until)
        if bars.empty:
            print(f"no candles for {args.source} {args.pair} in {args.candles}")
            return
        if args.sweep:
            windows = (60, 240, 720, 1440)
            entries = (1.5, 2.0, 2.5, 3.0)
            print(f"SWEEP {args.source} {args.pair}  size ${args.size:,.0f}  offset {args.offset}bp  "
                  f"vol>={args.vol_mult}x  max_stale={args.max_stale_min}m  (total net bp / trades)")
            print(f"{'window':>8}" + "".join(f"{'entry ' + str(e):>16}" for e in entries))
            for w in windows:
                cells = []
                for e in entries:
                    ts = simulate_cex(bars, w, e, args.exit, args.side, args.size,
                                      args.maker_bp, args.taker_bp, args.offset, args.delay,
                                      args.order_ttl, args.max_hold, args.vol_mult,
                                      args.strict, args.quote_usd, args.exit_spread_bp,
                                      args.exit_slippage_bp, args.max_stale_min)
                    s = bt.summarize(ts)
                    cells.append(f"{s['total_bp']:+.1f} / {s['trades']}")
                print(f"{w:>8}" + "".join(f"{c:>16}" for c in cells))
            return
        trades = simulate_cex(bars, args.window, args.entry, args.exit, args.side, args.size,
                              args.maker_bp, args.taker_bp, args.offset, args.delay,
                              args.order_ttl, args.max_hold, args.vol_mult,
                              args.strict, args.quote_usd, args.exit_spread_bp,
                              args.exit_slippage_bp, args.max_stale_min)
        print_cex_report(trades, bars, args)
    else:
        pools = tuple(p.strip() for p in args.pools.split(",") if p.strip())
        df = bt.window_bars(load_cross_frame(args.snapshot, args.candles, args.base_pair,
                                             args.pair, pools, args.size, args.source), since, until)
        if df.empty:
            print(f"no matched quotes for {args.pair} <-> {args.base_pair}")
            return
        trades, st = simulate_cross(df, args.min_edge, args.size, args.gas, args.maker_bp,
                                    args.hedge_delay, args.vol_mult, args.strict, args.quote_usd,
                                    min_hedge_buffer_s=args.hedge_buffer_s,
                                    order_ttl=args.cross_order_ttl)
        print_cross_report(trades, st, df, args)


if __name__ == "__main__":
    main()
