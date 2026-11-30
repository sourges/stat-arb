"""Unit tests for cb_backtest.py and candles.load_ohlcv with hand-worked numbers."""
import math
import os
import sqlite3
import tempfile
import unittest

import numpy as np
import pandas as pd

import candles
import cb_backtest as cb


def make_ohlcv(rows, start="2026-11-10 00:00"):
    """rows: [(open, high, low, close, volume)] or None for a quiet minute."""
    idx = pd.date_range(start, periods=len(rows), freq="1min", tz="UTC")
    data = [(np.nan, np.nan, np.nan, np.nan, np.nan) if r is None else r for r in rows]
    return pd.DataFrame(data, index=idx, columns=["open", "high", "low", "close", "volume"])


class TestCexSimulation(unittest.TestCase):
    def _setup_bars(self, fill_low, fill_vol=10_000.0, exit_high=1.0002):
        rows = [
            (1.0000, 1.0001, 0.9999, 1.0001, 5000.0),
            (1.0000, 1.0001, 0.9999, 0.9999, 5000.0),
            (1.0000, 1.0001, 0.9999, 1.0000, 5000.0),
            (1.0000, 1.0001, 0.9999, 1.0001, 5000.0),
            (1.0000, 1.0001, 0.9999, 0.9999, 5000.0),
            (0.9995, 0.9995, 0.9990, 0.9990, 5000.0),      # i=5: signal cheap buy @ 0.9990
            (0.9990, 0.9991, fill_low, 0.9990, fill_vol),  # i=6: entry fill candidate
            (0.9999, 1.0000, 0.9998, 1.0000, 5000.0),      # i=7: z reverts -> signal sell @ 1.0000
            (1.0000, exit_high, 0.9999, 1.0000, 10000.0),  # i=8: exit fill candidate
            (1.0000, 1.0001, 0.9999, 1.0000, 5000.0),
            (1.0000, 1.0001, 0.9999, 1.0000, 5000.0),
            (1.0000, 1.0001, 0.9999, 0.9995, 5000.0),      # i=11: +5m markout from i=6
        ]
        return make_ohlcv(rows)

    def test_strict_cross_through_rejects_touch_and_fills_cross(self):
        bars_touch = self._setup_bars(fill_low=0.9990)
        self.assertEqual(cb.simulate_cex(bars_touch, window=5, entry_z=2.0, side="cheap",
                                         size_usd=1000.0, vol_mult=3.0, strict=True), [])
        trades_loose = cb.simulate_cex(bars_touch, window=5, entry_z=2.0, side="cheap",
                                       size_usd=1000.0, vol_mult=3.0, strict=False)
        self.assertEqual(len(trades_loose), 1)
        bars_cross = self._setup_bars(fill_low=0.9989)
        trades = cb.simulate_cex(bars_cross, window=5, entry_z=2.0, side="cheap",
                                 size_usd=1000.0, vol_mult=3.0, strict=True)
        self.assertEqual(len(trades), 1)
        t = trades[0]
        self.assertEqual(t.reason, "revert")
        self.assertAlmostEqual(t.gross_bp, (1.0000 / 0.9990 - 1.0) * 1e4, places=4)
        self.assertAlmostEqual(t.net_bp, t.gross_bp, places=4)
        self.assertAlmostEqual(t.markout_5m, (0.9995 / 0.9990 - 1.0) * 1e4, places=4)

    def test_volume_filter_blocks_thin_candles(self):
        bars_thin = self._setup_bars(fill_low=0.9989, fill_vol=2000.0)
        self.assertEqual(cb.simulate_cex(bars_thin, window=5, entry_z=2.0, side="cheap",
                                         size_usd=1000.0, vol_mult=3.0, strict=True), [])

    def test_order_ttl_expires_unfilled_entry(self):
        bars = self._setup_bars(fill_low=0.9995)
        bars.iloc[10, bars.columns.get_loc("low")] = 0.9980
        bars.iloc[10, bars.columns.get_loc("volume")] = 10000.0
        trades = cb.simulate_cex(bars, window=5, entry_z=2.0, side="cheap",
                                 size_usd=1000.0, order_ttl=2, vol_mult=3.0, strict=True)
        self.assertEqual(trades, [])

    def test_forced_exit_includes_spread_and_slippage_and_flags_estimated(self):
        rows = [
            (1.0000, 1.0001, 0.9999, 1.0001, 5000.0),
            (1.0000, 1.0001, 0.9999, 0.9999, 5000.0),
            (1.0000, 1.0001, 0.9999, 1.0000, 5000.0),
            (1.0000, 1.0001, 0.9999, 1.0001, 5000.0),
            (1.0000, 1.0001, 0.9999, 0.9999, 5000.0),
            (0.9995, 0.9995, 0.9990, 0.9990, 5000.0),
            (0.9990, 0.9991, 0.9989, 0.9990, 10000.0),
            (0.9990, 0.9990, 0.9989, 0.9990, 5000.0),
            (0.9990, 0.9990, 0.9989, 0.9990, 5000.0),
        ]
        bars = make_ohlcv(rows)
        trades = cb.simulate_cex(bars, window=5, entry_z=2.0, side="cheap", size_usd=1000.0,
                                 maker_bp=0.0, taker_bp=1.0, max_hold=2, vol_mult=3.0,
                                 exit_spread_bp=1.0, exit_slippage_bp=0.5)
        self.assertEqual(len(trades), 1)
        t = trades[0]
        self.assertEqual(t.reason, "max hold")
        self.assertAlmostEqual(t.exit_px, 0.9990 * (1.0 - 1.5 / 1e4), places=7)
        self.assertLess(t.exit_px, 0.9990)
        self.assertAlmostEqual(t.net_bp, -2.5, places=3)
        self.assertIn("estimated_forced_exit", t.flags)

        bars["bid"] = bars["close"] - 0.0001
        bars["ask"] = bars["close"] + 0.0001
        trades_bbo = cb.simulate_cex(bars, window=5, entry_z=2.0, side="cheap", size_usd=1000.0,
                                     maker_bp=0.0, taker_bp=1.0, max_hold=2, vol_mult=3.0,
                                     exit_spread_bp=1.0, exit_slippage_bp=0.5)
        self.assertEqual(trades_bbo[0].flags, "")
        self.assertAlmostEqual(trades_bbo[0].exit_px, (0.9990 - 0.0001) * (1.0 - 0.5 / 1e4), places=7)

    def test_stale_missing_candle_suppresses_signal(self):
        rows = [
            (1.0000, 1.0001, 0.9999, 1.0001, 5000.0),
            (1.0000, 1.0001, 0.9999, 0.9999, 5000.0),
            (1.0000, 1.0001, 0.9999, 1.0000, 5000.0),
            (0.9995, 0.9995, 0.9990, 0.9990, 5000.0),
            None,
            (0.9990, 0.9991, 0.9985, 0.9990, 10000.0),
            (1.0000, 1.0005, 0.9999, 1.0000, 10000.0),
        ]
        bars = make_ohlcv(rows)
        trades_fresh = cb.simulate_cex(bars, window=5, entry_z=1.2, side="cheap", size_usd=1000.0,
                                       order_ttl=1, vol_mult=3.0, max_stale_min=0)
        self.assertEqual(trades_fresh, [])
        trades_stale = cb.simulate_cex(bars, window=5, entry_z=1.2, side="cheap", size_usd=1000.0,
                                       order_ttl=1, vol_mult=3.0, max_stale_min=1)
        self.assertEqual(len(trades_stale), 1)

    def test_mtm_drawdown_captures_open_position_dip(self):
        rows = [
            (1.0000, 1.0001, 0.9999, 1.0001, 5000.0),
            (1.0000, 1.0001, 0.9999, 0.9999, 5000.0),
            (1.0000, 1.0001, 0.9999, 1.0000, 5000.0),
            (1.0000, 1.0001, 0.9999, 1.0001, 5000.0),
            (1.0000, 1.0001, 0.9999, 0.9999, 5000.0),
            (0.9995, 0.9995, 0.9990, 0.9990, 5000.0),
            (0.9990, 0.9991, 0.9989, 0.9990, 10000.0),
            (0.9985, 0.9985, 0.9980, 0.9980, 5000.0),
            (1.0000, 1.0001, 0.9999, 1.0000, 5000.0),
            (1.0000, 1.0002, 0.9999, 1.0000, 10000.0),
        ]
        bars = make_ohlcv(rows)
        trades = cb.simulate_cex(bars, window=5, entry_z=2.0, side="cheap", size_usd=1000.0, vol_mult=3.0)
        self.assertEqual(len(trades), 1)
        risk = cb.equity_risk_metrics(trades, bars, size_usd=1000.0)
        self.assertAlmostEqual(risk["realized_max_dd_bp"], 0.0, places=4)
        self.assertAlmostEqual(risk["mtm_max_dd_bp"], (0.9980 / 0.9990 - 1.0) * 1e4, places=3)
        self.assertLess(risk["mtm_max_dd_bp"], -9.0)


class TestCrossSimulation(unittest.TestCase):
    def _base_df(self, n=6, ts_offset=3.0):
        idx = pd.date_range("2026-11-26 00:00", periods=n, freq="1min", tz="UTC")
        ts = [t.timestamp() + ts_offset for t in idx]
        return pd.DataFrame({
            "cb_bid":        [1.1400] * n,
            "cb_ask":        [1.1405] * n,  # below base_ask so only buy_cb signals in single-side tests
            "cb_ts":         ts,
            "cb_fetch_s":    [0.2] * n,
            "base_bid":      [1.1410, 1.1408, 1.1404, 1.1405, 1.1405, 1.1405][:n],
            "base_bid_ts":   ts,
            "base_bid_pool": ["aerov3-ts1"] * n,
            "base_ask":      [1.1412, 1.1410, 1.1406, 1.1407, 1.1407, 1.1407][:n],
            "base_ask_ts":   ts,
            "base_ask_pool": ["aerov3-ts1"] * n,
            "open":          [1.1405] * n,
            "high":          [1.1410] * n,
            "low":           [1.1401, 1.1395, 1.1401, 1.1401, 1.1401, 1.1401][:n],
            "close":         [1.1405, 1.1398, 1.1400, 1.1400, 1.1400, 1.1400][:n],
            "volume":        [5.0] * n,
        }, index=idx)

    def test_rejects_zero_and_negative_hedge_delay(self):
        df = self._base_df()
        with self.assertRaises(ValueError):
            cb.simulate_cross(df, hedge_delay=0)
        with self.assertRaises(ValueError):
            cb.simulate_cross(df, hedge_delay=-1)
        t1, _ = cb.simulate_cross(df, min_edge_bp=2.0, hedge_delay=1, quote_usd=2000.0, min_hedge_buffer_s=2.0)
        t2, _ = cb.simulate_cross(df, min_edge_bp=2.0, hedge_delay=2, quote_usd=2000.0, min_hedge_buffer_s=2.0)
        self.assertEqual(len(t1), 1)
        self.assertEqual(len(t2), 1)
        self.assertEqual(t2[0].hedge_delay, 2)

    def test_uses_later_base_price_and_measures_adverse_selection(self):
        df = self._base_df(5)
        trades, st = cb.simulate_cross(df, min_edge_bp=2.0, size_usd=1000.0, gas_usd=0.0,
                                       maker_bp=0.0, hedge_delay=1, vol_mult=3.0,
                                       strict=True, quote_usd=2000.0, min_hedge_buffer_s=2.0)
        self.assertEqual(len(trades), 1)
        t = trades[0]
        self.assertEqual(t.side, "buy_cb")
        self.assertEqual(t.status, "hedged")
        self.assertEqual(t.hedge_pool, "aerov3-ts1")
        self.assertEqual(t.fill_candle_start, df.index[1])
        self.assertEqual(t.fill_candle_end, df.index[1] + pd.Timedelta(seconds=60))
        self.assertEqual(t.modeled_hedge_time, pd.Timestamp(df["base_bid_ts"].iloc[2], unit="s", tz="UTC"))
        expected_sig = (1.1410 / 1.1400 - 1.0) * 1e4
        expected_real = (1.1404 / 1.1400 - 1.0) * 1e4
        self.assertAlmostEqual(t.signal_bp, expected_sig, places=4)
        self.assertAlmostEqual(t.net_bp, expected_real, places=4)
        self.assertAlmostEqual(t.adverse_bp, expected_real - expected_sig, places=4)
        self.assertLess(t.adverse_bp, 0.0)

    def test_chronological_pending_order_separates_resting_vs_unhedged_rejections(self):
        # P0-C: on a clean 1-fill trade hedged on time at i=2, minute 1 is PENDING_ORDER
        # (rejected_order_resting=1), NOT rejected_while_unhedged (must be 0!).
        df = self._base_df(5)
        trades, st = cb.simulate_cross(df, min_edge_bp=2.0, size_usd=1000.0, gas_usd=0.0,
                                       hedge_delay=1, vol_mult=3.0, quote_usd=2000.0,
                                       min_hedge_buffer_s=2.0)
        self.assertEqual(len(trades), 1)
        self.assertEqual(st["rejected_order_resting"], 1)
        self.assertEqual(st["rejected_while_unhedged"], 0)
        # Verify future candle outcome cannot affect i=1's resting rejection: even if candle 1
        # does NOT fill, minute 1 still sees rejected_order_resting >= 1 and 0 unhedged rejections
        df_nofill = self._base_df(5)
        df_nofill.loc[df_nofill.index[1], "low"] = 1.1405
        tr_nf, st_nf = cb.simulate_cross(df_nofill, min_edge_bp=2.0, size_usd=1000.0, gas_usd=0.0,
                                         hedge_delay=1, vol_mult=3.0, quote_usd=2000.0,
                                         min_hedge_buffer_s=2.0)
        self.assertEqual(len(tr_nf), 0)
        self.assertGreaterEqual(st_nf["rejected_order_resting"], 1)
        self.assertEqual(st_nf["rejected_while_unhedged"], 0)

    def test_missing_base_hedge_never_erases_fill_and_retains_unhedged_exposure(self):
        df = self._base_df(5)
        df.loc[df.index[2:], ["base_bid", "base_ask", "base_bid_ts", "base_ask_ts"]] = np.nan
        trades, st = cb.simulate_cross(df, min_edge_bp=2.0, size_usd=1000.0, gas_usd=0.0,
                                       hedge_delay=1, vol_mult=3.0, quote_usd=2000.0,
                                       min_hedge_buffer_s=2.0)
        self.assertEqual(len(trades), 1)
        t = trades[0]
        self.assertEqual(t.status, "unhedged")
        self.assertIsNone(t.modeled_hedge_time)
        self.assertIsNone(t.base_hedge_px)
        self.assertIsNone(t.net_bp)
        self.assertAlmostEqual(t.unhedged_usd, 1000.0)
        self.assertGreater(t.unhedged_qty, 0.0)
        self.assertIn("missing_base_hedge", t.flags)
        self.assertIn("unhedged_exposure", t.flags)
        self.assertEqual(st["fills"], 1)
        self.assertEqual(st["hedged_fills"], 0)
        self.assertEqual(st["unhedged_fills"], 1)
        self.assertAlmostEqual(st["unhedged_usd"], 1000.0)

    def test_same_side_entries_blocked_while_unhedged_then_delayed_hedge_resolves(self):
        # Minute 2 Base bid is NaN (missing hedge); minute 3 Base bid recovers at 1.1403.
        # At i=2, position is UNHEDGED -> same-side signal at i=2 must increment rejected_while_unhedged!
        df = self._base_df(6)
        df.loc[df.index[2], ["base_bid", "base_bid_ts"]] = np.nan
        df.loc[df.index[3], "base_bid"] = 1.1403
        # Ensure minute 2 still has a strong signal if Base bid weren't missing? Wait: at i=2 base_bid is NaN,
        # so test with base_bid_ts too early at i=2 (price present -> signal passes, hedge rejected -> UNHEDGED!)
        df.loc[df.index[2], "base_bid"] = 1.1410
        df.loc[df.index[2], "base_bid_ts"] = df.index[2].timestamp() + 0.5  # < 2.0s buffer -> too early!
        trades, st = cb.simulate_cross(df, min_edge_bp=2.0, size_usd=1000.0, gas_usd=0.0,
                                       hedge_delay=1, vol_mult=3.0, quote_usd=2000.0,
                                       min_hedge_buffer_s=2.0)
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0].status, "hedged_delayed")
        self.assertEqual(trades[0].hedge_delay, 2)
        self.assertAlmostEqual(trades[0].base_hedge_px, 1.1403)
        self.assertIn("hedge_quote_too_early", trades[0].flags)
        self.assertIn("delayed_hedge", trades[0].flags)
        self.assertEqual(st["delayed_hedges"], 1)
        self.assertEqual(st["rejected_order_resting"], 1)   # minute 1 (resting)
        self.assertEqual(st["rejected_while_unhedged"], 1)  # minute 2 (unhedged!)

    def test_hedge_buffer_boundary_and_missing_timestamp_rejection(self):
        # P0-D: buffer=2.0s. Exactly +2.0s passes; +1.99s is rejected on minute 2 and stays unhedged if no later bar.
        df_ok = self._base_df(3)
        df_ok.loc[df_ok.index[2], "base_bid_ts"] = df_ok.index[2].timestamp() + 2.0
        tr_ok, _ = cb.simulate_cross(df_ok, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, min_hedge_buffer_s=2.0)
        self.assertEqual(len(tr_ok), 1)
        self.assertEqual(tr_ok[0].status, "hedged")

        df_early = self._base_df(3)
        df_early.loc[df_early.index[2], "base_bid_ts"] = df_early.index[2].timestamp() + 1.99
        tr_early, st_early = cb.simulate_cross(df_early, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, min_hedge_buffer_s=2.0)
        self.assertEqual(len(tr_early), 1)
        self.assertEqual(tr_early[0].status, "unhedged")
        self.assertIn("hedge_quote_too_early", tr_early[0].flags)
        self.assertEqual(st_early["hedged_fills"], 0)
        self.assertEqual(st_early["unhedged_fills"], 1)

        # Missing base_bid_ts -> must NOT hedge and must increment invalid_data_count
        df_nots = self._base_df(3)
        df_nots.loc[df_nots.index[2], "base_bid_ts"] = np.nan
        tr_nots, st_nots = cb.simulate_cross(df_nots, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, min_hedge_buffer_s=2.0)
        self.assertEqual(len(tr_nots), 1)
        self.assertEqual(tr_nots[0].status, "unhedged")
        self.assertIn("missing_base_hedge_ts", tr_nots[0].flags)
        self.assertEqual(st_nots["invalid_data_count"], 1)

    def test_end_of_dataset_fill_remains_unhedged(self):
        # 2-bar dataset: signal at i=0, fill on final bar i=1 -> cannot hedge -> must record unhedged!
        df = self._base_df(2)
        trades, st = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, min_hedge_buffer_s=2.0)
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0].status, "unhedged")
        self.assertEqual(st["unhedged_fills"], 1)

    def test_quantity_consistent_cashflow_both_directions(self):
        # P0-E: wide spread (cb=1.05, base=1.00, size=$1000) to separate exact cash-flow from wrong denominator
        # buy_cb: cb_bid=1.00, base_bid=1.05 -> Q=1000, gross_usd = 1000*1.05 - 1000 = +$50.00 (+500.00 bp)
        # sell_cb: cb_ask=1.05, base_ask=1.00 -> Q=1000/1.05=952.38095, cost=952.38095*1.00,
        #          gross_usd = 1000 - 952.38095 = +$47.6190 (+476.1905 bp, NOT +500.00 bp!)
        idx = pd.date_range("2026-11-26 00:00", periods=4, freq="1min", tz="UTC")
        ts = [t.timestamp() + 3.0 for t in idx]
        df = pd.DataFrame({
            "cb_bid":        [1.00, 1.00, 1.00, 1.00],
            "cb_ask":        [1.05, 1.05, 1.05, 1.05],
            "cb_ts":         ts,
            "cb_fetch_s":    [0.1] * 4,
            "base_bid":      [1.05, 1.05, 1.05, 1.05],
            "base_bid_ts":   ts,
            "base_bid_pool": ["aero1-ts1"] * 4,
            "base_ask":      [1.00, 1.00, 1.00, 1.00],
            "base_ask_ts":   ts,
            "base_ask_pool": ["aero1-ts1"] * 4,
            "open":          [1.02] * 4,
            "high":          [1.02, 1.06, 1.02, 1.02],   # i=1 fills sell_cb @ 1.05
            "low":           [1.02, 0.99, 1.02, 1.02],   # i=1 fills buy_cb @ 1.00
            "close":         [1.02] * 4,
            "volume":        [10000.0] * 4,
        }, index=idx)
        trades, _ = cb.simulate_cross(df, min_edge_bp=10.0, size_usd=1000.0, gas_usd=0.0,
                                      maker_bp=0.0, hedge_delay=1, vol_mult=3.0, quote_usd=1.0,
                                      min_hedge_buffer_s=2.0)
        by_side = {t.side: t for t in trades}
        self.assertEqual(set(by_side), {"buy_cb", "sell_cb"})
        self.assertAlmostEqual(by_side["buy_cb"].net_usd, 50.0, places=4)
        self.assertAlmostEqual(by_side["buy_cb"].net_bp, 500.0, places=4)
        self.assertAlmostEqual(by_side["buy_cb"].signal_bp, 500.0, places=4)
        expected_sell_usd = 1000.0 * (1.0 - 1.00 / 1.05)
        self.assertAlmostEqual(by_side["sell_cb"].net_usd, expected_sell_usd, places=4)
        self.assertAlmostEqual(by_side["sell_cb"].net_bp, (1.0 - 1.00 / 1.05) * 1e4, places=4)
        self.assertAlmostEqual(by_side["sell_cb"].signal_bp, by_side["sell_cb"].net_bp, places=4)


class TestContinuousRestingOrder(unittest.TestCase):
    def _df(self, n=8, ts_offset=3.0):
        idx = pd.date_range("2026-11-26 00:00", periods=n, freq="1min", tz="UTC")
        ts = [t.timestamp() + ts_offset for t in idx]
        return pd.DataFrame({
            "cb_bid":        [1.1400] * n,
            "cb_ask":        [1.1405] * n,
            "cb_ts":         ts,
            "cb_fetch_s":    [0.2] * n,
            "base_bid":      [1.1410] * n,
            "base_bid_ts":   ts,
            "base_bid_pool": ["aerov3-ts1"] * n,
            "base_ask":      [1.1412] * n,
            "base_ask_ts":   ts,
            "base_ask_pool": ["aerov3-ts1"] * n,
            "open":          [1.1405] * n,
            "high":          [1.1408] * n,
            "low":           [1.1402] * n,   # above cb_bid=1.1400 (no fill by default)
            "close":         [1.1405] * n,
            "volume":        [5.0] * n,
        }, index=idx)

    def test_unfilled_order_remains_active_and_fills_in_later_candle(self):
        df = self._df(6)
        df.loc[df.index[2], "low"] = 1.1395  # candle 1 does not fill; candle 2 fills!
        # P0 one-candle model (ttl=1) misses candle 2 completely (artificial dead minute)
        tr1, _ = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, order_ttl=1)
        self.assertEqual(len(tr1), 0)
        # Continuous resting model (ttl=5) stays active from candle 1 into candle 2 and fills!
        tr5, st5 = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, order_ttl=5)
        self.assertEqual(len(tr5), 1)
        self.assertEqual(tr5[0].fill_candle_start, df.index[2])
        self.assertEqual(tr5[0].status, "hedged")
        self.assertGreaterEqual(st5["resting_minutes"], 2)

    def test_original_limit_price_preserved_not_silently_repriced(self):
        df = self._df(6)
        # Order placed at i=0 with cb_bid=1.1400. At i=1, BBO moves up to 1.1404.
        # Candle 2 dips to 1.1402 (< 1.1404, but > original 1.1400) -> MUST NOT fill!
        df.loc[df.index[1:], "cb_bid"] = 1.1404
        df.loc[df.index[2], "low"] = 1.1402
        tr, st = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, order_ttl=5)
        self.assertEqual(len(tr), 0)
        self.assertEqual(st["orders_placed"], 1)  # original order stayed resting, no overlap

    def test_ttl_expiration_without_fill_and_replacement_without_overlap(self):
        df = self._df(7)
        # ttl=2: order 1 placed at i=0 rests on candles 1 & 2, expires at i=3.
        # Replacement order 2 placed at i=3 rests on candles 4 & 5, fills on candle 4!
        df.loc[df.index[4], "low"] = 1.1395
        tr, st = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, order_ttl=2)
        self.assertEqual(len(tr), 1)
        self.assertEqual(tr[0].signal_time, df.index[3])
        self.assertEqual(tr[0].fill_candle_start, df.index[4])
        self.assertEqual(st["orders_placed"], 2)
        self.assertEqual(st["expired_orders"], 1)

    def test_signal_deterioration_triggers_causal_cancellation(self):
        # Case 1: Base drops at i=1 -> cancel scheduled for end of candle 1.
        # Candle 1 does NOT fill -> cancelled at i=2 -> candle 2 dip MUST NOT fill!
        df = self._df(6)
        df.loc[df.index[1:], "base_bid"] = 1.1395  # edge < 0 at i=1
        df.loc[df.index[2], "low"] = 1.1390        # after cancel took effect
        tr, st = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, order_ttl=5)
        self.assertEqual(len(tr), 0)
        self.assertEqual(st["cancelled_orders"], 1)

        # Case 2 (causal): if candle 1 itself dips below cb_bid, order WAS still exposed during
        # candle 1 when i=1's deterioration was observed -> MUST fill in candle 1!
        df2 = self._df(6)
        df2.loc[df2.index[1:], "base_bid"] = 1.1395
        df2.loc[df2.index[1], "low"] = 1.1390
        tr2, st2 = cb.simulate_cross(df2, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, order_ttl=5)
        self.assertEqual(len(tr2), 1)
        self.assertEqual(tr2[0].fill_candle_start, df2.index[1])
        self.assertEqual(st2["cancelled_orders"], 0)

    def test_no_fill_from_candle_preceding_order_arrival(self):
        df = self._df(5)
        df.loc[df.index[0], "low"] = 1.1300  # deep dip in candle 0 BEFORE order placed at i=0 arrives
        tr, _ = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, order_ttl=5)
        self.assertEqual(len(tr), 0)

    def test_missing_candles_while_resting_do_not_fill_or_drop_order(self):
        df = self._df(6)
        df.loc[df.index[1], ["open", "high", "low", "close", "volume"]] = np.nan  # missing candle 1
        df.loc[df.index[2], "low"] = 1.1395                                        # fills on candle 2
        tr, _ = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, order_ttl=5)
        self.assertEqual(len(tr), 1)
        self.assertEqual(tr[0].fill_candle_start, df.index[2])

    def test_no_duplicate_fills_from_single_order(self):
        df = self._df(5)
        # Candles 1, 2, 3 all dip below cb_bid; block new signals after i=0 so only 1 order is placed
        df.loc[df.index[1:], "cb_bid"] = 1.1415  # no new buy_cb signal after i=0
        df.loc[df.index[1:4], "low"] = 1.1390
        tr, st = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0, order_ttl=5)
        self.assertEqual(st["orders_placed"], 1)
        self.assertEqual(len(tr), 1)
        self.assertEqual(tr[0].fill_candle_start, df.index[1])

    def test_continuous_resting_preserves_buffer_and_unhedged_safeguards(self):
        df = self._df(5)
        df.loc[df.index[2], "low"] = 1.1395  # fills on candle 2
        # Wipe out Base quotes from minute 3 onward -> fill at candle 2 must remain unhedged!
        df.loc[df.index[3:], ["base_bid", "base_bid_ts"]] = np.nan
        tr, st = cb.simulate_cross(df, min_edge_bp=2.0, gas_usd=0.0, quote_usd=2000.0,
                                   min_hedge_buffer_s=2.0, order_ttl=5)
        self.assertEqual(len(tr), 1)
        self.assertEqual(tr[0].status, "unhedged")
        self.assertEqual(st["unhedged_fills"], 1)
        self.assertAlmostEqual(st["unhedged_usd"], 1000.0)


class TestLoaderProvenanceAndVerdicts(unittest.TestCase):
    def _make_dbs(self, tmpdir, include_identity=True):
        snap = os.path.join(tmpdir, "snap.sqlite")
        can = os.path.join(tmpdir, "can.sqlite")
        c = sqlite3.connect(snap)
        if include_identity:
            c.execute("CREATE TABLE cex_quotes (ts REAL, venue TEXT, path TEXT, product TEXT, bid REAL, ask REAL, fetch_s REAL)")
        else:
            c.execute("CREATE TABLE cex_quotes (ts REAL, path TEXT, bid REAL, ask REAL)")
        c.execute("CREATE TABLE pegged_quotes (ts REAL, pair TEXT, pool TEXT, bid REAL, ask REAL, depth_usd REAL, depth_bid REAL, depth_ask REAL)")
        c.commit()
        c.close()
        cc = candles.connect(can)
        cc.close()
        return snap, can

    def test_load_cross_frame_filters_by_venue_and_product_and_rejects_missing_schema(self):
        # P0-A: rejects older schema missing venue/product
        with tempfile.TemporaryDirectory() as d:
            snap_old, can = self._make_dbs(d, include_identity=False)
            with self.assertRaises(ValueError):
                cb.load_cross_frame(snap_old, can, "USDT/USDC", "USDT-USDC", source="coinbase")

        # Filters strictly by (venue, path, product) when multiple exchanges share path
        with tempfile.TemporaryDirectory() as d:
            snap, can = self._make_dbs(d, include_identity=True)
            c = sqlite3.connect(snap)
            c.execute("INSERT INTO cex_quotes VALUES (1700000042.0, 'coinbase', 'USDT/USDC', 'USDT-USDC', 0.9990, 0.9991, 0.2)")
            c.execute("INSERT INTO cex_quotes VALUES (1700000055.0, 'kraken',   'USDT/USDC', 'USDTUSD',   0.9950, 0.9955, 0.3)")
            c.execute("INSERT INTO pegged_quotes VALUES (1700000042.0, 'USDT/USDC', 'aero1-ts1', 0.9992, 0.9993, 1000.0, 0.9992, 0.9993)")
            c.commit()
            c.close()
            df = cb.load_cross_frame(snap, can, "USDT/USDC", "USDT-USDC", pools=("aero1-ts1",), size_usd=1000.0, source="coinbase")
            self.assertEqual(len(df), 1)
            self.assertAlmostEqual(df["cb_bid"].iloc[0], 0.9990)

    def test_load_cross_frame_multi_round_same_minute_preserves_provenance_and_missing_side(self):
        # P0-B: 2 rounds in same minute (:06s higher bid 1.1420, :53s lower bid 1.1400, ask missing in :53s)
        # Must select ONLY latest round (:53s), preserve pool/ts, and keep ask as NaN!
        with tempfile.TemporaryDirectory() as d:
            snap, can = self._make_dbs(d, include_identity=True)
            c = sqlite3.connect(snap)
            t0 = 1700000040.0  # exact minute start
            c.execute("INSERT INTO cex_quotes VALUES (?, 'coinbase', 'cbETH/WETH', 'CBETH-ETH', 1.1390, 1.1410, 0.2)", (t0 + 53.0,))
            # Round 1 at :06s (stale earlier round with higher bid and valid ask)
            c.execute("INSERT INTO pegged_quotes VALUES (?, 'cbETH/WETH', 'aero1-ts1', 1.1420, 1.1425, 1000.0, 1.1420, 1.1425)", (t0 + 6.0,))
            # Round 2 at :53s (latest round: lower bid 1.1400 on aerov3-ts1, missing depth_ask = NULL)
            c.execute("INSERT INTO pegged_quotes VALUES (?, 'cbETH/WETH', 'aerov3-ts1', 1.1400, NULL, 1000.0, 1.1400, NULL)", (t0 + 53.0,))
            c.commit()
            c.close()
            df = cb.load_cross_frame(snap, can, "cbETH/WETH", "CBETH-ETH",
                                     pools=("aero1-ts1", "aerov3-ts1"), size_usd=1000.0, source="coinbase")
            self.assertEqual(len(df), 1)
            self.assertAlmostEqual(df["base_bid"].iloc[0], 1.1400)
            self.assertAlmostEqual(df["base_bid_ts"].iloc[0], t0 + 53.0)
            self.assertEqual(df["base_bid_pool"].iloc[0], "aerov3-ts1")
            self.assertTrue(math.isnan(df["base_ask"].iloc[0]))

    def test_verdict_rules_with_varying_returns_and_unresolved_exposure(self):
        # P0-F: varying daily returns [4.8, 5.1, 4.9, 5.3, 5.0, 4.7, 5.2] bp (2 trades/day -> 14 trades >= 10)
        idx = pd.date_range("2026-11-10 12:00", periods=7, freq="1D", tz="UTC")
        daily_bps = [4.8, 5.1, 4.9, 5.3, 5.0, 4.7, 5.2]
        good = []
        for t, bp in zip(idx, daily_bps):
            good.append(cb.CexTrade("cheap", t, t, 1.0, 1.0, 1.0, bp / 2, 0.0, bp / 2, bp / 20, "revert"))
            good.append(cb.CexTrade("rich", t, t, 1.0, 1.0, 1.0, bp / 2, 0.0, bp / 2, bp / 20, "revert"))
        self.assertEqual(cb.daily_stats(good, idx)["verdict"], "CANDIDATE_FOR_SIM")
        # Adding unresolved exposure blocks CANDIDATE_FOR_SIM -> UNRESOLVED_EXPOSURE (not INVALID_DATA)
        self.assertEqual(cb.daily_stats(good, idx, unhedged_fills=1)["verdict"], "UNRESOLVED_EXPOSURE")
        # Causality/timestamp violation -> INVALID_DATA
        self.assertEqual(cb.daily_stats(good, idx, invalid_data_count=1)["verdict"], "INVALID_DATA")
        # Symmetric negative returns -> REJECTED_BY_SCREEN
        bad = [cb.CexTrade(tr.book, tr.entry_time, tr.exit_time, 1.0, 1.0, 1.0, -tr.net_bp, 0.0, -tr.net_bp, -tr.net_usd, "revert")
               for tr in good]
        self.assertEqual(cb.daily_stats(bad, idx)["verdict"], "REJECTED_BY_SCREEN")
        # Too few days (5 < 7) or too few trades (< 10) -> INSUFFICIENT_EVIDENCE
        self.assertEqual(cb.daily_stats(good[:10], idx[:5])["verdict"], "INSUFFICIENT_EVIDENCE")
        self.assertEqual(cb.daily_stats(good[:7], idx)["verdict"], "INSUFFICIENT_EVIDENCE")

    def test_load_ohlcv_preserves_quiet_minutes_as_nan(self):
        with tempfile.TemporaryDirectory() as d:
            p = os.path.join(d, "c.sqlite")
            conn = candles.connect(p)
            candles.insert(conn, "coinbase", "USDT-USDC", 1, [
                (1700000040, 1.0, 1.0001, 0.9999, 1.0, None, 100.0, None),
                (1700000160, 1.0, 1.0002, 0.9998, 1.0, None, 200.0, None),
            ])
            conn.close()
            df = candles.load_ohlcv(p, "USDT-USDC", 1, "coinbase")
            self.assertEqual(len(df), 3)
            self.assertTrue(math.isnan(df["close"].iloc[1]))
            self.assertAlmostEqual(df["volume"].iloc[2], 200.0)


if __name__ == "__main__":
    unittest.main()
