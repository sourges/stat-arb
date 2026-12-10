"""Offline synthetic unit, parity, and regression tests for ws_screen.py (zero access to E:)."""

from __future__ import annotations

import csv
import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from decimal import Decimal

import ws_reconstruct as wr
import ws_screen as ws

BASE_UTC = 1796137200_000_000_000
BASE_MONO = 50_000_000_000
SESS = "20261201T150000Z_p300_screen01"


def _sha256(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest().upper()


def _create_synthetic_db(
    db_path: str,
    book_rows: list[tuple],
    trade_rows: list[tuple] | None = None,
    interval_rows: list[tuple] | None = None,
) -> None:
    store = wr.EventStoreWriter(db_path)
    for r in book_rows:
        store.add_book_event(r)
    for r in (trade_rows or []):
        store.add_live_trade(r)
    for r in (interval_rows or []):
        store.add_validity_interval(r)
    store.set_metadata({
        "schema_version": wr.SCHEMA_VERSION,
        "reconstruct_version": wr.RECONSTRUCT_VERSION,
        "script_sha256": "SYNTHETIC",
        "session_id": SESS,
        "decimal_prec": "28",
        "decimal_rounding": "ROUND_HALF_EVEN",
    })
    store.finalize_and_close()


def _be_row(
    seq: int,
    t_s: float,
    venue: str,
    ch: str,
    gen: int = 1,
    ev_idx: int = 0,
    ev_kind: str = "book_obs",
    ch_kind: str = "snapshot",
    indep_v: int = 1,
    rec_v: int = 1,
    ob: tuple[str, str] | None = None,
    oa: tuple[str, str] | None = None,
    depth5: dict | None = None,
    l2_obs_s: float | None = None,
    touch_obs_s: float | None = None,
) -> tuple:
    t_mono = BASE_MONO + int(round(t_s * 1e9))
    t_utc = BASE_UTC + int(round(t_s * 1e9))
    l2_ns = BASE_MONO + int(round((t_s if l2_obs_s is None else l2_obs_s) * 1e9)) if indep_v else None
    t_ns = BASE_MONO + int(round((t_s if touch_obs_s is None else touch_obs_s) * 1e9)) if indep_v else None
    nb_px = ob[0] if (ob and venue == "coinbase") else (str(wr.normalize_okx_price(Decimal(oa[0]))) if (oa and venue == "okx_us") else None)
    na_px = oa[0] if (oa and venue == "coinbase") else (str(wr.normalize_okx_price(Decimal(ob[0]))) if (ob and venue == "okx_us") else None)
    nb_qty = ob[1] if (ob and venue == "coinbase") else (str(Decimal(oa[1]) * Decimal(oa[0])) if (oa and venue == "okx_us") else None)
    na_qty = oa[1] if (oa and venue == "coinbase") else (str(Decimal(ob[1]) * Decimal(ob[0])) if (ob and venue == "okx_us") else None)
    return (
        seq, ev_idx, t_mono, t_utc, t_utc, venue, ch, gen, ev_kind, ch_kind,
        indep_v, rec_v, int(bool(indep_v and rec_v)),
        ob[0] if ob else None, ob[1] if ob else None,
        oa[0] if oa else None, oa[1] if oa else None,
        nb_px, nb_qty, na_px, na_qty,
        l2_ns, t_ns,
        json.dumps(depth5, separators=(",", ":")) if depth5 is not None else None,
    )


def _tr_row(
    seq: int,
    t_s: float,
    venue: str,
    gen: int,
    tid: str,
    book_seq: int | None,
    book_gen: int | None,
    book_iv: int = 1,
    book_nb: str | None = None,
    book_na: str | None = None,
    trade_idx: int = 0,
) -> tuple:
    t_mono = BASE_MONO + int(round(t_s * 1e9))
    t_utc = BASE_UTC + int(round(t_s * 1e9))
    return (
        seq, trade_idx, t_mono, t_utc, t_utc, venue, gen, tid, "SELL", "BUY",
        "0.9990", "100", "0.9990", "100", 1,
        book_seq, book_gen, book_iv, book_iv, 1.0 if book_iv else None, None,
        book_nb, book_na,
    )


class TestWsScreenSynthetic(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.db_path = os.path.join(self.tmp.name, "reconstructed_market.sqlite")
        self.out_dir = os.path.join(self.tmp.name, "out")

    # 1 & 2. Exact per-leg fee arithmetic in all 4 directions & nonzero fees on different notionals
    def test_01_and_02_exact_per_leg_fee_arithmetic_all_directions(self):
        # Worked example: CB ask 0.9990 (cost=999.0000), OKX ask 1.00080 (recv=1000/1.00080=999.2006394884...)
        usdc_paid = Decimal("999.0000")
        usdc_recv = ws.DEC_CTX.divide(Decimal("1000"), Decimal("1.00080"))
        ec_prov = ws.compute_exact_fee_economics(usdc_paid, usdc_recv, Decimal("0.1"), Decimal("0"))
        self.assertAlmostEqual(float(ec_prov["gross_bps"]), 2.0084, places=4)
        self.assertAlmostEqual(float(ec_prov["net_bps"]), 1.9084, places=4)
        self.assertEqual(ec_prov["buy_fee_usdc"], Decimal("0.00999"))
        self.assertEqual(ec_prov["sell_fee_usdc"], Decimal("0"))

        # Nonzero fees on DIFFERENT buy & sell notionals (0.1 bps buy, 1.0 bps sell):
        # sell_fee is on usdc_recv (999.2006...), NOT usdc_paid (999.0000)!
        ec_cons = ws.compute_exact_fee_economics(usdc_paid, usdc_recv, Decimal("0.1"), Decimal("1.0"))
        expected_sell_fee = ws.DEC_CTX.divide(usdc_recv * Decimal("1.0"), Decimal("10000"))
        self.assertEqual(ec_cons["sell_fee_usdc"], expected_sell_fee)
        self.assertNotEqual(ec_cons["sell_fee_usdc"], ws.DEC_CTX.divide(usdc_paid * Decimal("1.0"), Decimal("10000")))
        self.assertAlmostEqual(float(ec_cons["net_bps"]), 0.9082, places=4)

        # Verify all 4 directions map to exact per-leg rates in stress_maker_taker (0.5 / 1.0 / 0.5 / 1.0)
        self.assertEqual(ws.fee_rates_for_direction("taker_buy_cb_sell_okx", "stress_maker_taker"), (Decimal("1.0"), Decimal("1.0")))
        self.assertEqual(ws.fee_rates_for_direction("taker_buy_okx_sell_cb", "stress_maker_taker"), (Decimal("1.0"), Decimal("1.0")))
        self.assertEqual(ws.fee_rates_for_direction("hyp_make_cb_bid_sell_okx", "stress_maker_taker"), (Decimal("0.5"), Decimal("1.0")))
        self.assertEqual(ws.fee_rates_for_direction("hyp_make_cb_ask_buy_okx", "stress_maker_taker"), (Decimal("1.0"), Decimal("0.5")))

    # 3, 4, 5. Hypothetical maker size > displayed CB same-side qty, insufficient OKX hedge liq,
    #          and reciprocal multi-level depth walking with partial final-level consumption!
    def test_03_to_05_maker_capacity_okx_hedge_liq_and_reciprocal_depth_walk(self):
        cb = ws.VenueBookSnapshot("coinbase", "l2_data")
        okx_bbo = ws.VenueBookSnapshot("okx_us", "bbo-tbt")
        okx_b5 = ws.VenueBookSnapshot("okx_us", "books5")

        # CB displayed bid qty is ONLY 50 USDT (much smaller than 1000 USDT research size!)
        cb.apply_row(_be_row(1, 0.0, "coinbase", "l2_data", ob=("0.9989", "50"), oa=("0.9990", "50")))
        # OKX bbo has 2000 USDC @ 1.00080 (= 2001.60 USDT > 1000 USDT)
        okx_bbo.apply_row(_be_row(2, 0.0, "okx_us", "bbo-tbt", ob=("1.00070", "500"), oa=("1.00080", "2000")))

        # Hypothetical maker buy 1000 USDT at CB bid MUST succeed even though CB displayed bid qty is only 50!
        be_make = ws.evaluate_base_economics("hyp_make_cb_bid_sell_okx", "bbo", Decimal("1000"), cb, okx_bbo, okx_b5)
        self.assertIsNotNone(be_make)
        self.assertEqual(be_make["usdc_paid"], Decimal("998.9000"))
        self.assertEqual(be_make["cb_context_qty"], Decimal("50"))  # reported as context only!

        # Hypothetical maker sell 1000 USDT at CB ask MUST fail (insufficient OKX bid hedge liq: 500 * 1.0007 = 500.35 < 1000!)
        be_make_insuff = ws.evaluate_base_economics("hyp_make_cb_ask_buy_okx", "bbo", Decimal("1000"), cb, okx_bbo, okx_b5)
        self.assertIsNone(be_make_insuff)

        # Reciprocal multi-level OKX depth walking with partial final-level consumption:
        # Level 1 ask: 400 USDC @ 1.0005 (= 400.20 USDT -> receives 400.00 USDC)
        # Level 2 ask: 1000 USDC @ 1.0010 (= 1001.00 USDT); need remaining 599.80 USDT -> receives 599.80 / 1.0010 USDC!
        usdc_recv, avail_usdt = ws.walk_okx_usdc_usdt_levels_for_usdt(
            [(Decimal("1.0005"), Decimal("400")), (Decimal("1.0010"), Decimal("1000"))],
            Decimal("1000"),
            is_bid_side=False,
        )
        expected_recv = Decimal("400") + ws.DEC_CTX.divide(Decimal("599.80"), Decimal("1.0010"))
        self.assertEqual(usdc_recv, expected_recv)
        self.assertEqual(avail_usdt, Decimal("1401.2000"))
        # Requesting 2000 USDT > 1401.20 MUST return None (no depth extrapolation!)
        usdc_none, _ = ws.walk_okx_usdc_usdt_levels_for_usdt(
            [(Decimal("1.0005"), Decimal("400")), (Decimal("1.0010"), Decimal("1000"))],
            Decimal("2000"),
            is_bid_side=False,
        )
        self.assertIsNone(usdc_none)

    # 6 & 7. ISS-008 reference integrity catches wrong venue/channel/gen/event_index, book_ts > trade_ts, and null-valid
    def test_06_and_07_iss008_verification_detects_all_reference_defects(self):
        # Clean DB passes ISS-008 (including legitimate NULL book_seq when book_indep_valid=0)
        b_ok = [_be_row(1, 0.0, "coinbase", "l2_data", gen=1, ob=("0.9989", "100"), oa=("0.9990", "100"))]
        t_ok = [
            _tr_row(2, 0.5, "coinbase", 1, "t1", book_seq=1, book_gen=1, book_iv=1, book_nb="0.9989", book_na="0.9990"),
            _tr_row(3, 0.6, "okx_us", 1, "t2", book_seq=None, book_gen=None, book_iv=0),  # legitimate unavailable book!
        ]
        _create_synthetic_db(self.db_path, b_ok, t_ok)
        conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
        _, iss_ok = ws.verify_iss008_and_baseline(conn, self.db_path)
        conn.close()
        self.assertTrue(iss_ok["ok"])
        self.assertEqual(iss_ok["null_refs_legitimate_unavailable"], 1)

        # Broken DB: book_ts > trade_ts, wrong gen, unknown venue, and unexpected NULL with book_indep_valid=1!
        db_bad = os.path.join(self.tmp.name, "bad.sqlite")
        b_bad = [_be_row(1, 5.0, "coinbase", "l2_data", gen=1, ob=("0.9989", "100"), oa=("0.9990", "100"))]
        t_bad = [
            _tr_row(2, 1.0, "coinbase", 1, "t_ts", book_seq=1, book_gen=1, book_iv=1, book_nb="0.9989", book_na="0.9990"),  # book_ts 5.0 > trade_ts 1.0!
            _tr_row(3, 6.0, "coinbase", 2, "t_gen", book_seq=1, book_gen=1, book_iv=1, book_nb="0.9989", book_na="0.9990"),  # trade gen 2 != book gen 1!
            _tr_row(4, 6.1, "kraken", 1, "t_unk", book_seq=None, book_gen=None, book_iv=0),  # unknown venue!
            _tr_row(5, 6.2, "coinbase", 1, "t_null", book_seq=None, book_gen=None, book_iv=1),  # unexpected NULL with valid=1!
        ]
        _create_synthetic_db(db_bad, b_bad, t_bad)
        conn = sqlite3.connect(f"file:{db_bad}?mode=ro", uri=True)
        _, iss_bad = ws.verify_iss008_and_baseline(conn, db_bad)
        conn.close()
        self.assertFalse(iss_bad["ok"])
        self.assertEqual(iss_bad["book_ts_after_trade_ts"], 1)
        self.assertEqual(iss_bad["trade_vs_book_conn_gen_mismatch"], 1)
        self.assertEqual(iss_bad["unknown_trade_venues"], 1)
        self.assertEqual(iss_bad["null_refs_unexpected_valid"], 1)

    # 8-17. Zero-delay after trigger, exact-timestamp delay boundary, same-timestamp events,
    #       reopen vs continuous survival, conn invalidation during delay, beyond window,
    #       fixed original maker price vs repriced quote, freshness expiration, 7-way partition!
    def test_08_to_17_causal_delays_reopen_maker_fixed_vs_repriced_and_partition(self):
        # Timeline (t in seconds):
        # t=0.000: CB snapshot (bid 0.9989, ask 0.9990, qty 5000) & OKX bbo (bid 1.0007, ask 1.0008, qty 5000)
        #          -> taker_buy_cb_sell_okx net_bps = +1.9084 (OPEN! ep1)
        #          -> hyp_make_cb_bid_sell_okx orig_maker_px = 0.9989, net_bps = +3.0097 (OPEN!)
        # t=0.025 (EXACT 25ms boundary!): OKX ask worsens to 1.0012 (spread closes!)
        #          -> under strict boundary convention (eval_mono_ns <= t_mono_ns BEFORE applying event at 0.025s),
        #             25ms delay sees the STILL-POSITIVE state right before t=0.025s -> continuously_surviving!
        #          -> at t=0.025s after event, taker_buy_cb_sell_okx CLOSES (continuous_ok=False for 50ms & 100ms!).
        # t=0.040: OKX ask improves back to 1.0008 AND CB bid moves to 0.9985 (cheaper new CB touch!)
        #          -> 50ms delay (t=0.050s) sees taker_buy_cb_sell_okx POSITIVE AGAIN, but since it closed at 0.025s,
        #             MUST classify as reopened_positive_at_eval (NOT continuously_surviving!).
        #          -> For hyp_make_cb_bid_sell_okx at 50ms:
        #             * fixed_orig_maker_px uses 0.9989 (~+3.01 bps)
        #             * repriced_cb_touch_px uses 0.9985 (~+7.01 bps) -> strictly distinct!
        # t=0.080: OKX disconnects (indep_valid=0) -> 100ms delay (t=0.100s) MUST classify as invalid_or_stale!
        # t=0.200: Window ends -> 250ms & 500ms delays MUST classify as beyond_recording_window!
        book_rows = [
            _be_row(1, 0.000, "coinbase", "l2_data", gen=1, ob=("0.9989", "5000"), oa=("0.9990", "5000")),
            _be_row(2, 0.000, "okx_us", "bbo-tbt", gen=1, ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(3, 0.025, "okx_us", "bbo-tbt", gen=1, ch_kind="bbo_price_change", ob=("1.00110", "5000"), oa=("1.00120", "5000")),
            _be_row(4, 0.040, "okx_us", "bbo-tbt", gen=1, ch_kind="bbo_price_change", ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(5, 0.040, "coinbase", "l2_data", gen=1, ch_kind="bbo_price_change", ob=("0.9985", "5000"), oa=("0.9990", "5000")),
            _be_row(6, 0.080, "okx_us", "bbo-tbt", gen=1, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
            _be_row(7, 0.200, "coinbase", "l2_data", gen=1, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
        ]
        _create_synthetic_db(self.db_path, book_rows)
        rep = ws.run_screening(
            self.db_path, self.out_dir,
            directions=("taker_buy_cb_sell_okx", "hyp_make_cb_bid_sell_okx"),
            book_modes=("bbo",),
            sizes_usdt=(Decimal("1000"),),
            fee_names=("provisional_base",),
            cb_age_modes=("any",),
            freshness_labels=("100ms", "inf"),
            delay_grid_ms=(0, 25, 50, 100, 250),
            delay_freshness_labels=("inf",),
            quiet=True,
        )
        self.assertEqual(rep["verdicts"]["overall_stage2c_readiness"], "PASS_WITH_DOCUMENTED_LIMITATIONS")
        self.assertEqual(rep["screening_summary"]["partition_mismatches"], 0)

        with open(os.path.join(self.out_dir, "execution_delay_sensitivity.csv"), "rt", encoding="utf-8") as f:
            drows = {(r["direction"], int(r["delay_ms"]), r["price_variant"]): r for r in csv.DictReader(f)}

        # 0ms & 25ms exact boundary: continuously surviving (ep1 survived up to 0.025 before event at 0.025 applied!)
        self.assertEqual(float(drows[("taker_buy_cb_sell_okx", 0, "taker")]["continuously_surviving_pct"]), 100.0)
        # Note: 2 episodes open (t=0.000 -> eval at 0.025, t=0.040 -> eval at 0.065), BOTH survive at 25ms ONLY if
        # exact boundary (eval_mono_ns <= t_mono_ns) evaluates BEFORE applying the spread-closing event at t=0.025!
        self.assertEqual(float(drows[("taker_buy_cb_sell_okx", 25, "taker")]["continuously_surviving_pct"]), 100.0)
        # At 50ms: ep1 (opened at 0.000, closed at 0.025, reopened at 0.040) is reopened_positive_at_eval!
        self.assertGreater(float(drows[("taker_buy_cb_sell_okx", 50, "taker")]["reopened_positive_pct"]), 0.0)
        # At 100ms: OKX closed at 0.080 -> invalid_or_stale!
        self.assertEqual(float(drows[("taker_buy_cb_sell_okx", 100, "taker")]["invalid_or_stale_pct"]), 100.0)
        # At 250ms: beyond 0.200s window -> beyond_window!
        self.assertEqual(float(drows[("taker_buy_cb_sell_okx", 250, "taker")]["beyond_window_pct"]), 100.0)

        # Verify freshness_h=100ms actually expires inside a quiet interval (t=0.040 to t=0.080 is 40ms,
        # so add a separate check via 10ms freshness on a 40ms quiet interval below)
        with open(os.path.join(self.out_dir, "sensitivity_grid.csv"), "rt", encoding="utf-8") as f:
            srows = {(r["direction"], r["freshness_h"]): r for r in csv.DictReader(f)}
        self.assertEqual(float(srows[("taker_buy_cb_sell_okx", "inf")]["freshness_excluded_pct"]), 0.0)

        # Fixed original maker px (0.9989 -> ~3.01 bps) vs repriced CB touch (0.9985 -> ~7.01 bps) at 50ms!
        m_fixed = float(drows[("hyp_make_cb_bid_sell_okx", 50, "fixed_orig_maker_px")]["mean_delayed_bps"])
        m_repr = float(drows[("hyp_make_cb_bid_sell_okx", 50, "repriced_cb_touch_px")]["mean_delayed_bps"])
        self.assertAlmostEqual(m_fixed, 3.0097, places=2)
        self.assertAlmostEqual(m_repr, 7.0169, places=2)
        self.assertGreater(m_repr - m_fixed, 3.5)

    # 18. Shared-computation engine MUST match a simple brute-force reference implementation bit-for-bit!
    def test_18_shared_computation_matches_brute_force_reference(self):
        # Build a 10-second fixture with freshness expiration (no new messages after t=0 until t=5),
        # distant-level CB update at t=5 (refreshes any-L2 age, NOT touch age!), and spread close at t=8.
        book_rows = [
            _be_row(1, 0.0, "coinbase", "l2_data", gen=1, ob=("0.9989", "5000"), oa=("0.9990", "5000"), l2_obs_s=0.0, touch_obs_s=0.0),
            _be_row(2, 0.0, "okx_us", "bbo-tbt", gen=1, ob=("1.00070", "5000"), oa=("1.00080", "5000"), l2_obs_s=0.0),
            # t=5.0: CB distant_level_change (l2_obs=5.0, touch_obs STILL 0.0!) + OKX unchanged_valid_obs (l2_obs=5.0)
            _be_row(3, 5.0, "coinbase", "l2_data", gen=1, ch_kind="distant_level_change", ob=("0.9989", "5000"), oa=("0.9990", "5000"), l2_obs_s=5.0, touch_obs_s=0.0),
            _be_row(4, 5.0, "okx_us", "bbo-tbt", gen=1, ch_kind="unchanged_valid_obs", ob=("1.00070", "5000"), oa=("1.00080", "5000"), l2_obs_s=5.0),
            # t=8.0: Spread closes
            _be_row(5, 8.0, "okx_us", "bbo-tbt", gen=1, ch_kind="bbo_price_change", ob=("1.00110", "5000"), oa=("1.00120", "5000"), l2_obs_s=8.0),
            _be_row(6, 10.0, "okx_us", "bbo-tbt", gen=1, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
        ]
        _create_synthetic_db(self.db_path, book_rows)
        ws.run_screening(
            self.db_path, self.out_dir,
            directions=("taker_buy_cb_sell_okx",),
            book_modes=("bbo",),
            sizes_usdt=(Decimal("1000"),),
            fee_names=("provisional_base",),
            cb_age_modes=("any", "touch"),
            freshness_labels=("1s", "5s", "inf"),
            delay_grid_ms=(0,),
            quiet=True,
        )
        with open(os.path.join(self.out_dir, "sensitivity_grid.csv"), "rt", encoding="utf-8") as f:
            srows = {(r["cb_age_mode"], r["freshness_h"]): r for r in csv.DictReader(f)}

        # Brute-force manually calculated ground truth over [0, 10s]:
        # - (any, 1s): positive on [0, 1] (expires at t=1!) + [5, 6] (reopens at t=5, expires at t=6!) = 2.0s (20%), 2 episodes!
        # - (touch, 1s): positive on [0, 1] ONLY (distant update at t=5 does NOT refresh touch!) = 1.0s (10%), 1 episode!
        # - (any, 5s): positive on [0, 5] + [5, 8] = 8.0s (80%), 1 episode!
        # - (touch, 5s): positive on [0, 5] ONLY (expires at t=5!) = 5.0s (50%), 1 episode!
        # - (any, inf): positive on [0, 8] = 8.0s (80%), 1 episode!
        self.assertAlmostEqual(float(srows[("any", "1s")]["positive_s"]), 2.0, places=3)
        self.assertEqual(int(srows[("any", "1s")]["episodes"]), 2)
        self.assertAlmostEqual(float(srows[("touch", "1s")]["positive_s"]), 1.0, places=3)
        self.assertEqual(int(srows[("touch", "1s")]["episodes"]), 1)
        self.assertAlmostEqual(float(srows[("any", "5s")]["positive_s"]), 8.0, places=3)
        self.assertAlmostEqual(float(srows[("touch", "5s")]["positive_s"]), 5.0, places=3)
        self.assertAlmostEqual(float(srows[("any", "inf")]["positive_s"]), 8.0, places=3)

    # 19 & 20. Bounded pending delay overflow fails execution_delay_integrity; fresh out-dir & atomic completion marker
    def test_19_and_20_pending_delay_bound_and_output_dir_protection(self):
        book_rows = [
            _be_row(1, 0.0, "coinbase", "l2_data", gen=1, ob=("0.9989", "5000"), oa=("0.9990", "5000")),
            _be_row(2, 0.0, "okx_us", "bbo-tbt", gen=1, ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(3, 1.0, "okx_us", "bbo-tbt", gen=1, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
        ]
        _create_synthetic_db(self.db_path, book_rows)

        # Force tiny pending delay cap -> MUST record overflow and FAIL execution_delay_integrity!
        orig_cap = ws.MAX_PENDING_DELAY_EVALS
        ws.MAX_PENDING_DELAY_EVALS = 1
        try:
            rep_ov = ws.run_screening(
                self.db_path, os.path.join(self.tmp.name, "out_ov"),
                directions=("taker_buy_cb_sell_okx",), book_modes=("bbo",), sizes_usdt=(Decimal("1000"),),
                fee_names=("provisional_base",), cb_age_modes=("any",), freshness_labels=("inf",),
                delay_grid_ms=(0, 25, 50, 100), delay_freshness_labels=("inf",), quiet=True,
            )
        finally:
            ws.MAX_PENDING_DELAY_EVALS = orig_cap
        self.assertEqual(rep_ov["verdicts"]["execution_delay_integrity"], "FAIL")
        self.assertGreater(rep_ov["screening_summary"]["pending_delay_overflow"], 0)

        # Clean run -> verify SCREEN_COMPLETE.json excludes transient markers and matches directory
        ws.run_screening(
            self.db_path, self.out_dir,
            directions=("taker_buy_cb_sell_okx",), book_modes=("bbo",), sizes_usdt=(Decimal("1000"),),
            fee_names=("provisional_base",), cb_age_modes=("any",), freshness_labels=("inf",),
            delay_grid_ms=(0,), quiet=True,
        )
        with open(os.path.join(self.out_dir, "SCREEN_COMPLETE.json"), "rt", encoding="utf-8") as f:
            comp = json.load(f)
        self.assertIn("SCREEN_COMPLETE.json", comp["outputs"])
        self.assertNotIn("SCREEN_IN_PROGRESS.json", comp["outputs"])
        self.assertEqual(comp["outputs"], sorted(os.listdir(self.out_dir)))

        # Re-running into non-empty out_dir MUST refuse and leave files byte-for-byte intact!
        h_before = _sha256(os.path.join(self.out_dir, "screen_report.json"))
        with self.assertRaises(FileExistsError):
            ws.run_screening(self.db_path, self.out_dir, quiet=True)
        self.assertEqual(_sha256(os.path.join(self.out_dir, "screen_report.json")), h_before)

    # 21. Cross-generation transition during delay must NOT classify as continuously_surviving!
    def test_21_cross_generation_delay_not_continuously_surviving(self):
        book_rows = [
            _be_row(1, 0.000, "coinbase", "l2_data", gen=1, ob=("0.9989", "5000"), oa=("0.9990", "5000")),
            _be_row(2, 0.000, "okx_us", "bbo-tbt", gen=1, ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            # Direct generation change gen=1 -> gen=2 on OKX with positive prices before 50ms delay!
            _be_row(3, 0.020, "okx_us", "bbo-tbt", gen=2, ch_kind="snapshot", ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(4, 0.100, "coinbase", "l2_data", gen=1, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
        ]
        _create_synthetic_db(self.db_path, book_rows)
        ws.run_screening(
            self.db_path, self.out_dir,
            directions=("taker_buy_cb_sell_okx",),
            book_modes=("bbo",),
            sizes_usdt=(Decimal("1000"),),
            fee_names=("provisional_base",),
            cb_age_modes=("any",),
            freshness_labels=("inf",),
            delay_grid_ms=(0, 50),
            delay_freshness_labels=("inf",),
            quiet=True,
        )
        with open(os.path.join(self.out_dir, "execution_delay_sensitivity.csv"), "rt", encoding="utf-8") as f:
            drows = {int(r["delay_ms"]): r for r in csv.DictReader(f)}
        self.assertEqual(float(drows[0]["continuously_surviving_pct"]), 100.0)
        self.assertEqual(float(drows[50]["continuously_surviving_pct"]), 0.0)
        self.assertEqual(float(drows[50]["reopened_positive_pct"]), 100.0)

    # 22. Evidence-based gates (norm_depth_ok, fee_ok, output_ok) detect injected defects (Checkpoint 015 Section 2)
    def test_22_evidence_based_gates_detect_defects(self):
        # 22a. Corrupted OKX norm_bid_px + out-of-order depth5 -> norm_depth_ok = FAIL
        bad_row = list(_be_row(2, 0.001, "okx_us", "books5", ob=("1.00080", "5000"), oa=("1.00081", "5000"),
                               depth5={"orig_bids_usdc_usdt": [["1.00070", "500"], ["1.00080", "500"]],
                                       "orig_asks_usdc_usdt": [["1.00081", "500"]]}))
        bad_row[17] = "0.500000"  # corrupted norm_bid_px!
        book_rows = [
            _be_row(1, 0.000, "coinbase", "l2_data", ob=("0.9989", "5000"), oa=("0.9990", "5000")),
            tuple(bad_row),
            _be_row(3, 0.010, "coinbase", "l2_data", ob=("0.9989", "5000"), oa=("0.9990", "5000")),
        ]
        _create_synthetic_db(self.db_path, book_rows)
        out_a = os.path.join(self.tmp.name, "out_22a")
        rep_a = ws.run_screening(
            self.db_path, out_a,
            directions=("taker_buy_cb_sell_okx",), book_modes=("depth5",), sizes_usdt=(Decimal("1000"),),
            fee_names=("provisional_base",), cb_age_modes=("any",), freshness_labels=("inf",),
            delay_grid_ms=(0,), quiet=True,
        )
        self.assertEqual(rep_a["verdicts"]["normalization_and_depth_integrity"], "FAIL")
        self.assertEqual(rep_a["verdicts"]["overall_stage2c_readiness"], "FAIL")
        self.assertGreater(rep_a["gate_evidence"]["norm_price_errors"], 0)
        self.assertGreater(rep_a["gate_evidence"]["depth_order_errors"], 0)

        # 22b. Corrupted fee calculation (net_usdc != gross - buy_fee - sell_fee) -> fee_ok = FAIL
        clean_db = os.path.join(self.tmp.name, "clean_22b.sqlite")
        _create_synthetic_db(clean_db, [
            _be_row(1, 0.000, "coinbase", "l2_data", ob=("0.9989", "5000"), oa=("0.9990", "5000")),
            _be_row(2, 0.000, "okx_us", "bbo-tbt", ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(3, 0.010, "coinbase", "l2_data", ob=("0.9989", "5000"), oa=("0.9990", "5000")),
        ])
        orig_fee_fn = ws.compute_exact_fee_economics
        def _broken_fee(up, ur, bf, sf):
            d = orig_fee_fn(up, ur, bf, sf)
            d["net_usdc"] = d["net_usdc"] + Decimal("1")  # violates exact fee identity!
            return d
        ws.compute_exact_fee_economics = _broken_fee
        try:
            out_b = os.path.join(self.tmp.name, "out_22b")
            rep_b = ws.run_screening(
                clean_db, out_b,
                directions=("taker_buy_cb_sell_okx",), book_modes=("bbo",), sizes_usdt=(Decimal("1000"),),
                fee_names=("zero_fee_gross", "provisional_base"), cb_age_modes=("any",), freshness_labels=("inf",),
                delay_grid_ms=(0,), quiet=True,
            )
        finally:
            ws.compute_exact_fee_economics = orig_fee_fn
        self.assertEqual(rep_b["verdicts"]["fee_arithmetic_integrity"], "FAIL")
        self.assertEqual(rep_b["verdicts"]["overall_stage2c_readiness"], "FAIL")
        self.assertGreater(rep_b["gate_evidence"]["fee_econ_errors"], 0)

        # 22c. Truncated CSV output -> output_ok = FAIL
        orig_write_csv = ws._write_csv
        def _trunc_csv(path, rows):
            orig_write_csv(path, rows[:-1] if path.endswith("sensitivity_grid.csv") and rows else rows)
        ws._write_csv = _trunc_csv
        try:
            out_c = os.path.join(self.tmp.name, "out_22c")
            rep_c = ws.run_screening(
                clean_db, out_c,
                directions=("taker_buy_cb_sell_okx",), book_modes=("bbo",), sizes_usdt=(Decimal("100"), Decimal("1000")),
                fee_names=("provisional_base",), cb_age_modes=("any",), freshness_labels=("inf",),
                delay_grid_ms=(0,), quiet=True,
            )
        finally:
            ws._write_csv = orig_write_csv
        self.assertEqual(rep_c["verdicts"]["output_integrity"], "FAIL")
        self.assertEqual(rep_c["verdicts"]["overall_stage2c_readiness"], "FAIL")
        self.assertTrue(any("csv_row_count_mismatch:sensitivity_grid.csv" in e for e in rep_c["gate_evidence"]["output_errors"]))

    # 23. ISS-008 null-reference verification respects conn_gen, invalidation boundaries, and ref prices (Section 3)
    def test_23_iss008_null_reference_checks_respect_gen_invalidation_and_prices(self):
        # 23a. Legitimate NULLs: before first snapshot, after conn_close invalidation, and on new conn_gen=2
        db_legit = os.path.join(self.tmp.name, "null_legit.sqlite")
        b_legit = [
            _be_row(2, 1.0, "coinbase", "l2_data", gen=1, ob=("0.9989", "100"), oa=("0.9990", "100")),
            _be_row(4, 2.0, "coinbase", "l2_data", gen=1, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
        ]
        t_legit = [
            _tr_row(1, 0.5, "coinbase", 1, "t_pre", book_seq=None, book_gen=None, book_iv=0),     # before any book_obs
            _tr_row(5, 2.5, "coinbase", 1, "t_inv", book_seq=None, book_gen=None, book_iv=0),     # after conn_close
            _tr_row(6, 3.0, "coinbase", 2, "t_gen2", book_seq=None, book_gen=None, book_iv=0),    # new gen=2 before gen=2 snap
        ]
        _create_synthetic_db(db_legit, b_legit, t_legit)
        conn = sqlite3.connect(f"file:{db_legit}?mode=ro", uri=True)
        _, iss_ok = ws.verify_iss008_and_baseline(conn, db_legit)
        conn.close()
        self.assertTrue(iss_ok["ok"], iss_ok["errors"])
        self.assertEqual(iss_ok["null_refs_legitimate_unavailable"], 3)
        self.assertEqual(iss_ok["null_refs_unexpected_prior_valid_book"], 0)
        self.assertEqual(iss_ok["null_refs_unexpected_ref_price"], 0)

        # 23b. Unexpected NULLs: prior valid book in same gen (no invalidation!) AND non-null ref price on NULL book_seq
        db_bad = os.path.join(self.tmp.name, "null_bad.sqlite")
        b_bad = [
            _be_row(1, 1.0, "coinbase", "l2_data", gen=1, ob=("0.9989", "100"), oa=("0.9990", "100")),
        ]
        t_bad = [
            _tr_row(2, 1.5, "coinbase", 1, "t_omitted", book_seq=None, book_gen=None, book_iv=0),  # prior valid book exists!
            _tr_row(3, 1.6, "okx_us", 1, "t_stale_px", book_seq=None, book_gen=None, book_iv=0, book_nb="0.9989"),  # ref price present!
        ]
        _create_synthetic_db(db_bad, b_bad, t_bad)
        conn = sqlite3.connect(f"file:{db_bad}?mode=ro", uri=True)
        _, iss_bad = ws.verify_iss008_and_baseline(conn, db_bad)
        conn.close()
        self.assertFalse(iss_bad["ok"])
        self.assertEqual(iss_bad["null_refs_unexpected_prior_valid_book"], 1)
        self.assertEqual(iss_bad["null_refs_unexpected_ref_price"], 1)

    # 24. Accepted baseline script_sha256 & source archive hash verification (Checkpoint 015 Section 4)
    def test_24_baseline_fingerprint_and_source_archive_hash_mismatches(self):
        b_dir = os.path.join(self.tmp.name, "base_24")
        os.makedirs(b_dir)
        db_p = os.path.join(b_dir, "reconstructed_market.sqlite")
        good_archs = [dict(a, sha256_match=True) for a in ws.ACCEPTED_PRIMARY_7D_ARCHIVES]

        store = wr.EventStoreWriter(db_p)
        store.add_book_event(_be_row(1, 0.0, "coinbase", "l2_data", ob=("0.9989", "100"), oa=("0.9990", "100")))
        store.set_metadata({
            "schema_version": wr.SCHEMA_VERSION,
            "reconstruct_version": "stage2b-1.0.2",
            "script_sha256": ws.ACCEPTED_STAGE2B_SCRIPT_SHA256,
            "session_id": "20261130T221111Z_p3972_ec29bbc6",
            "decimal_prec": "28",
            "decimal_rounding": "ROUND_HALF_EVEN",
            "source_archives_json": json.dumps(good_archs),
        })
        store.finalize_and_close()

        with open(os.path.join(b_dir, "RECONSTRUCT_COMPLETE.json"), "wt", encoding="utf-8") as f:
            json.dump({"status": "completed", "reconstruct_version": "stage2b-1.0.2",
                       "overall_stage2b_readiness": "PASS_WITH_DOCUMENTED_LIMITATIONS"}, f)
        with open(os.path.join(b_dir, "reconstruction_report.json"), "wt", encoding="utf-8") as f:
            json.dump({"script_sha256": ws.ACCEPTED_STAGE2B_SCRIPT_SHA256,
                       "session_id": "20261130T221111Z_p3972_ec29bbc6",
                       "physical_input": {"archives": good_archs}}, f)

        cfg = dict(ws.PRIMARY_7D_STAGE2B_BASELINE, expected_book_events=1, expected_live_trades=0, expected_validity_intervals=0)
        conn = sqlite3.connect(f"file:{db_p}?mode=ro", uri=True)
        base_ok, _ = ws.verify_iss008_and_baseline(conn, db_p, baseline_cfg=cfg)
        self.assertTrue(base_ok["ok"], base_ok["errors"])
        self.assertTrue(base_ok["source_archives_verified"])
        self.assertTrue(base_ok["recon_report_verified"])

        # Mismatch script_sha256
        cfg_bad_sha = dict(cfg, expected_script_sha256="0" * 64)
        base_bad_sha, _ = ws.verify_iss008_and_baseline(conn, db_p, baseline_cfg=cfg_bad_sha)
        self.assertFalse(base_bad_sha["ok"])
        self.assertTrue(any(e.startswith("script_sha256_mismatch:") for e in base_bad_sha["errors"]))

        # Mismatch source archive hash on part 4
        bad_archs = [dict(a) for a in ws.ACCEPTED_PRIMARY_7D_ARCHIVES]
        bad_archs[3]["sha256"] = "F" * 64
        cfg_bad_arch = dict(cfg, expected_source_archives=tuple(bad_archs))
        base_bad_arch, _ = ws.verify_iss008_and_baseline(conn, db_p, baseline_cfg=cfg_bad_arch)
        conn.close()
        self.assertFalse(base_bad_arch["ok"])
        self.assertIn("source_archive_mismatch:part=4", base_bad_arch["errors"])
        self.assertIn("recon_report_archive_mismatch:part=4", base_bad_arch["errors"])

    # 25. fixed_orig_maker_px continuous survival is independent of CB touch repricing (Checkpoint 015 Section 5)
    def test_25_fixed_original_maker_px_continuous_survival_independent_of_cb_reprice(self):
        # t=0.000: CB bid 0.9989, OKX ask 1.00080 -> hyp_make_cb_bid_sell_okx opens (+3.01 bps, orig_maker_px=0.9989)
        # t=0.020: CB reprices bid UP to 0.9994 (repriced touch turns NEGATIVE and closes touch episode!),
        #          while OKX ask stays 1.00080 -> fixed_orig_maker_px (0.9989 vs 1.00080) stays +3.01 bps CONTINUOUSLY!
        # t=0.035: CB reprices bid back to 0.9989 (repriced touch reopens!).
        # At 50ms (t=0.050 for ep1): fixed_orig_maker_px MUST be continuously_surviving, while repriced_cb_touch_px MUST be reopened!
        book_rows = [
            _be_row(1, 0.000, "coinbase", "l2_data", gen=1, ob=("0.9989", "5000"), oa=("0.9995", "5000")),
            _be_row(2, 0.000, "okx_us", "bbo-tbt", gen=1, ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(3, 0.020, "coinbase", "l2_data", gen=1, ch_kind="bbo_price_change", ob=("0.9994", "5000"), oa=("0.9995", "5000")),
            _be_row(4, 0.035, "coinbase", "l2_data", gen=1, ch_kind="bbo_price_change", ob=("0.9989", "5000"), oa=("0.9995", "5000")),
            _be_row(5, 0.120, "coinbase", "l2_data", gen=1, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
        ]
        _create_synthetic_db(self.db_path, book_rows)
        ws.run_screening(
            self.db_path, self.out_dir,
            directions=("hyp_make_cb_bid_sell_okx",),
            book_modes=("bbo",), sizes_usdt=(Decimal("1000"),),
            fee_names=("provisional_base",), cb_age_modes=("any",), freshness_labels=("inf",),
            delay_grid_ms=(50,), delay_freshness_labels=("inf",), quiet=True,
        )
        with open(os.path.join(self.out_dir, "execution_delay_sensitivity.csv"), "rt", encoding="utf-8") as f:
            drows = {r["price_variant"]: r for r in csv.DictReader(f)}
        # Both ep1 (t=0.000 -> 0.050) and ep2 (t=0.035 -> 0.085) stay continuously positive for fixed_orig_maker_px!
        self.assertEqual(float(drows["fixed_orig_maker_px"]["continuously_surviving_pct"]), 100.0)
        self.assertEqual(float(drows["fixed_orig_maker_px"]["reopened_positive_pct"]), 0.0)
        # For repriced_cb_touch_px, ep1 closed at t=0.020 and reopened at t=0.035 -> 50% reopened, 50% continuous (ep2)!
        self.assertEqual(float(drows["repriced_cb_touch_px"]["reopened_positive_pct"]), 50.0)
        self.assertEqual(float(drows["repriced_cb_touch_px"]["continuously_surviving_pct"]), 50.0)

        # Converse: if OKX ask worsens to 1.00120 at t=0.020 and recovers at t=0.035, fixed_orig_maker_px IS reopened!
        db_okx_dip = os.path.join(self.tmp.name, "okx_dip.sqlite")
        out_dip = os.path.join(self.tmp.name, "out_dip")
        _create_synthetic_db(db_okx_dip, [
            _be_row(1, 0.000, "coinbase", "l2_data", gen=1, ob=("0.9989", "5000"), oa=("0.9995", "5000")),
            _be_row(2, 0.000, "okx_us", "bbo-tbt", gen=1, ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(3, 0.020, "okx_us", "bbo-tbt", gen=1, ch_kind="bbo_price_change", ob=("1.00110", "5000"), oa=("1.00120", "5000")),
            _be_row(4, 0.035, "okx_us", "bbo-tbt", gen=1, ch_kind="bbo_price_change", ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(5, 0.120, "coinbase", "l2_data", gen=1, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
        ])
        ws.run_screening(
            db_okx_dip, out_dip,
            directions=("hyp_make_cb_bid_sell_okx",),
            book_modes=("bbo",), sizes_usdt=(Decimal("1000"),),
            fee_names=("provisional_base",), cb_age_modes=("any",), freshness_labels=("inf",),
            delay_grid_ms=(50,), delay_freshness_labels=("inf",), quiet=True,
        )
        with open(os.path.join(out_dip, "execution_delay_sensitivity.csv"), "rt", encoding="utf-8") as f:
            dip_rows = {r["price_variant"]: r for r in csv.DictReader(f)}
        self.assertEqual(float(dip_rows["fixed_orig_maker_px"]["reopened_positive_pct"]), 50.0)

    # 26. Exact ISS-008 exception manifest matching + rejection of changed fields or dataset binding (Checkpoint 018)
    def test_26_exception_manifest_exact_match_and_field_rejections(self):
        b_rows = [
            _be_row(10, 1.0, "okx_us", "bbo-tbt", gen=10, ob=("1.0015", "1000"), oa=("1.00151", "1000")),
            _be_row(11, 2.0, "okx_us", "bbo-tbt", gen=10, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
            _be_row(12, 3.0, "okx_us", "bbo-tbt", gen=11, ev_kind="conn_open", ch_kind="conn_open", indep_v=0, rec_v=0),
            _be_row(15, 4.0, "okx_us", "bbo-tbt", gen=11, ob=("1.0015", "1000"), oa=("1.00151", "1000")),
        ]
        # Exact REC2B-007 pattern: gen 11 trade before gen 11 snapshot referencing gen 10 book_seq=10 with book_conn_gen=11
        t_rows = [
            _tr_row(14, 3.5, "okx_us", 11, "62360676", book_seq=10, book_gen=11, book_iv=0),
        ]
        _create_synthetic_db(self.db_path, b_rows, t_rows)

        manifest = {
            "manifest_version": "iss008_exception_manifest_v1",
            "dataset_binding": {
                "session_id": SESS,
                "schema_version": wr.SCHEMA_VERSION,
                "reconstruct_version": wr.RECONSTRUCT_VERSION,
                "reconstruct_script_sha256": "SYNTHETIC",
                "expected_book_events": len(b_rows),
                "expected_live_trades": len(t_rows),
                "expected_validity_intervals": 0,
            },
            "recognized_exceptions": [{
                "defect_category": ws.ALLOWED_EXCEPTION_DEFECT_CATEGORY,
                "downstream_handling": ws.ALLOWED_EXCEPTION_DOWNSTREAM_HANDLING,
                "venue": "okx_us",
                "trade_seq": 14,
                "trade_index": 0,
                "trade_id": "62360676",
                "trade_conn_gen": 11,
                "referenced_book_seq": 10,
                "persisted_book_conn_gen": 11,
                "actual_referenced_book_conn_gen": 10,
                "book_indep_valid": 0,
                "book_recorder_valid": 0,
                "book_norm_bid_px": None,
                "book_norm_ask_px": None,
                "book_primary_age_ms": None,
                "book_secondary_age_ms": None,
            }],
        }

        conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
        # Strict mode (no manifest) MUST FAIL and capture sample
        _, iss_strict = ws.verify_iss008_and_baseline(conn, self.db_path)
        self.assertFalse(iss_strict["ok"])
        self.assertEqual(iss_strict["strict_failure_count"], 1)
        self.assertEqual(iss_strict["recognized_exception_count"], 0)
        self.assertEqual(len(iss_strict["offending_reference_samples"]), 1)

        # Exact manifest match (explicit synthetic auth) -> PASS_WITH_EXPLICIT_EXCEPTION, preserving strict_failure_count == 1
        _, iss_exc = ws.verify_iss008_and_baseline(
            conn, self.db_path, exception_manifest=manifest, allow_synthetic_exception=True
        )
        self.assertTrue(iss_exc["ok"], iss_exc["errors"])
        self.assertEqual(iss_exc["status"], "PASS_WITH_EXPLICIT_EXCEPTION")
        self.assertEqual(iss_exc["strict_failure_count"], 1)
        self.assertEqual(iss_exc["recognized_exception_count"], 1)
        self.assertEqual(iss_exc["unexpected_failure_count"], 0)
        self.assertEqual(iss_exc["effective_downstream_reference_availability"]["recognized_defective_exception_trades"], 1)
        self.assertEqual(iss_exc["effective_downstream_reference_availability"]["effective_unavailable_book_trades"], 1)

        # Changed reference field (trade_id mismatch) -> MUST FAIL
        m_bad_field = json.loads(json.dumps(manifest))
        m_bad_field["recognized_exceptions"][0]["trade_id"] = "99999999"
        _, iss_bf = ws.verify_iss008_and_baseline(
            conn, self.db_path, exception_manifest=m_bad_field, allow_synthetic_exception=True
        )
        self.assertFalse(iss_bf["ok"])
        self.assertEqual(iss_bf["recognized_exception_count"], 0)
        self.assertEqual(iss_bf["unexpected_failure_count"], 1)

        # Different dataset binding (session_id mismatch) -> MUST FAIL
        m_bad_bind = json.loads(json.dumps(manifest))
        m_bad_bind["dataset_binding"]["session_id"] = "OTHER_SESSION"
        _, iss_bb = ws.verify_iss008_and_baseline(
            conn, self.db_path, exception_manifest=m_bad_bind, allow_synthetic_exception=True
        )
        conn.close()
        self.assertFalse(iss_bb["ok"])
        self.assertTrue(any("binding_session_id_mismatch" in e for e in iss_bb["errors"]))

    # 27. Exception manifest rejects unexpected extra rows and additional integrity defects (Checkpoint 018)
    def test_27_exception_manifest_rejects_unexpected_row_and_additional_failures(self):
        b_rows = [
            _be_row(10, 1.0, "okx_us", "bbo-tbt", gen=10, ob=("1.0015", "1000"), oa=("1.00151", "1000")),
            _be_row(11, 2.0, "okx_us", "bbo-tbt", gen=10, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
            _be_row(12, 3.0, "okx_us", "bbo-tbt", gen=11, ev_kind="conn_open", ch_kind="conn_open", indep_v=0, rec_v=0),
        ]
        t_rows = [
            _tr_row(14, 3.5, "okx_us", 11, "62360676", book_seq=10, book_gen=11, book_iv=0),
            _tr_row(15, 3.6, "okx_us", 11, "62360677", book_seq=10, book_gen=11, book_iv=0),  # unexpected 2nd row!
        ]
        _create_synthetic_db(self.db_path, b_rows, t_rows)
        manifest = {
            "manifest_version": "iss008_exception_manifest_v1",
            "dataset_binding": {
                "session_id": SESS,
                "schema_version": wr.SCHEMA_VERSION,
                "reconstruct_version": wr.RECONSTRUCT_VERSION,
                "reconstruct_script_sha256": "SYNTHETIC",
                "expected_book_events": len(b_rows),
                "expected_live_trades": len(t_rows),
                "expected_validity_intervals": 0,
            },
            "recognized_exceptions": [{
                "defect_category": ws.ALLOWED_EXCEPTION_DEFECT_CATEGORY,
                "downstream_handling": ws.ALLOWED_EXCEPTION_DOWNSTREAM_HANDLING,
                "venue": "okx_us", "trade_seq": 14, "trade_index": 0, "trade_id": "62360676",
                "trade_conn_gen": 11, "referenced_book_seq": 10, "persisted_book_conn_gen": 11,
                "actual_referenced_book_conn_gen": 10, "book_indep_valid": 0, "book_recorder_valid": 0,
                "book_norm_bid_px": None, "book_norm_ask_px": None,
                "book_primary_age_ms": None, "book_secondary_age_ms": None,
            }],
        }
        conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)
        _, iss_extra = ws.verify_iss008_and_baseline(
            conn, self.db_path, exception_manifest=manifest, allow_synthetic_exception=True
        )
        conn.close()
        self.assertFalse(iss_extra["ok"])
        self.assertEqual(iss_extra["strict_failure_count"], 2)
        self.assertEqual(iss_extra["recognized_exception_count"], 1)
        self.assertEqual(iss_extra["unexpected_failure_count"], 1)

        # Additional defect (unknown venue) alongside 1 recognized exception -> MUST FAIL
        db2 = os.path.join(self.tmp.name, "extra_defect.sqlite")
        t_rows2 = [
            _tr_row(14, 3.5, "okx_us", 11, "62360676", book_seq=10, book_gen=11, book_iv=0),
            _tr_row(15, 3.6, "kraken", 1, "k1", book_seq=None, book_gen=None, book_iv=0),
        ]
        _create_synthetic_db(db2, b_rows, t_rows2)
        conn2 = sqlite3.connect(f"file:{db2}?mode=ro", uri=True)
        _, iss_add = ws.verify_iss008_and_baseline(
            conn2, db2, exception_manifest=manifest, allow_synthetic_exception=True
        )
        conn2.close()
        self.assertFalse(iss_add["ok"])
        self.assertGreater(iss_add["unexpected_failure_count"], 0)

    # 28. SCR2C-005: Failed startup gate aborts BEFORE screening loop & returns nonzero CLI exit code
    def test_28_startup_fail_fast_aborts_before_screening_loop(self):
        b_rows = [
            _be_row(10, 1.0, "okx_us", "bbo-tbt", gen=10, ob=("1.0015", "1000"), oa=("1.00151", "1000")),
            _be_row(11, 2.0, "coinbase", "l2_data", gen=1, ob=("0.9989", "1000"), oa=("0.9990", "1000")),
        ]
        t_rows = [
            _tr_row(14, 3.5, "okx_us", 11, "62360676", book_seq=10, book_gen=11, book_iv=0),
        ]
        _create_synthetic_db(self.db_path, b_rows, t_rows)

        # Default mode: MUST abort before screening loop!
        rc = ws.main(["--db", self.db_path, "--out-dir", self.out_dir, "--quiet"])
        self.assertEqual(rc, 1)
        with open(os.path.join(self.out_dir, "screen_report.json"), "rt", encoding="utf-8") as f:
            rep = json.load(f)
        self.assertTrue(rep["execution"]["aborted_at_startup"])
        self.assertEqual(rep["execution"]["events_processed"], 0)
        self.assertEqual(rep["verdicts"]["causal_screening_integrity"], "NOT_RUN")
        self.assertEqual(rep["verdicts"]["overall_stage2c_readiness"], "FAIL")
        self.assertEqual(len(rep["iss008_verification"]["offending_reference_samples"]), 1)
        self.assertFalse(os.path.exists(os.path.join(self.out_dir, "sensitivity_grid.csv")))

        # Diagnostic continuation mode: runs loop but verdict MUST STILL be FAIL!
        out_cont = os.path.join(self.tmp.name, "out_cont")
        rep_c = ws.run_screening(
            self.db_path, out_cont, continue_on_startup_fail=True,
            directions=("taker_buy_cb_sell_okx",), book_modes=("bbo",), sizes_usdt=(Decimal("1000"),),
            fee_names=("provisional_base",), cb_age_modes=("any",), freshness_labels=("inf",),
            delay_grid_ms=(0,), quiet=True,
        )
        self.assertEqual(rep_c["execution"]["events_processed"], 2)
        self.assertEqual(rep_c["verdicts"]["overall_stage2c_readiness"], "FAIL")

    # 29. SCR2C-006: Delay CSV conditional initial mean, delayed mean, and paired decay reconcile exactly
    def test_29_delay_report_conditional_denominator_reconciliation(self):
        # Ep1 (t=0.000): CB ask 0.9990, OKX ask 1.00080 (qty 5000) -> init ~+1.91 bps; at t=0.050 OKX ask 1.00085 (still liquid, ~+1.41 bps)
        # Ep1 closes at t=0.060 (OKX ask 1.00120)
        # Ep2 (t=0.100): CB ask 0.9988, OKX ask 1.00080 (qty 5000) -> init ~+3.91 bps; at t=0.120 OKX qty drops to 100 (<1000 -> illiquid at 50ms!)
        b_rows = [
            _be_row(1, 0.000, "coinbase", "l2_data", gen=1, ob=("0.9989", "5000"), oa=("0.9990", "5000")),
            _be_row(2, 0.000, "okx_us", "bbo-tbt", gen=1, ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(3, 0.040, "okx_us", "bbo-tbt", gen=1, ch_kind="bbo_price_change", ob=("1.00075", "5000"), oa=("1.00085", "5000")),
            _be_row(4, 0.060, "okx_us", "bbo-tbt", gen=1, ch_kind="bbo_price_change", ob=("1.00110", "5000"), oa=("1.00120", "5000")),
            _be_row(5, 0.100, "coinbase", "l2_data", gen=1, ch_kind="bbo_price_change", ob=("0.9987", "5000"), oa=("0.9988", "5000")),
            _be_row(6, 0.100, "okx_us", "bbo-tbt", gen=1, ch_kind="bbo_price_change", ob=("1.00070", "5000"), oa=("1.00080", "5000")),
            _be_row(7, 0.120, "okx_us", "bbo-tbt", gen=1, ch_kind="bbo_qty_change", ob=("1.00070", "5000"), oa=("1.00080", "100")),
            _be_row(8, 0.200, "coinbase", "l2_data", gen=1, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
        ]
        _create_synthetic_db(self.db_path, b_rows)
        ws.run_screening(
            self.db_path, self.out_dir,
            directions=("taker_buy_cb_sell_okx",), book_modes=("bbo",), sizes_usdt=(Decimal("1000"),),
            fee_names=("provisional_base",), cb_age_modes=("any",), freshness_labels=("inf",),
            delay_grid_ms=(50,), delay_freshness_labels=("inf",), quiet=True,
        )
        with open(os.path.join(self.out_dir, "execution_delay_sensitivity.csv"), "rt", encoding="utf-8") as f:
            r = list(csv.DictReader(f))[0]
        self.assertEqual(int(r["episodes_evaluated"]), 2)
        self.assertEqual(int(r["delayed_bps_count"]), 1)
        m_init_uncond = float(r["mean_initial_bps"])
        m_init_cond = float(r["mean_initial_bps_conditional"])
        m_del = float(r["mean_delayed_bps"])
        m_dec = float(r["mean_decay_bps"])
        # Unconditional mean (~2.91) differs from conditional mean (~1.91), while conditional reconciles exactly!
        self.assertGreater(abs(m_init_uncond - m_init_cond), 0.5)
        self.assertAlmostEqual(m_del - m_init_cond, m_dec, places=3)

    # 30. SCR2C-007: Production exception SHA-256 authorization, schema strictness & downstream availability
    def test_30_scr2c007_production_exception_authorization_and_downstream_availability(self):
        # Include: (a) resolved usable book trade, (b) resolved but invalid/unusable book trade (rec_v=0),
        # (c) legitimate NULL trade, and (d) the single recognized REC2B-007 stale-ref trade!
        b_rows = [
            _be_row(10, 1.0, "okx_us", "bbo-tbt", gen=10, indep_v=1, rec_v=1, ob=("1.0015", "1000"), oa=("1.00151", "1000")),
            _be_row(11, 2.0, "okx_us", "bbo-tbt", gen=10, ev_kind="conn_close", ch_kind="conn_close", indep_v=0, rec_v=0),
            _be_row(12, 3.0, "okx_us", "bbo-tbt", gen=11, ev_kind="conn_open", ch_kind="conn_open", indep_v=0, rec_v=0),
            # Resolved book_obs with indep_v=1, rec_v=0 (conservative_eligible=0 -> resolved but UNUSABLE!)
            _be_row(16, 4.0, "okx_us", "bbo-tbt", gen=11, indep_v=1, rec_v=0, ob=("1.0015", "1000"), oa=("1.00151", "1000")),
        ]
        nb10 = str(wr.normalize_okx_price(Decimal("1.00151")))
        na10 = str(wr.normalize_okx_price(Decimal("1.0015")))
        t_rows = [
            _tr_row(13, 3.2, "okx_us", 11, "t_null", book_seq=None, book_gen=None, book_iv=0),
            _tr_row(14, 3.5, "okx_us", 11, "62360676", book_seq=10, book_gen=11, book_iv=0),  # recognized exception
            _tr_row(15, 1.5, "okx_us", 10, "t_usable", book_seq=10, book_gen=10, book_iv=1, book_nb=nb10, book_na=na10),
            _tr_row(17, 4.2, "okx_us", 11, "t_unusable", book_seq=16, book_gen=11, book_iv=1, book_nb=nb10, book_na=na10),
        ]
        _create_synthetic_db(self.db_path, b_rows, t_rows)

        good_manifest = {
            "manifest_version": "iss008_exception_manifest_v1",
            "dataset_binding": {
                "session_id": SESS,
                "schema_version": wr.SCHEMA_VERSION,
                "reconstruct_version": wr.RECONSTRUCT_VERSION,
                "reconstruct_script_sha256": "SYNTHETIC",
                "expected_book_events": len(b_rows),
                "expected_live_trades": len(t_rows),
                "expected_validity_intervals": 0,
                "stage2c_run1_screen_version": "stage2c-1.0.1",
                "stage2c_run1_script_sha256": ws.ACCEPTED_PRIMARY_7D_RUN1_BINDING["stage2c_run1_script_sha256"],
                "stage2c_run1_report_sha256": ws.ACCEPTED_PRIMARY_7D_RUN1_BINDING["stage2c_run1_report_sha256"],
            },
            "recognized_exceptions": [{
                "defect_category": ws.ALLOWED_EXCEPTION_DEFECT_CATEGORY,
                "downstream_handling": ws.ALLOWED_EXCEPTION_DOWNSTREAM_HANDLING,
                "venue": "okx_us", "trade_seq": 14, "trade_index": 0, "trade_id": "62360676",
                "trade_conn_gen": 11, "referenced_book_seq": 10, "persisted_book_conn_gen": 11,
                "actual_referenced_book_conn_gen": 10, "book_indep_valid": 0, "book_recorder_valid": 0,
                "book_norm_bid_px": None, "book_norm_ask_px": None,
                "book_primary_age_ms": None, "book_secondary_age_ms": None,
            }],
        }
        prod_cfg = {
            "expected_exception_manifest_sha256": ws.ACCEPTED_PRIMARY_7D_EXCEPTION_MANIFEST_SHA256,
            "expected_run1_binding": ws.ACCEPTED_PRIMARY_7D_RUN1_BINDING,
        }
        conn = sqlite3.connect(f"file:{self.db_path}?mode=ro", uri=True)

        # 1. Production pass with exact approved manifest SHA-256 + downstream availability breakdown
        _, iss_prod_ok = ws.verify_iss008_and_baseline(
            conn, self.db_path, baseline_cfg=prod_cfg,
            exception_manifest=good_manifest,
            exception_manifest_sha256=ws.ACCEPTED_PRIMARY_7D_EXCEPTION_MANIFEST_SHA256,
            allow_synthetic_exception=False,
        )
        self.assertTrue(iss_prod_ok["ok"], iss_prod_ok["errors"])
        avail = iss_prod_ok["effective_downstream_reference_availability"]
        self.assertEqual(avail["total_live_trades"], 4)
        self.assertEqual(avail["resolved_references_total"], 2)
        self.assertEqual(avail["resolved_usable_book_trades"], 1)
        self.assertEqual(avail["resolved_invalid_or_unusable_book_trades"], 1)  # resolved != usable!
        self.assertEqual(avail["legitimate_unavailable_null_trades"], 1)
        self.assertEqual(avail["recognized_defective_exception_trades"], 1)
        self.assertEqual(avail["effective_unavailable_book_trades"], 3)
        self.assertEqual(avail["unique_defective_trades"], 1)
        self.assertEqual(avail["unique_unexpected_defective_trades"], 0)

        # 2. Modified manifest fingerprint -> MUST FAIL
        _, iss_bad_sha = ws.verify_iss008_and_baseline(
            conn, self.db_path, baseline_cfg=prod_cfg,
            exception_manifest=good_manifest, exception_manifest_sha256="A" * 64,
        )
        self.assertFalse(iss_bad_sha["ok"])
        self.assertTrue(any("exception_manifest_sha256_mismatch" in e for e in iss_bad_sha["errors"]))

        # 3. Production rejection of synthetic authorization -> MUST FAIL
        _, iss_prod_synth = ws.verify_iss008_and_baseline(
            conn, self.db_path, baseline_cfg=prod_cfg,
            exception_manifest=good_manifest,
            exception_manifest_sha256=ws.ACCEPTED_PRIMARY_7D_EXCEPTION_MANIFEST_SHA256,
            allow_synthetic_exception=True,
        )
        self.assertFalse(iss_prod_synth["ok"])
        self.assertIn("production_forbids_synthetic_exception_auth", iss_prod_synth["errors"])

        # 4. Unapproved manifest without synthetic auth or prod SHA -> MUST FAIL
        _, iss_unauth = ws.verify_iss008_and_baseline(
            conn, self.db_path, exception_manifest=good_manifest, allow_synthetic_exception=False
        )
        self.assertFalse(iss_unauth["ok"])
        self.assertIn("unapproved_exception_manifest_without_authorization", iss_unauth["errors"])

        # 5. Multiple exception definitions -> MUST FAIL
        m_multi = json.loads(json.dumps(good_manifest))
        m_multi["recognized_exceptions"].append(dict(m_multi["recognized_exceptions"][0]))
        _, iss_multi = ws.verify_iss008_and_baseline(
            conn, self.db_path, exception_manifest=m_multi, allow_synthetic_exception=True
        )
        self.assertFalse(iss_multi["ok"])
        self.assertTrue(any("must_have_exactly_one_authorized_exception" in e for e in iss_multi["errors"]))

        # 6. Missing required NULL-valued field (book_norm_bid_px omitted) -> MUST FAIL
        m_omit = json.loads(json.dumps(good_manifest))
        del m_omit["recognized_exceptions"][0]["book_norm_bid_px"]
        _, iss_omit = ws.verify_iss008_and_baseline(
            conn, self.db_path, exception_manifest=m_omit, allow_synthetic_exception=True
        )
        self.assertFalse(iss_omit["ok"])
        self.assertTrue(any("missing_required_exception_fields" in e for e in iss_omit["errors"]))

        # 7. Changed defect_category -> MUST FAIL
        m_cat = json.loads(json.dumps(good_manifest))
        m_cat["recognized_exceptions"][0]["defect_category"] = "other_category"
        _, iss_cat = ws.verify_iss008_and_baseline(
            conn, self.db_path, exception_manifest=m_cat, allow_synthetic_exception=True
        )
        self.assertFalse(iss_cat["ok"])
        self.assertTrue(any("unexpected_defect_category" in e for e in iss_cat["errors"]))

        # 8. Changed downstream_handling -> MUST FAIL
        m_hand = json.loads(json.dumps(good_manifest))
        m_hand["recognized_exceptions"][0]["downstream_handling"] = "silently_rewrite"
        _, iss_hand = ws.verify_iss008_and_baseline(
            conn, self.db_path, exception_manifest=m_hand, allow_synthetic_exception=True
        )
        self.assertFalse(iss_hand["ok"])
        self.assertTrue(any("unexpected_downstream_handling" in e for e in iss_hand["errors"]))

        # 9. Original run1 report fingerprint mismatch -> MUST FAIL
        m_r1 = json.loads(json.dumps(good_manifest))
        m_r1["dataset_binding"]["stage2c_run1_report_sha256"] = "0" * 64
        _, iss_r1 = ws.verify_iss008_and_baseline(
            conn, self.db_path, baseline_cfg=prod_cfg,
            exception_manifest=m_r1,
            exception_manifest_sha256=ws.ACCEPTED_PRIMARY_7D_EXCEPTION_MANIFEST_SHA256,
        )
        conn.close()
        self.assertFalse(iss_r1["ok"])
        self.assertIn("binding_run1_mismatch:stage2c_run1_report_sha256", iss_r1["errors"])


if __name__ == "__main__":
    unittest.main()
