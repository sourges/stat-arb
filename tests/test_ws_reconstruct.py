"""Offline synthetic unit and regression tests for ws_reconstruct.py (no access to E:\\stat-arb-data)."""

from __future__ import annotations

import gzip
import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from decimal import Decimal

import ws_reconstruct as wr

SESS = "20261201T150000Z_p200_cafebabe"
BASE_UTC = 1796137200_000_000_000  # 2026-12-01 15:00:00 UTC
BASE_MONO = 50_000_000_000


def _write_gz(path: str, records: list[dict]) -> str:
    with gzip.open(path, "wb") as f:
        for r in records:
            f.write((json.dumps(r, separators=(",", ":")) + "\n").encode("utf-8"))
    return _sha256(path)


def _sha256(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest().upper()


def _ev(seq, t_s, conn, gen, typ, ch=None, raw=None, data=None, utc_shift_ns=0):
    rec = {
        "session_id": SESS,
        "seq": seq,
        "t_utc_ns": BASE_UTC + int(round(t_s * 1e9)) + utc_shift_ns,
        "t_mono_ns": BASE_MONO + int(round(t_s * 1e9)),
        "conn": conn,
        "conn_gen": gen,
        "channel": ch,
        "type": typ,
    }
    if raw is not None:
        rec["raw"] = raw
    if data is not None:
        rec["data"] = data
    return rec


def _manifest(parts_with_sha: list[tuple[int, str, str | None]], parity: dict | None = None) -> dict:
    m = {
        "session_id": SESS,
        "prefix": "cb_okx_7d",
        "expected_parts": [
            {"part": p, "day": d, **({"sha256": s} if s is not None else {})}
            for p, d, s in parts_with_sha
        ],
        "require_gzip": True,
    }
    if parity is not None:
        m["expected_parity"] = parity
    return m


def _cb_l2_raw(sn: int, ev_type: str, updates: list[tuple[str, str, str]], ts: str = "2026-12-01T15:00:00.000000Z") -> str:
    return json.dumps({
        "channel": "l2_data",
        "sequence_num": sn,
        "timestamp": ts,
        "events": [{
            "type": ev_type,
            "product_id": "USDT-USDC",
            "updates": [{"side": s, "price_level": p, "new_quantity": q} for s, p, q in updates],
        }],
    })


def _okx_book_raw(ch: str, seq_id: int, bids: list[list[str]], asks: list[list[str]], ts_ms: str = "1796137200000") -> str:
    return json.dumps({
        "arg": {"channel": ch, "instId": "USDC-USDT"},
        "data": [{"bids": bids, "asks": asks, "ts": ts_ms, "seqId": seq_id}],
    })


class TestWsReconstructSynthetic(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.in_dir = os.path.join(self.tmp.name, "in")
        self.out_dir = os.path.join(self.tmp.name, "out")
        os.makedirs(self.in_dir)

    # 1. Multiple trades sharing a source sequence (CB + OKX) & duplicate IDs across messages & deterministic ordering
    def test_01_multiple_trades_same_seq_dedup_and_deterministic_ordering(self):
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 1, "conn_open"),
            _ev(3, 0.0, "coinbase", 1, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(4, 0.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9989", "5000"), ("offer", "0.9990", "8000")])),
            _ev(5, 0.0, "coinbase", 1, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            # Historical snapshot with t_snap and t_both (must NOT emit live rows!)
            _ev(6, 0.5, "coinbase", 1, "ws_in", "market_trades", raw=json.dumps({
                "channel": "market_trades", "sequence_num": 1,
                "events": [{"type": "snapshot", "trades": [
                    {"trade_id": "t_snap", "price": "0.9990", "size": "10", "side": "SELL", "time": "2026-12-01T14:59:59Z"},
                    {"trade_id": "t_both", "price": "0.9990", "size": "20", "side": "SELL", "time": "2026-12-01T15:00:00Z"},
                ]}],
            })),
            # Single Coinbase live message with TWO trades (seq=7 -> trade_index 0 and 1!)
            _ev(7, 1.0, "coinbase", 1, "ws_in", "market_trades", raw=json.dumps({
                "channel": "market_trades", "sequence_num": 2,
                "events": [{"type": "update", "trades": [
                    {"trade_id": "t_both", "price": "0.9990", "size": "20", "side": "SELL", "time": "2026-12-01T15:00:01Z"},
                    {"trade_id": "t_live2", "price": "0.9989", "size": "30", "side": "BUY", "time": "2026-12-01T15:00:01Z"},
                ]}],
            })),
            # Duplicate t_live2 in a later message (must be deduplicated)
            _ev(8, 1.2, "coinbase", 1, "ws_in", "market_trades", raw=json.dumps({
                "channel": "market_trades", "sequence_num": 3,
                "events": [{"type": "update", "trades": [
                    {"trade_id": "t_live2", "price": "0.9989", "size": "30", "side": "BUY", "time": "2026-12-01T15:00:01Z"},
                ]}],
            })),
            # OKX connect + bbo-tbt + TWO trades in ONE message (seq=12 -> trade_index 0 and 1!)
            _ev(9, 1.5, "okx_us", 1, "conn_open"),
            _ev(10, 1.5, "okx_us", 1, "ws_in", "bbo-tbt", raw=_okx_book_raw("bbo-tbt", 10, [["1.00102", "20000"]], [["1.00103", "10000"]])),
            _ev(11, 2.0, "okx_us", 1, "ws_in", "trades", raw=json.dumps({
                "arg": {"channel": "trades", "instId": "USDC-USDT"},
                "data": [
                    {"tradeId": "ok_1", "px": "1.00103", "sz": "5000", "side": "buy", "ts": "1796137202000", "count": "3", "seqId": 20},
                    {"tradeId": "ok_2", "px": "1.00102", "sz": "1000", "side": "sell", "ts": "1796137202000", "count": "1", "seqId": 21},
                ],
            })),
            _ev(12, 3.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        rep = wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["overall_stage2b_readiness"], "PASS_WITH_DOCUMENTED_LIMITATIONS")
        self.assertEqual(rep["trade_and_channel_parity"]["unique_live_trades"], {"coinbase": 2, "okx_us": 2})

        conn = sqlite3.connect(os.path.join(self.out_dir, "reconstructed_market.sqlite"))
        rows = conn.execute(
            "SELECT seq, trade_index, venue, trade_id, orig_side, aggressor_side_usdt, norm_qty_usdt, exec_count, book_seq "
            "FROM live_trades ORDER BY seq, trade_index"
        ).fetchall()
        conn.close()
        self.assertEqual(len(rows), 4)
        # Coinbase seq=7 has trade_index 0 (t_both, maker SELL -> aggressor BUY) and 1 (t_live2, maker BUY -> aggressor SELL)
        self.assertEqual((rows[0][0], rows[0][1], rows[0][3], rows[0][5], rows[0][8]), (7, 0, "t_both", "BUY", 4))
        self.assertEqual((rows[1][0], rows[1][1], rows[1][3], rows[1][5], rows[1][8]), (7, 1, "t_live2", "SELL", 4))
        # OKX seq=11 has trade_index 0 (ok_1, taker buy USDC -> aggressor SELL USDT, qty=5005.15, count=3) and 1 (ok_2 -> BUY USDT)
        self.assertEqual((rows[2][0], rows[2][1], rows[2][3], rows[2][5], rows[2][7], rows[2][8]), (11, 0, "ok_1", "SELL", 3, 10))
        self.assertEqual(Decimal(rows[2][6]), Decimal("5005.15"))
        self.assertEqual((rows[3][0], rows[3][1], rows[3][3], rows[3][5], rows[3][8]), (11, 1, "ok_2", "BUY", 10))

    # 2. Multiple book-state transitions sharing one source sequence (OKX conn_close invalidates BOTH bbo-tbt & books5)
    def test_02_multiple_book_transitions_same_seq(self):
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "okx_us", 1, "conn_open"),
            _ev(3, 0.1, "okx_us", 1, "ws_in", "bbo-tbt", raw=_okx_book_raw("bbo-tbt", 1, [["1.0010", "100"]], [["1.0011", "100"]])),
            _ev(4, 0.2, "okx_us", 1, "ws_in", "books5", raw=_okx_book_raw("books5", 1, [["1.0010", "100"]], [["1.0011", "100"]])),
            # Single conn_close at seq=5 MUST emit TWO rows in book_events: (5, 0) bbo-tbt & (5, 1) books5!
            _ev(5, 1.0, "okx_us", 1, "conn_close", data={"reason": "eof"}),
            _ev(6, 2.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        conn = sqlite3.connect(os.path.join(self.out_dir, "reconstructed_market.sqlite"))
        close_rows = conn.execute(
            "SELECT seq, event_index, channel, indep_valid FROM book_events WHERE seq=5 ORDER BY event_index"
        ).fetchall()
        conn.close()
        self.assertEqual(close_rows, [(5, 0, "bbo-tbt", 0), (5, 1, "books5", 0)])

    # 3, 4, 5, 6, 7. Unchanged OKX obs refresh, CB distant vs touch, heartbeats NOT refreshing prices,
    #                exact freshness expiration without messages, and manually calculated time-weighted coverage!
    def test_03_to_07_freshness_expiration_distant_vs_touch_heartbeats_and_time_weighted_math(self):
        # 10.0s exact window [0.0, 10.0]:
        # - t=0.0: CB snapshot (bb=0.9989, ba=0.9990) -> l2_obs=0.0, touch_obs=0.0
        # - t=0.0: OKX bbo-tbt snapshot (1.0010/1.0011) -> okx_bbo obs=0.0
        # - t=3.0: CB distant-level update (bid 0.9980 qty 500) -> refreshes l2_obs=3.0, MUST NOT refresh touch_obs (stays 0.0!)
        # - t=4.0: CB heartbeat -> MUST NOT refresh l2_obs (stays 3.0) or touch_obs (stays 0.0)!
        # - t=5.0: OKX UNCHANGED valid bbo-tbt snapshot -> MUST refresh okx_bbo obs=5.0!
        # - t=10.0: recorder_stop (no messages after t=5.0 -> quotes expire automatically!)
        #
        # Manually calculated exact time-weighted coverage at H = 1s (1000ms) over 10.0s window:
        # - cb_l2_any:   [0, 1] (from t=0 obs) + [3, 4] (from t=3 distant obs) = 2.0s -> 20.0%
        # - cb_l2_touch: [0, 1] (from t=0 snapshot; distant at t=3 & hb at t=4 do NOT refresh!) = 1.0s -> 10.0%
        # - okx_bbo:     [0, 1] (from t=0 obs) + [5, 6] (from t=5 unchanged obs) = 2.0s -> 20.0%
        # - simul_bbo_indep_any: [0, 1] (both fresh) = 1.0s -> 10.0% (at t=3 okx is 3s old; at t=5 cb is 2s old!)
        # At H = 5s:
        # - cb_l2_any:   [0, 3] (3s) + [3, 8] (5s) = 8.0s -> 80.0%
        # - cb_l2_touch: [0, 5] = 5.0s -> 50.0%
        # - okx_bbo:     [0, 5] (5s) + [5, 10] (5s) = 10.0s -> 100.0%
        # - simul_bbo_indep_any: [0, 3] (3s) + [3, 5] (2s, min_obs=0 -> exp=5) + [5, 8] (3s, min_obs=3 -> exp=8) = 8.0s -> 80.0%
        # - simul_bbo_indep_touch: [0, 5] (5s, min_obs=0 -> exp=5) = 5.0s -> 50.0%
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 1, "conn_open"),
            _ev(3, 0.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [
                ("bid", "0.9989", "100"), ("bid", "0.9988", "100"), ("bid", "0.9987", "100"),
                ("bid", "0.9986", "100"), ("bid", "0.9985", "100"), ("offer", "0.9990", "100"),
            ])),
            _ev(4, 0.0, "okx_us", 1, "conn_open"),
            _ev(5, 0.0, "okx_us", 1, "ws_in", "bbo-tbt", raw=_okx_book_raw("bbo-tbt", 10, [["1.0010", "100"]], [["1.0011", "100"]])),
            # Distant-level CB update at t=3.0 (below best bid 0.9989!)
            _ev(6, 3.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(1, "update", [("bid", "0.9980", "500")])),
            # Heartbeat at t=4.0 (liveness only — must NOT refresh quotes!)
            _ev(7, 4.0, "coinbase", 1, "ws_in", "heartbeats", raw=json.dumps({"channel": "heartbeats", "sequence_num": 2})),
            # Unchanged valid OKX snapshot at t=5.0 (same price/qty, seqId repeat -> MUST refresh observation age!)
            _ev(8, 5.0, "okx_us", 1, "ws_in", "bbo-tbt", raw=_okx_book_raw("bbo-tbt", 10, [["1.0010", "100"]], [["1.0011", "100"]])),
            # UTC backward step at t=10.0 (-500ms UTC shift) must NOT distort monotonic time-weighted freshness!
            _ev(9, 10.0, "recorder", 0, "recorder_stop", utc_shift_ns=-500_000_000),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        rep = wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        tw = rep["freshness_and_validity"]["time_weighted_freshness_pct"]

        self.assertAlmostEqual(tw["cb_l2_any"]["1s"], 20.0, places=3)
        self.assertAlmostEqual(tw["cb_l2_touch"]["1s"], 10.0, places=3)
        self.assertAlmostEqual(tw["okx_bbo"]["1s"], 20.0, places=3)
        self.assertAlmostEqual(tw["simul_bbo_indep_any"]["1s"], 10.0, places=3)

        self.assertAlmostEqual(tw["cb_l2_any"]["5s"], 80.0, places=3)
        self.assertAlmostEqual(tw["cb_l2_touch"]["5s"], 50.0, places=3)
        self.assertAlmostEqual(tw["okx_bbo"]["5s"], 100.0, places=3)
        self.assertAlmostEqual(tw["simul_bbo_indep_any"]["5s"], 80.0, places=3)
        self.assertAlmostEqual(tw["simul_bbo_indep_touch"]["5s"], 50.0, places=3)

        # Verify change_kind classification
        self.assertEqual(rep["reconstruction_stats"]["coinbase_l2"]["change_kind_counts"].get("distant_level_change"), 1)
        self.assertEqual(rep["reconstruction_stats"]["okx_bbo_tbt"]["change_kind_counts"].get("unchanged_valid_obs"), 1)

    # 8, 9, 10. Temporary crossed-book recovery via valid incremental update (no snapshot needed) vs
    #           malformed update (requires fresh snapshot) & recorder-invalidity != independent validity!
    def test_08_to_10_crossed_recovery_malformed_invalidation_and_indep_vs_recorder_validity(self):
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 1, "conn_open"),
            _ev(3, 0.0, "coinbase", 1, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(4, 0.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9989", "100"), ("offer", "0.9990", "100")])),
            _ev(5, 0.0, "coinbase", 1, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            # t=2.0: Valid incremental update temporarily crosses book (bid=0.9990 == ask=0.9990) -> indep_valid=False, reconstruction_integrity=True!
            _ev(6, 2.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(1, "update", [("bid", "0.9990", "50")])),
            # t=4.0: Valid incremental update deletes crossed bid -> recovers indep_valid=True WITHOUT new snapshot!
            _ev(7, 4.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(2, "update", [("bid", "0.9990", "0")])),
            # t=6.0: Recorder emits state_invalid WITHOUT conn_close -> recorder_valid=False, indep_valid STILL True!
            _ev(8, 6.0, "coinbase", 1, "state_invalid", data={"reason": "synthetic_recorder_only"}),
            # t=8.0: Malformed update (valid bid delete + invalid negative ask qty) -> atomic reject, indep_valid=False, requires snapshot!
            _ev(9, 8.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(3, "update", [("bid", "0.9989", "0"), ("offer", "0.9990", "-5")])),
            # t=9.0: Subsequent incremental update MUST be rejected (update_before_snapshot) until fresh snapshot!
            _ev(10, 9.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(4, "update", [("bid", "0.9989", "100")])),
            _ev(11, 10.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        rep = wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        cb_st = rep["reconstruction_stats"]["coinbase_l2"]
        self.assertEqual(cb_st["crossed_events"], 1)
        self.assertEqual(cb_st["recovered_from_crossed_without_snapshot"], 1)
        self.assertEqual(cb_st["malformed_events"], 1)
        # indep_valid was True during [0,2] + [4,8] = 6.0s (60%), while recorder_valid was True [0,6] = 6.0s -> disagreement on [2,4] + [6,8] = 4.0s!
        fv = rep["freshness_and_validity"]
        self.assertAlmostEqual(fv["per_channel_structural_valid_pct"]["cb_l2_any"], 60.0, places=3)
        self.assertAlmostEqual(fv["indep_vs_recorder_disagreement_s"]["coinbase"], 4.0, places=3)
        # REC-001 incident captured for crossed event!
        self.assertGreaterEqual(rep["rec001_summary"]["incident_count"], 1)

    # 11. Independent OKX bbo-tbt vs books5 freshness, invalidation, and cross-generation isolation
    def test_11_independent_okx_channels_and_cross_gen_isolation(self):
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "okx_us", 1, "conn_open"),
            _ev(3, 0.0, "okx_us", 1, "ws_in", "bbo-tbt", raw=_okx_book_raw("bbo-tbt", 10, [["1.0010", "100"]], [["1.0011", "100"]])),
            _ev(4, 0.002, "okx_us", 1, "ws_in", "books5", raw=_okx_book_raw("books5", 10, [["1.0010", "100"]], [["1.0011", "100"]])),
            # t=3.0: bbo-tbt refreshes (MUST NOT refresh books5!)
            _ev(5, 3.0, "okx_us", 1, "ws_in", "bbo-tbt", raw=_okx_book_raw("bbo-tbt", 12, [["1.0010", "150"]], [["1.0011", "100"]])),
            # t=5.0: books5 suffers seqId regression (10 -> 5) -> invalidates books5 ONLY, NOT bbo-tbt!
            _ev(6, 5.0, "okx_us", 1, "ws_in", "books5", raw=_okx_book_raw("books5", 5, [["1.0010", "100"]], [["1.0011", "100"]])),
            # t=7.0: New conn_gen=2 -> clears ALL gen 1 state!
            _ev(7, 7.0, "okx_us", 2, "conn_open"),
            _ev(8, 10.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        rep = wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        fv = rep["freshness_and_validity"]
        # bbo-tbt valid [0, 7] = 70%; books5 valid [0.002, 5] = 49.98% (NOT extended by bbo-tbt at t=3, NOT carried to gen 2!)
        self.assertAlmostEqual(fv["per_channel_structural_valid_pct"]["okx_bbo"], 70.0, places=2)
        self.assertAlmostEqual(fv["per_channel_structural_valid_pct"]["okx_books5"], 49.98, places=2)
        # Contemporaneous comparison at t=0.002 (2ms <= 5ms) + asynchronous comparison at t=3.0 (2998ms > 5ms)
        cmp_rep = rep["okx_bbo_vs_books5_consistency"]
        self.assertEqual(cmp_rep["contemporaneous_count"], 1)
        self.assertEqual(cmp_rep["asynchronous_count"], 1)
        self.assertEqual(cmp_rep["contemporaneous_bid_px_agree_pct"], 100.0)

    # 12. Finite-precision reciprocal arithmetic error bounds & manually calculated examples
    def test_12_reciprocal_arithmetic_examples_and_error_bounds(self):
        # Worked example 1: OKX bid 1.00102 qty 20000 -> norm ask = 1/1.00102, norm qty = 20020.40
        p_bid = Decimal("1.00102")
        q_bid = Decimal("20000")
        ask_norm = wr.normalize_okx_price(p_bid)
        ask_qty_usdt = wr.normalize_okx_qty_usdt(q_bid, p_bid)
        self.assertEqual(ask_qty_usdt, Decimal("20020.40000"))
        self.assertTrue(str(ask_norm).startswith("0.998981039339873329204211704"))
        # Must NOT be rounded to Coinbase 0.0001 tick
        self.assertNotEqual(ask_norm, Decimal("0.9990"))
        # Relative error within documented bound (<= 5e-28)
        rel_err = abs(wr.RECIPROCAL_CTX.multiply(ask_norm, p_bid) - Decimal("1"))
        self.assertLessEqual(rel_err, Decimal("1e-26"))

        # Worked example 2: OKX ask 1.00103 qty 10000 -> norm bid < norm ask
        p_ask = Decimal("1.00103")
        bid_norm = wr.normalize_okx_price(p_ask)
        bid_qty_usdt = wr.normalize_okx_qty_usdt(Decimal("10000"), p_ask)
        self.assertEqual(bid_qty_usdt, Decimal("10010.30000"))
        self.assertLess(bid_norm, ask_norm)

    # 13. Exact Stage 2A manifest SHA-256 mismatch detection
    def test_13_manifest_sha256_mismatch_fails_physical_input_integrity(self):
        recs = [_ev(1, 0.0, "recorder", 0, "recorder_start"), _ev(2, 1.0, "recorder", 0, "recorder_stop")]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        _write_gz(p, recs)
        bad_manifest = _manifest([(1, "2026-12-01", "0" * 64)])
        rep = wr.run_reconstruction(self.in_dir, bad_manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["physical_input_integrity"], "FAIL")
        self.assertEqual(rep["verdicts"]["overall_stage2b_readiness"], "FAIL")
        self.assertEqual(len(rep["physical_input"]["hash_mismatches"]), 1)

    # 14 & 15. Event-store metadata, reconstruction parity, and clean RECONSTRUCT_COMPLETE.json inventory
    def test_14_and_15_event_store_metadata_parity_and_complete_inventory(self):
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 1, "conn_open"),
            _ev(3, 0.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [
                ("bid", "0.9989", "100"), ("bid", "0.9988", "100"), ("bid", "0.9987", "100"),
                ("bid", "0.9986", "100"), ("bid", "0.9985", "100"), ("offer", "0.9990", "100"),
            ])),
            _ev(4, 1.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        parity = {"total_records": 4, "coinbase_unique_live_trades": 0, "okx_unique_live_trades": 0}
        rep = wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)], parity=parity), self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["overall_stage2b_readiness"], "PASS_WITH_DOCUMENTED_LIMITATIONS")

        # Verify SQLite metadata table
        conn = sqlite3.connect(os.path.join(self.out_dir, "reconstructed_market.sqlite"))
        meta = dict(conn.execute("SELECT key, value FROM metadata").fetchall())
        conn.close()
        self.assertEqual(meta["schema_version"], wr.SCHEMA_VERSION)
        self.assertEqual(meta["decimal_prec"], "28")
        self.assertEqual(meta["session_id"], SESS)

        # Verify RECONSTRUCT_COMPLETE.json excludes transient markers and matches actual directory
        with open(os.path.join(self.out_dir, "RECONSTRUCT_COMPLETE.json"), "rt", encoding="utf-8") as f:
            comp = json.load(f)
        self.assertIn("RECONSTRUCT_COMPLETE.json", comp["outputs"])
        self.assertNotIn("RECONSTRUCT_IN_PROGRESS.json", comp["outputs"])
        self.assertEqual(comp["outputs"], sorted(os.listdir(self.out_dir)))

    # 16. Interrupted output directory protection (byte-for-byte preservation)
    def test_16_interrupted_output_dir_refused_and_preserved_byte_for_byte(self):
        recs = [_ev(1, 0.0, "recorder", 0, "recorder_start"), _ev(2, 1.0, "recorder", 0, "recorder_stop")]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        os.makedirs(self.out_dir, exist_ok=True)
        files = {
            os.path.join(self.out_dir, "RECONSTRUCT_IN_PROGRESS.json"): b'{"status":"in_progress"}\n',
            os.path.join(self.out_dir, "reconstructed_market.sqlite"): b"SQLite format 3\x00partial",
            os.path.join(self.out_dir, "reconstructed_market.sqlite-wal"): b"wal-bytes",
        }
        hashes = {}
        for fp, data in files.items():
            with open(fp, "wb") as f:
                f.write(data)
            hashes[fp] = _sha256(fp)

        with self.assertRaises(FileExistsError):
            wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        for fp, h in hashes.items():
            self.assertEqual(_sha256(fp), h)

    # --- Checkpoint 009 Targeted Regression Tests ---

    def test_17_rec001_gate_fails_on_missing_or_incomplete_target_and_passes_on_classified_recovery(self):
        """REC-001 gate MUST fail when a required target is missing or truncated/unrecovered, and pass when classified + recovered."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 3, "conn_open"),
            _ev(3, 0.0, "coinbase", 3, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(4, 0.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9989", "100"), ("offer", "0.9990", "100")])),
            _ev(5, 0.0, "coinbase", 3, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            # t=2.0: crossed L2 triggers REC-001 on gen 3, then recovers via incremental update at t=3.0!
            _ev(6, 2.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(1, "update", [("bid", "0.9990", "50")])),
            _ev(7, 3.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(2, "update", [("bid", "0.9990", "0")])),
            _ev(8, 5.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)

        # Case A: Manifest expects gen 3 AND missing gen 5 -> MUST FAIL!
        m_missing = _manifest([(1, "2026-12-01", sha)])
        m_missing["expected_rec001_targets"] = [
            {"conn_gen": 3, "approx_utc": "2026-12-01T15:00:02Z", "window_s": 5.0},
            {"conn_gen": 5, "approx_utc": "2026-12-01T15:05:00Z", "window_s": 5.0},
        ]
        rep_fail = wr.run_reconstruction(self.in_dir, m_missing, os.path.join(self.tmp.name, "out_miss"), quiet=True)
        self.assertEqual(rep_fail["verdicts"]["independent_validity_and_rec001"], "FAIL")
        self.assertEqual(rep_fail["verdicts"]["overall_stage2b_readiness"], "FAIL")
        self.assertTrue(any("missing_expected_rec001_target:gen=5" in e for e in rep_fail["rec001_summary"]["gate_errors"]))

        # Case B: Manifest expects only gen 3 -> classified as confirmed_structural_invalidity & recovered -> PASS!
        m_ok = _manifest([(1, "2026-12-01", sha)])
        m_ok["expected_rec001_targets"] = [
            {"conn_gen": 3, "approx_utc": "2026-12-01T15:00:02Z", "window_s": 5.0},
        ]
        rep_ok = wr.run_reconstruction(self.in_dir, m_ok, os.path.join(self.tmp.name, "out_ok"), quiet=True)
        self.assertEqual(rep_ok["verdicts"]["independent_validity_and_rec001"], "PASS")
        inc = rep_ok["rec001_summary"]["incidents"][0]
        self.assertEqual(inc["classification"], "confirmed_structural_invalidity")
        self.assertTrue(inc["recovered"])
        self.assertEqual(inc["recovery_mechanism"], "incremental_l2_update_same_gen")

        # Case C: Direct check that truncated unrecovered buffer classifies as unresolved_or_insufficient_evidence and fails gate
        ok_trunc, errs_trunc = wr.classify_and_evaluate_rec001(
            [{"trigger_kind": "cb_l2_crossed_or_empty", "conn_gen": 3, "trigger_seq": 6, "trigger_utc": "2026-12-01T15:00:02Z",
              "pre_events": [{}], "post_buffer_truncated": True, "recovered": False, "extra": {"crossed": True}}],
            [{"conn_gen": 3, "approx_utc": "2026-12-01T15:00:02Z", "window_s": 5.0}],
        )
        self.assertFalse(ok_trunc)
        self.assertTrue(any("unresolved_rec001_incident" in e for e in errs_trunc))

    def test_18_event_store_integrity_gate_detects_omitted_book_event(self):
        """Persisted event-store gate MUST fail if a required book event row is omitted from book_events."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 1, "conn_open"),
            _ev(3, 0.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9989", "100"), ("offer", "0.9990", "100")])),
            _ev(4, 1.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)

        # Deliberately omit book_obs row from persisted SQLite while writer still runs
        orig_add_be = wr.EventStoreWriter.add_book_event
        def drop_book_obs(self, row):
            if row[8] == "book_obs":
                return  # BUG: silently omit required book observation!
            return orig_add_be(self, row)
        wr.EventStoreWriter.add_book_event = drop_book_obs
        try:
            rep = wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        finally:
            wr.EventStoreWriter.add_book_event = orig_add_be

        self.assertEqual(rep["verdicts"]["event_store_integrity"], "FAIL")
        self.assertEqual(rep["verdicts"]["overall_stage2b_readiness"], "FAIL")
        self.assertTrue(any("book_obs_count_mismatch" in e for e in rep["event_store"]["verification"]["errors"]))

    def test_19_unknown_coverage_accounting_and_exact_partition_invariant(self):
        """Mid-stream ws_in without conn_open MUST accumulate unknown_s > 0 and preserve exact 3-way partition invariant."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            # t=0.0..4.0: Coinbase receives mid-stream ws_in WITHOUT conn_open -> state_ambiguous=True for 4.0s!
            _ev(2, 0.0, "coinbase", 1, "ws_in", "heartbeats", raw=json.dumps({"channel": "heartbeats", "sequence_num": 0})),
            # t=4.0: explicit conn_open + snapshot clears ambiguity -> valid [4.0, 10.0] = 6.0s!
            _ev(3, 4.0, "coinbase", 2, "conn_open"),
            _ev(4, 4.0, "coinbase", 2, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9989", "100"), ("offer", "0.9990", "100")])),
            _ev(5, 10.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        rep = wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        fv = rep["freshness_and_validity"]
        self.assertTrue(fv["partition_invariant_ok"])
        self.assertAlmostEqual(fv["unknown_s"]["coinbase"], 4.0, places=3)
        self.assertAlmostEqual(fv["per_channel_structural_valid_pct"]["cb_l2_any"], 60.0, places=3)

    def test_20_post_stop_bookkeeping_excluded_from_coverage_but_counted_in_parity(self):
        """Post-stop compress_done (+5s after recorder_stop) MUST NOT extend coverage or validity intervals, while counted in total_records."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 1, "conn_open"),
            _ev(3, 0.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9989", "100"), ("offer", "0.9990", "100")])),
            _ev(4, 10.0, "recorder", 0, "recorder_stop"),
            # Post-stop bookkeeping event 5 seconds later!
            _ev(5, 15.0, "recorder", 0, "compress_done", data={"file": "part001.jsonl.gz"}),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        parity = {"total_records": 5, "coinbase_unique_live_trades": 0, "okx_unique_live_trades": 0}
        rep = wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)], parity=parity), self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["overall_stage2b_readiness"], "PASS_WITH_DOCUMENTED_LIMITATIONS")
        self.assertEqual(rep["physical_input"]["total_records"], 5)
        self.assertEqual(rep["window"]["boundary_basis"], "recorder_start_to_recorder_stop")
        self.assertAlmostEqual(rep["window"]["elapsed_mono_s"], 10.0, places=3)
        self.assertAlmostEqual(rep["freshness_and_validity"]["total_window_s"], 10.0, places=3)
        self.assertEqual(rep["window"]["post_stop_records_excluded_from_coverage"], 1)

        # Verify persisted validity_intervals closed at exact t=10.0s (NOT 15.0s!)
        conn = sqlite3.connect(os.path.join(self.out_dir, "reconstructed_market.sqlite"))
        max_end = conn.execute("SELECT MAX(end_mono_ns) FROM validity_intervals").fetchone()[0]
        conn.close()
        self.assertEqual(max_end, BASE_MONO + int(10.0 * 1e9))

    def test_21_daily_freshness_and_validity_csv_contains_actual_coverage_metrics(self):
        """freshness_and_validity_daily.csv MUST include actual per-day coverage and freshness metrics, not just event counts."""
        import csv
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 1, "conn_open"),
            _ev(3, 0.0, "coinbase", 1, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9989", "100"), ("offer", "0.9990", "100")])),
            _ev(4, 0.0, "okx_us", 1, "conn_open"),
            _ev(5, 0.0, "okx_us", 1, "ws_in", "bbo-tbt", raw=_okx_book_raw("bbo-tbt", 1, [["1.0010", "100"]], [["1.0011", "100"]])),
            _ev(6, 10.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        with open(os.path.join(self.out_dir, "freshness_and_validity_daily.csv"), "rt", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 1)
        r = rows[0]
        for col in ("covered_s", "cb_indep_valid_pct", "okx_bbo_valid_pct", "simul_bbo_indep_pct", "simul_bbo_1s_pct", "simul_bbo_5s_pct", "cb_unknown_s"):
            self.assertIn(col, r)
        self.assertAlmostEqual(float(r["cb_indep_valid_pct"]), 100.0, places=2)
        self.assertAlmostEqual(float(r["simul_bbo_1s_pct"]), 10.0, places=2)
        self.assertAlmostEqual(float(r["simul_bbo_5s_pct"]), 50.0, places=2)

    # --- Checkpoint 011 Targeted REC2B-006 Regression Tests ---

    def test_22_rec2b006_snapshot_before_final_sub_ack_and_no_dup_state_invalid(self):
        """Reproduces exact stage2b_run1 sequence: snapshot & snapshot_recovered arrive BEFORE final sub_ack.

        Verifies:
        - structural_recovery_seq == snapshot seq (NOT backdated full recovery!)
        - recorder_init_recovery_seq == conservative_recovery_seq == final sub_ack seq
        - duplicate sub_ack / repeated snapshot_recovered do NOT overwrite first causal recovery timestamps
        - distinct paired state_invalid seqs appear ONCE each in post_events (no duplicate seq)
        - event_store row counts and coverage metrics remain unaffected
        """
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 3, "conn_open"),
            _ev(3, 0.0, "coinbase", 3, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(4, 0.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9990", "100"), ("offer", "0.9991", "100")])),
            _ev(5, 0.0, "coinbase", 3, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            # t=2.0: full-book zero-qty wipe (empty_sided) -> paired state_invalid + conn_close(init_timeout)
            _ev(6, 2.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(1, "update", [("bid", "0.9990", "0"), ("offer", "0.9991", "0")])),
            _ev(7, 2.003, "coinbase", 3, "state_invalid", data={"reason": "init_timeout", "detail": "missing_subs=[] usable_book=False"}),
            _ev(8, 2.005, "coinbase", 3, "state_invalid", data={"reason": "init_timeout"}),
            _ev(9, 2.006, "coinbase", 3, "conn_close", data={"reason": "init_timeout", "backoff_s": 2.0}),
            # Reconnect on gen=4: snapshot & snapshot_recovered arrive BEFORE final sub_ack!
            _ev(10, 4.5, "coinbase", 4, "conn_connecting"),
            _ev(11, 4.6, "coinbase", 4, "conn_open"),
            _ev(12, 4.61, "coinbase", 4, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats"]}),
            _ev(13, 4.62, "coinbase", 4, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9990", "100"), ("offer", "0.9991", "100")])),
            _ev(14, 4.621, "coinbase", 4, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            # Final sub_ack arrives at seq=15 (1.5 ms AFTER snapshot_recovered) -> completes conservative recovery!
            _ev(15, 4.6225, "coinbase", 4, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            # Duplicate sub_ack and repeated snapshot_recovered MUST NOT overwrite seq=15!
            _ev(16, 5.0, "coinbase", 4, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(17, 5.1, "coinbase", 4, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            _ev(18, 10.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        m = _manifest([(1, "2026-12-01", sha)])
        m["expected_rec001_targets"] = [{"conn_gen": 3, "approx_utc": "2026-12-01T15:00:02Z", "window_s": 5.0}]
        rep = wr.run_reconstruction(self.in_dir, m, self.out_dir, quiet=True)

        self.assertEqual(rep["verdicts"]["independent_validity_and_rec001"], "PASS")
        self.assertEqual(rep["verdicts"]["overall_stage2b_readiness"], "PASS_WITH_DOCUMENTED_LIMITATIONS")
        inc = rep["rec001_summary"]["incidents"][0]
        self.assertEqual(inc["classification"], "confirmed_structural_invalidity")
        self.assertTrue(inc["recovered"])
        self.assertFalse(inc["post_buffer_truncated"])
        # Distinct structural (seq=13) vs full conservative recovery (seq=15 on sub_ack; NOT backdated & NOT overwritten by seq=16/17)
        self.assertEqual(inc["structural_recovery_seq"], 13)
        self.assertEqual(inc["recorder_init_recovery_seq"], 15)
        self.assertEqual(inc["conservative_recovery_seq"], 15)
        self.assertEqual(inc["recovery_event_type"], "sub_ack")
        self.assertEqual(inc["recovery_mechanism"], "reconnect_and_fresh_snapshot")

        # Verify distinct state_invalid seqs 7 and 8 each appear ONCE in post_events (no duplicate seq)
        with open(os.path.join(self.out_dir, "rec001_investigation.json"), "rt", encoding="utf-8") as f:
            inv = json.load(f)
        post_seqs = [e["seq"] for e in inv["incidents"][0]["post_events"]]
        self.assertEqual(post_seqs.count(7), 1)
        self.assertEqual(post_seqs.count(8), 1)

    def test_23_rec2b006_sub_ack_before_snapshot_recovers_on_snapshot_recovered(self):
        """When all required sub_acks arrive BEFORE snapshot, structural recovers on l2_data and full recovers on snapshot_recovered."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 3, "conn_open"),
            _ev(3, 0.0, "coinbase", 3, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(4, 0.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9990", "100"), ("offer", "0.9991", "100")])),
            _ev(5, 0.0, "coinbase", 3, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            _ev(6, 2.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(1, "update", [("bid", "0.9990", "0"), ("offer", "0.9991", "0")])),
            _ev(7, 2.005, "coinbase", 3, "conn_close", data={"reason": "init_timeout"}),
            _ev(8, 4.5, "coinbase", 4, "conn_open"),
            _ev(9, 4.51, "coinbase", 4, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(10, 4.52, "coinbase", 4, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9990", "100"), ("offer", "0.9991", "100")])),
            _ev(11, 4.521, "coinbase", 4, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            _ev(12, 6.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        m = _manifest([(1, "2026-12-01", sha)])
        m["expected_rec001_targets"] = [{"conn_gen": 3, "approx_utc": "2026-12-01T15:00:02Z", "window_s": 5.0}]
        rep = wr.run_reconstruction(self.in_dir, m, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["independent_validity_and_rec001"], "PASS")
        inc = rep["rec001_summary"]["incidents"][0]
        self.assertEqual(inc["structural_recovery_seq"], 10)
        self.assertEqual(inc["conservative_recovery_seq"], 11)
        self.assertEqual(inc["recovery_event_type"], "snapshot_recovered")

    def test_24_rec2b006_snapshot_without_sub_ack_stays_unrecovered(self):
        """Snapshot arrival WITHOUT completion of required sub_acks records structural recovery only; gate MUST FAIL."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 3, "conn_open"),
            _ev(3, 0.0, "coinbase", 3, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(4, 0.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9990", "100"), ("offer", "0.9991", "100")])),
            _ev(5, 0.0, "coinbase", 3, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            _ev(6, 2.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(1, "update", [("bid", "0.9990", "0"), ("offer", "0.9991", "0")])),
            _ev(7, 2.005, "coinbase", 3, "conn_close", data={"reason": "init_timeout"}),
            _ev(8, 4.5, "coinbase", 4, "conn_open"),
            # Missing market_trades sub_ack!
            _ev(9, 4.51, "coinbase", 4, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats"]}),
            _ev(10, 4.52, "coinbase", 4, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9990", "100"), ("offer", "0.9991", "100")])),
            _ev(11, 4.521, "coinbase", 4, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            _ev(12, 6.0, "recorder", 0, "recorder_stop"),
        ]
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        m = _manifest([(1, "2026-12-01", sha)])
        m["expected_rec001_targets"] = [{"conn_gen": 3, "approx_utc": "2026-12-01T15:00:02Z", "window_s": 5.0}]
        rep = wr.run_reconstruction(self.in_dir, m, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["independent_validity_and_rec001"], "FAIL")
        inc = rep["rec001_summary"]["incidents"][0]
        self.assertEqual(inc["structural_recovery_seq"], 10)
        self.assertIsNone(inc["recorder_init_recovery_seq"])
        self.assertIsNone(inc["conservative_recovery_seq"])
        self.assertFalse(inc["recovered"])

    def test_25_rec2b006_wrong_conn_gen_rejected_and_genuine_buffer_truncation_fails(self):
        """Recovery from wrong conn_gen (< trigger_gen or <= trigger_gen after disconnect) MUST be rejected; buffer limit MUST fail."""
        inc = {
            "conn_gen": 5, "trigger_seq": 100, "disconnected_after_trigger": True,
            "recovered": False, "structural_recovery_seq": None, "recorder_init_recovery_seq": None,
            "conservative_recovery_seq": None,
        }
        # Earlier gen 4 and same gen 5 after disconnect MUST be rejected!
        wr.update_rec001_recovery(inc, gen=4, seq=110, t_utc_ns=BASE_UTC, cb_indep_valid=True, cb_rec_valid=True, event_type="sub_ack")
        self.assertFalse(inc["recovered"])
        wr.update_rec001_recovery(inc, gen=5, seq=111, t_utc_ns=BASE_UTC, cb_indep_valid=True, cb_rec_valid=True, event_type="sub_ack")
        self.assertFalse(inc["recovered"])
        # Newer gen 6 succeeds!
        wr.update_rec001_recovery(inc, gen=6, seq=112, t_utc_ns=BASE_UTC, cb_indep_valid=True, cb_rec_valid=True, event_type="sub_ack")
        self.assertTrue(inc["recovered"])
        self.assertEqual(inc["conservative_recovery_conn_gen"], 6)

        # Genuine buffer truncation (> REC001_MAX_POST_EVENTS without recovery) MUST set post_buffer_truncated=True and fail gate
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 3, "conn_open"),
            _ev(3, 0.0, "coinbase", 3, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(4, 0.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(0, "snapshot", [("bid", "0.9990", "100"), ("offer", "0.9991", "100")])),
            _ev(5, 0.0, "coinbase", 3, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            _ev(6, 1.0, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(1, "update", [("bid", "0.9990", "0"), ("offer", "0.9991", "0")])),
        ]
        # Append 205 empty-sided updates so post buffer truncates without ever recovering!
        seq = 7
        for i in range(205):
            recs.append(_ev(seq, 1.0 + (i + 1) * 0.01, "coinbase", 3, "ws_in", "l2_data", raw=_cb_l2_raw(2 + i, "update", [("bid", "0.9990", "0")])))
            seq += 1
        recs.append(_ev(seq, 5.0, "recorder", 0, "recorder_stop"))
        p = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        sha = _write_gz(p, recs)
        rep = wr.run_reconstruction(self.in_dir, _manifest([(1, "2026-12-01", sha)]), self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["independent_validity_and_rec001"], "FAIL")
        self.assertTrue(rep["rec001_summary"]["incidents"][0]["post_buffer_truncated"])
        self.assertFalse(rep["rec001_summary"]["incidents"][0]["recovered"])


if __name__ == "__main__":
    unittest.main()
