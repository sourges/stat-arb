"""Offline unit and regression tests for ws_record.py (no network access)."""

from __future__ import annotations

import gzip
import json
import os
import selectors
import shutil
import tempfile
import threading
import time
import unittest
from decimal import Decimal

import ws_record as wr


class FakeClock:
    def __init__(self, utc_ns: int, mono_ns: int = 1_000_000_000):
        self.utc_ns = utc_ns
        self.mono_ns = mono_ns

    def utc(self) -> int:
        return self.utc_ns

    def mono(self) -> int:
        return self.mono_ns

    def advance(self, delta_ns: int) -> None:
        self.utc_ns += delta_ns
        self.mono_ns += delta_ns


def _read_jsonl(path: str) -> list[dict]:
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8") as f:
        return [json.loads(line) for line in f]


class TestWsRecordOffline(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        # 2026-11-30 23:59:50 UTC
        self.base_utc_ns = 1796083190_000_000_000
        self.clock = FakeClock(self.base_utc_ns)
        self.writer = wr.DailyEventWriter(
            self.tmp.name,
            prefix="test_ws",
            utc_clock=self.clock.utc,
            mono_clock=self.clock.mono,
            compress_rotated=True,
            session_id="sess_unit_1",
        )

    def tearDown(self):
        self.writer.close()

    def test_coinbase_subscription_snapshot_update_and_zero_qty_delete(self):
        feed = wr.FeedState("coinbase", self.writer)
        feed.on_connect(1)

        sub_ack = json.dumps({
            "channel": "subscriptions",
            "timestamp": "2026-11-30T04:07:07.38947571Z",
            "sequence_num": 0,
            "events": [{"subscriptions": {"heartbeats": ["heartbeats"], "l2_data": ["USDT-USDC"], "market_trades": ["USDT-USDC"]}}],
        })
        self.assertFalse(feed.process_raw_text(sub_ack))
        self.assertEqual(feed.sub_acks, 1)
        self.assertFalse(feed.state_valid)

        # Snapshot with exact trailing-zero decimal strings
        snap_raw = json.dumps({
            "channel": "l2_data",
            "timestamp": "2026-11-30T04:07:07.407542258Z",
            "sequence_num": 1,
            "events": [{
                "type": "snapshot",
                "product_id": "USDT-USDC",
                "updates": [
                    {"side": "bid", "price_level": "0.99890", "new_quantity": "29753.520"},
                    {"side": "bid", "price_level": "0.99880", "new_quantity": "1000.00"},
                    {"side": "offer", "price_level": "0.99900", "new_quantity": "231903.00"},
                ],
            }],
        })
        self.assertFalse(feed.process_raw_text(snap_raw))
        self.assertTrue(feed.state_valid)
        self.assertTrue(feed.is_initialized())
        self.assertEqual(feed.snapshot_recoveries, 1)
        self.assertEqual(feed.book.bids.best(), (Decimal("0.99890"), Decimal("29753.520")))
        self.assertEqual(feed.book.asks.best(), (Decimal("0.99900"), Decimal("231903.00")))

        # Incremental update + zero-quantity deletion of best bid
        upd_raw = json.dumps({
            "channel": "l2_data",
            "timestamp": "2026-11-30T04:07:11.651290144Z",
            "sequence_num": 2,
            "events": [{
                "type": "update",
                "product_id": "USDT-USDC",
                "updates": [
                    {"side": "bid", "price_level": "0.99890", "new_quantity": "0"},
                    {"side": "offer", "price_level": "0.99900", "new_quantity": "200000.50"},
                ],
            }],
        })
        self.assertFalse(feed.process_raw_text(upd_raw))
        self.assertEqual(feed.book.bids.best(), (Decimal("0.99880"), Decimal("1000.00")))
        self.assertEqual(feed.book.asks.best(), (Decimal("0.99900"), Decimal("200000.50")))

        # Verify raw decimal strings preserved verbatim
        self.writer.close()
        recs = _read_jsonl(self.writer.closed_files[0])
        ws_in_raws = [r["raw"] for r in recs if r["type"] == "ws_in"]
        self.assertIn(snap_raw, ws_in_raws)
        self.assertIn('"0.99890"', ws_in_raws[1])
        self.assertIn('"29753.520"', ws_in_raws[1])

    def test_coinbase_sequence_gap_triggers_reset_and_invalidates_state(self):
        feed = wr.FeedState("coinbase", self.writer)
        feed.on_connect(1)
        snap = json.dumps({
            "channel": "l2_data", "sequence_num": 0,
            "events": [{"type": "snapshot", "product_id": "USDT-USDC",
                        "updates": [
                            {"side": "bid", "price_level": "0.9989", "new_quantity": "100"},
                            {"side": "offer", "price_level": "0.9990", "new_quantity": "100"},
                        ]}],
        })
        self.assertFalse(feed.process_raw_text(snap))
        self.assertTrue(feed.state_valid)

        # Jump from sequence_num 0 -> 3 (missed 1, 2)
        gap_msg = json.dumps({
            "channel": "l2_data", "sequence_num": 3,
            "events": [{"type": "update", "product_id": "USDT-USDC",
                        "updates": [{"side": "bid", "price_level": "0.9989", "new_quantity": "50"}]}],
        })
        self.assertTrue(feed.process_raw_text(gap_msg))
        self.assertEqual(feed.seq_gaps, 1)
        self.assertFalse(feed.state_valid)
        self.assertEqual(len(feed.book.bids), 0)

        self.writer.close()
        types = [r["type"] for r in _read_jsonl(self.writer.closed_files[0])]
        self.assertIn("seq_gap", types)
        self.assertIn("state_invalid", types)

    def test_p0b_malformed_coinbase_update_atomic_invalidates_and_reconnects(self):
        feed = wr.FeedState("coinbase", self.writer)
        feed.on_connect(1)
        snap = json.dumps({
            "channel": "l2_data", "sequence_num": 0,
            "events": [{"type": "snapshot", "product_id": "USDT-USDC",
                        "updates": [
                            {"side": "bid", "price_level": "0.9989", "new_quantity": "100"},
                            {"side": "offer", "price_level": "0.9990", "new_quantity": "200"},
                        ]}],
        })
        self.assertFalse(feed.process_raw_text(snap))
        self.assertTrue(feed.state_valid)

        # Valid bid deletion followed by invalid negative ask qty -> must invalidate & trigger reconnect!
        bad_upd = json.dumps({
            "channel": "l2_data", "sequence_num": 1,
            "events": [{"type": "update", "product_id": "USDT-USDC",
                        "updates": [
                            {"side": "bid", "price_level": "0.9989", "new_quantity": "0"},
                            {"side": "offer", "price_level": "0.9990", "new_quantity": "-5"},
                        ]}],
        })
        self.assertTrue(feed.process_raw_text(bad_upd))
        self.assertFalse(feed.state_valid)
        self.assertFalse(feed.book.valid)
        self.assertEqual(feed.parse_errors, 1)

        # Non-finite Decimal (NaN and Infinity) & wrong product_id also rejected cleanly
        feed.on_connect(2)
        for bad_px in ("NaN", "Infinity"):
            nan_snap = json.dumps({
                "channel": "l2_data", "sequence_num": 0,
                "events": [{"type": "snapshot", "product_id": "USDT-USDC",
                            "updates": [{"side": "bid", "price_level": bad_px, "new_quantity": "10"}]}],
            })
            feed.on_connect(2)
            self.assertTrue(feed.process_raw_text(nan_snap))
            self.assertFalse(feed.state_valid)

        wrong_pid = json.dumps({
            "channel": "l2_data", "sequence_num": 1,
            "events": [{"type": "snapshot", "product_id": "BTC-USD",
                        "updates": [{"side": "bid", "price_level": "100000", "new_quantity": "1"}]}],
        })
        self.assertTrue(feed.process_raw_text(wrong_pid))
        self.assertFalse(feed.state_valid)

        # One-sided snapshot is structurally received, NOT usable two-sided
        feed.on_connect(3)
        one_sided = json.dumps({
            "channel": "l2_data", "sequence_num": 0,
            "events": [{"type": "snapshot", "product_id": "USDT-USDC",
                        "updates": [{"side": "bid", "price_level": "0.9989", "new_quantity": "100"}]}],
        })
        self.assertFalse(feed.process_raw_text(one_sided))
        self.assertTrue(feed.snapshot_received)
        self.assertFalse(feed.state_valid)

    def test_p0c_okx_seq_jumps_repeats_and_regression_recovery(self):
        feed = wr.FeedState("okx_us", self.writer)
        feed.on_connect(1)

        for ch in ("bbo-tbt", "books5", "trades"):
            ack = json.dumps({"event": "subscribe", "arg": {"channel": ch, "instId": "USDC-USDT"}})
            self.assertFalse(feed.process_raw_text(ack))
        self.assertEqual(feed.sub_acks, 3)

        bbo1 = json.dumps({
            "arg": {"channel": "bbo-tbt", "instId": "USDC-USDT"},
            "data": [{"asks": [["1.00100", "5000", "0", "3"]], "bids": [["1.00099", "4000", "0", "2"]],
                      "ts": "1796011638303", "seqId": 100, "checksum": 0}],
        })
        books5_1 = json.dumps({
            "arg": {"channel": "books5", "instId": "USDC-USDT"},
            "data": [{"asks": [["1.00100", "5000", "0", "3"]], "bids": [["1.00099", "4000", "0", "2"]],
                      "ts": "1796011638400", "seqId": 105}],
        })
        # Legitimate positive jump (100 -> 150) AND repeated seqId (150 -> 150)
        bbo_jump = json.dumps({
            "arg": {"channel": "bbo-tbt", "instId": "USDC-USDT"},
            "data": [{"asks": [["1.00101", "6000", "0", "4"]], "bids": [["1.00100", "4500", "0", "3"]],
                      "ts": "1796011639303", "seqId": 150}],
        })
        bbo_repeat = json.dumps({
            "arg": {"channel": "bbo-tbt", "instId": "USDC-USDT"},
            "data": [{"asks": [["1.00101", "6000", "0", "4"]], "bids": [["1.00100", "4500", "0", "3"]],
                      "ts": "1796011639303", "seqId": 150}],
        })
        # Regression (150 -> 140) MUST invalidate state, NOT apply snapshot, and return True (reconnect)
        bbo_regress = json.dumps({
            "arg": {"channel": "bbo-tbt", "instId": "USDC-USDT"},
            "data": [{"asks": [["1.00200", "5000", "0", "3"]], "bids": [["1.00199", "4000", "0", "2"]],
                      "ts": "1796011639100", "seqId": 140}],
        })

        self.assertFalse(feed.process_raw_text(bbo1))
        self.assertFalse(feed.process_raw_text(books5_1))
        self.assertTrue(feed.state_valid)
        self.assertTrue(feed.is_initialized())
        self.assertFalse(feed.process_raw_text(bbo_jump))
        self.assertFalse(feed.process_raw_text(bbo_repeat))
        self.assertEqual(feed.seq_gaps, 0)

        self.assertTrue(feed.process_raw_text(bbo_regress))
        self.assertEqual(feed.seq_gaps, 1)
        self.assertFalse(feed.state_valid)
        self.assertFalse(feed.okx_bbo_book.valid)
        self.assertIsNone(feed.okx_bbo_book.bids.best())  # regressed snapshot was NOT applied

        # Malformed OKX snapshot (non-finite Decimal) also invalidates & triggers reconnect
        feed.on_connect(2)
        bad_okx = json.dumps({
            "arg": {"channel": "bbo-tbt", "instId": "USDC-USDT"},
            "data": [{"asks": [["Infinity", "5000", "0", "3"]], "bids": [["1.00099", "4000", "0", "2"]],
                      "ts": "1796011639999", "seqId": 1}],
        })
        self.assertTrue(feed.process_raw_text(bad_okx))
        self.assertFalse(feed.state_valid)
        self.assertFalse(feed.okx_bbo_book.valid)

    def test_p0a_same_day_restart_existing_archives_and_backward_clock_across_midnight(self):
        # 1) Same-day restart preserves BOTH compressed archives (never overwrites!)
        w1 = wr.DailyEventWriter(
            self.tmp.name, prefix="restart", utc_clock=self.clock.utc, mono_clock=self.clock.mono
        )
        w1.write("coinbase", 1, "ws_in", raw='{"session":1}')
        w1.close(compress_final=True)

        self.clock.advance(2_000_000_000)
        w2 = wr.DailyEventWriter(
            self.tmp.name, prefix="restart", utc_clock=self.clock.utc, mono_clock=self.clock.mono
        )
        w2.write("coinbase", 1, "ws_in", raw='{"session":2}')
        w2.close(compress_final=True)

        gz_files = sorted(f for f in os.listdir(self.tmp.name) if f.startswith("restart_") and f.endswith(".jsonl.gz"))
        self.assertEqual(len(gz_files), 2)
        raws = []
        for fn in gz_files:
            raws.extend(r.get("raw") for r in _read_jsonl(os.path.join(self.tmp.name, fn)))
        self.assertIn('{"session":1}', raws)
        self.assertIn('{"session":2}', raws)

        # 2) compress_closed_file refuses to overwrite an existing .gz archive
        dup_src = os.path.join(self.tmp.name, "manual.jsonl")
        with open(dup_src, "wb") as f:
            f.write(b'{"a":1}\n')
        with open(dup_src + ".gz", "wb") as f:
            f.write(b"existing-archive")
        with self.assertRaises(FileExistsError):
            wr.compress_closed_file(dup_src)
        self.assertTrue(os.path.exists(dup_src))

        # 3) Backward wall-clock step across UTC midnight does NOT reopen closed/queued earlier file
        wb = wr.DailyEventWriter(
            self.tmp.name, prefix="backclk", utc_clock=self.clock.utc, mono_clock=self.clock.mono,
            compress_rotated=True, session_id="sess_back",
        )
        self.addCleanup(wb.close)
        wb.write("coinbase", 1, "ws_in", raw='{"day":1}')
        # Advance across midnight to 2026-12-01
        self.clock.advance(20_000_000_000)
        wb.write("coinbase", 1, "ws_in", raw='{"day":2}')
        day2_path = wb.current_path
        # Step wall clock BACKWARD 30s into 2026-11-30 while monotonic advances +1s
        self.clock.utc_ns -= 30_000_000_000
        self.clock.mono_ns += 1_000_000_000
        wb.write("coinbase", 1, "ws_in", raw='{"after_backward_jump":true}')
        self.assertEqual(wb.current_path, day2_path)
        self.assertEqual(wb.clock_jumps, 1)
        wb.close()

    def test_p0d_subscription_rejection_and_init_timeout_without_snapshot(self):
        sel = selectors.DefaultSelector()
        self.addCleanup(sel.close)
        conn = wr.VenueConnection(wr.coinbase_venue_spec(), self.writer, sel, init_timeout_s=10.0)
        conn.conn_gen = 1
        conn.state = "open"
        conn.open_since_mono = 100.0
        conn.last_rx_mono = 100.0

        # 1) Rejected subscription returns True (triggers reconnect)
        err_msg = json.dumps({"type": "error", "message": "Failed to subscribe"})
        self.assertTrue(conn.feed.process_raw_text(err_msg))
        self.assertEqual(conn.feed.sub_errors, 1)

        # 2) Healthy heartbeats arriving, but NO required initial snapshot -> init_timeout fires!
        conn.feed.on_connect(2)
        conn.conn_gen = 2
        conn.state = "open"
        conn.open_since_mono = 200.0
        conn.last_rx_mono = 210.5
        hb = json.dumps({"channel": "heartbeats", "sequence_num": 0, "events": []})
        self.assertFalse(conn.feed.process_raw_text(hb))
        conn.tick(211.0)  # > 10s open without required subs + usable snapshot
        self.assertEqual(conn.init_timeouts, 1)
        self.assertEqual(conn.state, "closed")
        self.assertEqual(conn.backoff_s, 4.0)  # backoff grew, did NOT reset!

    def test_p1e_bounded_trade_id_cache_and_raw_preservation(self):
        feed = wr.FeedState("okx_us", self.writer, max_seen_trade_ids=3)
        feed.on_connect(1)
        for tid in ("t1", "t2", "t3", "t4", "t2", "t1"):
            msg = json.dumps({
                "arg": {"channel": "trades", "instId": "USDC-USDT"},
                "data": [{"instId": "USDC-USDT", "tradeId": tid, "px": "1.00099", "sz": "10", "side": "sell", "ts": "1000"}],
            })
            self.assertFalse(feed.process_raw_text(msg))
        # Cache never exceeded capacity 3; t2 was still in cache (1 dup), t1 was evicted before second t1
        self.assertEqual(len(feed.seen_trade_ids), 3)
        self.assertEqual(feed.duplicate_trade_count, 1)
        self.writer.close()
        ws_in = [r for r in _read_jsonl(self.writer.closed_files[0]) if r["type"] == "ws_in"]
        self.assertEqual(len(ws_in), 6)  # all 6 raw trades preserved verbatim

    def test_p1g_pre_parse_receive_timestamps_preserved(self):
        feed = wr.FeedState("coinbase", self.writer)
        feed.on_connect(1)
        exact_utc = self.base_utc_ns + 123_456_789
        exact_mono = 9_876_543_210
        msg = json.dumps({"channel": "heartbeats", "sequence_num": 0, "events": []})
        feed.process_raw_text(msg, rx_utc_ns=exact_utc, rx_mono_ns=exact_mono)
        self.writer.close()
        recs = _read_jsonl(self.writer.closed_files[0])
        self.assertEqual(recs[0]["t_utc_ns"], exact_utc)
        self.assertEqual(recs[0]["t_mono_ns"], exact_mono)

    def test_malformed_messages_logged_invalidated_and_reconnect(self):
        feed = wr.FeedState("coinbase", self.writer)
        feed.on_connect(1)
        snap = json.dumps({
            "channel": "l2_data", "sequence_num": 0,
            "events": [{"type": "snapshot", "product_id": "USDT-USDC",
                        "updates": [
                            {"side": "bid", "price_level": "0.9989", "new_quantity": "100"},
                            {"side": "offer", "price_level": "0.9990", "new_quantity": "200"},
                        ]}],
        })
        self.assertFalse(feed.process_raw_text(snap))
        self.assertTrue(feed.state_valid)

        # Malformed JSON preserves raw, invalidates valid book, and requests reconnect
        self.assertTrue(feed.process_raw_text("{bad json"))
        self.assertFalse(feed.state_valid)
        self.assertFalse(feed.book.valid)

        # Non-object top-level JSON also invalidates and requests reconnect
        feed.on_connect(2)
        self.assertFalse(feed.process_raw_text(snap))
        self.assertTrue(feed.state_valid)
        self.assertTrue(feed.process_raw_text("[1, 2, 3]"))
        self.assertFalse(feed.state_valid)
        self.assertFalse(feed.book.valid)

        # Missing or malformed sequence_num on Coinbase l2_data cannot silently bypass check
        feed.on_connect(3)
        self.assertFalse(feed.process_raw_text(snap))
        no_seq = json.dumps({
            "channel": "l2_data",
            "events": [{"type": "update", "product_id": "USDT-USDC",
                        "updates": [{"side": "bid", "price_level": "0.9989", "new_quantity": "50"}]}],
        })
        self.assertTrue(feed.process_raw_text(no_seq))
        self.assertFalse(feed.state_valid)

        # Missing or malformed seqId on OKX bbo-tbt cannot silently bypass check
        ofeed = wr.FeedState("okx_us", self.writer)
        ofeed.on_connect(1)
        okx_no_seq = json.dumps({
            "arg": {"channel": "bbo-tbt", "instId": "USDC-USDT"},
            "data": [{"asks": [["1.0010", "50", "0", "1"]], "bids": [["1.0009", "50", "0", "1"]], "ts": "1000"}],
        })
        self.assertTrue(ofeed.process_raw_text(okx_no_seq))
        self.assertFalse(ofeed.state_valid)
        self.assertEqual(feed.parse_errors, 3)
        self.assertEqual(ofeed.parse_errors, 1)

        self.writer.close()
        raws = [r.get("raw") for r in _read_jsonl(self.writer.closed_files[0]) if r["type"] == "parse_error"]
        self.assertIn("{bad json", raws)
        self.assertIn("[1, 2, 3]", raws)

    def test_okx_ping_pong_and_reconnect_backoff(self):
        sel = selectors.DefaultSelector()
        self.addCleanup(sel.close)
        conn = wr.VenueConnection(wr.okx_us_venue_spec(), self.writer, sel, init_timeout_s=100.0)
        conn.conn_gen = 1
        conn.state = "open"
        conn.open_since_mono = 100.0
        conn.usable_since_mono = 100.0
        conn.last_ping_mono = 100.0
        conn.last_rx_mono = 100.0
        # Mark initialized so usable timer stays active
        conn.feed.acked_channels = {"bbo-tbt", "books5", "trades"}
        conn.feed.okx_bbo_book.apply_okx_snapshot({"bids": [["1.0009", "10"]], "asks": [["1.0010", "10"]]})
        conn.feed.okx_books5_book.apply_okx_snapshot({"bids": [["1.0009", "10"]], "asks": [["1.0010", "10"]]})
        conn.feed._recompute_validity()

        sent = []
        conn.send_text = lambda text, now: sent.append(text)

        conn.tick(115.0)
        self.assertEqual(sent, ["ping"])
        self.assertTrue(conn.awaiting_pong)

        self.assertFalse(conn.feed.process_raw_text("pong"))
        conn.awaiting_pong = False

        conn.tick(130.0)
        self.assertTrue(conn.awaiting_pong)
        conn.tick(141.0)
        self.assertEqual(conn.state, "closed")
        self.assertEqual(conn.next_connect_mono, 143.0)
        self.assertEqual(conn.backoff_s, 4.0)

        for _ in range(5):
            conn._close_and_schedule("test_err", "detail", 200.0)
        self.assertEqual(conn.backoff_s, wr.BACKOFF_MAX_S)

    def test_clock_discontinuity_detection(self):
        self.writer.write("coinbase", 1, "ws_in", channel="heartbeats", raw="{}")
        self.clock.advance(1_000_000_000)
        self.writer.write("coinbase", 1, "ws_in", channel="heartbeats", raw="{}")
        self.assertEqual(self.writer.clock_jumps, 0)

        self.clock.utc_ns += 2_000_000_000
        self.clock.mono_ns += 100_000_000
        self.writer.write("coinbase", 1, "ws_in", channel="heartbeats", raw="{}")
        self.assertEqual(self.writer.clock_jumps, 1)

        self.writer.close()
        recs = _read_jsonl(self.writer.closed_files[0])
        jumps = [r for r in recs if r["type"] == "clock_jump"]
        self.assertEqual(len(jumps), 1)
        self.assertEqual(jumps[0]["data"]["drift_ns"], 1_900_000_000)

    def test_daily_utc_rotation_safe_compression_and_global_seq(self):
        self.writer.write("coinbase", 1, "ws_in", channel="heartbeats", raw='{"a":1}')
        self.clock.advance(15_000_000_000)
        self.writer.write("okx_us", 1, "ws_in", channel="bbo-tbt", raw='{"b":2}')
        self.writer.close(compress_final=True)

        self.assertEqual(len(self.writer.compressed_files), 2)
        for gz in self.writer.compressed_files:
            self.assertTrue(os.path.exists(gz))
            self.assertFalse(os.path.exists(gz[:-3]))

        r1 = _read_jsonl(self.writer.compressed_files[0])
        r2 = _read_jsonl(self.writer.compressed_files[1])
        self.assertEqual([r["seq"] for r in r1], [1])
        self.assertEqual([r["seq"] for r in r2][:1], [2])

    def test_disk_write_failure_is_explicit(self):
        class FailingFile:
            def write(self, _data):
                raise OSError("disk full")

            def flush(self):
                pass

            def close(self):
                pass

        self.writer.write("coinbase", 1, "ws_in", raw="{}")
        self.writer._fp.close()
        self.writer._fp = FailingFile()
        with self.assertRaises(OSError):
            self.writer.write("coinbase", 1, "ws_in", raw="{}")
        self.assertEqual(self.writer.write_failures, 1)
        self.writer._fp = None

    def test_async_compression_opens_new_day_before_compress_and_does_not_block(self):
        started = threading.Event()
        release = threading.Event()
        new_day_open_during_compress = []

        def gated_compress(path):
            day2_files = [f for f in os.listdir(self.tmp.name) if f.startswith("async_ws_2026-12-01_")]
            new_day_open_during_compress.append(len(day2_files) == 1)
            started.set()
            release.wait(timeout=5.0)
            return wr.compress_closed_file(path)

        w = wr.DailyEventWriter(
            self.tmp.name,
            prefix="async_ws",
            utc_clock=self.clock.utc,
            mono_clock=self.clock.mono,
            compress_rotated=True,
            compress_fn=gated_compress,
            session_id="sess_async",
        )
        self.addCleanup(w.close)

        w.write("coinbase", 1, "ws_in", channel="heartbeats", raw='{"d":1}')
        self.clock.advance(15_000_000_000)
        w.write("okx_us", 1, "ws_in", channel="bbo-tbt", raw='{"d":2}')
        self.assertTrue(started.wait(timeout=2.0))
        self.assertEqual(new_day_open_during_compress, [True])

        w.write("coinbase", 1, "ws_in", channel="l2_data", raw='{"d":3}')
        w.write("okx_us", 1, "ws_in", channel="trades", raw='{"d":4}')
        self.assertEqual(w.seq, 4)

        release.set()
        deadline = time.monotonic() + 3.0
        while not w.compressed_files and time.monotonic() < deadline:
            w.drain_compression_events(emit_to_log=True)
            time.sleep(0.01)
        self.assertEqual(len(w.compressed_files), 1)
        self.assertTrue(os.path.exists(w.compressed_files[0]))
        self.assertFalse(os.path.exists(w.closed_files[0]))

        w.close()
        day2_recs = _read_jsonl(w.closed_files[1])
        self.assertIn("compress_done", [r["type"] for r in day2_recs])

    def test_async_compression_failure_preserves_original_cleans_tmp_and_continues(self):
        orig_copy = shutil.copyfileobj

        def failing_copy(*_a, **_kw):
            raise OSError("simulated disk full during gzip")

        def failing_compress(path):
            shutil.copyfileobj = failing_copy
            try:
                return wr.compress_closed_file(path)
            finally:
                shutil.copyfileobj = orig_copy

        w = wr.DailyEventWriter(
            self.tmp.name,
            prefix="fail_ws",
            utc_clock=self.clock.utc,
            mono_clock=self.clock.mono,
            compress_rotated=True,
            compress_fn=failing_compress,
            session_id="sess_fail",
        )
        self.addCleanup(w.close)

        w.write("coinbase", 1, "ws_in", channel="heartbeats", raw='{"d":1}')
        self.clock.advance(15_000_000_000)
        w.write("okx_us", 1, "ws_in", channel="bbo-tbt", raw='{"d":2}')

        deadline = time.monotonic() + 3.0
        while w.compression_failures == 0 and time.monotonic() < deadline:
            w.drain_compression_events(emit_to_log=True)
            time.sleep(0.01)

        self.assertEqual(w.compression_failures, 1)
        day1 = w.closed_files[0]
        self.assertTrue(os.path.exists(day1))
        self.assertFalse(os.path.exists(day1 + ".gz"))
        self.assertFalse(os.path.exists(day1 + ".gz.tmp"))

        w.write("coinbase", 1, "ws_in", channel="l2_data", raw='{"d":3}')
        w.close()
        day2_recs = _read_jsonl(w.closed_files[1])
        self.assertIn("compress_error", [r["type"] for r in day2_recs])

    def test_async_compressor_dedup_bounded_queue_and_bounded_shutdown(self):
        started = threading.Event()
        release = threading.Event()

        def slow_compress(path):
            started.set()
            release.wait(timeout=5.0)
            return wr.compress_closed_file(path)

        comp = wr.BackgroundCompressor(max_queue=1, compress_fn=slow_compress)
        p1 = os.path.join(self.tmp.name, "f1.jsonl")
        p2 = os.path.join(self.tmp.name, "f2.jsonl")
        p3 = os.path.join(self.tmp.name, "f3.jsonl")
        for p in (p1, p2, p3):
            with open(p, "wb") as f:
                f.write(b'{"seq":1}\n')

        ok1, r1 = comp.submit(p1)
        self.assertTrue(ok1)
        self.assertIsNone(r1)
        self.assertTrue(started.wait(timeout=2.0))

        ok_dup, r_dup = comp.submit(p1)
        self.assertFalse(ok_dup)
        self.assertEqual(r_dup, "duplicate")

        ok2, _ = comp.submit(p2)
        self.assertTrue(ok2)
        ok3, r3 = comp.submit(p3)
        self.assertFalse(ok3)
        self.assertEqual(r3, "queue_full")

        clean = comp.shutdown(timeout_s=0.05)
        self.assertFalse(clean)
        self.assertTrue(os.path.exists(p1))
        self.assertTrue(os.path.exists(p2))
        release.set()
        if comp._thread is not None:
            comp._thread.join(timeout=2.0)

    def test_p1f_post_compression_summary_reflects_final_files(self):
        rec = wr.Recorder(
            out_dir=self.tmp.name,
            prefix="sum_ws",
            specs=[],  # no network sockets needed
            compress_rotated=True,
            compress_on_exit=True,
        )
        final_summary = rec.run(duration_s=0.02)
        self.assertEqual(final_summary["summary_phase"], "post_compression")
        self.assertEqual(final_summary["total_events"], 2)  # recorder_start + recorder_stop
        self.assertEqual(len(final_summary["closed_files"]), 1)
        self.assertEqual(len(final_summary["compressed_files"]), 1)
        self.assertEqual(final_summary["compression_failures"], 0)
        self.assertEqual(final_summary["pending_compression_jobs"], 0)
        self.assertTrue(final_summary["compression_shutdown_clean"])
        # Verify recorder_stop inside the compressed archive explicitly records pre_compression phase
        recs = _read_jsonl(final_summary["compressed_files"][0])
        self.assertEqual(len(recs), 2)
        self.assertEqual(recs[1]["type"], "recorder_stop")
        self.assertEqual(recs[1]["data"]["summary_phase"], "pre_compression")
        self.assertEqual(recs[1]["data"]["total_events"], 2)


if __name__ == "__main__":
    unittest.main()
