"""Offline synthetic unit and regression tests for ws_audit.py (no access to E:\\stat-arb-data)."""

from __future__ import annotations

import csv
import gzip
import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from decimal import Decimal

import ws_audit as wa

SESS = "20261201T235950Z_p100_deadbeef"
BASE_UTC = 1796169590_000_000_000  # 2026-12-01 23:59:50 UTC
BASE_MONO = 10_000_000_000


def _write_gz(path: str, records: list[dict]) -> int:
    raw_bytes = 0
    with gzip.open(path, "wb") as f:
        for r in records:
            b = (json.dumps(r, separators=(",", ":")) + "\n").encode("utf-8")
            raw_bytes += len(b)
            f.write(b)
    return raw_bytes


def _line_len(rec: dict) -> int:
    return len((json.dumps(rec, separators=(",", ":")) + "\n").encode("utf-8"))


def _sha256_bytes(path: str) -> str:
    with open(path, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


def _ev(seq, offset_s, conn, gen, typ, ch=None, raw=None, data=None, utc_shift_ns=0, mono_shift_ns=0):
    rec = {
        "session_id": SESS,
        "seq": seq,
        "t_utc_ns": BASE_UTC + int(offset_s * 1e9) + utc_shift_ns,
        "t_mono_ns": BASE_MONO + int(offset_s * 1e9) + mono_shift_ns,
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


def _make_manifest(
    parts: list[tuple[int, str]],
    require_gzip: bool = True,
    require_external_summary: bool = False,
    expected_summary_filename: str | None = None,
    session_id: str = SESS,
) -> dict:
    return {
        "session_id": session_id,
        "prefix": "cb_okx_7d",
        "expected_parts": [{"part": p, "day": d} for p, d in parts],
        "require_gzip": require_gzip,
        "require_external_summary": require_external_summary,
        "expected_summary_filename": expected_summary_filename,
    }


def _make_init_events(start_seq: int, t_s: float, gen: int = 1) -> tuple[list[dict], int]:
    """Build clean connect + sub_ack + snapshot_recovered for both venues."""
    seq = start_seq
    out = []
    # Coinbase
    out.append(_ev(seq, t_s, "coinbase", gen, "conn_connecting")); seq += 1
    out.append(_ev(seq, t_s + 0.05, "coinbase", gen, "conn_open")); seq += 1
    out.append(_ev(seq, t_s + 0.10, "coinbase", gen, "sub_ack", "subscriptions",
                   data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]})); seq += 1
    out.append(_ev(seq, t_s + 0.15, "coinbase", gen, "snapshot_recovered", "l2_data",
                   data={"bid_levels": 5, "ask_levels": 5, "usable_two_sided": True})); seq += 1
    # OKX US (strictly chronological after Coinbase init)
    out.append(_ev(seq, t_s + 0.20, "okx_us", gen, "conn_connecting")); seq += 1
    out.append(_ev(seq, t_s + 0.25, "okx_us", gen, "conn_open")); seq += 1
    for idx, ch in enumerate(("bbo-tbt", "books5", "trades")):
        out.append(_ev(seq, t_s + 0.30 + idx * 0.01, "okx_us", gen, "sub_ack", ch)); seq += 1
    out.append(_ev(seq, t_s + 0.33, "okx_us", gen, "snapshot_recovered", "bbo-tbt",
                   data={"bid_levels": 1, "ask_levels": 1, "usable_two_sided": True, "venue_usable": False})); seq += 1
    out.append(_ev(seq, t_s + 0.35, "okx_us", gen, "snapshot_recovered", "books5",
                   data={"bid_levels": 5, "ask_levels": 5, "usable_two_sided": True, "venue_usable": True})); seq += 1
    return out, seq


def _build_clean_two_part_session(in_dir: str, summary_encoding: str = "utf-8") -> tuple[dict, str, dict]:
    """Create a complete, clean 2-part session with exact pre- and post-compression summaries."""
    recs1 = [_ev(1, 0.0, "recorder", 0, "recorder_start", data={"session_id": SESS})]
    init_evs, seq = _make_init_events(2, 0.0, gen=1)
    recs1.extend(init_evs)
    recs1.append(_ev(seq, 2.0, "coinbase", 1, "ws_in", "heartbeats",
                     raw=json.dumps({"channel": "heartbeats", "sequence_num": 0, "timestamp": "2026-12-01T23:59:52.000000Z"}))); seq += 1
    # Unsolicited repeated snapshot (still usable) — must NOT create outage
    recs1.append(_ev(seq, 5.0, "coinbase", 1, "snapshot_recovered", "l2_data",
                     data={"bid_levels": 5, "ask_levels": 5, "usable_two_sided": True})); seq += 1

    recs2 = []
    recs2.append(_ev(seq, 12.0, "coinbase", 1, "ws_in", "l2_data",
                     raw=json.dumps({"channel": "l2_data", "sequence_num": 1, "timestamp": "2026-12-02T00:00:02.000000Z"}))); seq += 1
    recs2.append(_ev(seq, 15.0, "okx_us", 1, "ws_in", "bbo-tbt",
                     raw=json.dumps({"arg": {"channel": "bbo-tbt", "instId": "USDC-USDT"},
                                     "data": [{"bids": [["1.0009", "10"]], "asks": [["1.0010", "10"]], "ts": "1796169605000", "seqId": 100}]}))); seq += 1
    # Legitimate OKX positive jump (100 -> 150) & repeat (150 -> 150)
    recs2.append(_ev(seq, 20.0, "okx_us", 1, "ws_in", "bbo-tbt",
                     raw=json.dumps({"arg": {"channel": "bbo-tbt", "instId": "USDC-USDT"},
                                     "data": [{"bids": [["1.0009", "10"]], "asks": [["1.0010", "10"]], "ts": "1796169610000", "seqId": 150}]}))); seq += 1
    recs2.append(_ev(seq, 25.0, "okx_us", 1, "ws_in", "bbo-tbt",
                     raw=json.dumps({"arg": {"channel": "bbo-tbt", "instId": "USDC-USDT"},
                                     "data": [{"bids": [["1.0009", "10"]], "asks": [["1.0010", "10"]], "ts": "1796169615000", "seqId": 150}]}))); seq += 1
    # Clean shutdown at t=100s
    recs2.append(_ev(seq, 100.0, "coinbase", 1, "state_invalid", data={"reason": "shutdown"})); seq += 1
    recs2.append(_ev(seq, 100.0, "coinbase", 1, "conn_close", data={"reason": "shutdown"})); seq += 1
    recs2.append(_ev(seq, 100.0, "okx_us", 1, "state_invalid", data={"reason": "shutdown"})); seq += 1
    recs2.append(_ev(seq, 100.0, "okx_us", 1, "conn_close", data={"reason": "shutdown"})); seq += 1

    # Compute exact pre-compression byte count BEFORE appending recorder_stop!
    pre_bytes = sum(_line_len(r) for r in recs1) + sum(_line_len(r) for r in recs2)
    total_events = seq
    stop_rec = _ev(seq, 100.0, "recorder", 0, "recorder_stop", data={
        "session_id": SESS,
        "summary_phase": "pre_compression",
        "total_events": total_events,
        "bytes_written": pre_bytes,
        "compressed_files": ["part1.gz"],
    })
    recs2.append(stop_rec)

    p1 = os.path.join(in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
    p2 = os.path.join(in_dir, f"cb_okx_7d_2026-12-02_{SESS}_part002.jsonl.gz")
    b1 = _write_gz(p1, recs1)
    b2 = _write_gz(p2, recs2)

    summary_name = "summary_20261201T235950Z.json"
    summary_path = os.path.join(in_dir, summary_name)
    ext_summary = {
        "session_id": SESS,
        "summary_phase": "post_compression",
        "total_events": total_events,
        "bytes_written": b1 + b2,
        "clock_jumps": 0,
        "write_failures": 0,
        "compression_failures": 0,
        "closed_files": [p1.replace(".gz", ""), p2.replace(".gz", "")],
        "compressed_files": [p1, p2],
        "venues": {
            "coinbase": {
                "reconnects": 0,
                "init_timeouts": 0,
                "snapshot_recoveries": 2,
                "parse_errors": 0,
                "seq_gaps": 0,
                "sub_errors": 0,
                "sub_acks": 1,
                "channels": {"heartbeats": 1, "l2_data": 1},
                "duplicate_trades": 0,
                "initial_trade_snapshots": 0,
                "uptime_s": 99.95,
                "usable_s": 99.85,
            },
            "okx_us": {
                "reconnects": 0,
                "init_timeouts": 0,
                "snapshot_recoveries": 2,
                "parse_errors": 0,
                "seq_gaps": 0,
                "sub_errors": 0,
                "sub_acks": 3,
                "channels": {"bbo-tbt": 3},
                "duplicate_trades": 0,
                "initial_trade_snapshots": 0,
                "uptime_s": 99.75,
                "usable_s": 99.65,
            },
        },
    }
    raw_json = json.dumps(ext_summary, indent=2)
    with open(summary_path, "wb") as f:
        if summary_encoding == "utf-8-sig":
            f.write(raw_json.encode("utf-8-sig"))
        elif summary_encoding == "utf-16-le-bom":
            f.write(b"\xff\xfe" + raw_json.encode("utf-16-le"))
        else:
            f.write(raw_json.encode("utf-8"))

    manifest = _make_manifest(
        [(1, "2026-12-01"), (2, "2026-12-02")],
        require_gzip=True,
        require_external_summary=True,
        expected_summary_filename=summary_name,
    )
    return manifest, summary_path, ext_summary


class TestWsAuditSynthetic(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.in_dir = os.path.join(self.tmp.name, "in")
        self.out_dir = os.path.join(self.tmp.name, "out")
        os.makedirs(self.in_dir)

    # --- Original 6 tests updated to explicit manifest & strict reconciliation ---

    def test_valid_multipart_midnight_rotation_reconciliation_and_dedup_db(self):
        manifest, _, _ = _build_clean_two_part_session(self.in_dir)
        # Preserved pre-launch file (must be excluded from primary metrics)
        with open(os.path.join(self.in_dir, "cb_okx_7d_2026-12-01_OTHER_part001.jsonl"), "wb") as f:
            f.write(b'{"seq":1}\n')

        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, keep_dedup_db=True, quiet=True)
        self.assertEqual(rep["verdicts"]["physical_archive_integrity"], "PASS")
        self.assertEqual(rep["verdicts"]["record_and_sequence_integrity"], "PASS")
        self.assertEqual(rep["verdicts"]["lifecycle_coverage_adequacy"], "PASS")
        self.assertEqual(rep["verdicts"]["summary_reconciliation"], "PASS")
        self.assertEqual(rep["verdicts"]["overall_stage2a_readiness"], "PASS_WITH_DOCUMENTED_LIMITATIONS")
        self.assertAlmostEqual(rep["coverage_and_lifecycle"]["simultaneous_usable_pct"], 99.65, places=2)
        self.assertEqual(rep["coverage_and_lifecycle"]["coinbase"]["unsolicited_or_repeated_snapshots"], 1)
        self.assertEqual(rep["coverage_and_lifecycle"]["coinbase"]["reconnects"], 0)
        self.assertEqual(rep["reconciliation"]["unexplained_mismatches"], [])
        self.assertTrue(os.path.exists(os.path.join(self.out_dir, "AUDIT_COMPLETE.json")))
        self.assertFalse(os.path.exists(os.path.join(self.out_dir, "AUDIT_IN_PROGRESS.json")))
        self.assertTrue(os.path.exists(os.path.join(self.out_dir, "trade_dedup.sqlite")))

        # Existing output directory protection: re-running into same out_dir MUST refuse!
        with self.assertRaises(FileExistsError):
            wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)

    def test_corrupted_gzip_and_truncated_jsonl_fail_physical_integrity(self):
        p1 = os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz")
        with gzip.open(p1, "wb") as f:
            f.write((json.dumps(_ev(1, 0.0, "recorder", 0, "recorder_start")) + "\n").encode("utf-8"))
            f.write(b'{"truncated_json": true\n')
        # Corrupt last byte (CRC/ISIZE footer)
        with open(p1, "r+b") as f:
            f.seek(-1, os.SEEK_END)
            b = f.read(1)
            f.seek(-1, os.SEEK_END)
            f.write(bytes([b[0] ^ 0xFF]))

        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["physical_archive_integrity"], "FAIL")
        self.assertEqual(rep["verdicts"]["overall_stage2a_readiness"], "FAIL")
        self.assertGreaterEqual(len(rep["physical_integrity"]["gzip_errors"]), 1)
        self.assertEqual(rep["physical_integrity"]["malformed_lines"], 1)

    def test_interval_intersection_outages_midnight_init_failure_and_unknown_state(self):
        base_50 = 1796169550_000_000_000  # 23:59:10 UTC so t=50s is exact UTC midnight
        def ev(seq, t_s, conn, gen, typ, ch=None, data=None):
            return {
                "session_id": SESS, "seq": seq,
                "t_utc_ns": base_50 + int(t_s * 1e9),
                "t_mono_ns": BASE_MONO + int(t_s * 1e9),
                "conn": conn, "conn_gen": gen, "channel": ch, "type": typ, "data": data,
            }
        recs = [ev(1, 0.0, "recorder", 0, "recorder_start")]
        seq = 2
        for c, chs in (("coinbase", ["heartbeats", "l2_data", "market_trades"]), ("okx_us", ["bbo-tbt", "books5", "trades"])):
            recs.append(ev(seq, 0.0, c, 1, "conn_connecting")); seq += 1
            recs.append(ev(seq, 0.0, c, 1, "conn_open")); seq += 1
            if c == "coinbase":
                recs.append(ev(seq, 0.0, c, 1, "sub_ack", "subscriptions", {"acked_channels": chs})); seq += 1
                recs.append(ev(seq, 0.0, c, 1, "snapshot_recovered", "l2_data", {"usable_two_sided": True})); seq += 1
            else:
                for ch in chs:
                    recs.append(ev(seq, 0.0, c, 1, "sub_ack", ch)); seq += 1
                recs.append(ev(seq, 0.0, c, 1, "snapshot_recovered", "bbo-tbt", {"usable_two_sided": True, "venue_usable": False})); seq += 1
                recs.append(ev(seq, 0.0, c, 1, "snapshot_recovered", "books5", {"usable_two_sided": True, "venue_usable": True})); seq += 1

        recs.append(ev(seq, 40.0, "coinbase", 1, "state_invalid", data={"reason": "eof"})); seq += 1
        recs.append(ev(seq, 40.0, "coinbase", 1, "state_invalid", data={"reason": "eof"})); seq += 1  # duplicate!
        recs.append(ev(seq, 40.0, "coinbase", 1, "conn_close", data={"reason": "eof"})); seq += 1
        recs.append(ev(seq, 50.0, "okx_us", 1, "state_invalid", data={"reason": "eof"})); seq += 1
        recs.append(ev(seq, 50.0, "okx_us", 1, "conn_close", data={"reason": "eof"})); seq += 1
        recs.append(ev(seq, 58.0, "coinbase", 2, "conn_connecting")); seq += 1
        recs.append(ev(seq, 58.0, "coinbase", 2, "conn_open")); seq += 1
        recs.append(ev(seq, 59.0, "coinbase", 2, "sub_ack", "subscriptions", {"acked_channels": ["heartbeats", "l2_data", "market_trades"]})); seq += 1
        recs.append(ev(seq, 60.0, "coinbase", 2, "snapshot_recovered", "l2_data", {"usable_two_sided": True})); seq += 1
        recs.append(ev(seq, 68.0, "okx_us", 2, "conn_connecting")); seq += 1
        recs.append(ev(seq, 68.0, "okx_us", 2, "conn_open")); seq += 1
        for ch in ("bbo-tbt", "books5", "trades"):
            recs.append(ev(seq, 69.0, "okx_us", 2, "sub_ack", ch)); seq += 1
        recs.append(ev(seq, 69.5, "okx_us", 2, "snapshot_recovered", "bbo-tbt", {"usable_two_sided": True, "venue_usable": False})); seq += 1
        recs.append(ev(seq, 70.0, "okx_us", 2, "snapshot_recovered", "books5", {"usable_two_sided": True, "venue_usable": True})); seq += 1
        recs.append(ev(seq, 100.0, "recorder", 0, "recorder_stop"))

        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        cov = rep["coverage_and_lifecycle"]
        self.assertAlmostEqual(cov["coinbase"]["usable_s"], 80.0, places=3)
        self.assertAlmostEqual(cov["okx_us"]["usable_s"], 80.0, places=3)
        self.assertAlmostEqual(cov["simultaneous_usable_s"], 70.0, places=3)
        self.assertAlmostEqual(cov["overlapping_outage_s"], 8.0, places=3)
        self.assertEqual(cov["coinbase"]["duplicate_invalidations"], 1)
        self.assertEqual(rep["verdicts"]["lifecycle_coverage_adequacy"], "FAIL")

        with open(os.path.join(self.out_dir, "outages_and_recoveries.csv"), "rt", encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        cb_out = [r for r in rows if r["venue"] == "coinbase"][0]
        self.assertEqual(cb_out["crosses_utc_midnight"], "True")

    def test_unknown_lifecycle_state_and_seq_violations(self):
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            # Mid-stream ws_in without conn_open -> ambiguous/unknown state
            _ev(2, 1.0, "coinbase", 1, "ws_in", "heartbeats",
                raw=json.dumps({"channel": "heartbeats", "sequence_num": 0})),
            # Missing sequence_num on l2_data -> must fail sequence integrity
            _ev(3, 3.0, "coinbase", 1, "ws_in", "l2_data", raw=json.dumps({"channel": "l2_data", "events": []})),
            # Missing sequence_num on control message -> counted separately
            _ev(4, 4.0, "coinbase", 1, "ws_in", "subscriptions", raw=json.dumps({"channel": "subscriptions"})),
            # True monotonic regression (-200ms) -> mono_regressions == 1
            _ev(5, 5.0, "coinbase", 1, "ws_in", "heartbeats", mono_shift_ns=-1_200_000_000,
                raw=json.dumps({"channel": "heartbeats", "sequence_num": 1})),
            # OKX seqId regression (200 -> 150) on gen 1, then clean reset to 10 on gen 2
            _ev(6, 6.0, "okx_us", 1, "ws_in", "bbo-tbt",
                raw=json.dumps({"arg": {"channel": "bbo-tbt"}, "data": [{"bids": [["1", "1"]], "asks": [["2", "1"]], "seqId": 200}]})),
            _ev(7, 7.0, "okx_us", 1, "ws_in", "bbo-tbt",
                raw=json.dumps({"arg": {"channel": "bbo-tbt"}, "data": [{"bids": [["1", "1"]], "asks": [["2", "1"]], "seqId": 150}]})),
            _ev(8, 8.0, "okx_us", 2, "ws_in", "bbo-tbt",
                raw=json.dumps({"arg": {"channel": "bbo-tbt"}, "data": [{"bids": [["1", "1"]], "asks": [["2", "1"]], "seqId": 10}]})),
            _ev(9, 10.0, "recorder", 0, "recorder_stop"),
        ]
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        ts = rep["timestamp_and_sequence"]
        self.assertEqual(ts["mono_regressions"], 1)
        self.assertEqual(ts["coinbase_missing_seq_on_l2"], 1)
        self.assertEqual(ts["coinbase_missing_seq_on_control"], 1)
        self.assertEqual(ts["okx_unlogged_regressions"], 1)
        self.assertGreater(rep["coverage_and_lifecycle"]["coinbase"]["unknown_s"], 0.0)
        self.assertEqual(rep["verdicts"]["record_and_sequence_integrity"], "FAIL")

    def test_trade_dedup_snapshot_then_live_conflicts_okx_agg_and_anomaly_after_context(self):
        recs = [_ev(1, 0.0, "recorder", 0, "recorder_start")]
        init_evs, seq = _make_init_events(2, 0.0, gen=1)
        recs.extend(init_evs)

        recs.append(_ev(seq, 1.0, "coinbase", 1, "ws_in", "market_trades", raw=json.dumps({
            "channel": "market_trades", "sequence_num": 0,
            "events": [{"type": "snapshot", "trades": [
                {"product_id": "USDT-USDC", "trade_id": "t1", "price": "0.9990", "size": "100", "side": "SELL"},
                {"product_id": "USDT-USDC", "trade_id": "t2", "price": "0.9990", "size": "50", "side": "SELL"},
            ]}],
        }))); seq += 1
        recs.append(_ev(seq, 2.0, "coinbase", 1, "ws_in", "market_trades", raw=json.dumps({
            "channel": "market_trades", "sequence_num": 1,
            "events": [{"type": "update", "trades": [
                {"product_id": "USDT-USDC", "trade_id": "t2", "price": "0.9990", "size": "50", "side": "SELL"},
                {"product_id": "USDT-USDC", "trade_id": "t2", "price": "0.9990", "size": "99", "side": "SELL"},
            ]}],
        }))); seq += 1
        recs.append(_ev(seq, 3.0, "okx_us", 1, "ws_in", "trades", raw=json.dumps({
            "arg": {"channel": "trades", "instId": "USDC-USDT"},
            "data": [{"instId": "USDC-USDT", "tradeId": "ok1", "px": "1.0010", "sz": "300.00", "side": "buy", "ts": "1796169593000", "count": "3", "seqId": 10}],
        }))); seq += 1
        recs.append(_ev(seq, 4.0, "okx_us", 1, "parse_error", None, raw='{"event":"notice"}', data={"error": "missing data"})); seq += 1
        recs.append(_ev(seq, 4.1, "okx_us", 1, "state_invalid", data={"reason": "test_after"})); seq += 1
        recs.append(_ev(seq, 4.2, "okx_us", 1, "conn_close", data={"reason": "test_after"})); seq += 1
        recs.append(_ev(seq, 10.0, "recorder", 0, "recorder_stop"))

        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)

        cb_tr = rep["trade_integrity"]["exact_dedup_by_venue"]["coinbase"]
        self.assertEqual(cb_tr["snapshot_only_trades"], 1)
        self.assertEqual(cb_tr["unique_live_trades"], 1)
        self.assertEqual(cb_tr["snapshot_and_live_trades"], 1)
        self.assertEqual(cb_tr["duplicate_live_occurrences"], 1)
        self.assertEqual(cb_tr["payload_conflicts"], 1)
        self.assertEqual(cb_tr["reproduced_bounded_cache_duplicates"], 2)

        okx_agg = rep["trade_integrity"]["okx_aggregated_trade_stats"]
        self.assertEqual(okx_agg["messages"], 1)
        self.assertEqual(okx_agg["records"], 1)
        self.assertEqual(okx_agg["underlying_executions"], 3)
        self.assertEqual(okx_agg["records_with_count_gt1"], 1)
        with open(os.path.join(self.out_dir, "daily_activity_coverage.csv"), "rt", encoding="utf-8") as f:
            drow = list(csv.DictReader(f))[0]
        self.assertEqual(Decimal(drow["okx_base_vol_usdc"]), Decimal("300.0000"))

        # Verify anomaly_register captured BOTH preceding AND subsequent lifecycle context (temporal association)
        with open(os.path.join(self.out_dir, "anomaly_register.json"), "rt", encoding="utf-8") as f:
            reg = json.load(f)
        pe = [a for a in reg["anomalies"] if a["kind"] == "parse_error"][0]
        self.assertGreaterEqual(len(pe["preceding_lifecycle"]), 1)
        sub_types = [e["type"] for e in pe["subsequent_lifecycle"]]
        self.assertIn("state_invalid", sub_types)
        self.assertIn("conn_close", sub_types)
        self.assertTrue(pe["subsequent_state_invalid_observed"])
        self.assertAlmostEqual(pe["subsequent_state_invalid_elapsed_s"], 0.1, places=3)
        self.assertTrue(pe["subsequent_state_invalid_same_gen"])
        self.assertTrue(pe["subsequent_reconnect_observed"])
        self.assertNotIn("affected_usable_coverage", pe)

    def test_interrupted_audit_leaves_in_progress_marker_and_no_complete_marker(self):
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        with self.assertRaises(FileNotFoundError):
            wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertTrue(os.path.exists(os.path.join(self.out_dir, "AUDIT_IN_PROGRESS.json")))
        self.assertFalse(os.path.exists(os.path.join(self.out_dir, "AUDIT_COMPLETE.json")))

    # --- Checkpoint 003 Required New Synthetic Tests (14 targeted cases) ---

    def test_01_missing_final_archive_blocked_by_manifest(self):
        """Missing part003 when manifest expects part001..part003 MUST fail physical_archive_integrity."""
        manifest, _, _ = _build_clean_two_part_session(self.in_dir)
        manifest["expected_parts"].append({"part": 3, "day": "2026-12-03"})
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["physical_archive_integrity"], "FAIL")
        self.assertEqual(rep["verdicts"]["overall_stage2a_readiness"], "FAIL")
        self.assertTrue(any("missing_expected_parts:[3]" in e for e in rep["physical_integrity"]["manifest_errors"]))

    def test_02_missing_required_external_summary_fails_reconciliation(self):
        manifest, summary_path, _ = _build_clean_two_part_session(self.in_dir)
        os.remove(summary_path)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["physical_archive_integrity"], "FAIL")
        self.assertEqual(rep["verdicts"]["summary_reconciliation"], "FAIL")
        self.assertEqual(rep["verdicts"]["overall_stage2a_readiness"], "FAIL")
        self.assertTrue(any(m.get("error") == "missing_required_external_summary" for m in rep["reconciliation"]["unexplained_mismatches"]))

    def test_03_missing_required_summary_field_fails_reconciliation(self):
        manifest, summary_path, ext = _build_clean_two_part_session(self.in_dir)
        del ext["venues"]["coinbase"]["parse_errors"]
        with open(summary_path, "wt", encoding="utf-8") as f:
            json.dump(ext, f)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["summary_reconciliation"], "FAIL")
        self.assertEqual(rep["verdicts"]["overall_stage2a_readiness"], "FAIL")
        self.assertTrue(any(
            m.get("field") == "parse_errors" and m.get("error") == "missing_required_field"
            for m in rep["reconciliation"]["unexplained_mismatches"]
        ))

    def test_04_wrong_summary_phase_or_session_id_fails(self):
        manifest, summary_path, ext = _build_clean_two_part_session(self.in_dir)
        ext["summary_phase"] = "pre_compression"
        ext["session_id"] = "WRONG_SESSION"
        with open(summary_path, "wt", encoding="utf-8") as f:
            json.dump(ext, f)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["physical_archive_integrity"], "FAIL")
        self.assertEqual(rep["verdicts"]["summary_reconciliation"], "FAIL")
        self.assertEqual(rep["verdicts"]["overall_stage2a_readiness"], "FAIL")
        errs = rep["physical_integrity"]["manifest_errors"]
        self.assertTrue(any("external_summary_session_mismatch" in e for e in errs))
        self.assertTrue(any("external_summary_phase_invalid" in e for e in errs))

    def test_05_utf8_bom_and_utf16le_bom_summary_decoding(self):
        for idx, enc in enumerate(("utf-8-sig", "utf-16-le-bom")):
            in_sub = os.path.join(self.tmp.name, f"in_bom_{idx}")
            out_sub = os.path.join(self.tmp.name, f"out_bom_{idx}")
            os.makedirs(in_sub)
            manifest, _, _ = _build_clean_two_part_session(in_sub, summary_encoding=enc)
            rep = wa.run_audit(in_sub, manifest, out_sub, quiet=True)
            self.assertEqual(rep["verdicts"]["physical_archive_integrity"], "PASS", f"failed for {enc}")
            self.assertEqual(rep["verdicts"]["summary_reconciliation"], "PASS", f"failed for {enc}")
            self.assertEqual(rep["verdicts"]["overall_stage2a_readiness"], "PASS_WITH_DOCUMENTED_LIMITATIONS")

    def test_06_cross_part_local_sequence_discontinuity(self):
        recs1 = [_ev(1, 0.0, "recorder", 0, "recorder_start"), _ev(2, 1.0, "coinbase", 1, "conn_connecting")]
        # Jump from seq=2 at end of part001 to seq=5 at start of part002!
        recs2 = [_ev(5, 12.0, "coinbase", 1, "conn_open"), _ev(6, 20.0, "recorder", 0, "recorder_stop")]
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs1)
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-02_{SESS}_part002.jsonl.gz"), recs2)
        manifest = _make_manifest([(1, "2026-12-01"), (2, "2026-12-02")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["timestamp_and_sequence"]["local_seq_breaks"], 1)
        self.assertEqual(rep["timestamp_and_sequence"]["cross_archive_seq_breaks"], 1)
        self.assertEqual(rep["verdicts"]["record_and_sequence_integrity"], "FAIL")

    def test_07_init_failure_before_first_usable_state_vs_post_usable_close(self):
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            # Gen 1: connects and closes BEFORE ever reaching usable -> init_failures_before_usable == 1
            _ev(2, 1.0, "coinbase", 1, "conn_connecting"),
            _ev(3, 1.1, "coinbase", 1, "conn_open"),
            _ev(4, 2.0, "coinbase", 1, "state_invalid", data={"reason": "eof"}),
            _ev(5, 2.0, "coinbase", 1, "conn_close", data={"reason": "eof"}),
            # Gen 2: reaches usable, then invalidated, then closes -> must NOT increment init_failures_before_usable!
            _ev(6, 3.0, "coinbase", 2, "conn_connecting"),
            _ev(7, 3.1, "coinbase", 2, "conn_open"),
            _ev(8, 3.2, "coinbase", 2, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(9, 3.3, "coinbase", 2, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            _ev(10, 5.0, "coinbase", 2, "state_invalid", data={"reason": "eof"}),
            _ev(11, 5.0, "coinbase", 2, "conn_close", data={"reason": "eof"}),
            _ev(12, 10.0, "recorder", 0, "recorder_stop"),
        ]
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["coverage_and_lifecycle"]["coinbase"]["init_failures_before_usable"], 1)

    def test_08_missing_or_malformed_okx_book_seq_fails(self):
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            # Missing seqId on bbo-tbt
            _ev(2, 1.0, "okx_us", 1, "ws_in", "bbo-tbt",
                raw=json.dumps({"arg": {"channel": "bbo-tbt"}, "data": [{"bids": [["1", "1"]], "asks": [["2", "1"]]}]})),
            # Malformed bool seqId on books5
            _ev(3, 2.0, "okx_us", 1, "ws_in", "books5",
                raw=json.dumps({"arg": {"channel": "books5"}, "data": [{"bids": [["1", "1"]], "asks": [["2", "1"]], "seqId": True}]})),
            _ev(4, 3.0, "recorder", 0, "recorder_stop"),
        ]
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["timestamp_and_sequence"]["okx_missing_seq_on_book"], 2)
        self.assertEqual(rep["verdicts"]["record_and_sequence_integrity"], "FAIL")

    def test_09_mono_regression_under_50ms_is_flagged_and_fails(self):
        """Correction A: Even a -2 ms monotonic regression MUST be flagged and fail record_and_sequence_integrity."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 2.002, "coinbase", 1, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats"]}),
            _ev(3, 2.000, "coinbase", 1, "ws_in", "heartbeats",
                raw=json.dumps({"channel": "heartbeats", "sequence_num": 0})),
            _ev(4, 5.0, "recorder", 0, "recorder_stop"),
        ]
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["timestamp_and_sequence"]["mono_regressions"], 1)
        self.assertEqual(rep["verdicts"]["record_and_sequence_integrity"], "FAIL")
        self.assertEqual(rep["verdicts"]["overall_stage2a_readiness"], "FAIL")

    def test_10_and_11_interrupted_output_dir_refused_and_preserved_byte_for_byte(self):
        """Correction B: Interrupted out_dir with AUDIT_IN_PROGRESS + SQLite + WAL/SHM MUST refuse and leave files byte-for-byte intact."""
        manifest, _, _ = _build_clean_two_part_session(self.in_dir)
        os.makedirs(self.out_dir, exist_ok=True)
        files = {
            os.path.join(self.out_dir, "AUDIT_IN_PROGRESS.json"): b'{"status":"in_progress","partial":true}\n',
            os.path.join(self.out_dir, "trade_dedup.sqlite"): b"SQLite format 3\x00partial-db-bytes",
            os.path.join(self.out_dir, "trade_dedup.sqlite-wal"): b"partial-wal-bytes-1234",
            os.path.join(self.out_dir, "trade_dedup.sqlite-shm"): b"partial-shm-bytes-5678",
        }
        before_hashes = {}
        for p, content in files.items():
            with open(p, "wb") as f:
                f.write(content)
            before_hashes[p] = _sha256_bytes(p)

        with self.assertRaises(FileExistsError):
            wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)

        # Verify CLI also exits with code 2 and leaves directory completely untouched
        mpath = os.path.join(self.tmp.name, "manifest.json")
        with open(mpath, "wt", encoding="utf-8") as f:
            json.dump(manifest, f)
        rc = wa.main(["--in-dir", self.in_dir, "--manifest-json", mpath, "--out-dir", self.out_dir, "--quiet"])
        self.assertEqual(rc, 2)

        for p, h_before in before_hashes.items():
            self.assertTrue(os.path.exists(p), f"File deleted: {p}")
            self.assertEqual(_sha256_bytes(p), h_before, f"File modified: {p}")
        self.assertEqual(set(os.listdir(self.out_dir)), {os.path.basename(p) for p in files})

        # Direct ExactTradeDeduplicator instantiation must also refuse existing DB without deleting it
        with self.assertRaises(FileExistsError):
            wa.ExactTradeDeduplicator(os.path.join(self.out_dir, "trade_dedup.sqlite"))
        self.assertEqual(
            _sha256_bytes(os.path.join(self.out_dir, "trade_dedup.sqlite")),
            before_hashes[os.path.join(self.out_dir, "trade_dedup.sqlite")],
        )

    def test_12_repeated_snapshot_losing_usable_state_closes_interval(self):
        """Correction E: Repeated snapshot transitioning usable -> unusable MUST close usable interval immediately."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.0, "coinbase", 1, "conn_connecting"),
            _ev(3, 0.0, "coinbase", 1, "conn_open"),
            _ev(4, 0.0, "coinbase", 1, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(5, 0.0, "coinbase", 1, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            # Repeated snapshot at t=40s is one-sided (usable_two_sided=False)!
            _ev(6, 40.0, "coinbase", 1, "snapshot_recovered", "l2_data", data={"usable_two_sided": False}),
            _ev(7, 100.0, "recorder", 0, "recorder_stop"),
        ]
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        cb = rep["coverage_and_lifecycle"]["coinbase"]
        self.assertEqual(cb["repeated_snapshot_lost_usability"], 1)
        self.assertAlmostEqual(cb["usable_s"], 40.0, places=3)  # NOT 100.0!

    def test_13_exact_pre_and_post_compression_byte_delta_reconciliation(self):
        """Correction D: Off-by-1 byte in pre_compression bytes_written MUST fail summary_reconciliation."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 1.0, "coinbase", 1, "conn_connecting"),
        ]
        pre_bytes = sum(_line_len(r) for r in recs)
        # Deliberately corrupt pre_compression bytes_written by +1 byte!
        recs.append(_ev(3, 10.0, "recorder", 0, "recorder_stop", data={
            "session_id": SESS,
            "summary_phase": "pre_compression",
            "total_events": 3,
            "bytes_written": pre_bytes + 1,
        }))
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["summary_reconciliation"], "FAIL")
        self.assertTrue(any(
            m.get("source") == "in_stream_pre_compression" and m.get("field") == "bytes_written"
            for m in rep["reconciliation"]["unexplained_mismatches"]
        ))

    def test_14_summary_counter_mismatch_blocks_readiness(self):
        """Correction D: Any counter mismatch (e.g., reconnects or channels) MUST fail summary_reconciliation and overall readiness."""
        manifest, summary_path, ext = _build_clean_two_part_session(self.in_dir)
        ext["venues"]["okx_us"]["reconnects"] = 99
        with open(summary_path, "wt", encoding="utf-8") as f:
            json.dump(ext, f)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        self.assertEqual(rep["verdicts"]["physical_archive_integrity"], "PASS")
        self.assertEqual(rep["verdicts"]["record_and_sequence_integrity"], "PASS")
        self.assertEqual(rep["verdicts"]["lifecycle_coverage_adequacy"], "PASS")
        self.assertEqual(rep["verdicts"]["summary_reconciliation"], "FAIL")
        self.assertEqual(rep["verdicts"]["overall_stage2a_readiness"], "FAIL")

    # --- Checkpoint 005 Targeted Regression Tests (AUD-008 through AUD-011) ---

    def test_15_aud008_init_timeout_single_vs_paired_multi_gen_after_usable_and_incomplete(self):
        """AUD-008: Distinguish unique incidents, raw/duplicate invalidations, before/after usable, and incomplete lifecycles."""
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            # Gen 1: One timeout BEFORE ever becoming usable, with ONE state_invalid + conn_close(init_timeout)
            _ev(2, 1.0, "coinbase", 1, "conn_connecting"),
            _ev(3, 1.1, "coinbase", 1, "conn_open"),
            _ev(4, 16.2, "coinbase", 1, "state_invalid", data={"reason": "init_timeout", "detail": "missing_subs=['l2_data'] usable_book=False"}),
            _ev(5, 16.2, "coinbase", 1, "conn_close", data={"reason": "init_timeout", "backoff_s": 2.0}),
            # Gen 2: Becomes usable [20.0, 60.0] (= 40.0s exact), then paired TWO state_invalid + conn_close(init_timeout)
            _ev(6, 18.2, "coinbase", 2, "conn_connecting"),
            _ev(7, 19.0, "coinbase", 2, "conn_open"),
            _ev(8, 19.5, "coinbase", 2, "sub_ack", "subscriptions", data={"acked_channels": ["heartbeats", "l2_data", "market_trades"]}),
            _ev(9, 20.0, "coinbase", 2, "snapshot_recovered", "l2_data", data={"usable_two_sided": True}),
            _ev(10, 60.0, "coinbase", 2, "state_invalid", data={"reason": "init_timeout", "detail": "missing_subs=[] usable_book=False"}),
            _ev(11, 60.001, "coinbase", 2, "state_invalid", data={"reason": "init_timeout"}),
            _ev(12, 60.002, "coinbase", 2, "conn_close", data={"reason": "init_timeout", "backoff_s": 2.0}),
            # Gen 3: Incomplete timeout lifecycle (state_invalid(init_timeout) with NO conn_close(init_timeout) before stop)
            _ev(13, 62.0, "coinbase", 3, "conn_connecting"),
            _ev(14, 62.1, "coinbase", 3, "conn_open"),
            _ev(15, 78.0, "coinbase", 3, "state_invalid", data={"reason": "init_timeout", "detail": "abrupt_end"}),
            _ev(16, 100.0, "recorder", 0, "recorder_stop"),
        ]
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        cb = rep["coverage_and_lifecycle"]["coinbase"]

        # Unique incidents = 2 (Gen 1 single-invalidation + Gen 2 paired-invalidation; NOT 4 and NOT 4//2)
        self.assertEqual(cb["init_timeouts"], 2)
        self.assertEqual(cb["init_timeout_invalidation_events"], 4)  # 1 + 2 + 1
        self.assertEqual(cb["init_timeout_duplicate_invalidations"], 1)  # Gen 2 paired event
        self.assertEqual(cb["init_timeouts_before_usable"], 1)  # Gen 1
        self.assertEqual(cb["init_timeouts_after_usable"], 1)  # Gen 2
        self.assertEqual(cb["incomplete_init_timeout_lifecycles"], 1)  # Gen 3 unclosed
        # Valid coverage interval calculation remains exact (Gen 2 usable [20.0, 60.0] = 40.0s)
        self.assertAlmostEqual(cb["usable_s"], 40.0, places=3)

    def test_16_aud009_windows_peak_rss_mb_measurement(self):
        """AUD-009: Verify _peak_rss_mb() returns positive float on Windows with explicit 64-bit ctypes signatures."""
        rss, err = wa._peak_rss_mb()
        if os.name == "nt":
            self.assertIsNone(err)
            self.assertIsInstance(rss, float)
            self.assertGreater(rss, 0.0)
        manifest, _, _ = _build_clean_two_part_session(self.in_dir)
        rep = wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        if os.name == "nt":
            self.assertIsNone(rep["execution"]["peak_rss_error"])
            self.assertIsInstance(rep["execution"]["peak_rss_mb"], float)
            self.assertGreater(rep["execution"]["peak_rss_mb"], 0.0)

    def test_17_aud010_completion_marker_inventory_excludes_transient_files(self):
        """AUD-010: AUDIT_COMPLETE.json outputs must exclude AUDIT_IN_PROGRESS.json and *.tmp and match final directory."""
        manifest, _, _ = _build_clean_two_part_session(self.in_dir)
        wa.run_audit(self.in_dir, manifest, self.out_dir, keep_dedup_db=True, quiet=True)
        with open(os.path.join(self.out_dir, "AUDIT_COMPLETE.json"), "rt", encoding="utf-8") as f:
            comp = json.load(f)
        outputs = comp["outputs"]
        self.assertIn("AUDIT_COMPLETE.json", outputs)
        self.assertNotIn("AUDIT_IN_PROGRESS.json", outputs)
        self.assertFalse(any(name.endswith(".tmp") for name in outputs))
        self.assertEqual(outputs, sorted(os.listdir(self.out_dir)))

    def test_18_aud011_anomaly_temporal_attribution_and_preceding_ws_in_raw(self):
        """AUD-011: Retain preceding ws_in raw payload and report temporal association + elapsed time without claiming causation."""
        notice_raw = '{"event":"notice","code":"64008","msg":"connection upgrade"}'
        recs = [
            _ev(1, 0.0, "recorder", 0, "recorder_start"),
            _ev(2, 0.1, "okx_us", 2, "conn_open"),
            _ev(3, 10.0, "okx_us", 2, "ws_in", None, raw=notice_raw),
            _ev(4, 10.0002, "okx_us", 2, "parse_error", None, raw=None, data={"error": "okx message missing data list"}),
            # Peer EOF 63.48 seconds later
            _ev(5, 73.4802, "okx_us", 2, "state_invalid", data={"reason": "eof"}),
            _ev(6, 73.4804, "okx_us", 2, "conn_close", data={"reason": "eof"}),
            _ev(7, 80.0, "recorder", 0, "recorder_stop"),
        ]
        _write_gz(os.path.join(self.in_dir, f"cb_okx_7d_2026-12-01_{SESS}_part001.jsonl.gz"), recs)
        manifest = _make_manifest([(1, "2026-12-01")], require_external_summary=False)
        wa.run_audit(self.in_dir, manifest, self.out_dir, quiet=True)
        with open(os.path.join(self.out_dir, "anomaly_register.json"), "rt", encoding="utf-8") as f:
            reg = json.load(f)
        pe = [a for a in reg["anomalies"] if a["kind"] == "parse_error"][0]
        self.assertIsNotNone(pe["preceding_ws_in"])
        self.assertEqual(pe["preceding_ws_in"]["seq"], 3)
        self.assertEqual(pe["preceding_ws_in"]["raw"], notice_raw)
        self.assertTrue(pe["subsequent_state_invalid_observed"])
        self.assertAlmostEqual(pe["subsequent_state_invalid_elapsed_s"], 63.48, places=3)
        self.assertTrue(pe["subsequent_state_invalid_same_gen"])
        self.assertEqual(pe["subsequent_lifecycle"][0]["elapsed_s_after_anomaly"], 63.48)
        self.assertTrue(pe["subsequent_lifecycle"][0]["same_conn_gen"])
        self.assertIn("temporal association only", pe["attribution_note"])
        self.assertNotIn("affected_usable_coverage", pe)


if __name__ == "__main__":
    unittest.main()
