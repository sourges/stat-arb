"""Stage 2A seven-day Coinbase-OKX WebSocket dataset integrity audit (read-only, single-pass streaming).

Stdlib-only streaming auditor for archives created by ws_record.py.
Never modifies raw archives, ws_record.py, or frozen Level 1 files.
All large outputs (including retained exact-deduplication SQLite DB) belong on E:.

Usage (owner-launched in independent Windows CMD terminal):
    venv\\Scripts\\python.exe ws_audit.py --in-dir E:\\stat-arb-data\\cb_okx_7d ^
        --preset primary-7d --out-dir E:\\stat-arb-data\\research\\stage2a_run1
"""

from __future__ import annotations

import argparse
import csv
import datetime
import gzip
import hashlib
import io
import json
import math
import os
import re
import sqlite3
import sys
import time
import zlib
from collections import OrderedDict, deque
from decimal import Decimal, InvalidOperation

try:
    import ctypes
    import ctypes.wintypes as wt
except Exception:  # pragma: no cover
    ctypes = None
    wt = None

AUDIT_VERSION = "stage2a-1.1.1"
RECORDER_BOUNDED_CACHE_SIZE = 10_000
CLOCK_JUMP_THRESHOLD_NS = 250_000_000
PROVISIONAL_COVERAGE_THRESHOLD_PCT = 99.0
SQLITE_BATCH_SIZE = 25_000
MAX_INMEM_ANOMALIES = 2_000
MAX_PENDING_ANOMALY_CONTEXTS = 50
MAX_RECORD_BYTES = 16 * 1024 * 1024  # 16 MiB single-line protection
CONTEXT_WINDOW = 5
DURATION_RECONCILE_TOL_S = 2.0  # covers end_mono vs conn_close/recorder_stop timing & 2-dec rounding

COINBASE_REQUIRED_CHANNELS = frozenset({"heartbeats", "l2_data", "market_trades"})
OKX_REQUIRED_CHANNELS = frozenset({"bbo-tbt", "books5", "trades"})
LIFECYCLE_TYPES = frozenset({
    "recorder_start", "recorder_stop", "conn_connecting", "conn_open", "conn_close",
    "sub_ack", "sub_error", "snapshot_recovered", "state_invalid", "seq_gap",
    "parse_error", "clock_jump", "compress_done", "compress_error",
})

# Explicit manifest preset for the primary 7-day Coinbase-OKX recording
PRIMARY_7D_MANIFEST = {
    "session_id": "20261130T221111Z_p3972_ec29bbc6",
    "prefix": "cb_okx_7d",
    "expected_parts": [
        {"part": 1, "day": "2026-11-30"},
        {"part": 2, "day": "2026-12-01"},
        {"part": 3, "day": "2026-12-02"},
        {"part": 4, "day": "2026-12-03"},
        {"part": 5, "day": "2026-12-04"},
        {"part": 6, "day": "2026-12-05"},
        {"part": 7, "day": "2026-12-06"},
        {"part": 8, "day": "2026-12-07"},
    ],
    "require_gzip": True,
    "require_external_summary": True,
    "expected_summary_filename": "summary_20261130T221111Z.json",
}

INTERARRIVAL_EDGES_MS = (
    0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0,
    1000.0, 2000.0, 5000.0, 10000.0, 30000.0, 60000.0, 300000.0,
)

_ARCHIVE_RE = re.compile(
    r"^(?P<prefix>.+)_(?P<day>\d{4}-\d{2}-\d{2})_(?P<session>.+)_part(?P<part>\d+)\.jsonl(?P<gz>\.gz)?$"
)


def _peak_rss_mb() -> tuple[float | None, str | None]:
    """Return (peak_working_set_mb, error_reason) using explicit 64-bit Windows ctypes signatures."""
    if ctypes is None or wt is None or os.name != "nt":
        return None, "windows_ctypes_unavailable"
    try:
        class PMC(ctypes.Structure):
            _fields_ = [
                ("cb", wt.DWORD),
                ("PageFaultCount", wt.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]
        k32 = ctypes.WinDLL("kernel32", use_last_error=True)
        k32.GetCurrentProcess.argtypes = []
        k32.GetCurrentProcess.restype = wt.HANDLE

        psapi = ctypes.WinDLL("psapi", use_last_error=True)
        psapi.GetProcessMemoryInfo.argtypes = [wt.HANDLE, ctypes.POINTER(PMC), wt.DWORD]
        psapi.GetProcessMemoryInfo.restype = wt.BOOL

        h = k32.GetCurrentProcess()
        pmc = PMC()
        pmc.cb = ctypes.sizeof(pmc)
        if psapi.GetProcessMemoryInfo(h, ctypes.byref(pmc), pmc.cb):
            return round(pmc.PeakWorkingSetSize / (1024 * 1024), 2), None
        err = ctypes.get_last_error()
        return None, f"GetProcessMemoryInfo_failed_winerr_{err}"
    except Exception as exc:
        return None, f"{type(exc).__name__}: {exc}"


def _file_sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest().upper()


def load_json_with_bom(path: str) -> dict:
    """Decode JSON supporting plain UTF-8, UTF-8 BOM, and UTF-16 LE/BE BOM (PowerShell Tee-Object)."""
    with open(path, "rb") as f:
        raw = f.read()
    if raw.startswith((b"\xff\xfe", b"\xfe\xff")):
        text = raw.decode("utf-16")
    elif raw.startswith(b"\xef\xbb\xbf"):
        text = raw.decode("utf-8-sig")
    else:
        text = raw.decode("utf-8")
    obj = json.loads(text)
    if not isinstance(obj, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return obj


def _utc_day_str(t_utc_ns: int) -> str:
    return datetime.datetime.fromtimestamp(
        t_utc_ns / 1e9, tz=datetime.timezone.utc
    ).strftime("%Y-%m-%d")


def _utc_iso(t_utc_ns: int | None) -> str | None:
    if t_utc_ns is None:
        return None
    return datetime.datetime.fromtimestamp(
        t_utc_ns / 1e9, tz=datetime.timezone.utc
    ).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _parse_rfc3339_ns(ts_str: str | None) -> int | None:
    if not isinstance(ts_str, str) or not ts_str:
        return None
    try:
        s = ts_str.rstrip("Z")
        if "." in s:
            head, frac = s.split(".", 1)
            frac_ns = int((frac[:9]).ljust(9, "0"))
            dt = datetime.datetime.strptime(head, "%Y-%m-%dT%H:%M:%S").replace(
                tzinfo=datetime.timezone.utc
            )
            return int(dt.timestamp()) * 1_000_000_000 + frac_ns
        dt = datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%S").replace(
            tzinfo=datetime.timezone.utc
        )
        return int(dt.timestamp()) * 1_000_000_000
    except Exception:
        return None


def _parse_dec(val) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        d = Decimal(str(val))
        return d if d.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


class HashingReader(io.RawIOBase):
    """Wraps a binary file handle to compute SHA-256 and byte count during single-pass gzip read."""

    def __init__(self, fp):
        self._fp = fp
        self.hasher = hashlib.sha256()
        self.bytes_read = 0

    def readable(self) -> bool:
        return True

    def read(self, size: int = -1) -> bytes:
        chunk = self._fp.read(size)
        if chunk:
            self.hasher.update(chunk)
            self.bytes_read += len(chunk)
        return chunk

    def readinto(self, b) -> int:
        chunk = self._fp.read(len(b))
        n = len(chunk)
        if n:
            b[:n] = chunk
            self.hasher.update(chunk)
            self.bytes_read += n
        return n

    def hexdigest(self) -> str:
        return self.hasher.hexdigest().upper()


class LogHistogram:
    """Fixed-memory log-binned histogram for interarrival times / latency quantiles."""

    def __init__(self, edges: tuple[float, ...] = INTERARRIVAL_EDGES_MS):
        self.edges = edges
        self.counts = [0] * (len(edges) + 1)
        self.n = 0
        self.total = 0.0
        self.min_val: float | None = None
        self.max_val: float | None = None

    def add(self, val: float) -> None:
        self.n += 1
        self.total += val
        if self.min_val is None or val < self.min_val:
            self.min_val = val
        if self.max_val is None or val > self.max_val:
            self.max_val = val
        lo, hi = 0, len(self.edges)
        while lo < hi:
            mid = (lo + hi) // 2
            if val <= self.edges[mid]:
                hi = mid
            else:
                lo = mid + 1
        self.counts[lo] += 1

    def quantile_upper_bound(self, q: float) -> float | None:
        if self.n == 0:
            return None
        target = math.ceil(q * self.n)
        cum = 0
        for idx, c in enumerate(self.counts):
            cum += c
            if cum >= target:
                if idx < len(self.edges):
                    return self.edges[idx]
                return round(self.max_val, 3) if self.max_val is not None else None
        return round(self.max_val, 3) if self.max_val is not None else None

    def summary(self) -> dict:
        return {
            "count": self.n,
            "mean_ms": round(self.total / self.n, 3) if self.n else None,
            "min_ms": round(self.min_val, 3) if self.min_val is not None else None,
            "p50_le_ms": self.quantile_upper_bound(0.50),
            "p95_le_ms": self.quantile_upper_bound(0.95),
            "p99_le_ms": self.quantile_upper_bound(0.99),
            "max_ms": round(self.max_val, 3) if self.max_val is not None else None,
        }


def merge_intervals(intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    clean = sorted((s, e) for s, e in intervals if e > s)
    if not clean:
        return []
    merged = [clean[0]]
    for s, e in clean[1:]:
        ps, pe = merged[-1]
        if s <= pe:
            merged[-1] = (ps, max(pe, e))
        else:
            merged.append((s, e))
    return merged


def intersect_intervals(
    a: list[tuple[int, int]], b: list[tuple[int, int]]
) -> list[tuple[int, int]]:
    a_m = merge_intervals(a)
    b_m = merge_intervals(b)
    out: list[tuple[int, int]] = []
    i = j = 0
    while i < len(a_m) and j < len(b_m):
        s = max(a_m[i][0], b_m[j][0])
        e = min(a_m[i][1], b_m[j][1])
        if e > s:
            out.append((s, e))
        if a_m[i][1] < b_m[j][1]:
            i += 1
        else:
            j += 1
    return out


def total_interval_ns(intervals: list[tuple[int, int]]) -> int:
    return sum(e - s for s, e in merge_intervals(intervals))


def clip_intervals_ns(intervals: list[tuple[int, int]], lo: int, hi: int) -> int:
    if hi <= lo:
        return 0
    return total_interval_ns(intersect_intervals(intervals, [(lo, hi)]))


def _quantiles_from_list(vals: list[float]) -> dict:
    if not vals:
        return {"count": 0, "min_s": None, "p50_s": None, "p95_s": None, "max_s": None}
    s = sorted(vals)
    n = len(s)
    def _at(q):
        idx = min(n - 1, max(0, math.ceil(q * n) - 1))
        return round(s[idx], 4)
    return {
        "count": n,
        "min_s": round(s[0], 4),
        "p50_s": _at(0.50),
        "p95_s": _at(0.95),
        "max_s": round(s[-1], 4),
    }


class ExactTradeDeduplicator:
    """Disk-backed SQLite exact trade deduplicator + bounded recorder-cache reproducer.

    Refuses to overwrite or reuse any existing SQLite file or WAL/SHM sidecars.
    """

    def __init__(self, db_path: str, batch_size: int = SQLITE_BATCH_SIZE):
        self.db_path = db_path
        self.batch_size = batch_size
        for cand in (db_path, db_path + "-wal", db_path + "-shm"):
            if os.path.exists(cand):
                raise FileExistsError(f"Refusing to overwrite or reuse existing SQLite artifact: {cand}")
        self.conn = sqlite3.connect(db_path)
        self.conn.execute("PRAGMA journal_mode = WAL")
        self.conn.execute("PRAGMA synchronous = NORMAL")
        self.conn.execute("PRAGMA temp_store = MEMORY")
        self.conn.execute(
            """
            CREATE TABLE trades (
                venue TEXT NOT NULL,
                instrument TEXT NOT NULL,
                trade_id TEXT NOT NULL,
                seen_in_snapshot INTEGER NOT NULL,
                seen_in_live INTEGER NOT NULL,
                first_live_utc_ns INTEGER,
                live_dup_count INTEGER NOT NULL,
                snapshot_dup_count INTEGER NOT NULL,
                payload_conflict_count INTEGER NOT NULL,
                first_price TEXT,
                first_qty TEXT,
                first_side TEXT,
                PRIMARY KEY (venue, instrument, trade_id)
            )
            """
        )
        self.conn.commit()
        self._pending = 0

        self.bounded_cache: dict[str, OrderedDict[str, None]] = {
            "coinbase": OrderedDict(),
            "okx_us": OrderedDict(),
        }
        self.bounded_dup_count = {"coinbase": 0, "okx_us": 0}
        self.cb_initial_snapshot_trades = 0

        self.unique_live_trades = {"coinbase": 0, "okx_us": 0}
        self.live_duplicate_occurrences = {"coinbase": 0, "okx_us": 0}
        self.snapshot_occurrences = {"coinbase": 0, "okx_us": 0}
        self.payload_conflicts: list[dict] = []
        self.payload_conflict_total = {"coinbase": 0, "okx_us": 0}

    def _record_bounded(self, venue: str, tid: str) -> None:
        cache = self.bounded_cache[venue]
        if tid in cache:
            self.bounded_dup_count[venue] += 1
            cache.move_to_end(tid)
            return
        cache[tid] = None
        if len(cache) > RECORDER_BOUNDED_CACHE_SIZE:
            cache.popitem(last=False)

    def record_trade(
        self,
        venue: str,
        instrument: str,
        trade_id: str,
        is_snapshot: bool,
        t_utc_ns: int,
        price_str: str,
        qty_str: str,
        side_str: str,
        context_ref: dict | None = None,
    ) -> tuple[bool, bool]:
        self._record_bounded(venue, trade_id)
        if is_snapshot:
            self.snapshot_occurrences[venue] += 1
            if venue == "coinbase":
                self.cb_initial_snapshot_trades += 1

        cur = self.conn.execute(
            "SELECT seen_in_snapshot, seen_in_live, first_live_utc_ns, live_dup_count, "
            "snapshot_dup_count, payload_conflict_count, first_price, first_qty, first_side "
            "FROM trades WHERE venue=? AND instrument=? AND trade_id=?",
            (venue, instrument, trade_id),
        )
        row = cur.fetchone()
        is_first_live = False
        conflict = False

        if row is None:
            seen_snap = 1 if is_snapshot else 0
            seen_live = 0 if is_snapshot else 1
            first_live_ns = None if is_snapshot else t_utc_ns
            if not is_snapshot:
                is_first_live = True
                self.unique_live_trades[venue] += 1
            self.conn.execute(
                "INSERT INTO trades VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    venue, instrument, trade_id, seen_snap, seen_live,
                    first_live_ns, 0, 0, 0, price_str, qty_str, side_str,
                ),
            )
        else:
            (
                seen_snap, seen_live, first_live_ns, live_dups,
                snap_dups, conflicts, p0, q0, s0,
            ) = row
            if (price_str, qty_str, side_str) != (p0, q0, s0):
                conflict = True
                conflicts += 1
                self.payload_conflict_total[venue] += 1
                if len(self.payload_conflicts) < 100:
                    self.payload_conflicts.append({
                        "venue": venue,
                        "instrument": instrument,
                        "trade_id": trade_id,
                        "first": {"price": p0, "qty": q0, "side": s0},
                        "conflicting": {"price": price_str, "qty": qty_str, "side": side_str},
                        "ref": context_ref,
                    })
            if is_snapshot:
                if seen_snap:
                    snap_dups += 1
                seen_snap = 1
            else:
                if seen_live:
                    live_dups += 1
                    self.live_duplicate_occurrences[venue] += 1
                else:
                    seen_live = 1
                    first_live_ns = t_utc_ns
                    is_first_live = True
                    self.unique_live_trades[venue] += 1
            self.conn.execute(
                "UPDATE trades SET seen_in_snapshot=?, seen_in_live=?, first_live_utc_ns=?, "
                "live_dup_count=?, snapshot_dup_count=?, payload_conflict_count=? "
                "WHERE venue=? AND instrument=? AND trade_id=?",
                (
                    seen_snap, seen_live, first_live_ns, live_dups,
                    snap_dups, conflicts, venue, instrument, trade_id,
                ),
            )

        self._pending += 1
        if self._pending >= self.batch_size:
            self.conn.commit()
            self._pending = 0
        return is_first_live, conflict

    def finalize_stats(self) -> dict:
        self.conn.commit()
        self._pending = 0
        stats = {}
        for v in ("coinbase", "okx_us"):
            row = self.conn.execute(
                "SELECT COUNT(*), "
                "SUM(CASE WHEN seen_in_live=1 THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN seen_in_snapshot=1 AND seen_in_live=0 THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN seen_in_snapshot=1 AND seen_in_live=1 THEN 1 ELSE 0 END), "
                "SUM(live_dup_count), SUM(snapshot_dup_count), SUM(payload_conflict_count) "
                "FROM trades WHERE venue=?",
                (v,),
            ).fetchone()
            stats[v] = {
                "total_distinct_trade_ids": int(row[0] or 0),
                "unique_live_trades": int(row[1] or 0),
                "snapshot_only_trades": int(row[2] or 0),
                "snapshot_and_live_trades": int(row[3] or 0),
                "duplicate_live_occurrences": int(row[4] or 0),
                "duplicate_snapshot_occurrences": int(row[5] or 0),
                "payload_conflicts": int(row[6] or 0),
                "reproduced_bounded_cache_duplicates": self.bounded_dup_count[v],
                "reproduced_initial_snapshot_trades": (
                    self.cb_initial_snapshot_trades if v == "coinbase" else 0
                ),
            }
        return stats

    def close(self) -> None:
        try:
            self.conn.commit()
        finally:
            self.conn.close()


class VenueLifecycle:
    """Independent lifecycle and usable-coverage state machine matched to ws_record.py."""

    def __init__(self, venue: str, required_channels: frozenset[str]):
        self.venue = venue
        self.required_channels = required_channels

        self.conn_state = "disconnected"  # disconnected | connecting | open
        self.conn_gen = 0
        self.ever_usable_in_gen = False
        self.acked_channels: set[str] = set()
        self.structurally_valid = False
        self.usable_book = False
        self.okx_bbo_usable = False
        self.okx_books5_usable = False
        self.state_ambiguous = False

        self.open_since_ns: int | None = None
        self.usable_since_ns: int | None = None
        self.unknown_since_ns: int | None = None
        self.outage_since_ns: int | None = None
        self.outage_reason: str | None = None
        self.outage_gen: int | None = None
        self.outage_start_utc_ns: int | None = None
        self.awaiting_recovery_after_open_ns: int | None = None

        self.connected_intervals: list[tuple[int, int]] = []
        self.usable_intervals: list[tuple[int, int]] = []
        self.unknown_intervals: list[tuple[int, int]] = []
        self.outages: list[dict] = []
        self.recovery_durations_s: list[float] = []

        self.disconnect_counts: dict[str, int] = {}
        self.connect_count = 0
        self.reconnect_count = 0
        # AUD-008: Distinct timeout-incident vs raw/duplicate invalidation accounting
        self.init_timeouts = 0  # unique incidents matching recorder conn_close(reason="init_timeout")
        self.init_timeout_invalidation_events = 0  # raw state_invalid(reason="init_timeout") count
        self.init_timeout_duplicate_invalidations = 0  # paired/duplicate state_invalid(reason="init_timeout")
        self.init_timeouts_before_usable = 0  # unique timeouts before first usable state in conn_gen
        self.init_timeouts_after_usable = 0  # unique timeouts after previously usable state in conn_gen
        self.incomplete_init_timeout_lifecycles = 0  # state_invalid(init_timeout) without matching conn_close
        self._pending_init_timeout_gen: int | None = None
        self.init_failures_before_usable = 0
        self.snapshot_recoveries = 0
        self.unsolicited_or_repeated_snapshots = 0
        self.repeated_snapshot_lost_usability = 0
        self.duplicate_invalidations = 0
        self.sub_acks = 0
        self.sub_errors = 0
        self.parse_errors = 0
        self.seq_gaps = 0

    def is_initialized(self) -> bool:
        return self.required_channels.issubset(self.acked_channels) and self.usable_book

    def _enter_usable_if_ready(self, t_mono_ns: int, t_utc_ns: int) -> None:
        if self.conn_state == "open" and self.is_initialized() and not self.state_ambiguous:
            self.ever_usable_in_gen = True
            if self.usable_since_ns is None:
                self.usable_since_ns = t_mono_ns
            if self.awaiting_recovery_after_open_ns is not None:
                rec_s = max(0.0, (t_mono_ns - self.awaiting_recovery_after_open_ns) / 1e9)
                self.recovery_durations_s.append(rec_s)
                if self.outages and self.outages[-1]["recovery_s"] is None:
                    self.outages[-1]["recovery_s"] = round(rec_s, 4)
                    self.outages[-1]["usable_restored_utc"] = _utc_iso(t_utc_ns)
                self.awaiting_recovery_after_open_ns = None

    def _leave_usable(self, t_mono_ns: int) -> None:
        if self.usable_since_ns is not None:
            if t_mono_ns > self.usable_since_ns:
                self.usable_intervals.append((self.usable_since_ns, t_mono_ns))
            self.usable_since_ns = None

    def _leave_unknown(self, t_mono_ns: int) -> None:
        if self.unknown_since_ns is not None:
            if t_mono_ns > self.unknown_since_ns:
                self.unknown_intervals.append((self.unknown_since_ns, t_mono_ns))
            self.unknown_since_ns = None
        self.state_ambiguous = False

    def mark_unknown(self, t_mono_ns: int) -> None:
        self._leave_usable(t_mono_ns)
        if self.unknown_since_ns is None:
            self.unknown_since_ns = t_mono_ns
        self.state_ambiguous = True

    def on_event(self, rec: dict) -> None:
        t = rec["type"]
        t_mono_ns = rec["t_mono_ns"]
        t_utc_ns = rec["t_utc_ns"]
        gen = rec.get("conn_gen", 0)
        data = rec.get("data") or {}
        ch = rec.get("channel")

        if t == "parse_error":
            self.parse_errors += 1
            return
        if t == "seq_gap":
            self.seq_gaps += 1
            return

        # Mid-stream ws_in without conn_open -> ambiguous/unknown state
        if t == "ws_in" and self.conn_state == "disconnected" and gen > 0:
            self.mark_unknown(t_mono_ns)
            return

        if t == "conn_connecting":
            if self._pending_init_timeout_gen is not None and gen != self._pending_init_timeout_gen:
                self.incomplete_init_timeout_lifecycles += 1
                self._pending_init_timeout_gen = None
            if gen > self.conn_gen:
                self.conn_gen = gen
                self.connect_count += 1
                if gen > 1:
                    self.reconnect_count += 1
            self.conn_state = "connecting"
            self.ever_usable_in_gen = False
            self.acked_channels.clear()
            self.structurally_valid = False
            self.usable_book = False
            self.okx_bbo_usable = False
            self.okx_books5_usable = False

        elif t == "conn_open":
            self._leave_unknown(t_mono_ns)
            if gen > self.conn_gen:
                self.conn_gen = gen
                self.connect_count += 1
                if gen > 1:
                    self.reconnect_count += 1
                self.ever_usable_in_gen = False
            self.conn_state = "open"
            self.open_since_ns = t_mono_ns
            self.awaiting_recovery_after_open_ns = t_mono_ns
            if self.outage_since_ns is not None:
                out_s = max(0.0, (t_mono_ns - self.outage_since_ns) / 1e9)
                start_day = _utc_day_str(self.outage_start_utc_ns) if self.outage_start_utc_ns else None
                end_day = _utc_day_str(t_utc_ns)
                self.outages.append({
                    "venue": self.venue,
                    "conn_gen_closed": self.outage_gen,
                    "conn_gen_reopened": gen,
                    "reason": self.outage_reason,
                    "start_mono_ns": self.outage_since_ns,
                    "end_mono_ns": t_mono_ns,
                    "start_utc": _utc_iso(self.outage_start_utc_ns),
                    "end_utc": _utc_iso(t_utc_ns),
                    "outage_s": round(out_s, 4),
                    "recovery_s": None,
                    "usable_restored_utc": None,
                    "crosses_utc_midnight": bool(start_day and start_day != end_day),
                    "unrecovered_at_end": False,
                })
                self.outage_since_ns = None
                self.outage_reason = None
                self.outage_gen = None
                self.outage_start_utc_ns = None

        elif t == "sub_ack":
            self.sub_acks += 1
            if self.venue == "coinbase":
                for a in data.get("acked_channels", []) or []:
                    self.acked_channels.add(a)
                for ev in data.get("events", []) or []:
                    subs = ev.get("subscriptions") if isinstance(ev, dict) else None
                    if isinstance(subs, dict):
                        for sc in subs:
                            self.acked_channels.add("l2_data" if sc == "level2" else sc)
            elif isinstance(ch, str):
                self.acked_channels.add(ch)
            self._enter_usable_if_ready(t_mono_ns, t_utc_ns)

        elif t == "sub_error":
            self.sub_errors += 1
            self._leave_usable(t_mono_ns)
            self.usable_book = False

        elif t == "snapshot_recovered":
            self.snapshot_recoveries += 1
            was_usable = self.usable_book and self.usable_since_ns is not None
            if self.venue == "coinbase":
                self.structurally_valid = True
                self.usable_book = bool(data.get("usable_two_sided", False))
            else:
                if ch == "bbo-tbt":
                    self.okx_bbo_usable = bool(data.get("usable_two_sided", False))
                elif ch == "books5":
                    self.okx_books5_usable = bool(data.get("usable_two_sided", False))
                self.structurally_valid = self.okx_bbo_usable or self.okx_books5_usable
                self.usable_book = bool(
                    data.get("venue_usable", self.okx_bbo_usable and self.okx_books5_usable)
                )
            if was_usable and not self.usable_book:
                # Repeated snapshot changed a previously usable book to unusable (e.g. one-sided)
                self.repeated_snapshot_lost_usability += 1
                self._leave_usable(t_mono_ns)
            elif was_usable and self.usable_book:
                self.unsolicited_or_repeated_snapshots += 1
            else:
                self._enter_usable_if_ready(t_mono_ns, t_utc_ns)

        elif t == "state_invalid":
            reason = str(data.get("reason", "unknown"))
            if not self.usable_book and not self.structurally_valid and self.usable_since_ns is None:
                self.duplicate_invalidations += 1
            if reason == "init_timeout":
                self.init_timeout_invalidation_events += 1
                if self._pending_init_timeout_gen == gen:
                    self.init_timeout_duplicate_invalidations += 1
                else:
                    if self._pending_init_timeout_gen is not None:
                        self.incomplete_init_timeout_lifecycles += 1
                    self._pending_init_timeout_gen = gen
            self._leave_usable(t_mono_ns)
            self.structurally_valid = False
            self.usable_book = False
            self.okx_bbo_usable = False
            self.okx_books5_usable = False

        elif t == "conn_close":
            reason = str(data.get("reason", "unknown"))
            if reason == "init_timeout":
                # AUD-008: Unique timeout incident matching frozen ws_record.py self.init_timeouts += 1
                self.init_timeouts += 1
                if self.ever_usable_in_gen:
                    self.init_timeouts_after_usable += 1
                else:
                    self.init_timeouts_before_usable += 1
                self._pending_init_timeout_gen = None
            elif self._pending_init_timeout_gen == gen:
                self.incomplete_init_timeout_lifecycles += 1
                self._pending_init_timeout_gen = None
            if self.conn_state == "open" and not self.ever_usable_in_gen and reason != "shutdown":
                self.init_failures_before_usable += 1
            self._leave_usable(t_mono_ns)
            self._leave_unknown(t_mono_ns)
            if self.open_since_ns is not None:
                if t_mono_ns > self.open_since_ns:
                    self.connected_intervals.append((self.open_since_ns, t_mono_ns))
                self.open_since_ns = None
            self.conn_state = "disconnected"
            self.acked_channels.clear()
            self.structurally_valid = False
            self.usable_book = False
            self.okx_bbo_usable = False
            self.okx_books5_usable = False
            self.awaiting_recovery_after_open_ns = None
            if reason != "shutdown":
                self.disconnect_counts[reason] = self.disconnect_counts.get(reason, 0) + 1
                if self.outage_since_ns is None:
                    self.outage_since_ns = t_mono_ns
                    self.outage_reason = reason
                    self.outage_gen = gen
                    self.outage_start_utc_ns = t_utc_ns

    def finalize(self, end_mono_ns: int, end_utc_ns: int) -> None:
        if self._pending_init_timeout_gen is not None:
            self.incomplete_init_timeout_lifecycles += 1
            self._pending_init_timeout_gen = None
        self._leave_usable(end_mono_ns)
        self._leave_unknown(end_mono_ns)
        if self.open_since_ns is not None:
            if end_mono_ns > self.open_since_ns:
                self.connected_intervals.append((self.open_since_ns, end_mono_ns))
            self.open_since_ns = None
        if self.outage_since_ns is not None and end_mono_ns > self.outage_since_ns:
            start_day = _utc_day_str(self.outage_start_utc_ns) if self.outage_start_utc_ns else None
            end_day = _utc_day_str(end_utc_ns)
            self.outages.append({
                "venue": self.venue,
                "conn_gen_closed": self.outage_gen,
                "conn_gen_reopened": None,
                "reason": self.outage_reason,
                "start_mono_ns": self.outage_since_ns,
                "end_mono_ns": end_mono_ns,
                "start_utc": _utc_iso(self.outage_start_utc_ns),
                "end_utc": _utc_iso(end_utc_ns),
                "outage_s": round((end_mono_ns - self.outage_since_ns) / 1e9, 4),
                "recovery_s": None,
                "usable_restored_utc": None,
                "crosses_utc_midnight": bool(start_day and start_day != end_day),
                "unrecovered_at_end": True,
            })
            self.outage_since_ns = None


class AnomalyCollector:
    """Bounded anomaly collector capturing preceding/subsequent lifecycle context (temporal association only)."""

    def __init__(self, overflow_path: str, max_inmem: int = MAX_INMEM_ANOMALIES):
        self.overflow_path = overflow_path
        self.max_inmem = max_inmem
        self.items: list[dict] = []
        self.overflow_count = 0
        self._overflow_fp = None
        self.ring: dict[str, deque] = {
            "coinbase": deque(maxlen=CONTEXT_WINDOW),
            "okx_us": deque(maxlen=CONTEXT_WINDOW),
            "recorder": deque(maxlen=CONTEXT_WINDOW),
        }
        # Bounded per-venue pending subsequent-context queues
        self._pending_after: dict[str, deque] = {
            "coinbase": deque(maxlen=MAX_PENDING_ANOMALY_CONTEXTS),
            "okx_us": deque(maxlen=MAX_PENDING_ANOMALY_CONTEXTS),
            "recorder": deque(maxlen=MAX_PENDING_ANOMALY_CONTEXTS),
        }
        # O(1) most recent ws_in per venue (used to attach preceding raw payload to parse_error)
        self.last_ws_in: dict[str, dict | None] = {
            "coinbase": None,
            "okx_us": None,
        }

    def observe_ws_in(self, rec: dict, archive: str, line_no: int) -> None:
        conn = rec.get("conn")
        if not conn:
            return
        raw_val = rec.get("raw")
        if isinstance(raw_val, str) and len(raw_val) > 4096:
            raw_val = raw_val[:4096] + "...[truncated]"
        self.last_ws_in[conn] = {
            "archive": archive,
            "line_no": line_no,
            "seq": rec.get("seq"),
            "t_utc_ns": rec.get("t_utc_ns"),
            "t_utc": _utc_iso(rec.get("t_utc_ns")),
            "conn_gen": rec.get("conn_gen"),
            "channel": rec.get("channel"),
            "raw": raw_val,
        }

    def _compact_event(self, rec: dict, archive: str, line_no: int) -> dict:
        return {
            "archive": archive,
            "line_no": line_no,
            "seq": rec.get("seq"),
            "t_utc_ns": rec.get("t_utc_ns"),
            "t_mono_ns": rec.get("t_mono_ns"),
            "t_utc": _utc_iso(rec.get("t_utc_ns")),
            "conn": rec.get("conn"),
            "conn_gen": rec.get("conn_gen"),
            "channel": rec.get("channel"),
            "type": rec.get("type"),
            "data": rec.get("data"),
        }

    def observe_lifecycle(self, rec: dict, archive: str, line_no: int) -> None:
        conn = rec.get("conn") or "recorder"
        if conn not in self.ring:
            self.ring[conn] = deque(maxlen=CONTEXT_WINDOW)
            self._pending_after[conn] = deque(maxlen=MAX_PENDING_ANOMALY_CONTEXTS)
        compact = self._compact_event(rec, archive, line_no)

        still_open: deque = deque(maxlen=MAX_PENDING_ANOMALY_CONTEXTS)
        for anom in self._pending_after[conn]:
            if rec.get("seq") == anom.get("seq"):
                still_open.append(anom)
                continue
            elapsed_s: float | None = None
            a_mono = anom.get("t_mono_ns")
            r_mono = rec.get("t_mono_ns")
            if isinstance(a_mono, int) and isinstance(r_mono, int):
                elapsed_s = round((r_mono - a_mono) / 1e9, 6)
            else:
                a_utc = anom.get("t_utc_ns")
                r_utc = rec.get("t_utc_ns")
                if isinstance(a_utc, int) and isinstance(r_utc, int):
                    elapsed_s = round((r_utc - a_utc) / 1e9, 6)
            same_gen = (
                rec.get("conn_gen") == anom.get("conn_gen")
                if (rec.get("conn_gen") is not None and anom.get("conn_gen") is not None)
                else None
            )
            sub_ev = dict(compact)
            sub_ev["elapsed_s_after_anomaly"] = elapsed_s
            sub_ev["same_conn_gen"] = same_gen
            anom["subsequent_lifecycle"].append(sub_ev)

            t = rec.get("type")
            if t == "state_invalid":
                if not anom["subsequent_state_invalid_observed"]:
                    anom["subsequent_state_invalid_observed"] = True
                    anom["subsequent_state_invalid_elapsed_s"] = elapsed_s
                    anom["subsequent_state_invalid_same_gen"] = same_gen
            elif t in ("conn_close", "conn_open") and (rec.get("data") or {}).get("reason") != "shutdown":
                if not anom["subsequent_reconnect_observed"]:
                    anom["subsequent_reconnect_observed"] = True
                    anom["subsequent_reconnect_elapsed_s"] = elapsed_s
            if len(anom["subsequent_lifecycle"]) < CONTEXT_WINDOW:
                still_open.append(anom)
        self._pending_after[conn] = still_open
        self.ring[conn].append(compact)

    def add_anomaly(
        self,
        kind: str,
        archive: str,
        line_no: int,
        rec: dict | None,
        detail: dict | None = None,
        raw_excerpt: str | None = None,
    ) -> dict:
        conn = (rec.get("conn") if isinstance(rec, dict) else None) or "recorder"
        if conn not in self.ring:
            self.ring[conn] = deque(maxlen=CONTEXT_WINDOW)
            self._pending_after[conn] = deque(maxlen=MAX_PENDING_ANOMALY_CONTEXTS)

        # AUD-011: Retain immediately preceding matching ws_in raw payload when anomaly itself has no raw
        preceding_ws_in = None
        if isinstance(rec, dict) and rec.get("raw") is None and raw_excerpt is None:
            cand = self.last_ws_in.get(conn)
            if cand is not None and cand.get("conn_gen") == rec.get("conn_gen"):
                if isinstance(rec.get("seq"), int) and isinstance(cand.get("seq"), int):
                    if rec["seq"] - cand["seq"] <= 2:
                        preceding_ws_in = dict(cand)

        entry = {
            "kind": kind,
            "archive": archive,
            "line_no": line_no,
            "seq": rec.get("seq") if isinstance(rec, dict) else None,
            "t_utc_ns": rec.get("t_utc_ns") if isinstance(rec, dict) else None,
            "t_mono_ns": rec.get("t_mono_ns") if isinstance(rec, dict) else None,
            "t_utc": _utc_iso(rec.get("t_utc_ns")) if isinstance(rec, dict) else None,
            "conn": conn,
            "conn_gen": rec.get("conn_gen") if isinstance(rec, dict) else None,
            "channel": rec.get("channel") if isinstance(rec, dict) else None,
            "type": rec.get("type") if isinstance(rec, dict) else None,
            "raw": (rec.get("raw") if isinstance(rec, dict) and raw_excerpt is None else raw_excerpt),
            "preceding_ws_in": preceding_ws_in,
            "data": rec.get("data") if isinstance(rec, dict) else detail,
            "detail": detail,
            "preceding_lifecycle": list(self.ring[conn]),
            "subsequent_lifecycle": [],
            "subsequent_state_invalid_observed": False,
            "subsequent_state_invalid_elapsed_s": None,
            "subsequent_state_invalid_same_gen": None,
            "subsequent_reconnect_observed": False,
            "subsequent_reconnect_elapsed_s": None,
            "attribution_note": (
                "Subsequent lifecycle events record temporal association only; "
                "causation is not inferred from later state_invalid or reconnect events."
            ),
        }
        if len(self.items) < self.max_inmem:
            self.items.append(entry)
            self._pending_after[conn].append(entry)
        else:
            if self._overflow_fp is None:
                self._overflow_fp = open(self.overflow_path, "wt", encoding="utf-8")
            self._overflow_fp.write(json.dumps(entry, separators=(",", ":"), ensure_ascii=False) + "\n")
            self.overflow_count += 1
        return entry

    def close(self) -> None:
        if self._overflow_fp is not None:
            self._overflow_fp.flush()
            self._overflow_fp.close()
            self._overflow_fp = None


def discover_and_validate_manifest(
    in_dir: str,
    expected_manifest: dict,
) -> tuple[list[dict], list[dict], str | None, dict | None, list[str]]:
    """Discover session archives and validate against explicit expected_manifest."""
    session_id = expected_manifest["session_id"]
    expected_parts_cfg = expected_manifest.get("expected_parts") or []
    require_gzip = bool(expected_manifest.get("require_gzip", True))
    require_summary = bool(expected_manifest.get("require_external_summary", True))
    expected_summary_name = expected_manifest.get("expected_summary_filename")

    primary: list[dict] = []
    excluded: list[dict] = []
    summary_path: str | None = None
    external_summary: dict | None = None
    manifest_errors: list[str] = []

    for name in sorted(os.listdir(in_dir)):
        full = os.path.join(in_dir, name)
        if not os.path.isfile(full):
            continue
        m = _ARCHIVE_RE.match(name)
        if m and m.group("session") == session_id:
            primary.append({
                "filename": name,
                "path": full,
                "prefix": m.group("prefix"),
                "day": m.group("day"),
                "part": int(m.group("part")),
                "is_gz": bool(m.group("gz")),
                "size_bytes": os.path.getsize(full),
            })
        elif expected_summary_name and name == expected_summary_name:
            summary_path = full
        elif not expected_summary_name and name.startswith("summary_") and name.endswith(".json") and os.path.getsize(full) > 0:
            try:
                sobj = load_json_with_bom(full)
                if sobj.get("session_id") == session_id:
                    summary_path = full
                    external_summary = sobj
                else:
                    excluded.append({"filename": name, "size_bytes": os.path.getsize(full), "reason": "other_session_summary"})
            except Exception:
                excluded.append({"filename": name, "size_bytes": os.path.getsize(full), "reason": "unreadable_summary"})
        else:
            excluded.append({"filename": name, "size_bytes": os.path.getsize(full), "reason": "non_primary_file"})

    primary.sort(key=lambda x: (x["part"], x["filename"]))

    # Validate explicit expected parts (count, part numbers, day mapping, duplicates, unexpected, gzip format)
    expected_by_part = {int(ep["part"]): ep.get("day") for ep in expected_parts_cfg}
    found_parts = [p["part"] for p in primary]
    missing_parts = sorted(set(expected_by_part.keys()) - set(found_parts))
    unexpected_parts = sorted(set(found_parts) - set(expected_by_part.keys()))
    duplicate_parts = sorted({p for p in found_parts if found_parts.count(p) > 1})

    if missing_parts:
        manifest_errors.append(f"missing_expected_parts:{missing_parts}")
    if unexpected_parts:
        manifest_errors.append(f"unexpected_primary_parts:{unexpected_parts}")
    if duplicate_parts:
        manifest_errors.append(f"duplicate_primary_parts:{duplicate_parts}")

    for p in primary:
        if require_gzip and not p["is_gz"]:
            manifest_errors.append(f"uncompressed_archive_not_allowed:{p['filename']}")
        exp_day = expected_by_part.get(p["part"])
        if exp_day and p["day"] != exp_day:
            manifest_errors.append(f"part_day_mismatch:part{p['part']:03d} expected={exp_day} found={p['day']}")

    # Validate required external summary (with BOM decoding)
    if summary_path is not None and external_summary is None:
        try:
            external_summary = load_json_with_bom(summary_path)
        except Exception as exc:
            manifest_errors.append(f"unreadable_external_summary:{exc}")
            external_summary = None

    if require_summary:
        if summary_path is None or external_summary is None:
            manifest_errors.append(f"missing_required_external_summary:{expected_summary_name or session_id}")
        else:
            if external_summary.get("session_id") != session_id:
                manifest_errors.append(
                    f"external_summary_session_mismatch:expected={session_id} found={external_summary.get('session_id')}"
                )
            if external_summary.get("summary_phase") != "post_compression":
                manifest_errors.append(
                    f"external_summary_phase_invalid:expected=post_compression found={external_summary.get('summary_phase')}"
                )

    return primary, excluded, summary_path, external_summary, manifest_errors


def run_audit(
    in_dir: str,
    expected_manifest: dict,
    out_dir: str,
    keep_dedup_db: bool = True,
    progress_every: int = 200_000,
    quiet: bool = False,
) -> dict:
    """Execute single-pass streaming Stage 2A audit into a strictly fresh/empty out_dir."""
    # Correction B: Refuse if out_dir already contains ANY prior file or artifact (byte-for-byte preservation)
    if os.path.exists(out_dir):
        if not os.path.isdir(out_dir):
            raise FileExistsError(f"Output path exists and is not a directory: {out_dir}")
        existing_entries = os.listdir(out_dir)
        if existing_entries:
            raise FileExistsError(
                f"Refusing to run in non-empty output directory {out_dir} "
                f"(found {len(existing_entries)} existing item(s), e.g. {existing_entries[:5]}). "
                "Use a fresh --out-dir or --run-subdir."
            )
    else:
        os.makedirs(out_dir, exist_ok=False)

    session_id = expected_manifest["session_id"]
    in_progress_marker = os.path.join(out_dir, "AUDIT_IN_PROGRESS.json")
    complete_marker = os.path.join(out_dir, "AUDIT_COMPLETE.json")
    integrity_path = os.path.join(out_dir, "integrity_report.json")

    audit_start_utc = datetime.datetime.now(datetime.timezone.utc)
    t0_wall = time.monotonic()
    with open(in_progress_marker, "wt", encoding="utf-8") as f:
        json.dump({
            "audit_version": AUDIT_VERSION,
            "session_id": session_id,
            "started_utc": audit_start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "status": "in_progress",
        }, f, indent=2)

    primary, excluded, summary_path, external_summary, manifest_errors = discover_and_validate_manifest(
        in_dir, expected_manifest
    )
    if not primary:
        raise FileNotFoundError(f"No archives found for session {session_id!r} in {in_dir}")

    dedup_db_path = os.path.join(out_dir, "trade_dedup.sqlite")
    dedup = ExactTradeDeduplicator(dedup_db_path)
    anomalies = AnomalyCollector(os.path.join(out_dir, "anomaly_register_overflow.jsonl"))

    lifecycles = {
        "coinbase": VenueLifecycle("coinbase", COINBASE_REQUIRED_CHANNELS),
        "okx_us": VenueLifecycle("okx_us", OKX_REQUIRED_CHANNELS),
    }

    total_records = 0
    total_decompressed_bytes = 0
    total_compressed_bytes = 0
    malformed_lines = 0
    oversized_lines = 0
    gzip_errors: list[dict] = []
    session_id_mismatches = 0

    prev_seq: int | None = None
    local_seq_breaks = 0
    cross_archive_seq_breaks = 0
    prev_mono_ns: int | None = None
    prev_utc_ns: int | None = None
    prev_type: str | None = None
    mono_regressions = 0
    utc_regressions = 0
    wall_mono_drift_gt_250ms = 0
    max_abs_drift_ns = 0

    first_utc_ns: int | None = None
    last_utc_ns: int | None = None
    first_mono_ns: int | None = None
    last_mono_ns: int | None = None
    recorder_start_utc_ns: int | None = None
    recorder_start_mono_ns: int | None = None
    recorder_stop_utc_ns: int | None = None
    recorder_stop_mono_ns: int | None = None
    recorder_stop_line_bytes: int | None = None
    in_stream_stop_summary: dict | None = None

    cb_seq_by_gen: dict[int, int] = {}
    cb_unlogged_seq_gaps = 0
    cb_missing_seq_on_l2 = 0
    cb_missing_seq_on_control = 0
    okx_seq_by_gen_ch: dict[tuple[int, str], int] = {}
    okx_seq_stats: dict[str, dict[str, int]] = {}
    okx_missing_seq_on_book = 0
    okx_unlogged_regressions = 0

    exch_local_offset_hist = {"coinbase": LogHistogram(), "okx_us": LogHistogram()}
    exch_ts_regressions: dict[tuple[str, str], int] = {}
    last_exch_ts: dict[tuple[str, str], int] = {}

    daily_channels: dict[str, dict[str, int]] = {}
    daily_live_trades: dict[str, dict[str, int]] = {}
    daily_trade_msgs: dict[str, dict[str, int]] = {}
    daily_base_vol: dict[str, dict[str, Decimal]] = {}
    daily_quote_vol: dict[str, dict[str, Decimal]] = {}
    daily_interarrival: dict[tuple[str, str, str], LogHistogram] = {}
    last_ch_mono_ns: dict[tuple[str, str], int] = {}
    okx_agg_counts = {
        "messages": 0, "records": 0, "underlying_executions": 0,
        "records_with_count_gt1": 0, "max_count": 0,
    }
    cb_trade_msgs = {"snapshot_msgs": 0, "live_update_msgs": 0}
    event_type_counts: dict[str, int] = {}
    venue_channel_counts: dict[str, dict[str, int]] = {"coinbase": {}, "okx_us": {}}

    manifest_files: list[dict] = []

    try:
        for idx, finfo in enumerate(primary):
            fname = finfo["filename"]
            fpath = finfo["path"]
            is_gz = finfo["is_gz"]
            file_lines = 0
            file_decomp_bytes = 0
            file_seq_first: int | None = None
            file_seq_last: int | None = None
            file_gzip_ok = True
            file_err: str | None = None

            raw_fp = open(fpath, "rb")
            hreader = HashingReader(raw_fp)
            try:
                stream = gzip.GzipFile(fileobj=hreader, mode="rb") if is_gz else hreader
                line_no = 0
                while True:
                    try:
                        raw_line = stream.readline(MAX_RECORD_BYTES + 1)
                    except (gzip.BadGzipFile, EOFError, zlib.error, OSError) as exc:
                        file_gzip_ok = False
                        file_err = f"{type(exc).__name__}: {exc}"
                        gzip_errors.append({"archive": fname, "line_no": line_no + 1, "error": file_err})
                        anomalies.add_anomaly("gzip_error", fname, line_no + 1, None, detail={"error": file_err})
                        break
                    if not raw_line:
                        break
                    line_no += 1
                    file_lines += 1
                    total_records += 1
                    file_decomp_bytes += len(raw_line)
                    total_decompressed_bytes += len(raw_line)

                    if len(raw_line) > MAX_RECORD_BYTES and not raw_line.endswith(b"\n"):
                        oversized_lines += 1
                        anomalies.add_anomaly(
                            "oversized_record", fname, line_no, None,
                            detail={"max_record_bytes": MAX_RECORD_BYTES},
                            raw_excerpt=raw_line[:300].decode("utf-8", errors="replace"),
                        )
                        # Drain remainder of oversized line
                        while True:
                            chunk = stream.readline(MAX_RECORD_BYTES)
                            if not chunk or chunk.endswith(b"\n"):
                                file_decomp_bytes += len(chunk)
                                total_decompressed_bytes += len(chunk)
                                break
                            file_decomp_bytes += len(chunk)
                            total_decompressed_bytes += len(chunk)
                        continue

                    if progress_every and not quiet and (total_records % progress_every == 0):
                        dt = max(1e-6, time.monotonic() - t0_wall)
                        print(
                            f"[{dt:6.1f}s] {fname} | records={total_records:,} ({total_records/dt:,.0f}/s)",
                            file=sys.stderr,
                            flush=True,
                        )

                    try:
                        text_line = raw_line.decode("utf-8")
                        rec = json.loads(text_line)
                    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                        malformed_lines += 1
                        anomalies.add_anomaly(
                            "malformed_line", fname, line_no, None,
                            detail={"error": str(exc)},
                            raw_excerpt=raw_line[:300].decode("utf-8", errors="replace"),
                        )
                        continue

                    if not isinstance(rec, dict):
                        malformed_lines += 1
                        anomalies.add_anomaly("malformed_line", fname, line_no, None, detail={"error": "not a JSON object"})
                        continue

                    if rec.get("session_id") != session_id:
                        session_id_mismatches += 1
                        anomalies.add_anomaly("session_id_mismatch", fname, line_no, rec)

                    seq = rec.get("seq")
                    if isinstance(seq, int):
                        if file_seq_first is None:
                            file_seq_first = seq
                        file_seq_last = seq
                        if prev_seq is not None and seq != prev_seq + 1:
                            local_seq_breaks += 1
                            if file_lines == 1 and idx > 0:
                                cross_archive_seq_breaks += 1
                            anomalies.add_anomaly(
                                "local_seq_break", fname, line_no, rec,
                                detail={"expected": prev_seq + 1, "received": seq},
                            )
                        prev_seq = seq

                    t_utc = rec.get("t_utc_ns")
                    t_mono = rec.get("t_mono_ns")
                    t_type = rec.get("type", "unknown")
                    conn = rec.get("conn", "unknown")
                    gen = rec.get("conn_gen", 0)
                    ch = rec.get("channel")
                    event_type_counts[t_type] = event_type_counts.get(t_type, 0) + 1

                    # Correction A: Zero unsupported tolerance — every monotonic regression is flagged!
                    if isinstance(t_utc, int) and isinstance(t_mono, int):
                        if first_utc_ns is None:
                            first_utc_ns = t_utc
                            first_mono_ns = t_mono
                        last_utc_ns = t_utc
                        last_mono_ns = t_mono

                        if prev_mono_ns is not None and prev_utc_ns is not None:
                            d_mono = t_mono - prev_mono_ns
                            d_utc = t_utc - prev_utc_ns
                            drift = d_utc - d_mono
                            if abs(drift) > max_abs_drift_ns:
                                max_abs_drift_ns = abs(drift)
                            if abs(drift) > CLOCK_JUMP_THRESHOLD_NS:
                                wall_mono_drift_gt_250ms += 1
                            if d_mono < 0:
                                mono_regressions += 1
                                anomalies.add_anomaly(
                                    "mono_regression", fname, line_no, rec,
                                    detail={
                                        "prev_mono_ns": prev_mono_ns,
                                        "t_mono_ns": t_mono,
                                        "delta_ns": d_mono,
                                        "prev_type": prev_type,
                                    },
                                )
                            if d_utc < 0:
                                utc_regressions += 1
                        prev_mono_ns = t_mono
                        prev_utc_ns = t_utc
                        prev_type = t_type

                    if t_type == "recorder_start" and recorder_start_utc_ns is None:
                        recorder_start_utc_ns = t_utc
                        recorder_start_mono_ns = t_mono
                    elif t_type == "recorder_stop":
                        recorder_stop_utc_ns = t_utc
                        recorder_stop_mono_ns = t_mono
                        recorder_stop_line_bytes = len(raw_line)
                        in_stream_stop_summary = rec.get("data")

                    if t_type in LIFECYCLE_TYPES:
                        anomalies.observe_lifecycle(rec, fname, line_no)
                    if conn in lifecycles:
                        lifecycles[conn].on_event(rec)

                    if t_type in ("parse_error", "seq_gap", "sub_error", "clock_jump", "compress_error"):
                        anomalies.add_anomaly(t_type, fname, line_no, rec)
                    elif t_type == "state_invalid" and (rec.get("data") or {}).get("reason") == "init_timeout":
                        anomalies.add_anomaly("init_timeout", fname, line_no, rec)

                    if t_type != "ws_in" or conn not in ("coinbase", "okx_us"):
                        continue

                    anomalies.observe_ws_in(rec, fname, line_no)

                    day_str = _utc_day_str(t_utc) if isinstance(t_utc, int) else finfo["day"]
                    ch_key = str(ch or "unknown")
                    venue_channel_counts[conn][ch_key] = venue_channel_counts[conn].get(ch_key, 0) + 1
                    dc = daily_channels.setdefault(day_str, {})
                    dc[f"{conn}:{ch_key}"] = dc.get(f"{conn}:{ch_key}", 0) + 1

                    if isinstance(t_mono, int):
                        prev_ch_m = last_ch_mono_ns.get((conn, ch_key))
                        if prev_ch_m is not None and t_mono >= prev_ch_m:
                            dt_ms = (t_mono - prev_ch_m) / 1e6
                            daily_interarrival.setdefault((day_str, conn, ch_key), LogHistogram()).add(dt_ms)
                        last_ch_mono_ns[(conn, ch_key)] = t_mono

                    raw_str = rec.get("raw")
                    if not isinstance(raw_str, str):
                        continue
                    try:
                        payload = json.loads(raw_str)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(payload, dict):
                        continue

                    if conn == "coinbase":
                        sn = payload.get("sequence_num")
                        if isinstance(sn, int) and not isinstance(sn, bool):
                            prev_sn = cb_seq_by_gen.get(gen)
                            if prev_sn is not None and sn != prev_sn + 1:
                                cb_unlogged_seq_gaps += 1
                                anomalies.add_anomaly(
                                    "cb_seq_gap_detected", fname, line_no, rec,
                                    detail={"conn_gen": gen, "expected": prev_sn + 1, "received": sn},
                                )
                            cb_seq_by_gen[gen] = sn
                        else:
                            if ch == "l2_data":
                                cb_missing_seq_on_l2 += 1
                                anomalies.add_anomaly("cb_missing_seq_on_l2", fname, line_no, rec)
                            else:
                                cb_missing_seq_on_control += 1

                        ex_ns = _parse_rfc3339_ns(payload.get("timestamp"))
                        if ex_ns is not None and isinstance(t_utc, int):
                            off_ms = (t_utc - ex_ns) / 1e6
                            if off_ms >= 0:
                                exch_local_offset_hist["coinbase"].add(off_ms)
                            prev_ex = last_exch_ts.get(("coinbase", ch_key))
                            if prev_ex is not None and ex_ns < prev_ex:
                                exch_ts_regressions[("coinbase", ch_key)] = exch_ts_regressions.get(("coinbase", ch_key), 0) + 1
                            last_exch_ts[("coinbase", ch_key)] = ex_ns

                        if ch == "market_trades":
                            for ev in payload.get("events", []) or []:
                                if not isinstance(ev, dict):
                                    continue
                                ev_t = ev.get("type")
                                is_snap = ev_t == "snapshot"
                                if is_snap:
                                    cb_trade_msgs["snapshot_msgs"] += 1
                                elif ev_t == "update":
                                    cb_trade_msgs["live_update_msgs"] += 1
                                    daily_trade_msgs.setdefault(day_str, {})["coinbase"] = (
                                        daily_trade_msgs.setdefault(day_str, {}).get("coinbase", 0) + 1
                                    )
                                for tr in ev.get("trades", []) or []:
                                    if not isinstance(tr, dict):
                                        continue
                                    tid = tr.get("trade_id")
                                    if tid is None:
                                        continue
                                    p_s = str(tr.get("price", ""))
                                    q_s = str(tr.get("size", ""))
                                    s_s = str(tr.get("side", ""))
                                    prod = str(tr.get("product_id", "USDT-USDC"))
                                    first_live, conflict = dedup.record_trade(
                                        "coinbase", prod, str(tid), is_snap, t_utc, p_s, q_s, s_s,
                                        context_ref={"archive": fname, "line_no": line_no, "seq": seq},
                                    )
                                    if conflict:
                                        anomalies.add_anomaly(
                                            "trade_payload_conflict", fname, line_no, rec,
                                            detail={"venue": "coinbase", "trade_id": str(tid)},
                                        )
                                    if first_live:
                                        daily_live_trades.setdefault(day_str, {})["coinbase"] = (
                                            daily_live_trades.setdefault(day_str, {}).get("coinbase", 0) + 1
                                        )
                                        dp, dq = _parse_dec(p_s), _parse_dec(q_s)
                                        if dp is not None and dq is not None:
                                            bv = daily_base_vol.setdefault(day_str, {})
                                            qv = daily_quote_vol.setdefault(day_str, {})
                                            bv["coinbase"] = bv.get("coinbase", Decimal(0)) + dq
                                            qv["coinbase"] = qv.get("coinbase", Decimal(0)) + (dp * dq)

                    elif conn == "okx_us":
                        data_list = payload.get("data")
                        if not isinstance(data_list, list):
                            continue
                        if ch == "trades":
                            okx_agg_counts["messages"] += 1
                            daily_trade_msgs.setdefault(day_str, {})["okx_us"] = (
                                daily_trade_msgs.setdefault(day_str, {}).get("okx_us", 0) + 1
                            )
                        inst_arg = (payload.get("arg") or {}).get("instId", "USDC-USDT")
                        for entry in data_list:
                            if not isinstance(entry, dict):
                                continue
                            sid = entry.get("seqId")
                            if isinstance(sid, int) and not isinstance(sid, bool) and ch:
                                st = okx_seq_stats.setdefault(
                                    ch_key, {"count": 0, "plus1": 0, "jump_gt1": 0, "repeat": 0, "regress": 0}
                                )
                                st["count"] += 1
                                prev_sid = okx_seq_by_gen_ch.get((gen, ch_key))
                                if prev_sid is not None:
                                    if sid == prev_sid:
                                        st["repeat"] += 1
                                    elif sid == prev_sid + 1:
                                        st["plus1"] += 1
                                    elif sid > prev_sid + 1:
                                        st["jump_gt1"] += 1
                                    else:
                                        st["regress"] += 1
                                        okx_unlogged_regressions += 1
                                        anomalies.add_anomaly(
                                            "okx_seq_regression_detected", fname, line_no, rec,
                                            detail={"conn_gen": gen, "channel": ch_key, "prev": prev_sid, "received": sid},
                                        )
                                okx_seq_by_gen_ch[(gen, ch_key)] = sid
                            elif ch in ("bbo-tbt", "books5"):
                                okx_missing_seq_on_book += 1
                                anomalies.add_anomaly("okx_missing_seq_on_book", fname, line_no, rec)

                            ts_ms = entry.get("ts")
                            if ts_ms is not None and isinstance(t_utc, int):
                                try:
                                    ex_ns = int(ts_ms) * 1_000_000
                                    off_ms = (t_utc - ex_ns) / 1e6
                                    if off_ms >= 0:
                                        exch_local_offset_hist["okx_us"].add(off_ms)
                                    prev_ex = last_exch_ts.get(("okx_us", ch_key))
                                    if prev_ex is not None and ex_ns < prev_ex:
                                        exch_ts_regressions[("okx_us", ch_key)] = exch_ts_regressions.get(("okx_us", ch_key), 0) + 1
                                    last_exch_ts[("okx_us", ch_key)] = ex_ns
                                except (ValueError, TypeError):
                                    pass

                            if ch == "trades":
                                okx_agg_counts["records"] += 1
                                c_raw = entry.get("count", "1")
                                try:
                                    c_int = max(1, int(c_raw))
                                except (ValueError, TypeError):
                                    c_int = 1
                                okx_agg_counts["underlying_executions"] += c_int
                                if c_int > 1:
                                    okx_agg_counts["records_with_count_gt1"] += 1
                                if c_int > okx_agg_counts["max_count"]:
                                    okx_agg_counts["max_count"] = c_int

                                tid = entry.get("tradeId")
                                if tid is None:
                                    continue
                                p_s = str(entry.get("px", ""))
                                q_s = str(entry.get("sz", ""))
                                s_s = str(entry.get("side", ""))
                                inst = str(entry.get("instId", inst_arg))
                                first_live, conflict = dedup.record_trade(
                                    "okx_us", inst, str(tid), False, t_utc, p_s, q_s, s_s,
                                    context_ref={"archive": fname, "line_no": line_no, "seq": seq},
                                )
                                if conflict:
                                    anomalies.add_anomaly(
                                        "trade_payload_conflict", fname, line_no, rec,
                                        detail={"venue": "okx_us", "trade_id": str(tid)},
                                    )
                                if first_live:
                                    daily_live_trades.setdefault(day_str, {})["okx_us"] = (
                                        daily_live_trades.setdefault(day_str, {}).get("okx_us", 0) + 1
                                    )
                                    dp, dq = _parse_dec(p_s), _parse_dec(q_s)
                                    if dp is not None and dq is not None:
                                        bv = daily_base_vol.setdefault(day_str, {})
                                        qv = daily_quote_vol.setdefault(day_str, {})
                                        bv["okx_us"] = bv.get("okx_us", Decimal(0)) + dq
                                        qv["okx_us"] = qv.get("okx_us", Decimal(0)) + (dp * dq)

                if is_gz and file_gzip_ok:
                    while raw_fp.read(1 << 20):
                        pass
            finally:
                raw_fp.close()

            exact_sha = hreader.hexdigest() if (file_gzip_ok and hreader.bytes_read == finfo["size_bytes"]) else _file_sha256(fpath)
            total_compressed_bytes += finfo["size_bytes"]
            manifest_files.append({
                "filename": fname,
                "day": finfo["day"],
                "part": finfo["part"],
                "is_gz": is_gz,
                "compressed_bytes": finfo["size_bytes"],
                "decompressed_bytes": file_decomp_bytes,
                "sha256": exact_sha,
                "line_count": file_lines,
                "seq_first": file_seq_first,
                "seq_last": file_seq_last,
                "gzip_crc_ok": file_gzip_ok,
                "error": file_err,
            })

        span_start_mono = recorder_start_mono_ns if recorder_start_mono_ns is not None else (first_mono_ns or 0)
        span_end_mono = recorder_stop_mono_ns if recorder_stop_mono_ns is not None else (last_mono_ns or span_start_mono)
        span_start_utc = recorder_start_utc_ns if recorder_start_utc_ns is not None else (first_utc_ns or 0)
        span_end_utc = recorder_stop_utc_ns if recorder_stop_utc_ns is not None else (last_utc_ns or span_start_utc)
        boundary_basis = (
            "recorder_start_to_recorder_stop"
            if (recorder_start_mono_ns is not None and recorder_stop_mono_ns is not None)
            else "first_to_last_observed_event_approximate"
        )

        for v in lifecycles.values():
            v.finalize(span_end_mono, span_end_utc)

        elapsed_mono_s = max(0.0, (span_end_mono - span_start_mono) / 1e9)
        elapsed_utc_s = max(0.0, (span_end_utc - span_start_utc) / 1e9)

        cb_lc = lifecycles["coinbase"]
        okx_lc = lifecycles["okx_us"]

        cb_conn_s = total_interval_ns(cb_lc.connected_intervals) / 1e9
        okx_conn_s = total_interval_ns(okx_lc.connected_intervals) / 1e9
        cb_usable_s = total_interval_ns(cb_lc.usable_intervals) / 1e9
        okx_usable_s = total_interval_ns(okx_lc.usable_intervals) / 1e9
        cb_unknown_s = total_interval_ns(cb_lc.unknown_intervals) / 1e9
        okx_unknown_s = total_interval_ns(okx_lc.unknown_intervals) / 1e9

        simul_usable_iv = intersect_intervals(cb_lc.usable_intervals, okx_lc.usable_intervals)
        simul_usable_s = total_interval_ns(simul_usable_iv) / 1e9
        simul_usable_pct = (100.0 * simul_usable_s / elapsed_mono_s) if elapsed_mono_s > 0 else 0.0

        cb_outage_iv = [(o["start_mono_ns"], o["end_mono_ns"]) for o in cb_lc.outages]
        okx_outage_iv = [(o["start_mono_ns"], o["end_mono_ns"]) for o in okx_lc.outages]
        overlap_outage_iv = intersect_intervals(cb_outage_iv, okx_outage_iv)
        overlap_outage_s = total_interval_ns(overlap_outage_iv) / 1e9

        all_outages = sorted(cb_lc.outages + okx_lc.outages, key=lambda o: o["start_mono_ns"])
        for o in all_outages:
            other_iv = okx_outage_iv if o["venue"] == "coinbase" else cb_outage_iv
            ov_ns = clip_intervals_ns(other_iv, o["start_mono_ns"], o["end_mono_ns"])
            o["overlaps_other_venue_s"] = round(ov_ns / 1e9, 4)

        all_days = sorted(set(daily_channels.keys()) | {f["day"] for f in manifest_files})
        anchor_offset_ns = span_start_mono - span_start_utc
        daily_rows: list[dict] = []
        for day_str in all_days:
            d0 = datetime.datetime.strptime(day_str, "%Y-%m-%d").replace(tzinfo=datetime.timezone.utc)
            d0_utc_ns = int(d0.timestamp()) * 1_000_000_000
            d1_utc_ns = d0_utc_ns + 86_400_000_000_000
            lo_utc = max(d0_utc_ns, span_start_utc)
            hi_utc = min(d1_utc_ns, span_end_utc)
            covered_s = max(0.0, (hi_utc - lo_utc) / 1e9)
            covered_h = covered_s / 3600.0
            is_partial = covered_s < 86_395.0

            lo_mono = lo_utc + anchor_offset_ns
            hi_mono = hi_utc + anchor_offset_ns
            d_cb_usable = clip_intervals_ns(cb_lc.usable_intervals, lo_mono, hi_mono) / 1e9
            d_okx_usable = clip_intervals_ns(okx_lc.usable_intervals, lo_mono, hi_mono) / 1e9
            d_sim_usable = clip_intervals_ns(simul_usable_iv, lo_mono, hi_mono) / 1e9
            d_cb_out = clip_intervals_ns(cb_outage_iv, lo_mono, hi_mono) / 1e9
            d_okx_out = clip_intervals_ns(okx_outage_iv, lo_mono, hi_mono) / 1e9

            dc = daily_channels.get(day_str, {})
            dlt = daily_live_trades.get(day_str, {})
            dbv = daily_base_vol.get(day_str, {})
            dqv = daily_quote_vol.get(day_str, {})
            cb_l2_n = dc.get("coinbase:l2_data", 0)
            okx_bbo_n = dc.get("okx_us:bbo-tbt", 0)
            okx_b5_n = dc.get("okx_us:books5", 0)
            cb_tr_n = dlt.get("coinbase", 0)
            okx_tr_n = dlt.get("okx_us", 0)

            daily_rows.append({
                "utc_day": day_str,
                "is_partial_day": is_partial,
                "covered_hours": round(covered_h, 4),
                "cb_usable_pct": round(100.0 * d_cb_usable / covered_s, 4) if covered_s > 0 else 0.0,
                "okx_usable_pct": round(100.0 * d_okx_usable / covered_s, 4) if covered_s > 0 else 0.0,
                "simul_usable_pct": round(100.0 * d_sim_usable / covered_s, 4) if covered_s > 0 else 0.0,
                "cb_outage_s": round(d_cb_out, 3),
                "okx_outage_s": round(d_okx_out, 3),
                "cb_heartbeats": dc.get("coinbase:heartbeats", 0),
                "cb_l2_msgs": cb_l2_n,
                "cb_l2_per_hr": round(cb_l2_n / covered_h, 1) if covered_h > 0 else 0.0,
                "cb_market_trades_msgs": dc.get("coinbase:market_trades", 0),
                "cb_unique_live_trades": cb_tr_n,
                "cb_live_trades_per_hr": round(cb_tr_n / covered_h, 1) if covered_h > 0 else 0.0,
                "cb_base_vol_usdt": str(round(dbv.get("coinbase", Decimal(0)), 4)),
                "cb_quote_vol_usdc": str(round(dqv.get("coinbase", Decimal(0)), 4)),
                "okx_bbo_msgs": okx_bbo_n,
                "okx_bbo_per_hr": round(okx_bbo_n / covered_h, 1) if covered_h > 0 else 0.0,
                "okx_books5_msgs": okx_b5_n,
                "okx_books5_per_hr": round(okx_b5_n / covered_h, 1) if covered_h > 0 else 0.0,
                "okx_trades_msgs": dc.get("okx_us:trades", 0),
                "okx_unique_live_trades": okx_tr_n,
                "okx_live_trades_per_hr": round(okx_tr_n / covered_h, 1) if covered_h > 0 else 0.0,
                "okx_base_vol_usdc": str(round(dbv.get("okx_us", Decimal(0)), 4)),
                "okx_quote_vol_usdt": str(round(dqv.get("okx_us", Decimal(0)), 4)),
                "cb_l2_interarrival_p50_le_ms": (
                    daily_interarrival[(day_str, "coinbase", "l2_data")].quantile_upper_bound(0.50)
                    if (day_str, "coinbase", "l2_data") in daily_interarrival else None
                ),
                "okx_bbo_interarrival_p50_le_ms": (
                    daily_interarrival[(day_str, "okx_us", "bbo-tbt")].quantile_upper_bound(0.50)
                    if (day_str, "okx_us", "bbo-tbt") in daily_interarrival else None
                ),
            })

        trade_dedup_stats = dedup.finalize_stats()
        anomalies.close()

        reconciliation = _build_reconciliation(
            session_id=session_id,
            expected_manifest=expected_manifest,
            manifest_files=manifest_files,
            total_records=total_records,
            total_decompressed_bytes=total_decompressed_bytes,
            recorder_stop_line_bytes=recorder_stop_line_bytes,
            cb_lc=cb_lc,
            okx_lc=okx_lc,
            cb_conn_s=cb_conn_s,
            okx_conn_s=okx_conn_s,
            cb_usable_s=cb_usable_s,
            okx_usable_s=okx_usable_s,
            trade_dedup_stats=trade_dedup_stats,
            event_type_counts=event_type_counts,
            venue_channel_counts=venue_channel_counts,
            in_stream_stop_summary=in_stream_stop_summary,
            external_summary=external_summary,
        )

        # Four-part acceptance gate
        phys_ok = (
            len(manifest_errors) == 0
            and len(gzip_errors) == 0
            and malformed_lines == 0
            and oversized_lines == 0
            and session_id_mismatches == 0
        )
        seq_ok = (
            local_seq_breaks == 0
            and mono_regressions == 0
            and cb_unlogged_seq_gaps == 0
            and cb_missing_seq_on_l2 == 0
            and okx_missing_seq_on_book == 0
            and okx_unlogged_regressions == 0
        )
        cov_ok = (
            simul_usable_pct >= PROVISIONAL_COVERAGE_THRESHOLD_PCT
            and cb_unknown_s == 0.0
            and okx_unknown_s == 0.0
        )
        reconcile_ok = len(reconciliation["unexplained_mismatches"]) == 0
        if phys_ok and seq_ok and cov_ok and reconcile_ok:
            overall = "PASS_WITH_DOCUMENTED_LIMITATIONS"
        else:
            overall = "FAIL"

        verdicts = {
            "physical_archive_integrity": "PASS" if phys_ok else "FAIL",
            "record_and_sequence_integrity": "PASS" if seq_ok else "FAIL",
            "lifecycle_coverage_adequacy": "PASS" if cov_ok else "FAIL",
            "summary_reconciliation": "PASS" if reconcile_ok else "FAIL",
            "overall_stage2a_readiness": overall,
            "provisional_coverage_threshold_pct": PROVISIONAL_COVERAGE_THRESHOLD_PCT,
            "note": (
                "A passing Stage 2A audit authorizes consideration of Stage 2B order-book reconstruction only; "
                "it does not establish executable or profitable arbitrage."
            ),
        }

        runtime_s = round(time.monotonic() - t0_wall, 3)
        peak_rss, peak_rss_err = _peak_rss_mb()
        audit_end_utc = datetime.datetime.now(datetime.timezone.utc)

        manifest = {
            "audit_version": AUDIT_VERSION,
            "audit_script_sha256": _file_sha256(__file__),
            "session_id": session_id,
            "expected_manifest": expected_manifest,
            "manifest_errors": manifest_errors,
            "input_dir": os.path.abspath(in_dir),
            "external_summary_path": summary_path,
            "external_summary_sha256": _file_sha256(summary_path) if summary_path else None,
            "primary_archive_count": len(manifest_files),
            "total_compressed_bytes": total_compressed_bytes,
            "total_decompressed_bytes": total_decompressed_bytes,
            "total_records": total_records,
            "primary_files": manifest_files,
            "excluded_files": excluded,
        }

        integrity_report = {
            "audit_version": AUDIT_VERSION,
            "audit_script_sha256": manifest["audit_script_sha256"],
            "session_id": session_id,
            "execution": {
                "started_utc": audit_start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "completed_utc": audit_end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "runtime_s": runtime_s,
                "peak_rss_mb": peak_rss,
                "peak_rss_error": peak_rss_err,
                "keep_dedup_db": keep_dedup_db,
                "dedup_db_path": dedup_db_path if keep_dedup_db else None,
            },
            "verdicts": verdicts,
            "physical_integrity": {
                "manifest_errors": manifest_errors,
                "gzip_errors": gzip_errors,
                "malformed_lines": malformed_lines,
                "oversized_lines": oversized_lines,
                "session_id_mismatches": session_id_mismatches,
                "total_records": total_records,
                "total_compressed_bytes": total_compressed_bytes,
                "total_decompressed_bytes": total_decompressed_bytes,
            },
            "timestamp_and_sequence": {
                "boundary_basis": boundary_basis,
                "start_utc": _utc_iso(span_start_utc),
                "end_utc": _utc_iso(span_end_utc),
                "elapsed_mono_s": round(elapsed_mono_s, 4),
                "elapsed_utc_s": round(elapsed_utc_s, 4),
                "mono_minus_utc_s": round(elapsed_mono_s - elapsed_utc_s, 4),
                "local_seq_breaks": local_seq_breaks,
                "cross_archive_seq_breaks": cross_archive_seq_breaks,
                "mono_regressions": mono_regressions,
                "utc_regressions": utc_regressions,
                "wall_mono_drift_gt_250ms": wall_mono_drift_gt_250ms,
                "max_abs_drift_ms": round(max_abs_drift_ns / 1e6, 3),
                "coinbase_unlogged_seq_gaps": cb_unlogged_seq_gaps,
                "coinbase_missing_seq_on_l2": cb_missing_seq_on_l2,
                "coinbase_missing_seq_on_control": cb_missing_seq_on_control,
                "okx_seq_stats_by_channel": okx_seq_stats,
                "okx_missing_seq_on_book": okx_missing_seq_on_book,
                "okx_unlogged_regressions": okx_unlogged_regressions,
                "exchange_vs_local_offset_ms": {
                    "coinbase": exch_local_offset_hist["coinbase"].summary(),
                    "okx_us": exch_local_offset_hist["okx_us"].summary(),
                },
                "exchange_ts_regressions": {f"{k[0]}:{k[1]}": v for k, v in sorted(exch_ts_regressions.items())},
            },
            "coverage_and_lifecycle": {
                "denominator_s": round(elapsed_mono_s, 4),
                "boundary_basis": boundary_basis,
                "simultaneous_usable_s": round(simul_usable_s, 4),
                "simultaneous_usable_pct": round(simul_usable_pct, 4),
                "overlapping_outage_count": len(overlap_outage_iv),
                "overlapping_outage_s": round(overlap_outage_s, 4),
                "coinbase": {
                    "connected_s": round(cb_conn_s, 4),
                    "connected_pct": round(100.0 * cb_conn_s / elapsed_mono_s, 4) if elapsed_mono_s > 0 else 0.0,
                    "usable_s": round(cb_usable_s, 4),
                    "usable_pct": round(100.0 * cb_usable_s / elapsed_mono_s, 4) if elapsed_mono_s > 0 else 0.0,
                    "unknown_s": round(cb_unknown_s, 4),
                    "reconnects": cb_lc.reconnect_count,
                    "disconnect_reasons": cb_lc.disconnect_counts,
                    "init_timeouts": cb_lc.init_timeouts,
                    "init_timeout_invalidation_events": cb_lc.init_timeout_invalidation_events,
                    "init_timeout_duplicate_invalidations": cb_lc.init_timeout_duplicate_invalidations,
                    "init_timeouts_before_usable": cb_lc.init_timeouts_before_usable,
                    "init_timeouts_after_usable": cb_lc.init_timeouts_after_usable,
                    "incomplete_init_timeout_lifecycles": cb_lc.incomplete_init_timeout_lifecycles,
                    "init_failures_before_usable": cb_lc.init_failures_before_usable,
                    "snapshot_recoveries": cb_lc.snapshot_recoveries,
                    "unsolicited_or_repeated_snapshots": cb_lc.unsolicited_or_repeated_snapshots,
                    "repeated_snapshot_lost_usability": cb_lc.repeated_snapshot_lost_usability,
                    "duplicate_invalidations": cb_lc.duplicate_invalidations,
                    "outage_duration_stats": _quantiles_from_list([o["outage_s"] for o in cb_lc.outages]),
                    "recovery_duration_stats": _quantiles_from_list(cb_lc.recovery_durations_s),
                },
                "okx_us": {
                    "connected_s": round(okx_conn_s, 4),
                    "connected_pct": round(100.0 * okx_conn_s / elapsed_mono_s, 4) if elapsed_mono_s > 0 else 0.0,
                    "usable_s": round(okx_usable_s, 4),
                    "usable_pct": round(100.0 * okx_usable_s / elapsed_mono_s, 4) if elapsed_mono_s > 0 else 0.0,
                    "unknown_s": round(okx_unknown_s, 4),
                    "reconnects": okx_lc.reconnect_count,
                    "disconnect_reasons": okx_lc.disconnect_counts,
                    "init_timeouts": okx_lc.init_timeouts,
                    "init_timeout_invalidation_events": okx_lc.init_timeout_invalidation_events,
                    "init_timeout_duplicate_invalidations": okx_lc.init_timeout_duplicate_invalidations,
                    "init_timeouts_before_usable": okx_lc.init_timeouts_before_usable,
                    "init_timeouts_after_usable": okx_lc.init_timeouts_after_usable,
                    "incomplete_init_timeout_lifecycles": okx_lc.incomplete_init_timeout_lifecycles,
                    "init_failures_before_usable": okx_lc.init_failures_before_usable,
                    "snapshot_recoveries": okx_lc.snapshot_recoveries,
                    "unsolicited_or_repeated_snapshots": okx_lc.unsolicited_or_repeated_snapshots,
                    "repeated_snapshot_lost_usability": okx_lc.repeated_snapshot_lost_usability,
                    "duplicate_invalidations": okx_lc.duplicate_invalidations,
                    "outage_duration_stats": _quantiles_from_list([o["outage_s"] for o in okx_lc.outages]),
                    "recovery_duration_stats": _quantiles_from_list(okx_lc.recovery_durations_s),
                },
            },
            "trade_integrity": {
                "exact_dedup_by_venue": trade_dedup_stats,
                "coinbase_market_trades_msgs": cb_trade_msgs,
                "okx_aggregated_trade_stats": okx_agg_counts,
                "unit_conventions": {
                    "coinbase_USDT_USDC": "base=USDT, quote=USDC, side=MAKER side (BUY=bid hit, SELL=ask lifted)",
                    "okx_us_USDC_USDT": "base=USDC, quote=USDT, side=TAKER/AGGRESSOR side (sz is total aggregated base qty; never multiplied by count)",
                },
            },
            "reconciliation": reconciliation,
            "anomaly_summary": {
                "recorded_in_register": len(anomalies.items),
                "overflow_streamed": anomalies.overflow_count,
                "counts_by_kind": _count_by_key(anomalies.items, "kind"),
            },
            "event_type_counts": event_type_counts,
            "venue_channel_counts": venue_channel_counts,
        }

        _write_json(os.path.join(out_dir, "manifest.json"), manifest)
        _write_json(integrity_path, integrity_report)
        _write_json(
            os.path.join(out_dir, "anomaly_register.json"),
            {
                "session_id": session_id,
                "in_memory_count": len(anomalies.items),
                "overflow_count": anomalies.overflow_count,
                "overflow_file": "anomaly_register_overflow.jsonl" if anomalies.overflow_count else None,
                "anomalies": anomalies.items,
            },
        )
        _write_csv(os.path.join(out_dir, "daily_activity_coverage.csv"), daily_rows)
        _write_csv(os.path.join(out_dir, "outages_and_recoveries.csv"), all_outages)
        _write_markdown_report(
            os.path.join(out_dir, "audit_report.md"),
            manifest,
            integrity_report,
            daily_rows,
            anomalies.items,
        )

        dedup.close()
        if not keep_dedup_db and os.path.exists(dedup_db_path):
            os.remove(dedup_db_path)

        # AUD-010: Completed artifact inventory excludes transient markers / .tmp files
        completed_outputs = sorted(
            {
                name
                for name in os.listdir(out_dir)
                if name != "AUDIT_IN_PROGRESS.json" and not name.endswith(".tmp")
            }
            | {"AUDIT_COMPLETE.json"}
        )
        tmp_complete = complete_marker + ".tmp"
        with open(tmp_complete, "wt", encoding="utf-8") as f:
            json.dump({
                "status": "completed",
                "audit_version": AUDIT_VERSION,
                "session_id": session_id,
                "completed_utc": audit_end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "overall_stage2a_readiness": overall,
                "outputs": completed_outputs,
            }, f, indent=2)
        os.replace(tmp_complete, complete_marker)
        if os.path.exists(in_progress_marker):
            os.remove(in_progress_marker)
        return integrity_report
    except BaseException:
        dedup.close()
        anomalies.close()
        raise


def _count_by_key(items: list[dict], key: str) -> dict[str, int]:
    out: dict[str, int] = {}
    for it in items:
        v = str(it.get(key))
        out[v] = out.get(v, 0) + 1
    return out


def _build_reconciliation(
    session_id: str,
    expected_manifest: dict,
    manifest_files: list[dict],
    total_records: int,
    total_decompressed_bytes: int,
    recorder_stop_line_bytes: int | None,
    cb_lc: VenueLifecycle,
    okx_lc: VenueLifecycle,
    cb_conn_s: float,
    okx_conn_s: float,
    cb_usable_s: float,
    okx_usable_s: float,
    trade_dedup_stats: dict,
    event_type_counts: dict,
    venue_channel_counts: dict,
    in_stream_stop_summary: dict | None,
    external_summary: dict | None,
) -> dict:
    mismatches: list[dict] = []
    notes: list[str] = []
    require_ext = bool(expected_manifest.get("require_external_summary", True))

    def _require_cmp(source: str, obj: dict, field: str, audited, tol: float = 0.0):
        if field not in obj or obj[field] is None:
            mismatches.append({"source": source, "field": field, "error": "missing_required_field", "audited": audited})
            return
        reported = obj[field]
        if isinstance(reported, (int, float)) and isinstance(audited, (int, float)):
            diff = audited - reported
            if abs(diff) > tol:
                mismatches.append({
                    "source": source, "field": field, "reported": reported,
                    "audited": audited, "diff": round(diff, 4) if isinstance(diff, float) else diff,
                })
        elif reported != audited:
            mismatches.append({"source": source, "field": field, "reported": reported, "audited": audited})

    if require_ext and external_summary is None:
        mismatches.append({"source": "external_post_compression", "field": "*", "error": "missing_required_external_summary"})
    elif external_summary is not None:
        _require_cmp("external_post_compression", external_summary, "session_id", session_id)
        _require_cmp("external_post_compression", external_summary, "summary_phase", "post_compression")
        _require_cmp("external_post_compression", external_summary, "total_events", total_records)
        _require_cmp("external_post_compression", external_summary, "bytes_written", total_decompressed_bytes)
        _require_cmp("external_post_compression", external_summary, "clock_jumps", event_type_counts.get("clock_jump", 0))
        # Validate archive inventory counts in post_compression summary
        if "closed_files" not in external_summary or not isinstance(external_summary["closed_files"], list):
            mismatches.append({"source": "external_post_compression", "field": "closed_files", "error": "missing_required_field"})
        elif len(external_summary["closed_files"]) != len(manifest_files):
            mismatches.append({
                "source": "external_post_compression", "field": "closed_files_count",
                "reported": len(external_summary["closed_files"]), "audited": len(manifest_files),
            })
        if expected_manifest.get("require_gzip", True):
            if "compressed_files" not in external_summary or not isinstance(external_summary["compressed_files"], list):
                mismatches.append({"source": "external_post_compression", "field": "compressed_files", "error": "missing_required_field"})
            elif len(external_summary["compressed_files"]) != len(manifest_files):
                mismatches.append({
                    "source": "external_post_compression", "field": "compressed_files_count",
                    "reported": len(external_summary["compressed_files"]), "audited": len(manifest_files),
                })

        # Non-reconstructable top-level counters: check presence only
        for nr_field in ("write_failures", "compression_failures"):
            if nr_field not in external_summary:
                mismatches.append({"source": "external_post_compression", "field": nr_field, "error": "missing_required_field"})

        venues = external_summary.get("venues")
        if not isinstance(venues, dict):
            mismatches.append({"source": "external_post_compression", "field": "venues", "error": "missing_required_field"})
        else:
            for vname, vlc, vconn_s, vusable_s in (
                ("coinbase", cb_lc, cb_conn_s, cb_usable_s),
                ("okx_us", okx_lc, okx_conn_s, okx_usable_s),
            ):
                if vname not in venues or not isinstance(venues[vname], dict):
                    mismatches.append({"source": "external_post_compression", "field": f"venues.{vname}", "error": "missing_required_field"})
                    continue
                vobj = venues[vname]
                src = f"external.{vname}"
                _require_cmp(src, vobj, "reconnects", vlc.reconnect_count)
                _require_cmp(src, vobj, "init_timeouts", vlc.init_timeouts)
                _require_cmp(src, vobj, "snapshot_recoveries", vlc.snapshot_recoveries)
                _require_cmp(src, vobj, "parse_errors", vlc.parse_errors)
                _require_cmp(src, vobj, "seq_gaps", vlc.seq_gaps)
                _require_cmp(src, vobj, "sub_errors", vlc.sub_errors)
                _require_cmp(src, vobj, "sub_acks", vlc.sub_acks)
                _require_cmp(src, vobj, "channels", venue_channel_counts[vname])
                _require_cmp(src, vobj, "duplicate_trades", trade_dedup_stats[vname]["reproduced_bounded_cache_duplicates"])
                _require_cmp(src, vobj, "initial_trade_snapshots", trade_dedup_stats[vname]["reproduced_initial_snapshot_trades"])
                _require_cmp(src, vobj, "uptime_s", round(vconn_s, 2), tol=DURATION_RECONCILE_TOL_S)
                _require_cmp(src, vobj, "usable_s", round(vusable_s, 2), tol=DURATION_RECONCILE_TOL_S)

    # Exact in-stream pre_compression recorder_stop reconciliation
    if in_stream_stop_summary is None:
        mismatches.append({"source": "in_stream_pre_compression", "field": "recorder_stop", "error": "missing_recorder_stop_event"})
    else:
        _require_cmp("in_stream_pre_compression", in_stream_stop_summary, "session_id", session_id)
        _require_cmp("in_stream_pre_compression", in_stream_stop_summary, "summary_phase", "pre_compression")
        # ws_record.py passes include_pending_stop_event=True -> exact match to total_records
        _require_cmp("in_stream_pre_compression", in_stream_stop_summary, "total_events", total_records)
        # bytes_written in pre_compression is computed BEFORE writing recorder_stop -> exact diff = len(recorder_stop line)!
        if recorder_stop_line_bytes is not None:
            expected_pre_bytes = total_decompressed_bytes - recorder_stop_line_bytes
            _require_cmp("in_stream_pre_compression", in_stream_stop_summary, "bytes_written", expected_pre_bytes)
            notes.append(
                f"Exact pre_compression vs post_compression byte delta = {recorder_stop_line_bytes} B (length of final recorder_stop line)."
            )

    return {
        "external_summary_present": external_summary is not None,
        "in_stream_stop_summary_present": in_stream_stop_summary is not None,
        "duration_tolerance_s": DURATION_RECONCILE_TOL_S,
        "duration_tolerance_basis": "Accounts for monotonic delta between conn_close, end_mono, and 2-decimal rounding.",
        "unreconstructable_counters": {
            "write_failures": "Disk write OSError aborts before writing a log record; verified for presence only.",
            "bytes_rx": "Raw encrypted/framed TCP bytes received before JSON envelope; not stored in JSONL.",
            "post_close_compression_failures": "Final --compress-on-exit runs after active log is closed; pre-close compress_error events are reconstructable.",
        },
        "unexplained_mismatches": mismatches,
        "documented_timing_notes": notes,
    }


def _write_json(path: str, obj: dict) -> None:
    tmp = path + ".tmp"
    with open(tmp, "wt", encoding="utf-8") as f:
        json.dump(obj, f, indent=2)
    os.replace(tmp, path)


def _write_csv(path: str, rows: list[dict]) -> None:
    tmp = path + ".tmp"
    if not rows:
        with open(tmp, "wt", encoding="utf-8", newline="") as f:
            f.write("")
    else:
        fieldnames: list[str] = []
        seen_keys: set[str] = set()
        for r in rows:
            for k in r.keys():
                if k not in seen_keys:
                    seen_keys.add(k)
                    fieldnames.append(k)
        with open(tmp, "wt", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(rows)
    os.replace(tmp, path)


def _write_markdown_report(
    path: str,
    manifest: dict,
    report: dict,
    daily_rows: list[dict],
    anomalies: list[dict],
) -> None:
    v = report["verdicts"]
    cov = report["coverage_and_lifecycle"]
    ts = report["timestamp_and_sequence"]
    tr = report["trade_integrity"]
    rec = report["reconciliation"]

    lines = [
        f"# Stage 2A Dataset Integrity Audit Report (`{report['session_id']}`)",
        "",
        "## 1. Acceptance Gate Verdicts",
        "",
        f"- **Physical archive integrity:** `{v['physical_archive_integrity']}`",
        f"- **Record & sequence integrity:** `{v['record_and_sequence_integrity']}`",
        f"- **Lifecycle-derived coverage adequacy (`>= {v['provisional_coverage_threshold_pct']}%`):** `{v['lifecycle_coverage_adequacy']}`",
        f"- **Summary reconciliation:** `{v['summary_reconciliation']}`",
        f"- **Overall Stage 2A readiness:** **`{v['overall_stage2a_readiness']}`**",
        f"- *{v['note']}*",
        "",
        "## 2. Physical & Sequence Summary",
        "",
        f"- Archives audited: `{manifest['primary_archive_count']}` | Manifest errors: `{manifest['manifest_errors']}`",
        f"- Records: `{manifest['total_records']:,}` | Decompressed: `{manifest['total_decompressed_bytes']:,}` B | Compressed: `{manifest['total_compressed_bytes']:,}` B",
        f"- Window (UTC, `{ts['boundary_basis']}`): `{ts['start_utc']}` → `{ts['end_utc']}` | Elapsed mono: `{ts['elapsed_mono_s']}s` vs UTC: `{ts['elapsed_utc_s']}s`",
        f"- Local seq breaks: `{ts['local_seq_breaks']}` (cross-archive: `{ts['cross_archive_seq_breaks']}`) | Mono regressions: `{ts['mono_regressions']}` | UTC regressions: `{ts['utc_regressions']}`",
        f"- Coinbase unlogged seq gaps: `{ts['coinbase_unlogged_seq_gaps']}` | OKX unlogged regressions: `{ts['okx_unlogged_regressions']}`",
        "",
        "## 3. Lifecycle & Usable-Book Coverage (Interval Intersection)",
        "",
        f"- **Simultaneous usable book:** `{cov['simultaneous_usable_s']}s` (**`{cov['simultaneous_usable_pct']}%`**)",
        f"- **Overlapping outages:** `{cov['overlapping_outage_count']}` (`{cov['overlapping_outage_s']}s`)",
        f"- **Coinbase:** connected `{cov['coinbase']['connected_pct']}%`, usable `{cov['coinbase']['usable_pct']}%`, unknown `{cov['coinbase']['unknown_s']}s`, reconnects `{cov['coinbase']['reconnects']}`, init_timeouts `{cov['coinbase']['init_timeouts']}`, init_failures_before_usable `{cov['coinbase']['init_failures_before_usable']}`",
        f"- **OKX US:** connected `{cov['okx_us']['connected_pct']}%`, usable `{cov['okx_us']['usable_pct']}%`, unknown `{cov['okx_us']['unknown_s']}s`, reconnects `{cov['okx_us']['reconnects']}`, init_timeouts `{cov['okx_us']['init_timeouts']}`, init_failures_before_usable `{cov['okx_us']['init_failures_before_usable']}`",
        "",
        "## 4. Exact Trade Deduplication vs. Recorder Bounded Cache",
        "",
        f"- **Coinbase (`USDT-USDC`):** unique live `{tr['exact_dedup_by_venue']['coinbase']['unique_live_trades']:,}`, snapshot-only `{tr['exact_dedup_by_venue']['coinbase']['snapshot_only_trades']:,}`, live dups `{tr['exact_dedup_by_venue']['coinbase']['duplicate_live_occurrences']:,}`, payload conflicts `{tr['exact_dedup_by_venue']['coinbase']['payload_conflicts']}` | bounded-cache dups `{tr['exact_dedup_by_venue']['coinbase']['reproduced_bounded_cache_duplicates']:,}`",
        f"- **OKX US (`USDC-USDT`):** unique live `{tr['exact_dedup_by_venue']['okx_us']['unique_live_trades']:,}`, live dups `{tr['exact_dedup_by_venue']['okx_us']['duplicate_live_occurrences']:,}`, payload conflicts `{tr['exact_dedup_by_venue']['okx_us']['payload_conflicts']}` | msgs `{tr['okx_aggregated_trade_stats']['messages']:,}`, records `{tr['okx_aggregated_trade_stats']['records']:,}`, underlying executions `{tr['okx_aggregated_trade_stats']['underlying_executions']:,}` (`count>1`: `{tr['okx_aggregated_trade_stats']['records_with_count_gt1']:,}`)",
        "",
        "## 5. Summary Reconciliation",
        "",
        f"- Unexplained mismatches: `{len(rec['unexplained_mismatches'])}`",
    ]
    for m in rec["unexplained_mismatches"]:
        lines.append(f"  - MISMATCH `{m}`")
    for n in rec["documented_timing_notes"]:
        lines.append(f"- Note: {n}")

    lines.extend([
        "",
        "## 6. Daily Activity & Coverage (see `daily_activity_coverage.csv`)",
        "",
        "| UTC Day | Partial | Hours | Sim Usable % | CB L2/hr | CB Live Tr/hr | OKX BBO/hr | OKX Live Tr/hr |",
        "|---|---|---:|---:|---:|---:|---:|---:|",
    ])
    for r in daily_rows:
        lines.append(
            f"| {r['utc_day']} | {r['is_partial_day']} | {r['covered_hours']} | {r['simul_usable_pct']} | "
            f"{r['cb_l2_per_hr']} | {r['cb_live_trades_per_hr']} | {r['okx_bbo_per_hr']} | {r['okx_live_trades_per_hr']} |"
        )

    lines.extend([
        "",
        f"## 7. Anomalies (`{len(anomalies)}` in register)",
        "",
    ])
    for a in anomalies[:20]:
        dt_inv = a.get("subsequent_state_invalid_elapsed_s")
        dt_str = f" (+{dt_inv:.3f}s)" if isinstance(dt_inv, (int, float)) else ""
        lines.append(
            f"- `{a['kind']}` @ `{a['archive']}:{a['line_no']}` (seq `{a['seq']}`, `{a['conn']}` gen `{a['conn_gen']}`, "
            f"subsequent_state_invalid=`{a.get('subsequent_state_invalid_observed')}`{dt_str}, "
            f"subsequent_reconnect=`{a.get('subsequent_reconnect_observed')}` — temporal association only)"
        )

    tmp = path + ".tmp"
    with open(tmp, "wt", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    os.replace(tmp, path)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Stage 2A streaming dataset integrity audit for ws_record.py archives.")
    ap.add_argument("--in-dir", required=True, help="Directory containing recorded .jsonl.gz archives")
    ap.add_argument("--preset", choices=["primary-7d"], help="Use built-in explicit manifest preset")
    ap.add_argument("--manifest-json", help="Path to explicit expected-dataset manifest JSON")
    ap.add_argument("--out-dir", required=True, help="Fresh output directory (must be empty or non-existent)")
    ap.add_argument("--run-subdir", action="store_true", help="Create unique timestamped run subdirectory inside --out-dir")
    ap.add_argument("--delete-dedup-db", action="store_true", help="Delete SQLite dedup DB on clean exit (default: retain)")
    ap.add_argument("--progress-every", type=int, default=200_000, help="Progress line interval (records)")
    ap.add_argument("--quiet", action="store_true", help="Suppress stderr progress lines")
    args = ap.parse_args(argv)

    if args.preset == "primary-7d":
        expected_manifest = dict(PRIMARY_7D_MANIFEST)
    elif args.manifest_json:
        expected_manifest = load_json_with_bom(args.manifest_json)
    else:
        ap.error("Provide either --preset primary-7d or --manifest-json <path>.")

    out_dir = args.out_dir
    if args.run_subdir:
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("run_%Y%m%dT%H%M%SZ")
        out_dir = os.path.join(out_dir, stamp)

    try:
        report = run_audit(
            in_dir=args.in_dir,
            expected_manifest=expected_manifest,
            out_dir=out_dir,
            keep_dedup_db=not args.delete_dedup_db,
            progress_every=args.progress_every,
            quiet=args.quiet,
        )
    except FileExistsError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    print(json.dumps(report["verdicts"], indent=2))
    return 0 if report["verdicts"]["overall_stage2a_readiness"] != "FAIL" else 1


if __name__ == "__main__":
    raise SystemExit(main())
