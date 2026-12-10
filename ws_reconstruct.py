"""Stage 2B causal Coinbase-OKX order-book and trade reconstruction (stdlib-only, streaming).

Independently reconstructs Coinbase Advanced (USDT-USDC) L2 order books and
OKX US (USDC-USDT) separate bbo-tbt / books5 order books plus deduplicated live
trades from frozen ws_record.py archives, strictly in causal local sequence order.

Never modifies raw archives, Stage 2A outputs, ws_record.py, or frozen Level 1 files.
All large outputs (including reconstructed_market.sqlite) belong on E:.

Usage (owner-launched in independent Windows CMD terminal):
    venv\\Scripts\\python.exe ws_reconstruct.py --in-dir E:\\stat-arb-data\\cb_okx_7d ^
        --preset primary-7d --out-dir E:\\stat-arb-data\\research\\stage2b_run1
"""

from __future__ import annotations

import argparse
from bisect import bisect_left, insort
from collections import deque
import csv
import datetime
import decimal
from decimal import Decimal, InvalidOperation
import gzip
import hashlib
import json
import math
import os
import re
import sqlite3
import sys
import time
import zlib

try:
    import ctypes
    import ctypes.wintypes as wt
except Exception:  # pragma: no cover
    ctypes = None
    wt = None

RECONSTRUCT_VERSION = "stage2b-1.0.2"
SCHEMA_VERSION = "stage2b_event_store_v1"

# Explicit finite-precision Decimal context for reciprocal arithmetic (Correction D)
DECIMAL_PREC = 28
DECIMAL_ROUNDING = decimal.ROUND_HALF_EVEN
RECIPROCAL_CTX = decimal.Context(prec=DECIMAL_PREC, rounding=DECIMAL_ROUNDING)
# Relative rounding error bound at prec=28 (ROUND_HALF_EVEN): <= 0.5 * 10^-(28-1) = 5e-28
RECIPROCAL_REL_ERR_BOUND = Decimal("5e-28")

MAX_RECORD_BYTES = 16 * 1024 * 1024  # 16 MiB single-line protection
MAX_INMEM_ANOMALIES = 2_000
SQLITE_BATCH_SIZE = 25_000
REC001_PRE_CONTEXT = 60
REC001_MAX_POST_EVENTS = 200
CONTEMPORANEOUS_SEP_MS = 5.0

COINBASE_REQUIRED_CHANNELS = frozenset({"heartbeats", "l2_data", "market_trades"})
OKX_REQUIRED_CHANNELS = frozenset({"bbo-tbt", "books5", "trades"})

# Predefined descriptive freshness sensitivity grid (ms; None = infinity)
FRESHNESS_GRID_MS: tuple[float | None, ...] = (
    100.0, 250.0, 500.0, 1000.0, 2000.0, 5000.0, 10000.0, 30000.0, None
)
FRESHNESS_GRID_NS: tuple[int | None, ...] = tuple(
    None if ms is None else int(ms * 1_000_000) for ms in FRESHNESS_GRID_MS
)
FRESHNESS_LABELS: tuple[str, ...] = (
    "100ms", "250ms", "500ms", "1s", "2s", "5s", "10s", "30s", "inf"
)

AGE_HIST_EDGES_MS: tuple[float, ...] = (
    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0,
    1000.0, 2000.0, 5000.0, 10000.0, 30000.0, 60000.0, 300000.0,
)

# Exact Stage 2A primary 7-day dataset manifest with verified archive SHA-256 hashes
PRIMARY_7D_STAGE2B_MANIFEST = {
    "session_id": "20261130T221111Z_p3972_ec29bbc6",
    "prefix": "cb_okx_7d",
    "expected_parts": [
        {"part": 1, "day": "2026-11-30", "sha256": "5E76BF4FB7C903535C11928E91E03D610C915E1B335CBED69A62D5BA958763C3"},
        {"part": 2, "day": "2026-12-01", "sha256": "B9F70DDB07C97EBD086F217288A1D86FCA2BD497F7C1351AEC2DC78FC1B84CF7"},
        {"part": 3, "day": "2026-12-02", "sha256": "754E255347D3671D164FFD1C0561263C6D7F707DDF94ABA4249676AC9F897AE8"},
        {"part": 4, "day": "2026-12-03", "sha256": "2B5E0E54A1381CEB1DED5E7CC54FC56BFD71C17731257150786B0F3969A383D5"},
        {"part": 5, "day": "2026-12-04", "sha256": "FE59F5F3E66E368B6A6359D432F4C71DC7146DD0A1F3A8B29CBE9F06F5B4A1D1"},
        {"part": 6, "day": "2026-12-05", "sha256": "FA2F8CBEF6580600533F0D5BDE6C35DB6752D9C54B7D457F4051B99D2FFF6C3A"},
        {"part": 7, "day": "2026-12-06", "sha256": "69171D36BA67ABDC0D5498166C50DC76438A3B333428CE992DFCF39E3BD09271"},
        {"part": 8, "day": "2026-12-07", "sha256": "8887A0E441E7050A8A4063F0F593E0DA335C60A93A84A7A77D7471FC9F7AEBAE"},
    ],
    "require_gzip": True,
    "expected_rec001_targets": [
        {"conn_gen": 3, "approx_utc": "2026-12-01T15:17:15Z", "window_s": 10.0},
        {"conn_gen": 5, "approx_utc": "2026-12-01T17:52:22Z", "window_s": 10.0},
    ],
    "expected_parity": {
        "total_records": 4_074_217,
        "coinbase_unique_live_trades": 116_500,
        "okx_unique_live_trades": 957_876,
        "venue_channel_counts": {
            "coinbase": {
                "subscriptions": 81,
                "l2_data": 250_695,
                "market_trades": 81_093,
                "heartbeats": 604_715,
            },
            "okx_us": {
                "bbo-tbt": 1_071_005,
                "books5": 1_028_642,
                "trades": 957_876,
                "unknown": 1,
            },
        },
    },
}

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
        return None, f"GetProcessMemoryInfo_failed_winerr_{ctypes.get_last_error()}"
    except Exception as exc:
        return None, f"{type(exc).__name__}: {exc}"


def _file_sha256(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest().upper()


def load_json_with_bom(path: str) -> dict:
    with open(path, "rb") as f:
        raw = f.read()
    if raw.startswith(b"\xff\xfe"):
        text = raw[2:].decode("utf-16-le")
    elif raw.startswith(b"\xfe\xff"):
        text = raw[2:].decode("utf-16-be")
    elif raw.startswith(b"\xef\xbb\xbf"):
        text = raw[3:].decode("utf-8")
    else:
        text = raw.decode("utf-8")
    obj = json.loads(text)
    if not isinstance(obj, dict):
        raise ValueError(f"JSON root in {path} is not an object")
    return obj


def _utc_iso(ns: int | None) -> str | None:
    if ns is None:
        return None
    dt = datetime.datetime.fromtimestamp(ns / 1e9, tz=datetime.timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _utc_day_str(ns: int) -> str:
    return datetime.datetime.fromtimestamp(ns / 1e9, tz=datetime.timezone.utc).strftime("%Y-%m-%d")


def _parse_rfc3339_ns(ts: str | None) -> int | None:
    if not ts or not isinstance(ts, str):
        return None
    try:
        s = ts[:-1] + "+00:00" if ts.endswith("Z") else ts
        if "." in s:
            head, rest = s.split(".", 1)
            for sep in ("+", "-"):
                if sep in rest:
                    frac, tz = rest.split(sep, 1)
                    frac = (frac[:6]).ljust(6, "0")
                    s = f"{head}.{frac}{sep}{tz}"
                    break
        dt = datetime.datetime.fromisoformat(s)
        return int(dt.timestamp() * 1_000_000_000)
    except Exception:
        return None


def _parse_finite_decimal(val, name: str) -> Decimal:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"invalid decimal for {name}: {val!r}")
    if isinstance(val, (int, float, Decimal)):
        d = Decimal(str(val))
    elif isinstance(val, str):
        if not val.strip():
            raise ValueError(f"empty decimal for {name}")
        d = Decimal(val)
    else:
        raise ValueError(f"unsupported decimal type for {name}: {type(val).__name__}")
    if not d.is_finite():
        raise ValueError(f"non-finite decimal for {name}: {val!r}")
    return d


def _dec_str(d: Decimal | None) -> str | None:
    if d is None:
        return None
    # Preserve exact significant digits without scientific notation where practical
    return format(d, "f")


def normalize_okx_price(px_orig: Decimal) -> Decimal:
    """Reciprocal price 1 / px_orig under explicit finite-precision RECIPROCAL_CTX (no tick rounding)."""
    if px_orig <= 0 or not px_orig.is_finite():
        raise ValueError(f"OKX price must be positive finite: {px_orig!r}")
    return RECIPROCAL_CTX.divide(Decimal("1"), px_orig)


def normalize_okx_qty_usdt(qty_usdc: Decimal, px_orig: Decimal) -> Decimal:
    """Normalized USDT base quantity = original USDC base qty * original USDC-USDT price (exact Decimal)."""
    if qty_usdc < 0 or not qty_usdc.is_finite():
        raise ValueError(f"OKX qty must be nonnegative finite: {qty_usdc!r}")
    if px_orig <= 0 or not px_orig.is_finite():
        raise ValueError(f"OKX price must be positive finite: {px_orig!r}")
    return qty_usdc * px_orig


def normalize_trade_side_usdt(venue: str, orig_side: str | None) -> str | None:
    """Map venue-native trade side to USDT-USDC aggressor side ('BUY' or 'SELL' USDT)."""
    if not isinstance(orig_side, str):
        return None
    s = orig_side.strip().upper()
    if venue == "coinbase":
        # Coinbase market_trades reports MAKER side: SELL maker = resting ask lifted by USDT BUYER
        if s == "SELL":
            return "BUY"
        if s == "BUY":
            return "SELL"
        return None
    if venue == "okx_us":
        # OKX trades reports TAKER/AGGRESSOR side on USDC-USDT: BUY USDC = SELL USDT
        if s == "BUY":
            return "SELL"
        if s == "SELL":
            return "BUY"
        return None
    return None


class HashingReader:
    """Pass-through file wrapper computing compressed SHA-256 and byte count during single-pass read."""

    def __init__(self, raw_fp):
        self._fp = raw_fp
        self._h = hashlib.sha256()
        self.compressed_bytes = 0

    def read(self, size: int = -1) -> bytes:
        data = self._fp.read(size)
        if data:
            self._h.update(data)
            self.compressed_bytes += len(data)
        return data

    def hexdigest(self) -> str:
        return self._h.hexdigest().upper()


class TimeWeightedAgeHistogram:
    """Exact time-weighted age histogram over continuous intervals [age_start_ns, age_end_ns]."""

    def __init__(self, edges_ms: tuple[float, ...] = AGE_HIST_EDGES_MS):
        self.edges_ms = edges_ms
        self.edges_ns = tuple(int(e * 1_000_000) for e in edges_ms)
        self.bucket_ns = [0] * (len(edges_ms) + 1)
        self.total_ns = 0
        self.max_age_ns = 0

    def add_segment(self, age_start_ns: int, age_end_ns: int) -> None:
        if age_end_ns <= age_start_ns:
            return
        if age_start_ns < 0:
            age_start_ns = 0
        self.total_ns += (age_end_ns - age_start_ns)
        if age_end_ns > self.max_age_ns:
            self.max_age_ns = age_end_ns
        lo = 0
        for idx, hi in enumerate(self.edges_ns):
            if age_end_ns <= lo:
                break
            ov_lo = max(age_start_ns, lo)
            ov_hi = min(age_end_ns, hi)
            if ov_hi > ov_lo:
                self.bucket_ns[idx] += (ov_hi - ov_lo)
            lo = hi
        if age_end_ns > lo:
            ov_lo = max(age_start_ns, lo)
            self.bucket_ns[-1] += (age_end_ns - ov_lo)

    def summary(self) -> dict:
        if self.total_ns <= 0:
            return {"total_s": 0.0, "p50_le_ms": None, "p95_le_ms": None, "p99_le_ms": None, "max_ms": None}

        def q(p: float) -> float:
            target = p * self.total_ns
            acc = 0
            for idx, ns in enumerate(self.bucket_ns):
                acc += ns
                if acc >= target:
                    return self.edges_ms[idx] if idx < len(self.edges_ms) else round(self.max_age_ns / 1e6, 3)
            return round(self.max_age_ns / 1e6, 3)

        return {
            "total_s": round(self.total_ns / 1e9, 4),
            "p50_le_ms": q(0.50),
            "p95_le_ms": q(0.95),
            "p99_le_ms": q(0.99),
            "max_ms": round(self.max_age_ns / 1e6, 3),
        }


class EventWeightedHistogram:
    """Event-weighted histogram (explicitly labeled separately from time-weighted distributions)."""

    def __init__(self, edges_ms: tuple[float, ...] = AGE_HIST_EDGES_MS):
        self.edges_ms = edges_ms
        self.counts = [0] * (len(edges_ms) + 1)
        self.total = 0
        self.total_sum = 0.0
        self.min_v: float | None = None
        self.max_v: float | None = None

    def add(self, val_ms: float) -> None:
        if not math.isfinite(val_ms) or val_ms < 0:
            return
        self.total += 1
        self.total_sum += val_ms
        if self.min_v is None or val_ms < self.min_v:
            self.min_v = val_ms
        if self.max_v is None or val_ms > self.max_v:
            self.max_v = val_ms
        for idx, edge in enumerate(self.edges_ms):
            if val_ms <= edge:
                self.counts[idx] += 1
                return
        self.counts[-1] += 1

    def summary(self) -> dict:
        if self.total == 0:
            return {"count": 0, "mean_ms": None, "p50_le_ms": None, "p95_le_ms": None, "p99_le_ms": None, "max_ms": None}

        def q(p: float) -> float:
            target = math.ceil(p * self.total)
            acc = 0
            for idx, c in enumerate(self.counts):
                acc += c
                if acc >= target:
                    return self.edges_ms[idx] if idx < len(self.edges_ms) else round(self.max_v or 0.0, 3)
            return round(self.max_v or 0.0, 3)

        return {
            "count": self.total,
            "mean_ms": round(self.total_sum / self.total, 3),
            "p50_le_ms": q(0.50),
            "p95_le_ms": q(0.95),
            "p99_le_ms": q(0.99),
            "max_ms": round(self.max_v or 0.0, 3),
        }


class BookSide:
    """Exact-Decimal sorted book side using O(log L) bisect updates (no full-book resort)."""

    def __init__(self, is_bid: bool):
        self.is_bid = is_bid
        self.levels: dict[Decimal, Decimal] = {}
        self._prices: list[Decimal] = []

    def set_level(self, price: Decimal, qty: Decimal) -> None:
        if qty == 0:
            if price in self.levels:
                del self.levels[price]
                idx = bisect_left(self._prices, price)
                if idx < len(self._prices) and self._prices[idx] == price:
                    self._prices.pop(idx)
            return
        if price not in self.levels:
            insort(self._prices, price)
        self.levels[price] = qty

    def best(self) -> tuple[Decimal, Decimal] | None:
        if not self._prices:
            return None
        p = self._prices[-1] if self.is_bid else self._prices[0]
        return (p, self.levels[p])

    def top(self, n: int) -> list[tuple[Decimal, Decimal]]:
        prices = self._prices[::-1][:n] if self.is_bid else self._prices[:n]
        return [(p, self.levels[p]) for p in prices]

    def clear(self) -> None:
        self.levels.clear()
        self._prices.clear()

    def __len__(self) -> int:
        return len(self._prices)


class CoinbaseL2Reconstructor:
    """Independent Coinbase Advanced USDT-USDC L2 order book reconstructor."""

    def __init__(self, expected_product: str = "USDT-USDC"):
        self.expected_product = expected_product
        self.bids = BookSide(is_bid=True)
        self.asks = BookSide(is_bid=False)
        self.conn_gen: int = 0
        self.conn_open: bool = False
        self.state_ambiguous: bool = False
        # Independent reconstruction state (Correction C):
        # - reconstruction_integrity: True when valid snapshot received in current conn_gen
        #   and sequence/atomic integrity remain intact (even if book is temporarily crossed/empty)
        # - indep_valid: reconstruction_integrity AND non-empty uncrossed two-sided book
        self.reconstruction_integrity: bool = False
        self.last_seq_num: int | None = None
        self.last_book_seq: int | None = None
        self.last_l2_obs_mono_ns: int | None = None
        self.last_touch_obs_mono_ns: int | None = None
        self.last_liveness_mono_ns: int | None = None
        self.last_exch_ts_ns: int | None = None

        # Counters
        self.crossed_events = 0
        self.empty_side_events = 0
        self.recovered_from_crossed_without_snapshot = 0
        self.malformed_events = 0
        self.seq_gap_events = 0
        self.change_kind_counts: dict[str, int] = {}

    @property
    def is_crossed(self) -> bool:
        bb = self.bids.best()
        ba = self.asks.best()
        return bb is not None and ba is not None and bb[0] >= ba[0]

    @property
    def is_empty_sided(self) -> bool:
        return len(self.bids) == 0 or len(self.asks) == 0

    @property
    def indep_valid(self) -> bool:
        return (
            self.conn_open
            and (not self.state_ambiguous)
            and self.reconstruction_integrity
            and (not self.is_empty_sided)
            and (not self.is_crossed)
        )

    def clear_for_new_gen_or_disconnect(self, conn_gen: int, is_open: bool) -> None:
        self.bids.clear()
        self.asks.clear()
        self.conn_gen = conn_gen
        self.conn_open = is_open
        self.state_ambiguous = False
        self.reconstruction_integrity = False
        self.last_seq_num = None
        self.last_l2_obs_mono_ns = None
        self.last_touch_obs_mono_ns = None

    def invalidate_reconstruction(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.reconstruction_integrity = False

    def check_seq(self, sn, is_l2: bool) -> tuple[bool, str | None]:
        """Validate connection-wide Coinbase sequence_num within current conn_gen."""
        if not (isinstance(sn, int) and not isinstance(sn, bool)):
            if is_l2:
                self.seq_gap_events += 1
                self.invalidate_reconstruction()
                return False, "missing_or_malformed_sequence_num"
            return True, None
        if self.last_seq_num is not None and sn != self.last_seq_num + 1:
            self.seq_gap_events += 1
            self.last_seq_num = sn
            self.invalidate_reconstruction()
            return False, f"sequence_gap:expected={self.last_seq_num},got={sn}"
        self.last_seq_num = sn
        return True, None

    def apply_l2_message(
        self,
        payload: dict,
        seq: int,
        t_mono_ns: int,
        exch_ts_ns: int | None,
    ) -> dict:
        """Atomically validate & apply all events in one Coinbase l2_data message."""
        events = payload.get("events")
        if not isinstance(events, list) or not events:
            self.malformed_events += 1
            self.invalidate_reconstruction()
            return {"ok": False, "error": "missing_events_list", "change_kind": "malformed"}

        # Phase 1: Atomic validation of ALL events and updates before any mutation
        validated_events: list[tuple[str, list[tuple[str, Decimal, Decimal]]]] = []
        try:
            for ev in events:
                if not isinstance(ev, dict):
                    raise ValueError("l2_data event is not a dict")
                ev_type = ev.get("type")
                updates = ev.get("updates")
                if ev_type not in ("snapshot", "update") or not isinstance(updates, list):
                    raise ValueError(f"malformed l2_data event type={ev_type!r}")
                pid = ev.get("product_id")
                if pid != self.expected_product:
                    raise ValueError(f"unexpected product_id={pid!r}")
                parsed_updates: list[tuple[str, Decimal, Decimal]] = []
                for u in updates:
                    if not isinstance(u, dict):
                        raise ValueError("l2 update item not dict")
                    side = u.get("side")
                    if side not in ("bid", "offer", "ask"):
                        raise ValueError(f"unknown side={side!r}")
                    if "price_level" not in u or "new_quantity" not in u:
                        raise ValueError("missing price_level or new_quantity")
                    px = _parse_finite_decimal(u["price_level"], "price_level")
                    qty = _parse_finite_decimal(u["new_quantity"], "new_quantity")
                    if px <= 0 or qty < 0:
                        raise ValueError(f"non-positive px or negative qty: px={px}, qty={qty}")
                    parsed_updates.append((side, px, qty))
                validated_events.append((ev_type, parsed_updates))
        except (ValueError, InvalidOperation, KeyError, TypeError) as exc:
            self.malformed_events += 1
            self.invalidate_reconstruction()
            return {"ok": False, "error": str(exc), "change_kind": "malformed"}

        # Snapshot pre-state for classification
        was_valid = self.indep_valid
        was_crossed_or_empty = self.reconstruction_integrity and not was_valid
        pre_bb = self.bids.best()
        pre_ba = self.asks.best()
        pre_top5_b = self.bids.top(5)
        pre_top5_a = self.asks.top(5)

        saw_snapshot = False
        touched_explicit_bbo = False
        any_mutation = False

        # Phase 2: Apply validated events
        for ev_type, parsed_updates in validated_events:
            if ev_type == "snapshot":
                saw_snapshot = True
                self.bids.clear()
                self.asks.clear()
                for side, px, qty in parsed_updates:
                    if side == "bid":
                        self.bids.set_level(px, qty)
                    else:
                        self.asks.set_level(px, qty)
                self.reconstruction_integrity = True
                any_mutation = True
            else:
                if not self.reconstruction_integrity:
                    return {"ok": False, "error": "update_before_snapshot", "change_kind": "update_before_snapshot"}
                for side, px, qty in parsed_updates:
                    if side == "bid":
                        if pre_bb is not None and px >= pre_bb[0]:
                            touched_explicit_bbo = True
                        if self.bids.levels.get(px) != (None if qty == 0 else qty):
                            any_mutation = True
                        self.bids.set_level(px, qty)
                    else:
                        if pre_ba is not None and px <= pre_ba[0]:
                            touched_explicit_bbo = True
                        if self.asks.levels.get(px) != (None if qty == 0 else qty):
                            any_mutation = True
                        self.asks.set_level(px, qty)

        post_bb = self.bids.best()
        post_ba = self.asks.best()
        post_top5_b = self.bids.top(5)
        post_top5_a = self.asks.top(5)

        # Classify change_kind (Correction B)
        if saw_snapshot:
            change_kind = "snapshot"
        elif (pre_bb is None) != (post_bb is None) or (pre_ba is None) != (post_ba is None):
            change_kind = "bbo_price_change"
        elif (pre_bb is not None and post_bb is not None and pre_bb[0] != post_bb[0]) or (
            pre_ba is not None and post_ba is not None and pre_ba[0] != post_ba[0]
        ):
            change_kind = "bbo_price_change"
        elif (pre_bb is not None and post_bb is not None and pre_bb[1] != post_bb[1]) or (
            pre_ba is not None and post_ba is not None and pre_ba[1] != post_ba[1]
        ):
            change_kind = "bbo_qty_change"
        elif pre_top5_b != post_top5_b or pre_top5_a != post_top5_a:
            change_kind = "top5_depth_change"
        elif any_mutation:
            change_kind = "distant_level_change"
        else:
            change_kind = "unchanged_valid_obs"

        self.change_kind_counts[change_kind] = self.change_kind_counts.get(change_kind, 0) + 1
        self.last_book_seq = seq
        self.last_exch_ts_ns = exch_ts_ns

        # Check crossed / empty-sided structural usability (keep reconstruction_integrity=True!)
        now_crossed = self.is_crossed
        now_empty = self.is_empty_sided
        if now_crossed:
            self.crossed_events += 1
        if now_empty:
            self.empty_side_events += 1
        if was_crossed_or_empty and self.indep_valid and not saw_snapshot:
            self.recovered_from_crossed_without_snapshot += 1

        # Observation freshness timestamps (Correction B)
        if self.indep_valid:
            self.last_l2_obs_mono_ns = t_mono_ns
            if saw_snapshot or change_kind in ("bbo_price_change", "bbo_qty_change") or touched_explicit_bbo:
                self.last_touch_obs_mono_ns = t_mono_ns

        return {
            "ok": True,
            "change_kind": change_kind,
            "saw_snapshot": saw_snapshot,
            "indep_valid": self.indep_valid,
            "reconstruction_integrity": self.reconstruction_integrity,
            "crossed": now_crossed,
            "empty_sided": now_empty,
            "pre_bb": pre_bb,
            "pre_ba": pre_ba,
            "post_bb": post_bb,
            "post_ba": post_ba,
        }

    def top5_json(self) -> str | None:
        if not self.indep_valid:
            return None
        return json.dumps({
            "bids": [[_dec_str(p), _dec_str(q)] for p, q in self.bids.top(5)],
            "asks": [[_dec_str(p), _dec_str(q)] for p, q in self.asks.top(5)],
        }, separators=(",", ":"))


class OkxSnapshotChannel:
    """Independent OKX US snapshot channel ('bbo-tbt' or 'books5') — never merged across channels."""

    def __init__(self, channel: str, expected_inst_id: str = "USDC-USDT"):
        self.channel = channel
        self.expected_inst_id = expected_inst_id
        self.conn_gen: int = 0
        self.conn_open: bool = False
        self.state_ambiguous: bool = False
        self.indep_valid: bool = False
        self.last_seq_id: int | None = None
        self.last_book_seq: int | None = None
        self.last_obs_mono_ns: int | None = None
        self.last_change_mono_ns: int | None = None
        self.last_exch_ts_ns: int | None = None

        # Original USDC-USDT levels (list of (px_orig, qty_orig_usdc))
        self.orig_bids: list[tuple[Decimal, Decimal]] = []
        self.orig_asks: list[tuple[Decimal, Decimal]] = []
        # Normalized USDT-USDC levels (list of (px_norm, qty_norm_usdt))
        self.norm_bids: list[tuple[Decimal, Decimal]] = []
        self.norm_asks: list[tuple[Decimal, Decimal]] = []

        self.malformed_events = 0
        self.seq_regressions = 0
        self.seq_missing = 0
        self.crossed_events = 0
        self.empty_side_events = 0
        self.norm_order_violations = 0
        self.max_roundtrip_rel_err = Decimal("0")
        self.change_kind_counts: dict[str, int] = {}

    def clear_for_new_gen_or_disconnect(self, conn_gen: int, is_open: bool) -> None:
        self.conn_gen = conn_gen
        self.conn_open = is_open
        self.state_ambiguous = False
        self.indep_valid = False
        self.last_seq_id = None
        self.last_obs_mono_ns = None
        self.last_change_mono_ns = None
        self.orig_bids.clear()
        self.orig_asks.clear()
        self.norm_bids.clear()
        self.norm_asks.clear()

    def invalidate(self) -> None:
        self.indep_valid = False
        self.orig_bids.clear()
        self.orig_asks.clear()
        self.norm_bids.clear()
        self.norm_asks.clear()

    def apply_snapshot_entry(
        self,
        entry: dict,
        arg_inst_id: str | None,
        seq: int,
        t_mono_ns: int,
    ) -> dict:
        if not isinstance(entry, dict):
            self.malformed_events += 1
            self.invalidate()
            return {"ok": False, "error": "entry_not_dict", "change_kind": "malformed"}
        if arg_inst_id is not None and arg_inst_id != self.expected_inst_id:
            self.malformed_events += 1
            self.invalidate()
            return {"ok": False, "error": f"unexpected_instId:{arg_inst_id!r}", "change_kind": "malformed"}

        # Sequence validation: positive jumps & repeats valid; missing/bool/regression invalidate!
        seq_id = entry.get("seqId")
        if not (isinstance(seq_id, int) and not isinstance(seq_id, bool)):
            self.seq_missing += 1
            self.invalidate()
            return {"ok": False, "error": f"missing_or_malformed_seqId:{seq_id!r}", "change_kind": "malformed"}
        if self.last_seq_id is not None and seq_id < self.last_seq_id:
            self.seq_regressions += 1
            self.invalidate()
            return {"ok": False, "error": f"okx_seq_regression:{self.last_seq_id}->{seq_id}", "change_kind": "seq_regression"}
        self.last_seq_id = seq_id

        # Parse bids/asks atomically
        try:
            raw_bids = entry.get("bids")
            raw_asks = entry.get("asks")
            if not isinstance(raw_bids, list) or not isinstance(raw_asks, list):
                raise ValueError("missing bids or asks list")
            new_orig_bids: list[tuple[Decimal, Decimal]] = []
            new_orig_asks: list[tuple[Decimal, Decimal]] = []
            for row in raw_bids:
                if not isinstance(row, list) or len(row) < 2:
                    raise ValueError("malformed bid row")
                px = _parse_finite_decimal(row[0], "bid_px")
                qty = _parse_finite_decimal(row[1], "bid_qty")
                if px <= 0 or qty < 0:
                    raise ValueError("non-positive bid px or negative qty")
                if qty > 0:
                    new_orig_bids.append((px, qty))
            for row in raw_asks:
                if not isinstance(row, list) or len(row) < 2:
                    raise ValueError("malformed ask row")
                px = _parse_finite_decimal(row[0], "ask_px")
                qty = _parse_finite_decimal(row[1], "ask_qty")
                if px <= 0 or qty < 0:
                    raise ValueError("non-positive ask px or negative qty")
                if qty > 0:
                    new_orig_asks.append((px, qty))
            # Sort deterministically: bids descending, asks ascending
            new_orig_bids.sort(key=lambda x: x[0], reverse=True)
            new_orig_asks.sort(key=lambda x: x[0])
        except (ValueError, InvalidOperation, TypeError) as exc:
            self.malformed_events += 1
            self.invalidate()
            return {"ok": False, "error": str(exc), "change_kind": "malformed"}

        exch_ts_ns: int | None = None
        ts_raw = entry.get("ts")
        if ts_raw is not None:
            try:
                exch_ts_ns = int(ts_raw) * 1_000_000
            except Exception:
                exch_ts_ns = None

        if not new_orig_bids or not new_orig_asks:
            self.empty_side_events += 1
            self.invalidate()
            return {"ok": True, "change_kind": "empty_sided", "indep_valid": False}

        if new_orig_bids[0][0] >= new_orig_asks[0][0]:
            self.crossed_events += 1
            self.invalidate()
            return {"ok": True, "change_kind": "crossed", "indep_valid": False}

        # Reciprocal normalization (Correction D):
        # OKX asks (ascending) -> normalized USDT-USDC bids (descending)
        # OKX bids (descending) -> normalized USDT-USDC asks (ascending)
        new_norm_bids: list[tuple[Decimal, Decimal]] = []
        new_norm_asks: list[tuple[Decimal, Decimal]] = []
        for px_o, q_o in new_orig_asks:
            px_n = normalize_okx_price(px_o)
            q_n = normalize_okx_qty_usdt(q_o, px_o)
            new_norm_bids.append((px_n, q_n))
            # Track empirical relative error against bound
            rt_rel = abs(RECIPROCAL_CTX.multiply(px_n, px_o) - Decimal("1"))
            if rt_rel > self.max_roundtrip_rel_err:
                self.max_roundtrip_rel_err = rt_rel
        for px_o, q_o in new_orig_bids:
            px_n = normalize_okx_price(px_o)
            q_n = normalize_okx_qty_usdt(q_o, px_o)
            new_norm_asks.append((px_n, q_n))
            rt_rel = abs(RECIPROCAL_CTX.multiply(px_n, px_o) - Decimal("1"))
            if rt_rel > self.max_roundtrip_rel_err:
                self.max_roundtrip_rel_err = rt_rel

        if new_norm_bids[0][0] >= new_norm_asks[0][0]:
            self.norm_order_violations += 1

        # Classify change_kind (Correction B): unchanged valid snapshot MUST still refresh last_obs_mono_ns!
        pre_valid = self.indep_valid
        pre_ob = self.orig_bids
        pre_oa = self.orig_asks
        if not pre_valid:
            change_kind = "snapshot"
        elif pre_ob[0][0] != new_orig_bids[0][0] or pre_oa[0][0] != new_orig_asks[0][0]:
            change_kind = "bbo_price_change"
        elif pre_ob[0][1] != new_orig_bids[0][1] or pre_oa[0][1] != new_orig_asks[0][1]:
            change_kind = "bbo_qty_change"
        elif pre_ob != new_orig_bids or pre_oa != new_orig_asks:
            change_kind = "top5_depth_change"
        else:
            change_kind = "unchanged_valid_obs"

        self.orig_bids = new_orig_bids
        self.orig_asks = new_orig_asks
        self.norm_bids = new_norm_bids
        self.norm_asks = new_norm_asks
        self.indep_valid = self.conn_open and (not self.state_ambiguous)
        self.last_book_seq = seq
        self.last_exch_ts_ns = exch_ts_ns
        if self.indep_valid:
            self.last_obs_mono_ns = t_mono_ns
            if change_kind != "unchanged_valid_obs":
                self.last_change_mono_ns = t_mono_ns

        self.change_kind_counts[change_kind] = self.change_kind_counts.get(change_kind, 0) + 1
        return {
            "ok": True,
            "change_kind": change_kind,
            "indep_valid": self.indep_valid,
            "exch_ts_ns": exch_ts_ns,
        }

    def top5_json(self) -> str | None:
        if not self.indep_valid:
            return None
        return json.dumps({
            "orig_bids_usdc_usdt": [[_dec_str(p), _dec_str(q)] for p, q in self.orig_bids[:5]],
            "orig_asks_usdc_usdt": [[_dec_str(p), _dec_str(q)] for p, q in self.orig_asks[:5]],
            "norm_bids_usdt_usdc": [[_dec_str(p), _dec_str(q)] for p, q in self.norm_bids[:5]],
            "norm_asks_usdt_usdc": [[_dec_str(p), _dec_str(q)] for p, q in self.norm_asks[:5]],
        }, separators=(",", ":"))


class RecorderValidityTracker:
    """Tracks recorder-reported lifecycle validity independently from reconstructed book validity."""

    def __init__(self, venue: str, required_channels: frozenset[str]):
        self.venue = venue
        self.required_channels = required_channels
        self.conn_open = False
        self.acked_channels: set[str] = set()
        self.usable_book = False
        self.okx_bbo_usable = False
        self.okx_books5_usable = False
        self.ever_usable_in_gen = False

    @property
    def recorder_valid(self) -> bool:
        return self.conn_open and self.required_channels.issubset(self.acked_channels) and self.usable_book

    def on_event(self, rec: dict) -> None:
        t = rec.get("type")
        data = rec.get("data") or {}
        ch = rec.get("channel")
        if t == "conn_connecting":
            self.conn_open = False
            self.acked_channels.clear()
            self.usable_book = False
            self.okx_bbo_usable = False
            self.okx_books5_usable = False
            self.ever_usable_in_gen = False
        elif t == "conn_open":
            self.conn_open = True
        elif t == "sub_ack":
            if self.venue == "coinbase":
                for ac in data.get("acked_channels", []) or []:
                    self.acked_channels.add(str(ac))
            elif ch:
                self.acked_channels.add(str(ch))
            if self.recorder_valid:
                self.ever_usable_in_gen = True
        elif t == "snapshot_recovered":
            u2 = bool(data.get("usable_two_sided", True))
            if self.venue == "coinbase":
                self.usable_book = u2
            else:
                if ch == "bbo-tbt":
                    self.okx_bbo_usable = u2
                elif ch == "books5":
                    self.okx_books5_usable = u2
                self.usable_book = bool(data.get("venue_usable", self.okx_bbo_usable and self.okx_books5_usable))
            if self.recorder_valid:
                self.ever_usable_in_gen = True
        elif t == "state_invalid":
            self.usable_book = False
            self.okx_bbo_usable = False
            self.okx_books5_usable = False
        elif t == "conn_close":
            self.conn_open = False
            self.acked_channels.clear()
            self.usable_book = False
            self.okx_bbo_usable = False
            self.okx_books5_usable = False


class TimeWeightedFreshnessAccumulator:
    """Exact causal time-weighted freshness, expiration, unknown-state & daily coverage accumulator."""

    def __init__(self):
        self.total_window_ns = 0
        self.channels = ("cb_l2_any", "cb_l2_touch", "okx_bbo", "okx_books5")
        self.combos = (
            "simul_bbo_indep_any",
            "simul_bbo_indep_touch",
            "simul_bbo_conservative_any",
            "simul_bbo_conservative_touch",
            "simul_depth_indep_any",
            "simul_depth_conservative_any",
        )
        self.valid_ns: dict[str, int] = {k: 0 for k in (*self.channels, *self.combos)}
        self.fresh_ns: dict[str, list[int]] = {
            k: [0] * len(FRESHNESS_GRID_NS) for k in (*self.channels, *self.combos)
        }
        self.age_hists: dict[str, TimeWeightedAgeHistogram] = {
            k: TimeWeightedAgeHistogram() for k in self.channels
        }
        self.recorder_valid_ns: dict[str, int] = {"coinbase": 0, "okx_us": 0, "simultaneous": 0}
        self.indep_vs_rec_disagree_ns: dict[str, int] = {"coinbase": 0, "okx_us": 0}
        # Exact 3-way partition per venue: valid_ns + invalid_known_ns + unknown_ns == total_window_ns
        self.venue_valid_ns: dict[str, int] = {"coinbase": 0, "okx_us": 0}
        self.venue_invalid_known_ns: dict[str, int] = {"coinbase": 0, "okx_us": 0}
        self.unknown_ns: dict[str, int] = {"coinbase": 0, "okx_us": 0}
        # Per-UTC-day coverage & freshness accumulators
        self.daily: dict[str, dict] = {}

    def _day_acc(self, day_str: str) -> dict:
        if day_str not in self.daily:
            self.daily[day_str] = {
                "window_ns": 0,
                "cb_valid_ns": 0,
                "okx_bbo_valid_ns": 0,
                "okx_books5_valid_ns": 0,
                "simul_bbo_indep_ns": 0,
                "simul_bbo_1s_ns": 0,
                "simul_bbo_5s_ns": 0,
                "cb_unknown_ns": 0,
                "okx_unknown_ns": 0,
                "cb_age_hist": TimeWeightedAgeHistogram(),
                "okx_bbo_age_hist": TimeWeightedAgeHistogram(),
            }
        return self.daily[day_str]

    def advance(
        self,
        t0_ns: int,
        t1_ns: int,
        utc_day_str: str,
        cb: CoinbaseL2Reconstructor,
        okx_bbo: OkxSnapshotChannel,
        okx_b5: OkxSnapshotChannel,
        cb_rec: RecorderValidityTracker,
        okx_rec: RecorderValidityTracker,
    ) -> None:
        if t1_ns <= t0_ns:
            return
        dt = t1_ns - t0_ns
        self.total_window_ns += dt
        dacc = self._day_acc(utc_day_str)
        dacc["window_ns"] += dt

        cb_unk = cb.state_ambiguous
        okx_unk = okx_bbo.state_ambiguous or okx_b5.state_ambiguous

        cb_iv = (not cb_unk) and cb.indep_valid and cb.last_l2_obs_mono_ns is not None
        cb_tv = (not cb_unk) and cb.indep_valid and cb.last_touch_obs_mono_ns is not None
        ob_iv = (not okx_unk) and okx_bbo.indep_valid and okx_bbo.last_obs_mono_ns is not None
        o5_iv = (not okx_unk) and okx_b5.indep_valid and okx_b5.last_obs_mono_ns is not None
        okx_both_iv = ob_iv and o5_iv

        # Exact 3-way partition accounting per venue
        if cb_unk:
            self.unknown_ns["coinbase"] += dt
            dacc["cb_unknown_ns"] += dt
        elif cb_iv:
            self.venue_valid_ns["coinbase"] += dt
            dacc["cb_valid_ns"] += dt
        else:
            self.venue_invalid_known_ns["coinbase"] += dt

        if okx_unk:
            self.unknown_ns["okx_us"] += dt
            dacc["okx_unknown_ns"] += dt
        elif ob_iv:
            self.venue_valid_ns["okx_us"] += dt
        else:
            self.venue_invalid_known_ns["okx_us"] += dt

        if ob_iv:
            dacc["okx_bbo_valid_ns"] += dt
        if o5_iv:
            dacc["okx_books5_valid_ns"] += dt
        if cb_iv and ob_iv:
            dacc["simul_bbo_indep_ns"] += dt

        cb_rv = cb_rec.recorder_valid
        okx_rv = okx_rec.recorder_valid
        if cb_rv:
            self.recorder_valid_ns["coinbase"] += dt
        if okx_rv:
            self.recorder_valid_ns["okx_us"] += dt
        if cb_rv and okx_rv:
            self.recorder_valid_ns["simultaneous"] += dt

        if cb_iv != cb_rv:
            self.indep_vs_rec_disagree_ns["coinbase"] += dt
        if okx_both_iv != okx_rv:
            self.indep_vs_rec_disagree_ns["okx_us"] += dt

        # Per-channel exact causal expiration & time-weighted age histogram
        ch_specs = (
            ("cb_l2_any", cb_iv, cb.last_l2_obs_mono_ns),
            ("cb_l2_touch", cb_tv, cb.last_touch_obs_mono_ns),
            ("okx_bbo", ob_iv, okx_bbo.last_obs_mono_ns),
            ("okx_books5", o5_iv, okx_b5.last_obs_mono_ns),
        )
        for name, is_v, t_obs in ch_specs:
            if not is_v or t_obs is None:
                continue
            self.valid_ns[name] += dt
            age0 = max(0, t0_ns - t_obs)
            age1 = max(age0, t1_ns - t_obs)
            self.age_hists[name].add_segment(age0, age1)
            if name == "cb_l2_any":
                dacc["cb_age_hist"].add_segment(age0, age1)
            elif name == "okx_bbo":
                dacc["okx_bbo_age_hist"].add_segment(age0, age1)
            arr = self.fresh_ns[name]
            for i, h_ns in enumerate(FRESHNESS_GRID_NS):
                if h_ns is None:
                    arr[i] += dt
                else:
                    exp_ns = t_obs + h_ns
                    if exp_ns > t0_ns:
                        arr[i] += min(t1_ns, exp_ns) - t0_ns

        # Simultaneous cross-venue freshness (exact min-expiration clipping!)
        combo_specs = (
            ("simul_bbo_indep_any", cb_iv and ob_iv, (cb.last_l2_obs_mono_ns, okx_bbo.last_obs_mono_ns)),
            ("simul_bbo_indep_touch", cb_tv and ob_iv, (cb.last_touch_obs_mono_ns, okx_bbo.last_obs_mono_ns)),
            ("simul_bbo_conservative_any", cb_iv and ob_iv and cb_rv and okx_rv, (cb.last_l2_obs_mono_ns, okx_bbo.last_obs_mono_ns)),
            ("simul_bbo_conservative_touch", cb_tv and ob_iv and cb_rv and okx_rv, (cb.last_touch_obs_mono_ns, okx_bbo.last_obs_mono_ns)),
            ("simul_depth_indep_any", cb_iv and ob_iv and o5_iv, (cb.last_l2_obs_mono_ns, okx_bbo.last_obs_mono_ns, okx_b5.last_obs_mono_ns)),
            ("simul_depth_conservative_any", cb_iv and ob_iv and o5_iv and cb_rv and okx_rv, (cb.last_l2_obs_mono_ns, okx_bbo.last_obs_mono_ns, okx_b5.last_obs_mono_ns)),
        )
        for name, is_v, obs_times in combo_specs:
            if not is_v or any(t is None for t in obs_times):
                continue
            self.valid_ns[name] += dt
            min_obs = min(obs_times)
            arr = self.fresh_ns[name]
            for i, h_ns in enumerate(FRESHNESS_GRID_NS):
                if h_ns is None:
                    arr[i] += dt
                else:
                    exp_ns = min_obs + h_ns
                    if exp_ns > t0_ns:
                        add_ns = min(t1_ns, exp_ns) - t0_ns
                        arr[i] += add_ns
                        if name == "simul_bbo_indep_any":
                            if FRESHNESS_LABELS[i] == "1s":
                                dacc["simul_bbo_1s_ns"] += add_ns
                            elif FRESHNESS_LABELS[i] == "5s":
                                dacc["simul_bbo_5s_ns"] += add_ns

    def daily_coverage_metrics(self, day_str: str) -> dict:
        dacc = self.daily.get(day_str)
        if not dacc or dacc["window_ns"] <= 0:
            return {
                "covered_s": 0.0, "cb_indep_valid_pct": 0.0, "okx_bbo_valid_pct": 0.0,
                "okx_books5_valid_pct": 0.0, "simul_bbo_indep_pct": 0.0,
                "simul_bbo_1s_pct": 0.0, "simul_bbo_5s_pct": 0.0,
                "cb_unknown_s": 0.0, "okx_unknown_s": 0.0,
                "cb_age_p50_le_ms": None, "okx_bbo_age_p50_le_ms": None,
            }
        w = dacc["window_ns"]
        def pct(ns: int) -> float:
            return round(100.0 * ns / w, 4)
        return {
            "covered_s": round(w / 1e9, 4),
            "cb_indep_valid_pct": pct(dacc["cb_valid_ns"]),
            "okx_bbo_valid_pct": pct(dacc["okx_bbo_valid_ns"]),
            "okx_books5_valid_pct": pct(dacc["okx_books5_valid_ns"]),
            "simul_bbo_indep_pct": pct(dacc["simul_bbo_indep_ns"]),
            "simul_bbo_1s_pct": pct(dacc["simul_bbo_1s_ns"]),
            "simul_bbo_5s_pct": pct(dacc["simul_bbo_5s_ns"]),
            "cb_unknown_s": round(dacc["cb_unknown_ns"] / 1e9, 4),
            "okx_unknown_s": round(dacc["okx_unknown_ns"] / 1e9, 4),
            "cb_age_p50_le_ms": dacc["cb_age_hist"].summary()["p50_le_ms"],
            "okx_bbo_age_p50_le_ms": dacc["okx_bbo_age_hist"].summary()["p50_le_ms"],
        }

    def to_report(self) -> dict:
        denom = self.total_window_ns
        def pct(ns: int) -> float:
            return round(100.0 * ns / denom, 4) if denom > 0 else 0.0

        freshness_pct: dict[str, dict[str, float]] = {}
        for k, arr in self.fresh_ns.items():
            freshness_pct[k] = {FRESHNESS_LABELS[i]: pct(arr[i]) for i in range(len(FRESHNESS_LABELS))}
        partition_invariant_ok = all(
            (self.venue_valid_ns[v] + self.venue_invalid_known_ns[v] + self.unknown_ns[v]) == denom
            for v in ("coinbase", "okx_us")
        )
        return {
            "total_window_s": round(denom / 1e9, 4),
            "per_channel_structural_valid_pct": {k: pct(self.valid_ns[k]) for k in self.channels},
            "recorder_reported_valid_pct": {k: pct(v) for k, v in self.recorder_valid_ns.items()},
            "indep_vs_recorder_disagreement_s": {k: round(v / 1e9, 4) for k, v in self.indep_vs_rec_disagree_ns.items()},
            "unknown_s": {k: round(v / 1e9, 4) for k, v in self.unknown_ns.items()},
            "partition_invariant_ok": partition_invariant_ok,
            "time_weighted_freshness_pct": freshness_pct,
            "time_weighted_age_distributions": {k: h.summary() for k, h in self.age_hists.items()},
        }


class EventStoreWriter:
    """SQLite event store with composite primary keys and zero silent row drops (Correction A)."""

    def __init__(self, db_path: str):
        for p in (db_path, db_path + "-wal", db_path + "-shm"):
            if os.path.exists(p):
                raise FileExistsError(f"Refusing to overwrite or reuse existing SQLite artifact: {p}")
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path)
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA synchronous=NORMAL;")
        self.conn.execute("PRAGMA temp_store=MEMORY;")
        self.conn.executescript(
            """
            CREATE TABLE metadata (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            CREATE TABLE book_events (
                seq INTEGER NOT NULL,
                event_index INTEGER NOT NULL,
                t_mono_ns INTEGER NOT NULL,
                t_utc_ns INTEGER NOT NULL,
                exch_ts_ns INTEGER,
                venue TEXT NOT NULL,
                channel TEXT NOT NULL,
                conn_gen INTEGER NOT NULL,
                event_kind TEXT NOT NULL,
                change_kind TEXT NOT NULL,
                indep_valid INTEGER NOT NULL,
                recorder_valid INTEGER NOT NULL,
                conservative_eligible INTEGER NOT NULL,
                orig_bid_px TEXT,
                orig_bid_qty TEXT,
                orig_ask_px TEXT,
                orig_ask_qty TEXT,
                norm_bid_px TEXT,
                norm_bid_qty_usdt TEXT,
                norm_ask_px TEXT,
                norm_ask_qty_usdt TEXT,
                l2_obs_mono_ns INTEGER,
                touch_obs_mono_ns INTEGER,
                depth5_json TEXT,
                PRIMARY KEY (seq, event_index)
            );
            CREATE TABLE live_trades (
                seq INTEGER NOT NULL,
                trade_index INTEGER NOT NULL,
                t_mono_ns INTEGER NOT NULL,
                t_utc_ns INTEGER NOT NULL,
                exch_ts_ns INTEGER,
                venue TEXT NOT NULL,
                conn_gen INTEGER NOT NULL,
                trade_id TEXT NOT NULL,
                orig_side TEXT,
                aggressor_side_usdt TEXT,
                orig_px TEXT NOT NULL,
                orig_qty TEXT NOT NULL,
                norm_px TEXT NOT NULL,
                norm_qty_usdt TEXT NOT NULL,
                exec_count INTEGER NOT NULL,
                book_seq INTEGER,
                book_conn_gen INTEGER,
                book_indep_valid INTEGER NOT NULL,
                book_recorder_valid INTEGER NOT NULL,
                book_primary_age_ms REAL,
                book_secondary_age_ms REAL,
                book_norm_bid_px TEXT,
                book_norm_ask_px TEXT,
                PRIMARY KEY (seq, trade_index)
            );
            CREATE TABLE trade_dedup_index (
                venue TEXT NOT NULL,
                trade_id TEXT NOT NULL,
                seen_in_snapshot INTEGER NOT NULL DEFAULT 0,
                seen_in_live INTEGER NOT NULL DEFAULT 0,
                first_live_seq INTEGER,
                live_dup_count INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (venue, trade_id)
            );
            CREATE TABLE validity_intervals (
                interval_id INTEGER PRIMARY KEY AUTOINCREMENT,
                stream TEXT NOT NULL,
                state_kind TEXT NOT NULL,
                conn_gen INTEGER NOT NULL,
                start_mono_ns INTEGER NOT NULL,
                end_mono_ns INTEGER NOT NULL,
                start_seq INTEGER NOT NULL,
                end_seq INTEGER NOT NULL
            );
            """
        )
        self._book_buf: list[tuple] = []
        self._trade_buf: list[tuple] = []
        self._interval_buf: list[tuple] = []
        self.book_rows_written = 0
        self.trade_rows_written = 0
        self.interval_rows_written = 0
        self._pending_dedup_commits = 0

    def set_metadata(self, items: dict[str, str]) -> None:
        self.conn.executemany(
            "INSERT INTO metadata(key, value) VALUES (?, ?)",
            [(k, str(v)) for k, v in items.items()],
        )
        self.conn.commit()

    def add_book_event(self, row: tuple) -> None:
        self._book_buf.append(row)
        self.book_rows_written += 1
        if len(self._book_buf) >= SQLITE_BATCH_SIZE:
            self.flush_buffers()

    def add_live_trade(self, row: tuple) -> None:
        self._trade_buf.append(row)
        self.trade_rows_written += 1
        if len(self._trade_buf) >= SQLITE_BATCH_SIZE:
            self.flush_buffers()

    def add_validity_interval(self, row: tuple) -> None:
        self._interval_buf.append(row)
        self.interval_rows_written += 1

    def check_and_record_trade_id(self, venue: str, trade_id: str, is_snapshot: bool, seq: int) -> bool:
        """Exact Stage 2A-compatible trade dedup. Returns True if this is the FIRST live observation."""
        cur = self.conn.execute(
            "SELECT seen_in_snapshot, seen_in_live FROM trade_dedup_index WHERE venue=? AND trade_id=?",
            (venue, trade_id),
        )
        row = cur.fetchone()
        self._pending_dedup_commits += 1
        if row is None:
            if is_snapshot:
                self.conn.execute(
                    "INSERT INTO trade_dedup_index(venue, trade_id, seen_in_snapshot, seen_in_live) VALUES (?, ?, 1, 0)",
                    (venue, trade_id),
                )
                return False
            self.conn.execute(
                "INSERT INTO trade_dedup_index(venue, trade_id, seen_in_snapshot, seen_in_live, first_live_seq) VALUES (?, ?, 0, 1, ?)",
                (venue, trade_id, seq),
            )
            return True
        seen_snap, seen_live = row
        if is_snapshot:
            if not seen_snap:
                self.conn.execute(
                    "UPDATE trade_dedup_index SET seen_in_snapshot=1 WHERE venue=? AND trade_id=?",
                    (venue, trade_id),
                )
            return False
        if not seen_live:
            self.conn.execute(
                "UPDATE trade_dedup_index SET seen_in_live=1, first_live_seq=? WHERE venue=? AND trade_id=?",
                (seq, venue, trade_id),
            )
            return True
        self.conn.execute(
            "UPDATE trade_dedup_index SET live_dup_count=live_dup_count+1 WHERE venue=? AND trade_id=?",
            (venue, trade_id),
        )
        return False

    def flush_buffers(self) -> None:
        if self._book_buf:
            # Explicit plain INSERT (NO INSERT OR IGNORE — duplicate keys MUST raise!)
            self.conn.executemany(
                """INSERT INTO book_events VALUES (
                    ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
                )""",
                self._book_buf,
            )
            self._book_buf.clear()
        if self._trade_buf:
            self.conn.executemany(
                """INSERT INTO live_trades VALUES (
                    ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
                )""",
                self._trade_buf,
            )
            self._trade_buf.clear()
        if self._interval_buf:
            self.conn.executemany(
                """INSERT INTO validity_intervals(
                    stream, state_kind, conn_gen, start_mono_ns, end_mono_ns, start_seq, end_seq
                ) VALUES (?,?,?,?,?,?,?)""",
                self._interval_buf,
            )
            self._interval_buf.clear()
        self.conn.commit()
        self._pending_dedup_commits = 0

    def finalize_and_close(self) -> None:
        self.flush_buffers()
        self.conn.executescript(
            """
            CREATE INDEX idx_book_events_mono ON book_events(t_mono_ns, seq, event_index);
            CREATE INDEX idx_book_events_venue_ch ON book_events(venue, channel, seq);
            CREATE INDEX idx_live_trades_mono ON live_trades(t_mono_ns, seq, trade_index);
            CREATE INDEX idx_live_trades_venue ON live_trades(venue, seq);
            """
        )
        self.conn.commit()
        self.conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        self.conn.execute("PRAGMA journal_mode=DELETE;")
        self.conn.close()

    def close_on_error(self) -> None:
        try:
            self.conn.close()
        except Exception:
            pass


def verify_event_store(
    db_path: str,
    expected_session_id: str,
    expected_book_rows: int,
    expected_book_obs_rows: int,
    expected_lifecycle_rows: int,
    expected_trade_rows: int,
    expected_interval_rows: int,
) -> dict:
    """Lightweight post-finalization integrity verification of the persisted SQLite event store."""
    errors: list[str] = []
    if not os.path.exists(db_path):
        return {"ok": False, "errors": ["missing_event_store_db"]}
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        qc = conn.execute("PRAGMA quick_check;").fetchone()
        if not qc or qc[0] != "ok":
            errors.append(f"sqlite_quick_check_failed:{qc}")

        book_cnt = conn.execute("SELECT COUNT(*) FROM book_events").fetchone()[0]
        obs_cnt = conn.execute("SELECT COUNT(*) FROM book_events WHERE event_kind='book_obs'").fetchone()[0]
        lc_cnt = conn.execute(
            "SELECT COUNT(*) FROM book_events WHERE event_kind IN ('conn_connecting','conn_open','conn_close','state_invalid')"
        ).fetchone()[0]
        trade_cnt = conn.execute("SELECT COUNT(*) FROM live_trades").fetchone()[0]
        iv_cnt = conn.execute("SELECT COUNT(*) FROM validity_intervals").fetchone()[0]
        non_causal = conn.execute(
            "SELECT COUNT(*) FROM live_trades WHERE book_seq IS NOT NULL AND book_seq >= seq"
        ).fetchone()[0]

        if book_cnt != expected_book_rows:
            errors.append(f"book_events_count_mismatch:expected={expected_book_rows},persisted={book_cnt}")
        if obs_cnt != expected_book_obs_rows:
            errors.append(f"book_obs_count_mismatch:expected={expected_book_obs_rows},persisted={obs_cnt}")
        if lc_cnt != expected_lifecycle_rows:
            errors.append(f"lifecycle_events_count_mismatch:expected={expected_lifecycle_rows},persisted={lc_cnt}")
        if trade_cnt != expected_trade_rows:
            errors.append(f"live_trades_count_mismatch:expected={expected_trade_rows},persisted={trade_cnt}")
        if iv_cnt != expected_interval_rows:
            errors.append(f"validity_intervals_count_mismatch:expected={expected_interval_rows},persisted={iv_cnt}")
        if non_causal != 0:
            errors.append(f"non_causal_trade_references_persisted:{non_causal}")

        meta = dict(conn.execute("SELECT key, value FROM metadata").fetchall())
        for req_k in ("schema_version", "reconstruct_version", "script_sha256", "session_id", "decimal_prec", "decimal_rounding", "source_archives_json"):
            if req_k not in meta or not meta[req_k]:
                errors.append(f"missing_metadata_key:{req_k}")
        if meta.get("schema_version") != SCHEMA_VERSION:
            errors.append(f"schema_version_mismatch:{meta.get('schema_version')}")
        if meta.get("session_id") != expected_session_id:
            errors.append(f"metadata_session_mismatch:{meta.get('session_id')}")

        idx_names = {
            r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()
        }
        for req_idx in ("idx_book_events_mono", "idx_book_events_venue_ch", "idx_live_trades_mono", "idx_live_trades_venue"):
            if req_idx not in idx_names:
                errors.append(f"missing_index:{req_idx}")

        return {
            "ok": len(errors) == 0,
            "errors": errors,
            "write_time_checks": [
                "composite_pk_plain_INSERT_book_events(seq,event_index)",
                "composite_pk_plain_INSERT_live_trades(seq,trade_index)",
                "in_stream_causal_check(book_seq<seq)",
            ],
            "post_finalization_checks": [
                "PRAGMA_quick_check",
                "persisted_row_counts_vs_writer_and_parity",
                "observation_and_lifecycle_event_preservation",
                "persisted_causal_trade_to_book_references",
                "required_metadata_and_schema_version",
                "required_indexes_present",
            ],
            "persisted_counts": {
                "book_events": book_cnt,
                "book_obs": obs_cnt,
                "lifecycle_events": lc_cnt,
                "live_trades": trade_cnt,
                "validity_intervals": iv_cnt,
                "non_causal_trade_refs": non_causal,
            },
        }
    finally:
        conn.close()


def update_rec001_recovery(
    inc: dict,
    gen: int,
    seq: int | None,
    t_utc_ns: int | None,
    cb_indep_valid: bool,
    cb_rec_valid: bool,
    event_type: str,
) -> None:
    """Evaluate REC-001 recovery predicate at the first causally observed satisfying event.

    Preserves separate timestamps for structural recovery, recorder-initialization recovery,
    and conservative (combined) recovery. Never backdates full recovery to an earlier snapshot,
    never overwrites established timestamps on duplicate events, and rejects wrong conn_gen.
    """
    if inc.get("recovered"):
        return
    trig_gen = inc.get("conn_gen", 0)
    if gen < trig_gen:
        return  # Ignore out-of-order / wrong earlier connection generation
    if inc.get("disconnected_after_trigger") and gen <= trig_gen:
        return  # After disconnect, recovery MUST occur in a newer connection generation
    if seq is not None and inc.get("trigger_seq") is not None and seq <= inc["trigger_seq"]:
        return  # Never count trigger event itself or earlier events as recovery

    utc_s = _utc_iso(t_utc_ns)
    if cb_indep_valid and inc.get("structural_recovery_seq") is None:
        inc["structural_recovery_seq"] = seq
        inc["structural_recovery_utc"] = utc_s
        inc["structural_recovery_conn_gen"] = gen
    if cb_rec_valid and inc.get("recorder_init_recovery_seq") is None:
        inc["recorder_init_recovery_seq"] = seq
        inc["recorder_init_recovery_utc"] = utc_s
        inc["recorder_init_recovery_conn_gen"] = gen
    if cb_indep_valid and cb_rec_valid:
        inc["conservative_recovery_seq"] = seq
        inc["conservative_recovery_utc"] = utc_s
        inc["conservative_recovery_conn_gen"] = gen
        inc["recovered"] = True
        inc["recovery_seq"] = seq
        inc["recovery_utc"] = utc_s
        inc["recovery_event_type"] = event_type
        inc["recovery_mechanism"] = (
            "reconnect_and_fresh_snapshot" if gen > trig_gen else "incremental_l2_update_same_gen"
        )


def classify_and_evaluate_rec001(
    incidents: list[dict],
    expected_targets: list[dict],
) -> tuple[bool, list[str]]:
    """Classify each REC-001 incident from actual evidence and evaluate the acceptance gate."""
    gate_errors: list[str] = []

    for inc in incidents:
        extra = inc.get("extra") or {}
        has_pre = len(inc.get("pre_events") or []) >= 1
        truncated = bool(inc.get("post_buffer_truncated", False))
        recovered = bool(inc.get("recovered", False))
        tk = inc.get("trigger_kind")

        if truncated and not recovered:
            cls = "unresolved_or_insufficient_evidence"
        elif tk == "cb_l2_crossed_or_empty":
            if extra.get("reconstruction_integrity") is False:
                cls = "reconstruction_integrity_loss"
            elif (extra.get("crossed") or extra.get("empty_sided")) and has_pre:
                cls = "confirmed_structural_invalidity"
            else:
                cls = "unresolved_or_insufficient_evidence"
        elif tk == "recorder_init_timeout_after_usable":
            if extra.get("reconstruction_integrity") is False:
                cls = "reconstruction_integrity_loss"
            elif extra.get("crossed") or extra.get("empty_sided"):
                cls = "confirmed_structural_invalidity"
            elif extra.get("indep_valid") is True and has_pre:
                cls = "recorder_only_invalidation"
            else:
                cls = "unresolved_or_insufficient_evidence"
        else:
            cls = "unresolved_or_insufficient_evidence"

        inc["classification"] = cls
        if cls == "unresolved_or_insufficient_evidence":
            gate_errors.append(
                f"unresolved_rec001_incident:seq={inc.get('trigger_seq')},gen={inc.get('conn_gen')},truncated={truncated}"
            )

    # Verify all expected targets (e.g., primary 7d Dec 1 gen 3 & gen 5) were captured & classified
    for tgt in expected_targets:
        t_gen = tgt.get("conn_gen")
        t_utc_s = tgt.get("approx_utc")
        t_win_s = float(tgt.get("window_s", 10.0))
        t_ns = _parse_rfc3339_ns(t_utc_s) if t_utc_s else None

        matched = None
        for inc in incidents:
            if t_gen is not None and inc.get("conn_gen") != t_gen:
                continue
            if t_ns is not None:
                i_ns = _parse_rfc3339_ns(inc.get("trigger_utc"))
                if i_ns is None or abs(i_ns - t_ns) > int(t_win_s * 1e9):
                    continue
            matched = inc
            break

        if matched is None:
            gate_errors.append(f"missing_expected_rec001_target:gen={t_gen},approx_utc={t_utc_s}")
        elif matched.get("classification") == "unresolved_or_insufficient_evidence":
            gate_errors.append(f"incomplete_expected_rec001_target:gen={t_gen},approx_utc={t_utc_s}")
        elif not matched.get("recovered"):
            gate_errors.append(f"unrecovered_expected_rec001_target:gen={t_gen},approx_utc={t_utc_s}")

    return len(gate_errors) == 0, gate_errors


def discover_and_validate_manifest(
    in_dir: str,
    expected_manifest: dict,
) -> tuple[list[dict], list[dict], list[str]]:
    """Validate expected session archives (part numbers, UTC days, gzip requirement, exact SHA-256 spec)."""
    session_id = expected_manifest["session_id"]
    expected_parts_cfg = expected_manifest.get("expected_parts") or []
    require_gzip = bool(expected_manifest.get("require_gzip", True))

    primary: list[dict] = []
    excluded: list[dict] = []
    errors: list[str] = []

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
        else:
            excluded.append({"filename": name, "size_bytes": os.path.getsize(full)})

    primary.sort(key=lambda x: (x["part"], x["filename"]))
    expected_by_part = {int(ep["part"]): ep for ep in expected_parts_cfg}
    found_parts = [p["part"] for p in primary]
    missing = sorted(set(expected_by_part.keys()) - set(found_parts))
    unexpected = sorted(set(found_parts) - set(expected_by_part.keys()))
    dups = sorted({p for p in found_parts if found_parts.count(p) > 1})

    if missing:
        errors.append(f"missing_expected_parts:{missing}")
    if unexpected:
        errors.append(f"unexpected_primary_parts:{unexpected}")
    if dups:
        errors.append(f"duplicate_primary_parts:{dups}")

    for p in primary:
        if require_gzip and not p["is_gz"]:
            errors.append(f"uncompressed_archive_not_allowed:{p['filename']}")
        ep = expected_by_part.get(p["part"])
        if ep:
            p["expected_sha256"] = ep.get("sha256")
            if ep.get("day") and p["day"] != ep["day"]:
                errors.append(f"part_day_mismatch:part{p['part']:03d} expected={ep['day']} found={p['day']}")
        else:
            p["expected_sha256"] = None

    return primary, excluded, errors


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
        seen: set[str] = set()
        for r in rows:
            for k in r.keys():
                if k not in seen:
                    seen.add(k)
                    fieldnames.append(k)
        with open(tmp, "wt", encoding="utf-8", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(rows)
    os.replace(tmp, path)


def run_reconstruction(
    in_dir: str,
    expected_manifest: dict,
    out_dir: str,
    progress_every: int = 200_000,
    quiet: bool = False,
) -> dict:
    """Execute single-pass causal Stage 2B reconstruction into a strictly fresh/empty out_dir."""
    if os.path.exists(out_dir):
        if not os.path.isdir(out_dir):
            raise FileExistsError(f"Output path exists and is not a directory: {out_dir}")
        existing = os.listdir(out_dir)
        if existing:
            raise FileExistsError(
                f"Refusing to run in non-empty output directory {out_dir} "
                f"(found {len(existing)} item(s), e.g. {existing[:5]}). Use a fresh --out-dir."
            )
    else:
        os.makedirs(out_dir, exist_ok=False)

    session_id = expected_manifest["session_id"]
    in_progress_marker = os.path.join(out_dir, "RECONSTRUCT_IN_PROGRESS.json")
    complete_marker = os.path.join(out_dir, "RECONSTRUCT_COMPLETE.json")

    start_utc = datetime.datetime.now(datetime.timezone.utc)
    t0_wall = time.monotonic()
    with open(in_progress_marker, "wt", encoding="utf-8") as f:
        json.dump({
            "reconstruct_version": RECONSTRUCT_VERSION,
            "schema_version": SCHEMA_VERSION,
            "session_id": session_id,
            "started_utc": start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "status": "in_progress",
        }, f, indent=2)

    primary, excluded, manifest_errors = discover_and_validate_manifest(in_dir, expected_manifest)
    if not primary:
        raise FileNotFoundError(f"No archives found for session {session_id!r} in {in_dir}")

    db_path = os.path.join(out_dir, "reconstructed_market.sqlite")
    store = EventStoreWriter(db_path)

    cb = CoinbaseL2Reconstructor("USDT-USDC")
    okx_bbo = OkxSnapshotChannel("bbo-tbt", "USDC-USDT")
    okx_b5 = OkxSnapshotChannel("books5", "USDC-USDT")
    cb_rec = RecorderValidityTracker("coinbase", COINBASE_REQUIRED_CHANNELS)
    okx_rec = RecorderValidityTracker("okx_us", OKX_REQUIRED_CHANNELS)
    freshness = TimeWeightedFreshnessAccumulator()

    # Event-weighted quote age & OKX cross-channel comparison diagnostics
    ev_age_hists = {
        "cb_l2_any": EventWeightedHistogram(),
        "cb_l2_touch": EventWeightedHistogram(),
        "okx_bbo": EventWeightedHistogram(),
        "okx_books5": EventWeightedHistogram(),
    }
    bbo_vs_b5 = {
        "comparisons": 0,
        "contemporaneous_count": 0,
        "asynchronous_count": 0,
        "contemporaneous_bid_px_agree": 0,
        "contemporaneous_ask_px_agree": 0,
        "contemporaneous_bid_qty_agree": 0,
        "contemporaneous_ask_qty_agree": 0,
        "asynchronous_bid_px_agree": 0,
        "asynchronous_ask_px_agree": 0,
        "time_sep_hist": EventWeightedHistogram(),
    }

    # Validity interval tracking for SQLite validity_intervals
    open_iv: dict[tuple[str, str], tuple[int, int, int] | None] = {}

    def _sync_interval(stream: str, state_kind: str, active: bool, conn_gen: int, t_mono_ns: int, seq: int) -> None:
        key = (stream, state_kind)
        cur = open_iv.get(key)
        if active and cur is None:
            open_iv[key] = (conn_gen, t_mono_ns, seq)
        elif not active and cur is not None:
            cg, s_mono, s_seq = cur
            if t_mono_ns > s_mono:
                store.add_validity_interval((stream, state_kind, cg, s_mono, t_mono_ns, s_seq, seq))
            open_iv[key] = None
        elif active and cur is not None and cur[0] != conn_gen:
            cg, s_mono, s_seq = cur
            if t_mono_ns > s_mono:
                store.add_validity_interval((stream, state_kind, cg, s_mono, t_mono_ns, s_seq, seq))
            open_iv[key] = (conn_gen, t_mono_ns, seq)

    # Bounded anomaly register + REC-001 deep trace capture
    anomalies: list[dict] = []
    anomaly_overflow = 0
    def _add_anom(kind: str, archive: str, line_no: int, seq: int | None, conn: str, gen: int, detail: dict) -> None:
        nonlocal anomaly_overflow
        if len(anomalies) < MAX_INMEM_ANOMALIES:
            anomalies.append({
                "kind": kind, "archive": archive, "line_no": line_no,
                "seq": seq, "conn": conn, "conn_gen": gen, "detail": detail,
            })
        else:
            anomaly_overflow += 1

    # REC-001 capture: rolling pre-buffer of Coinbase L2 + lifecycle events, and active incident traces
    cb_pre_buf: deque = deque(maxlen=REC001_PRE_CONTEXT)
    rec001_incidents: list[dict] = []
    active_rec001: list[dict] = []

    def _append_rec001_post(inc: dict, entry: dict) -> None:
        if len(inc["post_events"]) < REC001_MAX_POST_EVENTS:
            inc["post_events"].append(entry)
        elif not inc["recovered"]:
            inc["post_buffer_truncated"] = True

    def _open_rec001(trigger_kind: str, archive: str, line_no: int, rec: dict, extra: dict) -> None:
        for inc in active_rec001:
            if inc["conn_gen"] == rec.get("conn_gen") and inc["trigger_seq"] >= (rec.get("seq", 0) - 10):
                # Do NOT double-append here; lifecycle handler appends each distinct source seq once
                return
        inc = {
            "trigger_kind": trigger_kind,
            "archive": archive,
            "line_no": line_no,
            "trigger_seq": rec.get("seq"),
            "trigger_utc": _utc_iso(rec.get("t_utc_ns")),
            "conn_gen": rec.get("conn_gen"),
            "trigger_raw": rec.get("raw"),
            "trigger_data": rec.get("data"),
            "extra": extra,
            "pre_events": list(cb_pre_buf),
            "post_events": [],
            "post_buffer_truncated": False,
            "disconnected_after_trigger": False,
            "structural_recovery_seq": None,
            "structural_recovery_utc": None,
            "structural_recovery_conn_gen": None,
            "recorder_init_recovery_seq": None,
            "recorder_init_recovery_utc": None,
            "recorder_init_recovery_conn_gen": None,
            "conservative_recovery_seq": None,
            "conservative_recovery_utc": None,
            "conservative_recovery_conn_gen": None,
            "recovered": False,
            "recovery_mechanism": None,
            "recovery_event_type": None,
            "recovery_seq": None,
            "recovery_utc": None,
            "classification": None,
        }
        rec001_incidents.append(inc)
        active_rec001.append(inc)

    # Physical, sequence, trade & channel parity counters
    total_records = 0
    total_compressed_bytes = 0
    total_decompressed_bytes = 0
    malformed_lines = 0
    oversized_lines = 0
    session_id_mismatches = 0
    gzip_errors: list[dict] = []
    hash_mismatches: list[dict] = []
    local_seq_breaks = 0
    mono_regressions = 0
    causal_violations = 0
    expected_book_obs_rows = 0
    expected_lifecycle_rows = 0
    prev_seq: int | None = None
    prev_mono_ns: int | None = None
    prev_utc_ns: int | None = None
    window_start_mono_ns: int | None = None
    window_end_mono_ns: int | None = None
    window_start_utc_ns: int | None = None
    window_end_utc_ns: int | None = None
    saw_recorder_start = False
    saw_recorder_stop = False
    window_stopped = False
    post_stop_records = 0

    venue_channel_counts: dict[str, dict[str, int]] = {"coinbase": {}, "okx_us": {}}
    unique_live_trades = {"coinbase": 0, "okx_us": 0}
    daily_stats: dict[str, dict] = {}
    archive_results: list[dict] = []

    def _day_bucket(day_str: str) -> dict:
        if day_str not in daily_stats:
            daily_stats[day_str] = {
                "utc_day": day_str,
                "cb_l2_msgs": 0, "okx_bbo_msgs": 0, "okx_books5_msgs": 0,
                "cb_live_trades": 0, "okx_live_trades": 0,
                "cb_crossed": 0, "cb_empty": 0,
            }
        return daily_stats[day_str]

    try:
        for finfo in primary:
            fname = finfo["filename"]
            fpath = finfo["path"]
            is_gz = finfo["is_gz"]
            exp_sha = finfo.get("expected_sha256")
            file_lines = 0
            file_decomp_bytes = 0
            file_gzip_ok = True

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
                        gzip_errors.append({"archive": fname, "line_no": line_no + 1, "error": f"{type(exc).__name__}: {exc}"})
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
                        while True:
                            chunk = stream.readline(MAX_RECORD_BYTES)
                            file_decomp_bytes += len(chunk)
                            total_decompressed_bytes += len(chunk)
                            if not chunk or chunk.endswith(b"\n"):
                                break
                        continue

                    if progress_every and not quiet and (total_records % progress_every == 0):
                        dt = max(1e-6, time.monotonic() - t0_wall)
                        print(
                            f"[{dt:6.1f}s] {fname} | records={total_records:,} ({total_records/dt:,.0f}/s) "
                            f"| book_rows={store.book_rows_written:,} | live_trades={store.trade_rows_written:,}",
                            file=sys.stderr,
                            flush=True,
                        )

                    try:
                        rec = json.loads(raw_line.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                        malformed_lines += 1
                        _add_anom("malformed_line", fname, line_no, None, "recorder", 0, {"error": str(exc)})
                        continue
                    if not isinstance(rec, dict):
                        malformed_lines += 1
                        continue
                    if rec.get("session_id") != session_id:
                        session_id_mismatches += 1

                    seq = rec.get("seq")
                    t_mono_ns = rec.get("t_mono_ns")
                    t_utc_ns = rec.get("t_utc_ns")
                    conn = rec.get("conn", "unknown")
                    gen = rec.get("conn_gen", 0)
                    ch = rec.get("channel")
                    t_type = rec.get("type", "unknown")

                    if isinstance(seq, int):
                        if prev_seq is not None and seq != prev_seq + 1:
                            local_seq_breaks += 1
                            _add_anom("local_seq_break", fname, line_no, seq, conn, gen, {"expected": prev_seq + 1, "got": seq})
                        prev_seq = seq

                    if isinstance(t_mono_ns, int) and isinstance(t_utc_ns, int):
                        if prev_mono_ns is not None and t_mono_ns < prev_mono_ns:
                            mono_regressions += 1
                            _add_anom("mono_regression", fname, line_no, seq, conn, gen, {"prev": prev_mono_ns, "curr": t_mono_ns})

                        if not window_stopped:
                            if window_start_mono_ns is None:
                                window_start_mono_ns = t_mono_ns
                                window_start_utc_ns = t_utc_ns
                            elif prev_mono_ns is not None and t_mono_ns > prev_mono_ns:
                                seg_day = _utc_day_str(prev_utc_ns if prev_utc_ns is not None else t_utc_ns)
                                freshness.advance(prev_mono_ns, t_mono_ns, seg_day, cb, okx_bbo, okx_b5, cb_rec, okx_rec)
                            window_end_mono_ns = t_mono_ns
                            window_end_utc_ns = t_utc_ns
                        prev_mono_ns = t_mono_ns
                        prev_utc_ns = t_utc_ns

                    if window_stopped:
                        # Post-stop bookkeeping (e.g., compress_done) counts in physical/record parity
                        # but MUST NOT extend market observation coverage or validity intervals!
                        post_stop_records += 1
                        continue

                    if t_type == "recorder_start" and isinstance(t_mono_ns, int):
                        saw_recorder_start = True
                        window_start_mono_ns = t_mono_ns
                        window_start_utc_ns = t_utc_ns
                        continue
                    if t_type == "recorder_stop":
                        saw_recorder_stop = True
                        window_stopped = True
                        if isinstance(t_mono_ns, int):
                            window_end_mono_ns = t_mono_ns
                            window_end_utc_ns = t_utc_ns
                            # Close all open validity intervals at exact recorder_stop boundary
                            for (iv_stream, state_kind), val in list(open_iv.items()):
                                if val is not None:
                                    cg, s_mono, s_seq = val
                                    if t_mono_ns > s_mono:
                                        store.add_validity_interval((iv_stream, state_kind, cg, s_mono, t_mono_ns, s_seq, seq))
                                    open_iv[(iv_stream, state_kind)] = None
                        continue

                    # Update recorder-reported validity tracker (kept strictly separate from independent validity!)
                    was_cb_rec_valid = cb_rec.recorder_valid
                    was_cb_ever_usable = cb_rec.ever_usable_in_gen
                    if conn == "coinbase":
                        cb_rec.on_event(rec)
                    elif conn == "okx_us":
                        okx_rec.on_event(rec)

                    # Lifecycle state transitions affecting independent books
                    if t_type in ("conn_connecting", "conn_open", "conn_close", "state_invalid"):
                        ev_idx = 0
                        if conn == "coinbase":
                            if t_type == "conn_connecting":
                                cb.clear_for_new_gen_or_disconnect(gen, is_open=False)
                            elif t_type == "conn_open":
                                if gen != cb.conn_gen:
                                    cb.clear_for_new_gen_or_disconnect(gen, is_open=True)
                                else:
                                    cb.conn_open = True
                            elif t_type == "conn_close":
                                cb.clear_for_new_gen_or_disconnect(gen, is_open=False)
                            # NOTE (Correction C): recorder state_invalid does NOT erase cb.indep_valid!
                            if t_type == "state_invalid" and (rec.get("data") or {}).get("reason") == "init_timeout" and was_cb_ever_usable:
                                _open_rec001("recorder_init_timeout_after_usable", fname, line_no, rec, {
                                    "indep_valid": cb.indep_valid,
                                    "reconstruction_integrity": cb.reconstruction_integrity,
                                    "crossed": cb.is_crossed,
                                    "empty_sided": cb.is_empty_sided,
                                    "best_bid": [_dec_str(x) for x in cb.bids.best()] if cb.bids.best() else None,
                                    "best_ask": [_dec_str(x) for x in cb.asks.best()] if cb.asks.best() else None,
                                })

                            if isinstance(seq, int) and isinstance(t_mono_ns, int) and isinstance(t_utc_ns, int):
                                expected_lifecycle_rows += 1
                                store.add_book_event((
                                    seq, ev_idx, t_mono_ns, t_utc_ns, None, "coinbase", "l2_data", gen,
                                    t_type, t_type, int(cb.indep_valid), int(cb_rec.recorder_valid),
                                    int(cb.indep_valid and cb_rec.recorder_valid),
                                    None, None, None, None, None, None, None, None,
                                    cb.last_l2_obs_mono_ns, cb.last_touch_obs_mono_ns, None,
                                ))
                                _sync_interval("coinbase:l2_data", "indep_valid", cb.indep_valid, gen, t_mono_ns, seq)
                                _sync_interval("coinbase:l2_data", "recorder_valid", cb_rec.recorder_valid, gen, t_mono_ns, seq)
                                _sync_interval("coinbase:l2_data", "conservative_eligible", cb.indep_valid and cb_rec.recorder_valid, gen, t_mono_ns, seq)

                            # Append lifecycle to REC-001 rolling pre-buffer / active post-buffers
                            snap_entry = {
                                "seq": seq, "t_utc": _utc_iso(t_utc_ns), "conn_gen": gen,
                                "type": t_type, "data": rec.get("data"),
                                "indep_valid": cb.indep_valid, "recorder_valid": cb_rec.recorder_valid,
                            }
                            cb_pre_buf.append(snap_entry)
                            still_active = []
                            for inc in active_rec001:
                                if t_type == "conn_close":
                                    inc["disconnected_after_trigger"] = True
                                _append_rec001_post(inc, snap_entry)
                                if not inc["recovered"] and not inc["post_buffer_truncated"]:
                                    still_active.append(inc)
                            active_rec001 = still_active

                        elif conn == "okx_us":
                            if t_type == "conn_connecting":
                                okx_bbo.clear_for_new_gen_or_disconnect(gen, is_open=False)
                                okx_b5.clear_for_new_gen_or_disconnect(gen, is_open=False)
                            elif t_type == "conn_open":
                                if gen != okx_bbo.conn_gen:
                                    okx_bbo.clear_for_new_gen_or_disconnect(gen, is_open=True)
                                    okx_b5.clear_for_new_gen_or_disconnect(gen, is_open=True)
                                else:
                                    okx_bbo.conn_open = True
                                    okx_b5.conn_open = True
                            elif t_type == "conn_close":
                                okx_bbo.clear_for_new_gen_or_disconnect(gen, is_open=False)
                                okx_b5.clear_for_new_gen_or_disconnect(gen, is_open=False)
                            # Correction A: Emit one row per affected channel with composite PK (seq, event_index)!
                            if isinstance(seq, int) and isinstance(t_mono_ns, int) and isinstance(t_utc_ns, int):
                                for idx_ch, okx_ch in enumerate((okx_bbo, okx_b5)):
                                    expected_lifecycle_rows += 1
                                    store.add_book_event((
                                        seq, idx_ch, t_mono_ns, t_utc_ns, None, "okx_us", okx_ch.channel, gen,
                                        t_type, t_type, int(okx_ch.indep_valid), int(okx_rec.recorder_valid),
                                        int(okx_ch.indep_valid and okx_rec.recorder_valid),
                                        None, None, None, None, None, None, None, None,
                                        okx_ch.last_obs_mono_ns, okx_ch.last_change_mono_ns, None,
                                    ))
                                    _sync_interval(f"okx_us:{okx_ch.channel}", "indep_valid", okx_ch.indep_valid, gen, t_mono_ns, seq)
                                    _sync_interval(f"okx_us:{okx_ch.channel}", "recorder_valid", okx_rec.recorder_valid, gen, t_mono_ns, seq)
                                    _sync_interval(f"okx_us:{okx_ch.channel}", "conservative_eligible", okx_ch.indep_valid and okx_rec.recorder_valid, gen, t_mono_ns, seq)
                        continue

                    if t_type == "sub_ack" and conn == "coinbase":
                        # REC2B-006: Evaluate REC-001 recovery on sub_ack (diagnostic tracker only;
                        # does NOT alter book_events, validity_intervals, or coverage metrics)
                        snap_entry = {
                            "seq": seq, "t_utc": _utc_iso(t_utc_ns), "conn_gen": gen,
                            "type": t_type, "data": rec.get("data"),
                            "indep_valid": cb.indep_valid, "recorder_valid": cb_rec.recorder_valid,
                        }
                        cb_pre_buf.append(snap_entry)
                        still_active = []
                        for inc in active_rec001:
                            _append_rec001_post(inc, snap_entry)
                            update_rec001_recovery(inc, gen, seq, t_utc_ns, cb.indep_valid, cb_rec.recorder_valid, "sub_ack")
                            if not inc["recovered"] and not inc["post_buffer_truncated"]:
                                still_active.append(inc)
                        active_rec001 = still_active
                        continue

                    if t_type == "snapshot_recovered" and conn == "coinbase":
                        snap_entry = {
                            "seq": seq, "t_utc": _utc_iso(t_utc_ns), "conn_gen": gen,
                            "type": t_type, "data": rec.get("data"),
                            "indep_valid": cb.indep_valid, "recorder_valid": cb_rec.recorder_valid,
                        }
                        cb_pre_buf.append(snap_entry)
                        still_active = []
                        for inc in active_rec001:
                            _append_rec001_post(inc, snap_entry)
                            update_rec001_recovery(inc, gen, seq, t_utc_ns, cb.indep_valid, cb_rec.recorder_valid, "snapshot_recovered")
                            if not inc["recovered"] and not inc["post_buffer_truncated"]:
                                still_active.append(inc)
                        active_rec001 = still_active
                        if isinstance(seq, int) and isinstance(t_mono_ns, int):
                            _sync_interval("coinbase:l2_data", "recorder_valid", cb_rec.recorder_valid, gen, t_mono_ns, seq)
                            _sync_interval("coinbase:l2_data", "conservative_eligible", cb.indep_valid and cb_rec.recorder_valid, gen, t_mono_ns, seq)
                        continue

                    if t_type == "snapshot_recovered" and conn == "okx_us":
                        if isinstance(seq, int) and isinstance(t_mono_ns, int):
                            for okx_ch in (okx_bbo, okx_b5):
                                _sync_interval(f"okx_us:{okx_ch.channel}", "recorder_valid", okx_rec.recorder_valid, gen, t_mono_ns, seq)
                                _sync_interval(f"okx_us:{okx_ch.channel}", "conservative_eligible", okx_ch.indep_valid and okx_rec.recorder_valid, gen, t_mono_ns, seq)
                        continue

                    if t_type != "ws_in" or conn not in ("coinbase", "okx_us"):
                        continue

                    day_str = _utc_day_str(t_utc_ns) if isinstance(t_utc_ns, int) else finfo["day"]
                    ch_key = str(ch or "unknown")
                    venue_channel_counts[conn][ch_key] = venue_channel_counts[conn].get(ch_key, 0) + 1
                    dbkt = _day_bucket(day_str)

                    raw_str = rec.get("raw")
                    if not isinstance(raw_str, str):
                        continue
                    try:
                        payload = json.loads(raw_str)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(payload, dict):
                        continue

                    # --- COINBASE ws_in ---
                    if conn == "coinbase":
                        if not cb.conn_open and gen > 0:
                            cb.state_ambiguous = True
                        elif gen != cb.conn_gen:
                            cb.clear_for_new_gen_or_disconnect(gen, is_open=True)
                        ok_seq, seq_err = cb.check_seq(payload.get("sequence_num"), is_l2=(ch == "l2_data"))
                        if not ok_seq:
                            _add_anom("cb_seq_violation", fname, line_no, seq, conn, gen, {"error": seq_err})

                        if ch == "heartbeats":
                            # Heartbeats establish connection liveness ONLY — never refresh quote prices!
                            cb.last_liveness_mono_ns = t_mono_ns
                            continue

                        if ch == "l2_data":
                            dbkt["cb_l2_msgs"] += 1
                            was_indep = cb.indep_valid
                            prev_l2_obs = cb.last_l2_obs_mono_ns
                            prev_touch_obs = cb.last_touch_obs_mono_ns
                            exch_ts_ns = _parse_rfc3339_ns(payload.get("timestamp"))
                            res = cb.apply_l2_message(payload, seq, t_mono_ns, exch_ts_ns)
                            if not res["ok"]:
                                _add_anom("cb_l2_malformed", fname, line_no, seq, conn, gen, res)
                            else:
                                if res["crossed"]:
                                    dbkt["cb_crossed"] += 1
                                if res["empty_sided"]:
                                    dbkt["cb_empty"] += 1
                                if prev_l2_obs is not None and t_mono_ns >= prev_l2_obs:
                                    ev_age_hists["cb_l2_any"].add((t_mono_ns - prev_l2_obs) / 1e6)
                                if prev_touch_obs is not None and t_mono_ns >= prev_touch_obs:
                                    ev_age_hists["cb_l2_touch"].add((t_mono_ns - prev_touch_obs) / 1e6)
                                if was_indep and not cb.indep_valid:
                                    _add_anom("cb_indep_usability_lost", fname, line_no, seq, conn, gen, {
                                        "crossed": res["crossed"], "empty_sided": res["empty_sided"],
                                        "change_kind": res["change_kind"],
                                    })
                                    _open_rec001("cb_l2_crossed_or_empty", fname, line_no, rec, {
                                        "crossed": res["crossed"], "empty_sided": res["empty_sided"],
                                        "change_kind": res["change_kind"],
                                        "pre_bb": [_dec_str(x) for x in res["pre_bb"]] if res["pre_bb"] else None,
                                        "pre_ba": [_dec_str(x) for x in res["pre_ba"]] if res["pre_ba"] else None,
                                        "post_bb": [_dec_str(x) for x in res["post_bb"]] if res["post_bb"] else None,
                                        "post_ba": [_dec_str(x) for x in res["post_ba"]] if res["post_ba"] else None,
                                        "reconstruction_integrity": cb.reconstruction_integrity,
                                    })

                            bb = cb.bids.best() if cb.indep_valid else None
                            ba = cb.asks.best() if cb.indep_valid else None
                            depth5 = cb.top5_json() if res.get("change_kind") in ("snapshot", "bbo_price_change", "bbo_qty_change", "top5_depth_change") else None
                            expected_book_obs_rows += 1
                            store.add_book_event((
                                seq, 0, t_mono_ns, t_utc_ns, exch_ts_ns, "coinbase", "l2_data", gen,
                                "book_obs", res["change_kind"], int(cb.indep_valid), int(cb_rec.recorder_valid),
                                int(cb.indep_valid and cb_rec.recorder_valid),
                                _dec_str(bb[0]) if bb else None, _dec_str(bb[1]) if bb else None,
                                _dec_str(ba[0]) if ba else None, _dec_str(ba[1]) if ba else None,
                                _dec_str(bb[0]) if bb else None, _dec_str(bb[1]) if bb else None,
                                _dec_str(ba[0]) if ba else None, _dec_str(ba[1]) if ba else None,
                                cb.last_l2_obs_mono_ns, cb.last_touch_obs_mono_ns, depth5,
                            ))
                            _sync_interval("coinbase:l2_data", "indep_valid", cb.indep_valid, gen, t_mono_ns, seq)
                            _sync_interval("coinbase:l2_data", "conservative_eligible", cb.indep_valid and cb_rec.recorder_valid, gen, t_mono_ns, seq)

                            # Maintain REC-001 rolling buffer & detect same-gen incremental recovery
                            l2_snap = {
                                "seq": seq, "t_utc": _utc_iso(t_utc_ns), "conn_gen": gen, "type": "l2_data",
                                "change_kind": res["change_kind"], "indep_valid": cb.indep_valid,
                                "bb": [_dec_str(x) for x in cb.bids.best()] if cb.bids.best() else None,
                                "ba": [_dec_str(x) for x in cb.asks.best()] if cb.asks.best() else None,
                                "bid_levels": len(cb.bids), "ask_levels": len(cb.asks),
                            }
                            cb_pre_buf.append(l2_snap)
                            still_active = []
                            for inc in active_rec001:
                                _append_rec001_post(inc, l2_snap)
                                update_rec001_recovery(inc, gen, seq, t_utc_ns, cb.indep_valid, cb_rec.recorder_valid, "l2_data")
                                if not inc["recovered"] and not inc["post_buffer_truncated"]:
                                    still_active.append(inc)
                            active_rec001 = still_active

                        elif ch == "market_trades":
                            # Strict causal alignment: read CB book state strictly BEFORE this seq (cb.last_book_seq < seq)
                            if cb.last_book_seq is not None and cb.last_book_seq >= seq:
                                causal_violations += 1
                            bb = cb.bids.best() if cb.indep_valid else None
                            ba = cb.asks.best() if cb.indep_valid else None
                            l2_age = round((t_mono_ns - cb.last_l2_obs_mono_ns) / 1e6, 3) if (cb.indep_valid and cb.last_l2_obs_mono_ns is not None) else None
                            touch_age = round((t_mono_ns - cb.last_touch_obs_mono_ns) / 1e6, 3) if (cb.indep_valid and cb.last_touch_obs_mono_ns is not None) else None

                            trade_idx = 0
                            for ev in payload.get("events", []) or []:
                                if not isinstance(ev, dict):
                                    continue
                                is_snap = ev.get("type") == "snapshot"
                                for tr in ev.get("trades", []) or []:
                                    if not isinstance(tr, dict):
                                        continue
                                    tid = tr.get("trade_id")
                                    if tid is None:
                                        continue
                                    is_first_live = store.check_and_record_trade_id("coinbase", str(tid), is_snap, seq)
                                    if not is_first_live:
                                        continue
                                    px_s = str(tr.get("price", ""))
                                    sz_s = str(tr.get("size", ""))
                                    try:
                                        px_d = _parse_finite_decimal(px_s, "cb_trade_px")
                                        sz_d = _parse_finite_decimal(sz_s, "cb_trade_sz")
                                    except ValueError:
                                        continue
                                    orig_side = tr.get("side")
                                    agg_side = normalize_trade_side_usdt("coinbase", orig_side)
                                    ex_tr_ns = _parse_rfc3339_ns(tr.get("time"))
                                    unique_live_trades["coinbase"] += 1
                                    dbkt["cb_live_trades"] += 1
                                    store.add_live_trade((
                                        seq, trade_idx, t_mono_ns, t_utc_ns, ex_tr_ns, "coinbase", gen,
                                        str(tid), orig_side, agg_side, _dec_str(px_d), _dec_str(sz_d),
                                        _dec_str(px_d), _dec_str(sz_d), 1,
                                        cb.last_book_seq, cb.conn_gen if cb.last_book_seq is not None else None,
                                        int(cb.indep_valid), int(cb_rec.recorder_valid),
                                        l2_age, touch_age,
                                        _dec_str(bb[0]) if bb else None, _dec_str(ba[0]) if ba else None,
                                    ))
                                    trade_idx += 1

                    # --- OKX US ws_in ---
                    elif conn == "okx_us":
                        if not okx_bbo.conn_open and gen > 0:
                            okx_bbo.state_ambiguous = True
                            okx_b5.state_ambiguous = True
                        elif gen != okx_bbo.conn_gen:
                            okx_bbo.clear_for_new_gen_or_disconnect(gen, is_open=True)
                            okx_b5.clear_for_new_gen_or_disconnect(gen, is_open=True)
                        arg = payload.get("arg") if isinstance(payload.get("arg"), dict) else {}
                        arg_inst = arg.get("instId")
                        data_list = payload.get("data")
                        if not isinstance(data_list, list):
                            continue

                        if ch in ("bbo-tbt", "books5"):
                            target = okx_bbo if ch == "bbo-tbt" else okx_b5
                            other = okx_b5 if ch == "bbo-tbt" else okx_bbo
                            if ch == "bbo-tbt":
                                dbkt["okx_bbo_msgs"] += 1
                            else:
                                dbkt["okx_books5_msgs"] += 1

                            for e_idx, entry in enumerate(data_list):
                                prev_obs = target.last_obs_mono_ns
                                res = target.apply_snapshot_entry(entry, arg_inst, seq, t_mono_ns)
                                if not res["ok"]:
                                    _add_anom(f"okx_{ch}_invalid", fname, line_no, seq, conn, gen, res)
                                else:
                                    if prev_obs is not None and t_mono_ns >= prev_obs:
                                        ev_age_hists["okx_bbo" if ch == "bbo-tbt" else "okx_books5"].add((t_mono_ns - prev_obs) / 1e6)

                                    # Cross-channel bbo-tbt vs books5 diagnostic (NEVER merged!)
                                    if target.indep_valid and other.indep_valid and target.conn_gen == other.conn_gen and other.last_obs_mono_ns is not None:
                                        sep_ms = abs(t_mono_ns - other.last_obs_mono_ns) / 1e6
                                        bbo_vs_b5["comparisons"] += 1
                                        bbo_vs_b5["time_sep_hist"].add(sep_ms)
                                        bid_px_eq = okx_bbo.orig_bids[0][0] == okx_b5.orig_bids[0][0]
                                        ask_px_eq = okx_bbo.orig_asks[0][0] == okx_b5.orig_asks[0][0]
                                        bid_qty_eq = okx_bbo.orig_bids[0][1] == okx_b5.orig_bids[0][1]
                                        ask_qty_eq = okx_bbo.orig_asks[0][1] == okx_b5.orig_asks[0][1]
                                        if sep_ms <= CONTEMPORANEOUS_SEP_MS:
                                            bbo_vs_b5["contemporaneous_count"] += 1
                                            if bid_px_eq:
                                                bbo_vs_b5["contemporaneous_bid_px_agree"] += 1
                                            if ask_px_eq:
                                                bbo_vs_b5["contemporaneous_ask_px_agree"] += 1
                                            if bid_qty_eq:
                                                bbo_vs_b5["contemporaneous_bid_qty_agree"] += 1
                                            if ask_qty_eq:
                                                bbo_vs_b5["contemporaneous_ask_qty_agree"] += 1
                                        else:
                                            bbo_vs_b5["asynchronous_count"] += 1
                                            if bid_px_eq:
                                                bbo_vs_b5["asynchronous_bid_px_agree"] += 1
                                            if ask_px_eq:
                                                bbo_vs_b5["asynchronous_ask_px_agree"] += 1

                                ob = target.orig_bids[0] if target.indep_valid else None
                                oa = target.orig_asks[0] if target.indep_valid else None
                                nb = target.norm_bids[0] if target.indep_valid else None
                                na = target.norm_asks[0] if target.indep_valid else None
                                depth5 = target.top5_json() if (ch == "books5" and res.get("change_kind") != "unchanged_valid_obs") else None
                                expected_book_obs_rows += 1
                                store.add_book_event((
                                    seq, e_idx, t_mono_ns, t_utc_ns, res.get("exch_ts_ns"), "okx_us", ch, gen,
                                    "book_obs", res["change_kind"], int(target.indep_valid), int(okx_rec.recorder_valid),
                                    int(target.indep_valid and okx_rec.recorder_valid),
                                    _dec_str(ob[0]) if ob else None, _dec_str(ob[1]) if ob else None,
                                    _dec_str(oa[0]) if oa else None, _dec_str(oa[1]) if oa else None,
                                    _dec_str(nb[0]) if nb else None, _dec_str(nb[1]) if nb else None,
                                    _dec_str(na[0]) if na else None, _dec_str(na[1]) if na else None,
                                    target.last_obs_mono_ns, target.last_change_mono_ns, depth5,
                                ))
                                _sync_interval(f"okx_us:{ch}", "indep_valid", target.indep_valid, gen, t_mono_ns, seq)
                                _sync_interval(f"okx_us:{ch}", "conservative_eligible", target.indep_valid and okx_rec.recorder_valid, gen, t_mono_ns, seq)

                        elif ch == "trades":
                            # Strict causal alignment: read OKX bbo-tbt & books5 state strictly BEFORE this seq
                            if (okx_bbo.last_book_seq is not None and okx_bbo.last_book_seq >= seq) or (
                                okx_b5.last_book_seq is not None and okx_b5.last_book_seq >= seq
                            ):
                                causal_violations += 1
                            nb = okx_bbo.norm_bids[0] if okx_bbo.indep_valid else None
                            na = okx_bbo.norm_asks[0] if okx_bbo.indep_valid else None
                            bbo_age = round((t_mono_ns - okx_bbo.last_obs_mono_ns) / 1e6, 3) if (okx_bbo.indep_valid and okx_bbo.last_obs_mono_ns is not None) else None
                            b5_age = round((t_mono_ns - okx_b5.last_obs_mono_ns) / 1e6, 3) if (okx_b5.indep_valid and okx_b5.last_obs_mono_ns is not None) else None

                            trade_idx = 0
                            for tr in data_list:
                                if not isinstance(tr, dict):
                                    continue
                                tid = tr.get("tradeId")
                                if tid is None:
                                    continue
                                is_first_live = store.check_and_record_trade_id("okx_us", str(tid), False, seq)
                                if not is_first_live:
                                    continue
                                try:
                                    px_o = _parse_finite_decimal(tr.get("px"), "okx_trade_px")
                                    sz_o = _parse_finite_decimal(tr.get("sz"), "okx_trade_sz")
                                    px_n = normalize_okx_price(px_o)
                                    qty_n_usdt = normalize_okx_qty_usdt(sz_o, px_o)
                                except ValueError:
                                    continue
                                try:
                                    exec_cnt = max(1, int(tr.get("count", 1)))
                                except Exception:
                                    exec_cnt = 1
                                ex_tr_ns = None
                                if tr.get("ts") is not None:
                                    try:
                                        ex_tr_ns = int(tr["ts"]) * 1_000_000
                                    except Exception:
                                        ex_tr_ns = None
                                orig_side = tr.get("side")
                                agg_side = normalize_trade_side_usdt("okx_us", orig_side)
                                unique_live_trades["okx_us"] += 1
                                dbkt["okx_live_trades"] += 1
                                store.add_live_trade((
                                    seq, trade_idx, t_mono_ns, t_utc_ns, ex_tr_ns, "okx_us", gen,
                                    str(tid), orig_side, agg_side, _dec_str(px_o), _dec_str(sz_o),
                                    _dec_str(px_n), _dec_str(qty_n_usdt), exec_cnt,
                                    okx_bbo.last_book_seq, okx_bbo.conn_gen if okx_bbo.last_book_seq is not None else None,
                                    int(okx_bbo.indep_valid), int(okx_rec.recorder_valid),
                                    bbo_age, b5_age,
                                    _dec_str(nb[0]) if nb else None, _dec_str(na[0]) if na else None,
                                ))
                                trade_idx += 1
            finally:
                raw_fp.close()

            actual_sha = hreader.hexdigest()
            total_compressed_bytes += hreader.compressed_bytes
            sha_ok = (exp_sha is None) or (actual_sha == exp_sha.upper())
            if not sha_ok:
                hash_mismatches.append({"archive": fname, "expected_sha256": exp_sha, "actual_sha256": actual_sha})
            archive_results.append({
                "filename": fname,
                "day": finfo["day"],
                "part": finfo["part"],
                "compressed_bytes": hreader.compressed_bytes,
                "decompressed_bytes": file_decomp_bytes,
                "line_count": file_lines,
                "sha256": actual_sha,
                "expected_sha256": exp_sha,
                "sha256_match": sha_ok,
                "gzip_crc_ok": file_gzip_ok,
            })

        # Close any open validity intervals at window end
        if window_end_mono_ns is not None and prev_seq is not None:
            for (stream, state_kind), val in list(open_iv.items()):
                if val is not None:
                    cg, s_mono, s_seq = val
                    if window_end_mono_ns > s_mono:
                        store.add_validity_interval((stream, state_kind, cg, s_mono, window_end_mono_ns, s_seq, prev_seq))
                    open_iv[(stream, state_kind)] = None

        # Parity reconciliation against Stage 2A expected counts (if configured in manifest)
        parity_mismatches: list[dict] = []
        exp_parity = expected_manifest.get("expected_parity") or {}
        if "total_records" in exp_parity and total_records != exp_parity["total_records"]:
            parity_mismatches.append({"field": "total_records", "expected": exp_parity["total_records"], "actual": total_records})
        if "coinbase_unique_live_trades" in exp_parity and unique_live_trades["coinbase"] != exp_parity["coinbase_unique_live_trades"]:
            parity_mismatches.append({"field": "coinbase_unique_live_trades", "expected": exp_parity["coinbase_unique_live_trades"], "actual": unique_live_trades["coinbase"]})
        if "okx_unique_live_trades" in exp_parity and unique_live_trades["okx_us"] != exp_parity["okx_unique_live_trades"]:
            parity_mismatches.append({"field": "okx_unique_live_trades", "expected": exp_parity["okx_unique_live_trades"], "actual": unique_live_trades["okx_us"]})
        if "venue_channel_counts" in exp_parity:
            for vname, exp_ch in exp_parity["venue_channel_counts"].items():
                if venue_channel_counts.get(vname) != exp_ch:
                    parity_mismatches.append({"field": f"venue_channel_counts.{vname}", "expected": exp_ch, "actual": venue_channel_counts.get(vname)})

        # Persist metadata into SQLite before closing
        script_sha = _file_sha256(__file__)
        store.set_metadata({
            "schema_version": SCHEMA_VERSION,
            "reconstruct_version": RECONSTRUCT_VERSION,
            "script_sha256": script_sha,
            "session_id": session_id,
            "decimal_prec": str(DECIMAL_PREC),
            "decimal_rounding": str(DECIMAL_ROUNDING),
            "reciprocal_rel_err_bound": str(RECIPROCAL_REL_ERR_BOUND),
            "freshness_grid_ms_json": json.dumps(list(FRESHNESS_GRID_MS)),
            "source_archives_json": json.dumps(archive_results),
            "config_json": json.dumps({"contemporaneous_sep_ms": CONTEMPORANEOUS_SEP_MS}),
        })
        store.finalize_and_close()

        # Separate Stage 2B acceptance verdicts (Section 8)
        phys_ok = (
            len(manifest_errors) == 0
            and len(hash_mismatches) == 0
            and len(gzip_errors) == 0
            and malformed_lines == 0
            and oversized_lines == 0
            and session_id_mismatches == 0
        )
        recon_ok = (
            local_seq_breaks == 0
            and mono_regressions == 0
            and cb.malformed_events == 0
            and cb.seq_gap_events == 0
            and okx_bbo.malformed_events == 0
            and okx_bbo.seq_regressions == 0
            and okx_bbo.seq_missing == 0
            and okx_b5.malformed_events == 0
            and okx_b5.seq_regressions == 0
            and okx_b5.seq_missing == 0
        )
        causal_ok = causal_violations == 0
        parity_ok = len(parity_mismatches) == 0
        max_rt_err = max(okx_bbo.max_roundtrip_rel_err, okx_b5.max_roundtrip_rel_err)
        norm_ok = (
            okx_bbo.norm_order_violations == 0
            and okx_b5.norm_order_violations == 0
            and max_rt_err <= Decimal("1e-26")
        )
        # Persisted event-store integrity verification (post-finalization SQLite checks)
        es_verify = verify_event_store(
            db_path=db_path,
            expected_session_id=session_id,
            expected_book_rows=store.book_rows_written,
            expected_book_obs_rows=expected_book_obs_rows,
            expected_lifecycle_rows=expected_lifecycle_rows,
            expected_trade_rows=unique_live_trades["coinbase"] + unique_live_trades["okx_us"],
            expected_interval_rows=store.interval_rows_written,
        )
        event_store_ok = bool(es_verify["ok"])

        # Evidence-based REC-001 classification & acceptance gate
        expected_rec001_targets = expected_manifest.get("expected_rec001_targets") or []
        rec001_ok, rec001_gate_errors = classify_and_evaluate_rec001(rec001_incidents, expected_rec001_targets)

        overall = (
            "PASS_WITH_DOCUMENTED_LIMITATIONS"
            if (phys_ok and recon_ok and causal_ok and parity_ok and norm_ok and event_store_ok and rec001_ok)
            else "FAIL"
        )

        runtime_s = round(time.monotonic() - t0_wall, 3)
        peak_rss, peak_rss_err = _peak_rss_mb()
        end_utc = datetime.datetime.now(datetime.timezone.utc)

        freshness_rep = freshness.to_report()
        bbo_b5_rep = {
            "contemporaneous_threshold_ms": CONTEMPORANEOUS_SEP_MS,
            "comparisons": bbo_vs_b5["comparisons"],
            "contemporaneous_count": bbo_vs_b5["contemporaneous_count"],
            "asynchronous_count": bbo_vs_b5["asynchronous_count"],
            "contemporaneous_bid_px_agree_pct": round(100.0 * bbo_vs_b5["contemporaneous_bid_px_agree"] / bbo_vs_b5["contemporaneous_count"], 4) if bbo_vs_b5["contemporaneous_count"] else None,
            "contemporaneous_ask_px_agree_pct": round(100.0 * bbo_vs_b5["contemporaneous_ask_px_agree"] / bbo_vs_b5["contemporaneous_count"], 4) if bbo_vs_b5["contemporaneous_count"] else None,
            "contemporaneous_bid_qty_agree_pct": round(100.0 * bbo_vs_b5["contemporaneous_bid_qty_agree"] / bbo_vs_b5["contemporaneous_count"], 4) if bbo_vs_b5["contemporaneous_count"] else None,
            "contemporaneous_ask_qty_agree_pct": round(100.0 * bbo_vs_b5["contemporaneous_ask_qty_agree"] / bbo_vs_b5["contemporaneous_count"], 4) if bbo_vs_b5["contemporaneous_count"] else None,
            "asynchronous_bid_px_agree_pct": round(100.0 * bbo_vs_b5["asynchronous_bid_px_agree"] / bbo_vs_b5["asynchronous_count"], 4) if bbo_vs_b5["asynchronous_count"] else None,
            "asynchronous_ask_px_agree_pct": round(100.0 * bbo_vs_b5["asynchronous_ask_px_agree"] / bbo_vs_b5["asynchronous_count"], 4) if bbo_vs_b5["asynchronous_count"] else None,
            "time_separation_event_weighted_ms": bbo_vs_b5["time_sep_hist"].summary(),
        }

        report = {
            "reconstruct_version": RECONSTRUCT_VERSION,
            "schema_version": SCHEMA_VERSION,
            "script_sha256": script_sha,
            "session_id": session_id,
            "execution": {
                "started_utc": start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "completed_utc": end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "runtime_s": runtime_s,
                "peak_rss_mb": peak_rss,
                "peak_rss_error": peak_rss_err,
                "event_store_path": db_path,
                "event_store_bytes": os.path.getsize(db_path),
            },
            "verdicts": {
                "physical_input_integrity": "PASS" if phys_ok else "FAIL",
                "reconstruction_integrity": "PASS" if recon_ok else "FAIL",
                "causal_observation_integrity": "PASS" if causal_ok else "FAIL",
                "trade_and_channel_parity": "PASS" if parity_ok else "FAIL",
                "normalization_integrity": "PASS" if norm_ok else "FAIL",
                "event_store_integrity": "PASS" if event_store_ok else "FAIL",
                "independent_validity_and_rec001": "PASS" if rec001_ok else "FAIL",
                "overall_stage2b_readiness": overall,
                "note": "Stage 2B acceptance validates causal book/trade reconstruction only; it does not establish profitable or executable arbitrage.",
            },
            "physical_input": {
                "archive_count": len(archive_results),
                "total_records": total_records,
                "total_compressed_bytes": total_compressed_bytes,
                "total_decompressed_bytes": total_decompressed_bytes,
                "manifest_errors": manifest_errors,
                "hash_mismatches": hash_mismatches,
                "gzip_errors": gzip_errors,
                "malformed_lines": malformed_lines,
                "oversized_lines": oversized_lines,
                "session_id_mismatches": session_id_mismatches,
                "local_seq_breaks": local_seq_breaks,
                "mono_regressions": mono_regressions,
                "archives": archive_results,
            },
            "reconstruction_stats": {
                "coinbase_l2": {
                    "crossed_events": cb.crossed_events,
                    "empty_side_events": cb.empty_side_events,
                    "recovered_from_crossed_without_snapshot": cb.recovered_from_crossed_without_snapshot,
                    "malformed_events": cb.malformed_events,
                    "seq_gap_events": cb.seq_gap_events,
                    "change_kind_counts": cb.change_kind_counts,
                },
                "okx_bbo_tbt": {
                    "crossed_events": okx_bbo.crossed_events,
                    "empty_side_events": okx_bbo.empty_side_events,
                    "malformed_events": okx_bbo.malformed_events,
                    "seq_regressions": okx_bbo.seq_regressions,
                    "seq_missing": okx_bbo.seq_missing,
                    "change_kind_counts": okx_bbo.change_kind_counts,
                },
                "okx_books5": {
                    "crossed_events": okx_b5.crossed_events,
                    "empty_side_events": okx_b5.empty_side_events,
                    "malformed_events": okx_b5.malformed_events,
                    "seq_regressions": okx_b5.seq_regressions,
                    "seq_missing": okx_b5.seq_missing,
                    "change_kind_counts": okx_b5.change_kind_counts,
                },
            },
            "window": {
                "boundary_basis": (
                    "recorder_start_to_recorder_stop"
                    if (saw_recorder_start and saw_recorder_stop)
                    else "first_to_last_observed_event_approximate"
                ),
                "start_utc": _utc_iso(window_start_utc_ns),
                "end_utc": _utc_iso(window_end_utc_ns),
                "elapsed_mono_s": round((window_end_mono_ns - window_start_mono_ns) / 1e9, 4) if (window_start_mono_ns is not None and window_end_mono_ns is not None) else 0.0,
                "post_stop_records_excluded_from_coverage": post_stop_records,
            },
            "freshness_and_validity": freshness_rep,
            "event_weighted_inter_observation_age_ms": {k: h.summary() for k, h in ev_age_hists.items()},
            "okx_bbo_vs_books5_consistency": bbo_b5_rep,
            "normalization": {
                "decimal_prec": DECIMAL_PREC,
                "decimal_rounding": str(DECIMAL_ROUNDING),
                "theoretical_rel_err_bound": str(RECIPROCAL_REL_ERR_BOUND),
                "max_observed_roundtrip_rel_err": str(max_rt_err),
                "okx_bbo_order_violations": okx_bbo.norm_order_violations,
                "okx_books5_order_violations": okx_b5.norm_order_violations,
            },
            "trade_and_channel_parity": {
                "unique_live_trades": unique_live_trades,
                "venue_channel_counts": venue_channel_counts,
                "parity_mismatches": parity_mismatches,
            },
            "event_store": {
                "book_events_rows": store.book_rows_written,
                "live_trades_rows": store.trade_rows_written,
                "validity_intervals_rows": store.interval_rows_written,
                "verification": es_verify,
            },
            "rec001_summary": {
                "incident_count": len(rec001_incidents),
                "expected_targets_count": len(expected_rec001_targets),
                "gate_errors": rec001_gate_errors,
                "incidents": [
                    {
                        "trigger_kind": inc["trigger_kind"],
                        "trigger_seq": inc["trigger_seq"],
                        "trigger_utc": inc["trigger_utc"],
                        "conn_gen": inc["conn_gen"],
                        "classification": inc["classification"],
                        "recovered": inc["recovered"],
                        "recovery_mechanism": inc["recovery_mechanism"],
                        "recovery_event_type": inc["recovery_event_type"],
                        "structural_recovery_seq": inc["structural_recovery_seq"],
                        "structural_recovery_utc": inc["structural_recovery_utc"],
                        "recorder_init_recovery_seq": inc["recorder_init_recovery_seq"],
                        "recorder_init_recovery_utc": inc["recorder_init_recovery_utc"],
                        "conservative_recovery_seq": inc["conservative_recovery_seq"],
                        "conservative_recovery_utc": inc["conservative_recovery_utc"],
                        "post_buffer_truncated": inc["post_buffer_truncated"],
                        "extra": inc["extra"],
                    }
                    for inc in rec001_incidents
                ],
            },
            "anomaly_summary": {
                "recorded": len(anomalies),
                "overflow": anomaly_overflow,
            },
        }

        _write_json(os.path.join(out_dir, "reconstruction_report.json"), report)
        _write_json(os.path.join(out_dir, "rec001_investigation.json"), {
            "session_id": session_id,
            "incident_count": len(rec001_incidents),
            "gate_errors": rec001_gate_errors,
            "incidents": rec001_incidents,
        })
        _write_json(os.path.join(out_dir, "reconstruction_anomalies.json"), {
            "session_id": session_id,
            "recorded": len(anomalies),
            "overflow": anomaly_overflow,
            "anomalies": anomalies,
        })
        all_days = sorted(set(daily_stats.keys()) | set(freshness.daily.keys()))
        daily_csv_rows = []
        for d in all_days:
            row = dict(daily_stats.get(d, {
                "utc_day": d, "cb_l2_msgs": 0, "okx_bbo_msgs": 0, "okx_books5_msgs": 0,
                "cb_live_trades": 0, "okx_live_trades": 0, "cb_crossed": 0, "cb_empty": 0,
            }))
            row.update(freshness.daily_coverage_metrics(d))
            daily_csv_rows.append(row)
        _write_csv(os.path.join(out_dir, "freshness_and_validity_daily.csv"), daily_csv_rows)

        # Atomic completion marker with clean final inventory (excluding transient markers)
        completed_outputs = sorted(
            {
                name
                for name in os.listdir(out_dir)
                if name != "RECONSTRUCT_IN_PROGRESS.json" and not name.endswith(".tmp")
            }
            | {"RECONSTRUCT_COMPLETE.json"}
        )
        tmp_complete = complete_marker + ".tmp"
        with open(tmp_complete, "wt", encoding="utf-8") as f:
            json.dump({
                "status": "completed",
                "reconstruct_version": RECONSTRUCT_VERSION,
                "schema_version": SCHEMA_VERSION,
                "session_id": session_id,
                "completed_utc": end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "overall_stage2b_readiness": overall,
                "outputs": completed_outputs,
            }, f, indent=2)
        os.replace(tmp_complete, complete_marker)
        if os.path.exists(in_progress_marker):
            os.remove(in_progress_marker)
        return report
    except BaseException:
        store.close_on_error()
        raise


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Stage 2B causal Coinbase-OKX order-book & trade reconstruction.")
    ap.add_argument("--in-dir", required=True, help="Directory containing frozen ws_record.py archives")
    ap.add_argument("--preset", choices=["primary-7d"], help="Use exact Stage 2A primary 7-day manifest with SHA-256 hashes")
    ap.add_argument("--manifest-json", help="Path to custom expected-dataset manifest JSON")
    ap.add_argument("--out-dir", required=True, help="Fresh output directory (must be empty or non-existent)")
    ap.add_argument("--progress-every", type=int, default=200_000, help="Progress line interval (records)")
    ap.add_argument("--quiet", action="store_true", help="Suppress stderr progress lines")
    args = ap.parse_args(argv)

    if args.preset == "primary-7d":
        expected_manifest = dict(PRIMARY_7D_STAGE2B_MANIFEST)
    elif args.manifest_json:
        expected_manifest = load_json_with_bom(args.manifest_json)
    else:
        ap.error("Provide either --preset primary-7d or --manifest-json <path>.")

    try:
        rep = run_reconstruction(
            in_dir=args.in_dir,
            expected_manifest=expected_manifest,
            out_dir=args.out_dir,
            progress_every=args.progress_every,
            quiet=args.quiet,
        )
    except FileExistsError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    print(json.dumps(rep["verdicts"], indent=2))
    return 0 if rep["verdicts"]["overall_stage2b_readiness"] != "FAIL" else 1


if __name__ == "__main__":
    raise SystemExit(main())
