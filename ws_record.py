"""Public WebSocket market-data recorder for Coinbase Advanced (USDT-USDC) and OKX US (USDC-USDT).

Read-only public feeds only (no API keys, no private endpoints, no order execution).
Design pattern adapted from mm-stack (sans-I/O wsproto + ssl.MemoryBIO + selectors single-threaded loop,
append-only JSONL with nanosecond receive timestamps, exact Decimal order book), kept completely
independent inside stat-arb.

Usage:
    python ws_record.py --out-dir ws_data --duration-s 1800
    python ws_record.py --out-dir ws_data --duration-s 604800
"""

from __future__ import annotations

import argparse
import datetime
import errno
import gzip
import json
import os
import queue
import selectors
import shutil
import signal
import socket
import ssl
import threading
import time
import uuid
from bisect import bisect_left, insort
from collections import OrderedDict
from decimal import Decimal, InvalidOperation

from wsproto import ConnectionType, WSConnection
from wsproto.events import (
    AcceptConnection,
    BytesMessage,
    CloseConnection,
    Ping,
    Pong,
    RejectConnection,
    RejectData,
    Request,
    TextMessage,
)
from wsproto.utilities import RemoteProtocolError

_IN_PROGRESS = {errno.EINPROGRESS, errno.EWOULDBLOCK, errno.EAGAIN, 10035}

COINBASE_HOST = "advanced-trade-ws.coinbase.com"
COINBASE_PORT = 443
COINBASE_PATH = "/"
COINBASE_PRODUCT = "USDT-USDC"

OKX_US_HOST = "wsus.okx.com"
OKX_US_PORT = 443
OKX_US_PATH = "/ws/v5/public"
OKX_US_INST_ID = "USDC-USDT"

CONNECT_TIMEOUT_S = 15.0
INIT_TIMEOUT_S = 15.0  # max seconds after WS open to receive required subs + initial snapshots
COINBASE_IDLE_TIMEOUT_S = 15.0  # heartbeats arrive every 1s
OKX_PING_INTERVAL_S = 15.0
OKX_PONG_TIMEOUT_S = 10.0
BACKOFF_MIN_S = 2.0
BACKOFF_MAX_S = 30.0
STABLE_CONN_RESET_S = 30.0  # requires usable two-sided book for 30s before resetting backoff
CLOCK_JUMP_THRESHOLD_NS = 250_000_000  # 250 ms wall vs monotonic divergence
MAX_SEEN_TRADE_IDS = 10_000  # bounded recent-ID diagnostic cache per venue


def coinbase_venue_spec(product: str = COINBASE_PRODUCT) -> dict:
    subs = [
        {"type": "subscribe", "channel": "heartbeats"},
        {"type": "subscribe", "channel": "level2", "product_ids": [product]},
        {"type": "subscribe", "channel": "market_trades", "product_ids": [product]},
    ]
    return {
        "name": "coinbase",
        "host": COINBASE_HOST,
        "port": COINBASE_PORT,
        "path": COINBASE_PATH,
        "product": product,
        "subscribe": [json.dumps(s, separators=(",", ":")) for s in subs],
        "required_channels": ("heartbeats", "l2_data", "market_trades"),
        "use_text_ping": False,
        "idle_timeout_s": COINBASE_IDLE_TIMEOUT_S,
    }


def okx_us_venue_spec(inst_id: str = OKX_US_INST_ID) -> dict:
    sub = {
        "op": "subscribe",
        "args": [
            {"channel": "bbo-tbt", "instId": inst_id},
            {"channel": "books5", "instId": inst_id},
            {"channel": "trades", "instId": inst_id},
        ],
    }
    return {
        "name": "okx_us",
        "host": OKX_US_HOST,
        "port": OKX_US_PORT,
        "path": OKX_US_PATH,
        "product": inst_id,
        "subscribe": [json.dumps(sub, separators=(",", ":"))],
        "required_channels": ("bbo-tbt", "books5", "trades"),
        "use_text_ping": True,
        "idle_timeout_s": OKX_PING_INTERVAL_S + OKX_PONG_TIMEOUT_S + 5.0,
    }


def _parse_finite_decimal(val, field_name: str) -> Decimal:
    if isinstance(val, bool) or val is None:
        raise ValueError(f"invalid {field_name}: {val!r}")
    try:
        d = Decimal(str(val))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"invalid {field_name}: {val!r}") from exc
    if not d.is_finite():
        raise ValueError(f"non-finite {field_name}: {val!r}")
    return d


class BookSide:
    """Exact Decimal order-book side (price -> qty)."""

    def __init__(self, is_bid: bool):
        self.is_bid = is_bid
        self.levels: dict[Decimal, Decimal] = {}
        self._prices: list[Decimal] = []

    def set(self, price: Decimal, qty: Decimal) -> None:
        if qty == 0:
            if price in self.levels:
                del self.levels[price]
                del self._prices[bisect_left(self._prices, price)]
            return
        if price not in self.levels:
            insort(self._prices, price)
        self.levels[price] = qty

    def best(self):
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


class OrderBook:
    """Minimal exact-Decimal L2 order book with atomic message validation."""

    def __init__(self):
        self.bids = BookSide(is_bid=True)
        self.asks = BookSide(is_bid=False)
        self.valid = False  # structurally valid snapshot applied

    def clear(self) -> None:
        self.bids.clear()
        self.asks.clear()
        self.valid = False

    def is_two_sided(self) -> bool:
        """True only when structurally valid with non-empty, non-crossed bid and ask."""
        if not self.valid:
            return False
        bb = self.bids.best()
        ba = self.asks.best()
        return bb is not None and ba is not None and bb[0] < ba[0]

    def apply_coinbase_event(self, event: dict, expected_product: str | None = None) -> str:
        """Atomically validate and apply one Coinbase l2_data event ('snapshot' or 'update')."""
        if not isinstance(event, dict):
            raise ValueError("coinbase l2_data event is not a dict")
        ev_type = event.get("type")
        updates = event.get("updates")
        if ev_type not in ("snapshot", "update") or not isinstance(updates, list):
            raise ValueError("malformed coinbase l2_data event")
        if expected_product is not None:
            pid = event.get("product_id")
            if pid != expected_product:
                raise ValueError(f"unexpected coinbase product_id: {pid!r} != {expected_product!r}")

        if ev_type == "update" and not self.valid:
            return "update_before_snapshot"

        # Validate ALL updates BEFORE mutating book state (no partial corruption)
        parsed: list[tuple[str, Decimal, Decimal]] = []
        for u in updates:
            if not isinstance(u, dict):
                raise ValueError("malformed coinbase l2 update item")
            side = u.get("side")
            if side not in ("bid", "offer", "ask"):
                raise ValueError(f"unknown side: {side!r}")
            if "price_level" not in u or "new_quantity" not in u:
                raise ValueError("missing price_level or new_quantity")
            px = _parse_finite_decimal(u["price_level"], "price_level")
            qty = _parse_finite_decimal(u["new_quantity"], "new_quantity")
            if px <= 0 or qty < 0:
                raise ValueError("negative quantity or non-positive price")
            parsed.append((side, px, qty))

        if ev_type == "snapshot":
            self.bids.clear()
            self.asks.clear()
        for side, px, qty in parsed:
            if side == "bid":
                self.bids.set(px, qty)
            else:
                self.asks.set(px, qty)
        if ev_type == "snapshot":
            self.valid = True
        return ev_type

    def apply_okx_snapshot(self, entry: dict, expected_inst_id: str | None = None) -> None:
        """Atomically validate and apply one OKX bbo-tbt or books5 full snapshot entry."""
        if not isinstance(entry, dict):
            raise ValueError("okx book entry is not a dict")
        if expected_inst_id is not None and "instId" in entry and entry["instId"] != expected_inst_id:
            raise ValueError(f"unexpected okx instId: {entry['instId']!r} != {expected_inst_id!r}")
        bids = entry.get("bids")
        asks = entry.get("asks")
        if not isinstance(bids, list) or not isinstance(asks, list):
            raise ValueError("malformed okx book snapshot")

        parsed_bids: list[tuple[Decimal, Decimal]] = []
        for row in bids:
            if not isinstance(row, (list, tuple)) or len(row) < 2:
                raise ValueError("malformed okx bid row")
            px = _parse_finite_decimal(row[0], "bid_px")
            qty = _parse_finite_decimal(row[1], "bid_qty")
            if px <= 0 or qty < 0:
                raise ValueError("invalid okx bid level")
            parsed_bids.append((px, qty))

        parsed_asks: list[tuple[Decimal, Decimal]] = []
        for row in asks:
            if not isinstance(row, (list, tuple)) or len(row) < 2:
                raise ValueError("malformed okx ask row")
            px = _parse_finite_decimal(row[0], "ask_px")
            qty = _parse_finite_decimal(row[1], "ask_qty")
            if px <= 0 or qty < 0:
                raise ValueError("invalid okx ask level")
            parsed_asks.append((px, qty))

        self.bids.clear()
        self.asks.clear()
        for px, qty in parsed_bids:
            self.bids.set(px, qty)
        for px, qty in parsed_asks:
            self.asks.set(px, qty)
        self.valid = True


def compress_closed_file(path: str) -> str:
    """Safely compress a closed .jsonl file to .jsonl.gz via temp file + atomic replace.

    Never overwrites an existing completed .jsonl.gz archive. Preserves the original .jsonl
    until os.replace() succeeds, and cleans up incomplete .gz.tmp files on failure.
    """
    gz_path = path + ".gz"
    if os.path.exists(gz_path):
        raise FileExistsError(f"refusing to overwrite existing archive: {gz_path}")
    tmp_path = gz_path + ".tmp"
    try:
        with open(path, "rb") as src, gzip.open(tmp_path, "wb", compresslevel=6) as dst:
            shutil.copyfileobj(src, dst, length=1 << 20)
        if os.path.exists(gz_path):
            raise FileExistsError(f"archive appeared concurrently: {gz_path}")
        os.replace(tmp_path, gz_path)
    except BaseException:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass
        raise
    os.remove(path)
    return gz_path


class BackgroundCompressor:
    """Bounded single-worker background gzip compressor for closed log files.

    Never writes to DailyEventWriter directly; posts results to a thread-safe queue
    drained solely by the main recording thread.
    """

    def __init__(self, max_queue: int = 8, compress_fn=compress_closed_file):
        self._max_queue = max(1, int(max_queue))
        self._compress_fn = compress_fn
        self._jobs: queue.Queue[str | None] = queue.Queue(maxsize=self._max_queue)
        self._results: queue.Queue[tuple[str, str, str]] = queue.Queue()
        self._seen: set[str] = set()
        self._closed = False
        self._thread: threading.Thread | None = None

    def _ensure_started(self) -> None:
        if self._thread is None:
            self._thread = threading.Thread(
                target=self._worker_loop, name="ws-gzip-worker", daemon=True
            )
            self._thread.start()

    def _worker_loop(self) -> None:
        while True:
            path = self._jobs.get()
            if path is None:
                self._jobs.task_done()
                break
            try:
                gz_path = self._compress_fn(path)
                self._results.put(("ok", path, gz_path))
            except Exception as exc:
                self._results.put(("error", path, str(exc)))
            finally:
                self._jobs.task_done()

    def submit(self, path: str) -> tuple[bool, str | None]:
        """Queue a closed file path without blocking. Returns (accepted, reject_reason)."""
        if self._closed:
            return False, "compressor_closed"
        norm = os.path.abspath(path)
        if norm in self._seen:
            return False, "duplicate"
        self._ensure_started()
        try:
            self._jobs.put_nowait(path)
        except queue.Full:
            return False, "queue_full"
        self._seen.add(norm)
        return True, None

    def drain_results(self) -> list[tuple[str, str, str]]:
        out: list[tuple[str, str, str]] = []
        while True:
            try:
                out.append(self._results.get_nowait())
            except queue.Empty:
                break
        return out

    def pending_count(self) -> int:
        return self._jobs.qsize()

    def shutdown(self, timeout_s: float = 30.0) -> bool:
        """Stop accepting new jobs and wait up to timeout_s for pending compression."""
        self._closed = True
        if self._thread is None:
            return True
        try:
            self._jobs.put(None, timeout=1.0)
        except queue.Full:
            return False
        self._thread.join(timeout=timeout_s)
        return not self._thread.is_alive()


def _make_session_id(t_utc_ns: int) -> str:
    stamp = datetime.datetime.fromtimestamp(
        t_utc_ns / 1e9, tz=datetime.timezone.utc
    ).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}_p{os.getpid()}_{uuid.uuid4().hex[:8]}"


class DailyEventWriter:
    """Collision-safe, session-isolated, UTC-daily rotating JSONL writer."""

    def __init__(
        self,
        out_dir: str,
        prefix: str = "cb_okx_ws",
        utc_clock=time.time_ns,
        mono_clock=time.monotonic_ns,
        compress_rotated: bool = True,
        max_compress_queue: int = 8,
        compress_fn=compress_closed_file,
        session_id: str | None = None,
    ):
        self.out_dir = out_dir
        self.prefix = prefix
        self._utc_clock = utc_clock
        self._mono_clock = mono_clock
        self.compress_rotated = compress_rotated
        os.makedirs(self.out_dir, exist_ok=True)
        self.session_id = session_id or _make_session_id(int(self._utc_clock()))

        self.seq = 0
        self.bytes_written = 0
        self.current_day: str | None = None
        self.current_path: str | None = None
        self._part_idx = 0
        self._fp = None
        self.closed_files: list[str] = []
        self.compressed_files: list[str] = []
        self.compression_failures = 0
        self.compression_shutdown_clean = True
        self._compressor = BackgroundCompressor(
            max_queue=max_compress_queue, compress_fn=compress_fn
        )

        self._last_utc_ns: int | None = None
        self._last_mono_ns: int | None = None
        self.clock_jumps = 0
        self.write_failures = 0

    @staticmethod
    def _utc_day(t_utc_ns: int) -> str:
        return datetime.datetime.fromtimestamp(
            t_utc_ns / 1e9, tz=datetime.timezone.utc
        ).strftime("%Y-%m-%d")

    def _next_unique_path(self, day: str) -> str:
        while True:
            self._part_idx += 1
            cand = os.path.join(
                self.out_dir,
                f"{self.prefix}_{day}_{self.session_id}_part{self._part_idx:03d}.jsonl",
            )
            if not os.path.exists(cand) and not os.path.exists(cand + ".gz"):
                return cand

    def _open_for_day(self, day: str) -> None:
        old_path: str | None = None
        if self._fp is not None:
            old_path = self.current_path
            self._fp.flush()
            self._fp.close()
            self._fp = None
            if old_path:
                self.closed_files.append(old_path)
        # Always open a fresh collision-free file ("xb") BEFORE scheduling background compression
        path = self._next_unique_path(day)
        self._fp = open(path, "xb")
        self.current_day = day
        self.current_path = path
        if old_path and self.compress_rotated:
            ok, reason = self._compressor.submit(old_path)
            if not ok and reason != "duplicate":
                self._compressor._results.put(("error", old_path, f"submit_rejected:{reason}"))

    def drain_compression_events(self, emit_to_log: bool = True) -> list[tuple[str, str, str]]:
        """Drain background compression outcomes on the main thread only."""
        results = self._compressor.drain_results()
        for status, orig_path, detail in results:
            if status == "ok":
                self.compressed_files.append(detail)
                if emit_to_log and self._fp is not None:
                    self.write(
                        "recorder",
                        0,
                        "compress_done",
                        data={"source": orig_path, "gz_path": detail},
                    )
            else:
                self.compression_failures += 1
                if emit_to_log and self._fp is not None:
                    self.write(
                        "recorder",
                        0,
                        "compress_error",
                        data={"source": orig_path, "error": detail},
                    )
        return results

    def _emit_record(self, rec: dict, t_utc_ns: int) -> dict:
        day = self._utc_day(t_utc_ns)
        # Rotate strictly forward on UTC day advance; never reopen an earlier closed day on backward clock step
        if self._fp is None or (self.current_day is not None and day > self.current_day):
            self._open_for_day(day)
        line = (json.dumps(rec, separators=(",", ":"), ensure_ascii=False) + "\n").encode("utf-8")
        try:
            n = self._fp.write(line)
            if n != len(line):
                raise OSError(f"short write: {n} != {len(line)}")
            self._fp.flush()
        except OSError:
            self.write_failures += 1
            raise
        self.bytes_written += len(line)
        return rec

    def write(
        self,
        conn: str,
        conn_gen: int,
        type_: str,
        channel: str | None = None,
        raw: str | None = None,
        data: dict | None = None,
        t_utc_ns: int | None = None,
        t_mono_ns: int | None = None,
    ) -> dict:
        t_utc = int(self._utc_clock()) if t_utc_ns is None else int(t_utc_ns)
        t_mono = int(self._mono_clock()) if t_mono_ns is None else int(t_mono_ns)

        # Detect wall-clock vs monotonic discontinuities (e.g., NTP step or system sleep)
        if self._last_utc_ns is not None and self._last_mono_ns is not None:
            d_utc = t_utc - self._last_utc_ns
            d_mono = t_mono - self._last_mono_ns
            drift_ns = d_utc - d_mono
            if abs(drift_ns) > CLOCK_JUMP_THRESHOLD_NS:
                self.clock_jumps += 1
                self.seq += 1
                jump_rec = {
                    "session_id": self.session_id,
                    "seq": self.seq,
                    "t_utc_ns": t_utc,
                    "t_mono_ns": t_mono,
                    "conn": "recorder",
                    "conn_gen": 0,
                    "channel": None,
                    "type": "clock_jump",
                    "data": {
                        "delta_utc_ns": d_utc,
                        "delta_mono_ns": d_mono,
                        "drift_ns": drift_ns,
                    },
                }
                self._emit_record(jump_rec, t_utc)

        self._last_utc_ns = t_utc
        self._last_mono_ns = t_mono

        self.seq += 1
        rec: dict = {
            "session_id": self.session_id,
            "seq": self.seq,
            "t_utc_ns": t_utc,
            "t_mono_ns": t_mono,
            "conn": conn,
            "conn_gen": conn_gen,
            "channel": channel,
            "type": type_,
        }
        if raw is not None:
            rec["raw"] = raw
        if data is not None:
            rec["data"] = data
        return self._emit_record(rec, t_utc)

    def pending_compression_jobs(self) -> int:
        return self._compressor.pending_count()

    def close(self, compress_final: bool = False, wait_compression_s: float = 30.0) -> None:
        self.drain_compression_events(emit_to_log=True)
        old_path: str | None = None
        if self._fp is not None:
            old_path = self.current_path
            try:
                self._fp.flush()
            finally:
                self._fp.close()
                self._fp = None
            if old_path:
                self.closed_files.append(old_path)
        if compress_final and old_path:
            ok, reason = self._compressor.submit(old_path)
            if not ok and reason != "duplicate":
                self.compression_failures += 1
        self.compression_shutdown_clean = self._compressor.shutdown(timeout_s=wait_compression_s)
        self.drain_compression_events(emit_to_log=False)


class FeedState:
    """Tracks per-venue sequence integrity, subscription/book usability, and bounded trade-ID cache."""

    def __init__(
        self,
        venue_name: str,
        writer: DailyEventWriter,
        expected_product: str | None = None,
        required_channels: tuple[str, ...] = (),
        max_seen_trade_ids: int = MAX_SEEN_TRADE_IDS,
    ):
        self.venue = venue_name
        self.writer = writer
        if expected_product is None:
            expected_product = COINBASE_PRODUCT if venue_name == "coinbase" else OKX_US_INST_ID
        self.expected_product = expected_product
        if not required_channels:
            required_channels = (
                ("heartbeats", "l2_data", "market_trades")
                if venue_name == "coinbase"
                else ("bbo-tbt", "books5", "trades")
            )
        self.required_channels = set(required_channels)
        self.max_seen_trade_ids = max(1, int(max_seen_trade_ids))

        self.conn_gen = 0
        self.state_valid = False  # Book usability: True only when usable two-sided book(s) are live
        self.snapshot_received = False  # structural snapshot received (even if one-sided)
        self.acked_channels: set[str] = set()
        self.book = OrderBook()
        self.okx_bbo_book = OrderBook()
        self.okx_books5_book = OrderBook()

        # Sequence tracking
        self.cb_last_seq: int | None = None
        self.okx_last_seq_by_ch: dict[str, int] = {}

        # Bounded recent-ID diagnostic cache (raw trades are NEVER dropped)
        self.seen_trade_ids: OrderedDict[str, None] = OrderedDict()
        self.duplicate_trade_count = 0
        self.initial_trade_snapshot_count = 0

        # Counters
        self.channel_counts: dict[str, int] = {}
        self.seq_gaps = 0
        self.parse_errors = 0
        self.sub_acks = 0
        self.sub_errors = 0
        self.snapshot_recoveries = 0

    def _record_trade_id(self, tid: str) -> None:
        if tid in self.seen_trade_ids:
            self.duplicate_trade_count += 1
            self.seen_trade_ids.move_to_end(tid)
            return
        self.seen_trade_ids[tid] = None
        if len(self.seen_trade_ids) > self.max_seen_trade_ids:
            self.seen_trade_ids.popitem(last=False)

    def _recompute_validity(self) -> bool:
        if self.venue == "coinbase":
            self.snapshot_received = self.book.valid
            book_usable = self.book.is_two_sided()
        else:
            self.snapshot_received = self.okx_bbo_book.valid and self.okx_books5_book.valid
            book_usable = self.okx_bbo_book.is_two_sided() and self.okx_books5_book.is_two_sided()
        self.state_valid = book_usable
        return self.state_valid

    def is_initialized(self) -> bool:
        """True only when all required channels are acked AND usable two-sided book(s) are live."""
        return self.required_channels.issubset(self.acked_channels) and self.state_valid

    def on_connect(self, conn_gen: int) -> None:
        self.conn_gen = conn_gen
        self.cb_last_seq = None
        self.okx_last_seq_by_ch.clear()
        self.acked_channels.clear()
        self.book.clear()
        self.okx_bbo_book.clear()
        self.okx_books5_book.clear()
        self.snapshot_received = False
        self.state_valid = False

    def on_disconnect(self, reason: str) -> None:
        if self.state_valid or self.snapshot_received:
            self.writer.write(
                self.venue,
                self.conn_gen,
                "state_invalid",
                data={"reason": reason},
            )
        self.state_valid = False
        self.snapshot_received = False
        self.book.clear()
        self.okx_bbo_book.clear()
        self.okx_books5_book.clear()

    def process_raw_text(
        self,
        raw_text: str,
        rx_utc_ns: int | None = None,
        rx_mono_ns: int | None = None,
    ) -> bool:
        """Log raw message verbatim with pre-parse receive timestamps. Returns True if reconnect needed."""
        if self.venue == "okx_us" and raw_text == "pong":
            self.writer.write(
                self.venue,
                self.conn_gen,
                "pong_recv",
                raw=raw_text,
                t_utc_ns=rx_utc_ns,
                t_mono_ns=rx_mono_ns,
            )
            return False

        try:
            obj = json.loads(raw_text)
        except json.JSONDecodeError as exc:
            self.parse_errors += 1
            self.writer.write(
                self.venue,
                self.conn_gen,
                "parse_error",
                raw=raw_text,
                data={"error": str(exc)},
                t_utc_ns=rx_utc_ns,
                t_mono_ns=rx_mono_ns,
            )
            self.on_disconnect("malformed_json")
            return True

        if not isinstance(obj, dict):
            self.parse_errors += 1
            self.writer.write(
                self.venue,
                self.conn_gen,
                "parse_error",
                raw=raw_text,
                data={"error": "top-level JSON is not an object"},
                t_utc_ns=rx_utc_ns,
                t_mono_ns=rx_mono_ns,
            )
            self.on_disconnect("non_object_json")
            return True

        if self.venue == "coinbase":
            return self._handle_coinbase(raw_text, obj, rx_utc_ns, rx_mono_ns)
        return self._handle_okx(raw_text, obj, rx_utc_ns, rx_mono_ns)

    def _handle_coinbase(
        self,
        raw_text: str,
        obj: dict,
        rx_utc_ns: int | None,
        rx_mono_ns: int | None,
    ) -> bool:
        ch = obj.get("channel")
        if ch is None and obj.get("type") == "error":
            self.sub_errors += 1
            self.writer.write(
                self.venue,
                self.conn_gen,
                "sub_error",
                raw=raw_text,
                t_utc_ns=rx_utc_ns,
                t_mono_ns=rx_mono_ns,
            )
            self.on_disconnect("coinbase_sub_error")
            return True  # reconnect with bounded backoff

        # Always log raw ws_in first with pre-parse receive timestamps (zero silent drops)
        self.writer.write(
            self.venue,
            self.conn_gen,
            "ws_in",
            channel=ch,
            raw=raw_text,
            t_utc_ns=rx_utc_ns,
            t_mono_ns=rx_mono_ns,
        )
        ch_key = str(ch or "unknown")
        self.channel_counts[ch_key] = self.channel_counts.get(ch_key, 0) + 1

        # Connection-global monotonic sequence_num check (required on l2_data book messages)
        seq_num = obj.get("sequence_num")
        if isinstance(seq_num, int) and not isinstance(seq_num, bool):
            if self.cb_last_seq is not None and seq_num != self.cb_last_seq + 1:
                self.seq_gaps += 1
                self.writer.write(
                    self.venue,
                    self.conn_gen,
                    "seq_gap",
                    channel=ch,
                    data={"expected": self.cb_last_seq + 1, "received": seq_num},
                )
                self.on_disconnect("coinbase_sequence_gap")
                self.cb_last_seq = seq_num
                return True
            self.cb_last_seq = seq_num
        elif ch == "l2_data":
            self.parse_errors += 1
            self.writer.write(
                self.venue,
                self.conn_gen,
                "parse_error",
                channel=ch,
                data={"error": f"missing or malformed sequence_num on l2_data: {seq_num!r}"},
            )
            self.on_disconnect("malformed_sequence_num")
            return True

        if ch == "subscriptions":
            self.sub_acks += 1
            events = obj.get("events", [])
            if isinstance(events, list):
                for ev in events:
                    subs = ev.get("subscriptions") if isinstance(ev, dict) else None
                    if isinstance(subs, dict):
                        for sub_ch in subs:
                            norm_ch = "l2_data" if sub_ch == "level2" else sub_ch
                            self.acked_channels.add(norm_ch)
            self.writer.write(
                self.venue,
                self.conn_gen,
                "sub_ack",
                channel=ch,
                data={"events": events, "acked_channels": sorted(self.acked_channels)},
            )
            return False

        if ch == "l2_data":
            events = obj.get("events")
            if not isinstance(events, list):
                self.parse_errors += 1
                self.writer.write(
                    self.venue,
                    self.conn_gen,
                    "parse_error",
                    channel=ch,
                    data={"error": "l2_data missing events list"},
                )
                self.on_disconnect("malformed_l2_data")
                return True
            for ev in events:
                try:
                    ev_type = self.book.apply_coinbase_event(ev, expected_product=self.expected_product)
                except (KeyError, ValueError, TypeError, InvalidOperation) as exc:
                    self.parse_errors += 1
                    self.writer.write(
                        self.venue,
                        self.conn_gen,
                        "parse_error",
                        channel=ch,
                        data={"error": str(exc)},
                    )
                    self.on_disconnect("malformed_l2_data")
                    return True
                usable = self._recompute_validity()
                if ev_type == "snapshot":
                    self.snapshot_recoveries += 1
                    self.writer.write(
                        self.venue,
                        self.conn_gen,
                        "snapshot_recovered",
                        channel=ch,
                        data={
                            "bid_levels": len(self.book.bids),
                            "ask_levels": len(self.book.asks),
                            "usable_two_sided": usable,
                        },
                    )
                elif ev_type == "update_before_snapshot":
                    self.writer.write(
                        self.venue,
                        self.conn_gen,
                        "state_invalid",
                        channel=ch,
                        data={"reason": "update_before_snapshot"},
                    )

        elif ch == "market_trades":
            events = obj.get("events")
            if not isinstance(events, list):
                self.parse_errors += 1
                self.writer.write(
                    self.venue,
                    self.conn_gen,
                    "parse_error",
                    channel=ch,
                    data={"error": "market_trades missing events list"},
                )
                return False
            for ev in events:
                if not isinstance(ev, dict):
                    continue
                ev_type = ev.get("type")
                trades = ev.get("trades") or []
                if not isinstance(trades, list):
                    continue
                if ev_type == "snapshot":
                    self.initial_trade_snapshot_count += len(trades)
                for tr in trades:
                    if isinstance(tr, dict):
                        tid = tr.get("trade_id")
                        if tid is not None:
                            self._record_trade_id(str(tid))
        return False

    def _handle_okx(
        self,
        raw_text: str,
        obj: dict,
        rx_utc_ns: int | None,
        rx_mono_ns: int | None,
    ) -> bool:
        ev_name = obj.get("event")
        arg = obj.get("arg") if isinstance(obj.get("arg"), dict) else {}
        ch = arg.get("channel")
        inst_id = arg.get("instId")

        if ev_name == "subscribe":
            self.sub_acks += 1
            if isinstance(ch, str):
                self.acked_channels.add(ch)
            self.writer.write(
                self.venue,
                self.conn_gen,
                "sub_ack",
                channel=ch,
                raw=raw_text,
                t_utc_ns=rx_utc_ns,
                t_mono_ns=rx_mono_ns,
            )
            return False
        if ev_name == "error":
            self.sub_errors += 1
            self.writer.write(
                self.venue,
                self.conn_gen,
                "sub_error",
                channel=ch,
                raw=raw_text,
                t_utc_ns=rx_utc_ns,
                t_mono_ns=rx_mono_ns,
            )
            self.on_disconnect("okx_sub_error")
            return True  # reconnect with bounded backoff

        # Always log raw ws_in verbatim with pre-parse receive timestamps
        self.writer.write(
            self.venue,
            self.conn_gen,
            "ws_in",
            channel=ch,
            raw=raw_text,
            t_utc_ns=rx_utc_ns,
            t_mono_ns=rx_mono_ns,
        )
        ch_key = str(ch or "unknown")
        self.channel_counts[ch_key] = self.channel_counts.get(ch_key, 0) + 1

        if inst_id is not None and inst_id != self.expected_product:
            self.parse_errors += 1
            self.writer.write(
                self.venue,
                self.conn_gen,
                "parse_error",
                channel=ch,
                data={"error": f"unexpected okx instId: {inst_id!r} != {self.expected_product!r}"},
            )
            return False

        data_list = obj.get("data")
        if not isinstance(data_list, list):
            self.parse_errors += 1
            self.writer.write(
                self.venue,
                self.conn_gen,
                "parse_error",
                channel=ch,
                data={"error": "okx message missing data list"},
            )
            if ch in ("bbo-tbt", "books5"):
                self.on_disconnect("malformed_okx_snapshot")
                return True
            return False

        for entry in data_list:
            if not isinstance(entry, dict):
                self.parse_errors += 1
                self.writer.write(
                    self.venue,
                    self.conn_gen,
                    "parse_error",
                    channel=ch,
                    data={"error": "okx data entry is not a dict"},
                )
                if ch in ("bbo-tbt", "books5"):
                    self.on_disconnect("malformed_okx_snapshot")
                    return True
                continue

            # Check per-channel seqId monotonicity (required on bbo-tbt / books5 book messages):
            # - Positive jumps (seqId > prev + 1) and repeats (seqId == prev) are legitimate.
            # - Regressions (seqId < prev) or missing/malformed seqId on book channels invalidate & reconnect!
            seq_id = entry.get("seqId")
            if isinstance(seq_id, int) and not isinstance(seq_id, bool) and ch:
                prev = self.okx_last_seq_by_ch.get(ch)
                if prev is not None and seq_id < prev:
                    self.seq_gaps += 1
                    self.writer.write(
                        self.venue,
                        self.conn_gen,
                        "seq_gap",
                        channel=ch,
                        data={
                            "prev_seqId": prev,
                            "received_seqId": seq_id,
                            "kind": "regression_or_reset",
                        },
                    )
                    self.on_disconnect("okx_seq_regression")
                    return True
                self.okx_last_seq_by_ch[ch] = seq_id
            elif ch in ("bbo-tbt", "books5"):
                self.parse_errors += 1
                self.writer.write(
                    self.venue,
                    self.conn_gen,
                    "parse_error",
                    channel=ch,
                    data={"error": f"missing or malformed seqId on {ch}: {seq_id!r}"},
                )
                self.on_disconnect("malformed_okx_seqId")
                return True

            if ch in ("bbo-tbt", "books5"):
                target_book = self.okx_bbo_book if ch == "bbo-tbt" else self.okx_books5_book
                was_valid = target_book.valid
                try:
                    target_book.apply_okx_snapshot(entry, expected_inst_id=self.expected_product)
                except (KeyError, IndexError, ValueError, TypeError, InvalidOperation) as exc:
                    self.parse_errors += 1
                    self.writer.write(
                        self.venue,
                        self.conn_gen,
                        "parse_error",
                        channel=ch,
                        data={"error": str(exc)},
                    )
                    self.on_disconnect("malformed_okx_snapshot")
                    return True
                usable = self._recompute_validity()
                if not was_valid and target_book.valid:
                    self.snapshot_recoveries += 1
                    self.writer.write(
                        self.venue,
                        self.conn_gen,
                        "snapshot_recovered",
                        channel=ch,
                        data={
                            "bid_levels": len(target_book.bids),
                            "ask_levels": len(target_book.asks),
                            "usable_two_sided": target_book.is_two_sided(),
                            "venue_usable": usable,
                        },
                    )

            elif ch == "trades":
                tid = entry.get("tradeId")
                if tid is not None:
                    self._record_trade_id(str(tid))

        return False


class VenueConnection:
    """Single non-blocking TLS + wsproto WebSocket connection with bounded reconnect backoff."""

    def __init__(
        self,
        spec: dict,
        writer: DailyEventWriter,
        selector: selectors.BaseSelector,
        ssl_context: ssl.SSLContext | None = None,
        init_timeout_s: float = INIT_TIMEOUT_S,
    ):
        self.spec = spec
        self.name = spec["name"]
        self.writer = writer
        self.selector = selector
        self.ssl_context = ssl_context or ssl.create_default_context()
        self.init_timeout_s = float(init_timeout_s)
        self.feed = FeedState(
            self.name,
            writer,
            expected_product=spec.get("product"),
            required_channels=tuple(spec.get("required_channels", ())),
        )

        self.state = "idle"  # idle -> connecting -> tls -> ws_handshake -> open -> closed
        self.conn_gen = 0
        self.reconnect_count = 0
        self.init_timeouts = 0
        self.backoff_s = BACKOFF_MIN_S
        self.next_connect_mono: float = 0.0
        self.state_entered_mono: float = 0.0
        self.open_since_mono: float | None = None
        self.total_open_s: float = 0.0
        self.usable_since_mono: float | None = None
        self.total_usable_s: float = 0.0
        self.last_rx_mono: float = 0.0
        self.last_ping_mono: float = 0.0
        self.awaiting_pong = False
        self.bytes_rx = 0

        self.sock: socket.socket | None = None
        self._tls: ssl.SSLObject | None = None
        self._tls_in: ssl.MemoryBIO | None = None
        self._tls_out: ssl.MemoryBIO | None = None
        self._ws: WSConnection | None = None
        self._outbuf = bytearray()
        self._text_parts: list[str] = []

    def _sync_usable_timer(self, now_mono: float) -> None:
        is_usable = (self.state == "open") and self.feed.is_initialized()
        if is_usable and self.usable_since_mono is None:
            self.usable_since_mono = now_mono
        elif not is_usable and self.usable_since_mono is not None:
            self.total_usable_s += max(0.0, now_mono - self.usable_since_mono)
            self.usable_since_mono = None

    def start(self, now_mono: float) -> None:
        self.conn_gen += 1
        if self.conn_gen > 1:
            self.reconnect_count += 1
        self.feed.on_connect(self.conn_gen)
        self.state = "connecting"
        self.state_entered_mono = now_mono
        self.last_rx_mono = now_mono
        self.last_ping_mono = now_mono
        self.awaiting_pong = False
        self._outbuf.clear()
        self._text_parts.clear()

        try:
            infos = socket.getaddrinfo(
                self.spec["host"], self.spec["port"], socket.AF_UNSPEC, socket.SOCK_STREAM
            )
            af, socktype, proto, _, sa = infos[0]
            s = socket.socket(af, socktype, proto)
            s.setblocking(False)
            err = s.connect_ex(sa)
            if err not in (0, *_IN_PROGRESS):
                s.close()
                raise OSError(err, f"connect_ex failed ({err})")
            self.sock = s
            self.selector.register(s, selectors.EVENT_READ | selectors.EVENT_WRITE, data=self)
            self.writer.write(
                self.name,
                self.conn_gen,
                "conn_connecting",
                data={"host": self.spec["host"], "port": self.spec["port"], "path": self.spec["path"]},
            )
        except OSError as exc:
            self._close_and_schedule("connect_error", str(exc), now_mono)

    def _begin_tls(self, now_mono: float) -> None:
        self._tls_in = ssl.MemoryBIO()
        self._tls_out = ssl.MemoryBIO()
        self._tls = self.ssl_context.wrap_bio(
            self._tls_in, self._tls_out, server_hostname=self.spec["host"]
        )
        self.state = "tls"
        self.state_entered_mono = now_mono
        self._drive_tls_handshake(now_mono)

    def _drive_tls_handshake(self, now_mono: float) -> None:
        assert self._tls is not None and self._tls_out is not None
        try:
            self._tls.do_handshake()
        except ssl.SSLWantReadError:
            self._flush_tls_out()
            return
        except ssl.SSLWantWriteError:
            self._flush_tls_out()
            return
        except ssl.SSLError as exc:
            self._close_and_schedule("tls_error", str(exc), now_mono)
            return
        self._flush_tls_out()
        self._ws = WSConnection(ConnectionType.CLIENT)
        req_bytes = self._ws.send(Request(host=self.spec["host"], target=self.spec["path"]))
        self._tls_write(req_bytes, now_mono)
        self.state = "ws_handshake"
        self.state_entered_mono = now_mono

    def _flush_tls_out(self) -> None:
        assert self._tls_out is not None
        data = self._tls_out.read()
        if data:
            self._outbuf.extend(data)

    def _tls_write(self, plaintext: bytes, now_mono: float) -> None:
        if not plaintext or self._tls is None:
            return
        try:
            self._tls.write(plaintext)
            self._flush_tls_out()
        except ssl.SSLError as exc:
            self._close_and_schedule("tls_write_error", str(exc), now_mono)

    def send_text(self, text: str, now_mono: float) -> None:
        if self._ws is None or self.state != "open":
            return
        self._tls_write(self._ws.send(TextMessage(data=text)), now_mono)

    def on_socket_event(self, mask: int, now_mono: float) -> None:
        if self.sock is None:
            return
        if self.state == "connecting":
            err = self.sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
            if err != 0:
                self._close_and_schedule("tcp_error", f"SO_ERROR={err}", now_mono)
                return
            self._begin_tls(now_mono)

        if mask & selectors.EVENT_READ:
            self._on_read(now_mono)
        if self.sock is not None and (mask & selectors.EVENT_WRITE):
            self._on_write(now_mono)
        if self.sock is not None:
            self._update_interest()

    def _on_read(self, now_mono: float) -> None:
        assert self.sock is not None and self._tls_in is not None and self._tls is not None
        try:
            chunk = self.sock.recv(65536)
        except BlockingIOError:
            return
        except OSError as exc:
            self._close_and_schedule("recv_error", str(exc), now_mono)
            return

        if not chunk:
            self._close_and_schedule("eof", "peer closed TCP connection", now_mono)
            return

        self.bytes_rx += len(chunk)
        self.last_rx_mono = now_mono
        self._tls_in.write(chunk)

        if self.state == "tls":
            self._drive_tls_handshake(now_mono)
            if self.state != "ws_handshake":
                return

        while True:
            try:
                plain = self._tls.read(65536)
            except ssl.SSLWantReadError:
                break
            except ssl.SSLError as exc:
                self._close_and_schedule("tls_read_error", str(exc), now_mono)
                return
            if not plain:
                break
            if self._feed_ws(plain, now_mono):
                return
        self._flush_tls_out()

    def _feed_ws(self, plain: bytes, now_mono: float) -> bool:
        """Feed decrypted bytes into wsproto. Returns True if connection closed."""
        assert self._ws is not None
        try:
            self._ws.receive_data(plain)
        except RemoteProtocolError as exc:
            self._close_and_schedule("ws_protocol_error", str(exc), now_mono)
            return True

        for ev in self._ws.events():
            if isinstance(ev, AcceptConnection):
                self.state = "open"
                self.open_since_mono = now_mono
                self.last_rx_mono = now_mono
                self.last_ping_mono = now_mono
                self.writer.write(
                    self.name,
                    self.conn_gen,
                    "conn_open",
                    data={"host": self.spec["host"], "path": self.spec["path"]},
                )
                for sub_msg in self.spec["subscribe"]:
                    self.send_text(sub_msg, now_mono)
            elif isinstance(ev, (RejectConnection, RejectData)):
                code = getattr(ev, "status_code", None)
                self._close_and_schedule("ws_rejected", f"status={code}", now_mono)
                return True
            elif isinstance(ev, Ping):
                self._tls_write(self._ws.send(ev.response()), now_mono)
            elif isinstance(ev, Pong):
                self.awaiting_pong = False
            elif isinstance(ev, CloseConnection):
                try:
                    self._tls_write(self._ws.send(ev.response()), now_mono)
                except Exception:
                    pass
                self._close_and_schedule("ws_close", f"code={ev.code} reason={ev.reason}", now_mono)
                return True
            elif isinstance(ev, TextMessage):
                self._text_parts.append(ev.data)
                if ev.message_finished:
                    # Capture receive timestamps immediately at complete WS message delivery, BEFORE JSON parsing
                    rx_utc_ns = int(self.writer._utc_clock())
                    rx_mono_ns = int(self.writer._mono_clock())
                    msg = "".join(self._text_parts)
                    self._text_parts.clear()
                    if msg == "pong":
                        self.awaiting_pong = False
                    need_reconnect = self.feed.process_raw_text(
                        msg, rx_utc_ns=rx_utc_ns, rx_mono_ns=rx_mono_ns
                    )
                    self._sync_usable_timer(now_mono)
                    if need_reconnect:
                        self._close_and_schedule("feed_reset", "reconnecting for clean state", now_mono)
                        return True
            elif isinstance(ev, BytesMessage):
                self.writer.write(
                    self.name,
                    self.conn_gen,
                    "parse_error",
                    data={"error": f"unexpected binary WS frame ({len(ev.data)} bytes)"},
                )
        return False

    def _on_write(self, now_mono: float) -> None:
        if not self._outbuf or self.sock is None:
            return
        try:
            sent = self.sock.send(self._outbuf)
            del self._outbuf[:sent]
        except BlockingIOError:
            return
        except OSError as exc:
            self._close_and_schedule("send_error", str(exc), now_mono)

    def _update_interest(self) -> None:
        if self.sock is None:
            return
        events = selectors.EVENT_READ
        if self._outbuf or self.state == "connecting":
            events |= selectors.EVENT_WRITE
        try:
            self.selector.modify(self.sock, events, data=self)
        except KeyError:
            pass

    def tick(self, now_mono: float) -> None:
        if self.state == "closed":
            if now_mono >= self.next_connect_mono:
                self.start(now_mono)
            return

        if self.state in ("connecting", "tls", "ws_handshake"):
            if now_mono - self.state_entered_mono > CONNECT_TIMEOUT_S:
                self._close_and_schedule("connect_timeout", f"stuck in {self.state}", now_mono)
            return

        if self.state == "open":
            self._sync_usable_timer(now_mono)
            # Only reset reconnect backoff after sustained USABLE book state (prevents sub-error storms)
            if self.usable_since_mono is not None and (now_mono - self.usable_since_mono) >= STABLE_CONN_RESET_S:
                self.backoff_s = BACKOFF_MIN_S

            # Enforce bounded initialization timeout: heartbeats/ping-pong alone do NOT prove usable data
            if (
                not self.feed.is_initialized()
                and self.open_since_mono is not None
                and (now_mono - self.open_since_mono) > self.init_timeout_s
            ):
                self.init_timeouts += 1
                missing_subs = sorted(self.feed.required_channels - self.feed.acked_channels)
                detail = f"missing_subs={missing_subs} usable_book={self.feed.state_valid}"
                self.writer.write(
                    self.name,
                    self.conn_gen,
                    "state_invalid",
                    data={"reason": "init_timeout", "detail": detail},
                )
                self._close_and_schedule("init_timeout", detail, now_mono)
                return

            if self.spec["use_text_ping"]:
                if self.awaiting_pong and (now_mono - self.last_ping_mono) > OKX_PONG_TIMEOUT_S:
                    self._close_and_schedule("pong_timeout", "no OKX pong received", now_mono)
                    return
                if not self.awaiting_pong and (now_mono - self.last_ping_mono) >= OKX_PING_INTERVAL_S:
                    self.send_text("ping", now_mono)
                    self.writer.write(self.name, self.conn_gen, "ping_sent", raw="ping")
                    self.last_ping_mono = now_mono
                    self.awaiting_pong = True
                    self._update_interest()
            elif (now_mono - self.last_rx_mono) > self.spec["idle_timeout_s"]:
                self._close_and_schedule("idle_timeout", "no data/heartbeat received", now_mono)

    def _close_and_schedule(self, reason: str, detail: str, now_mono: float) -> None:
        self._cleanup_socket(now_mono)
        self.feed.on_disconnect(reason)
        self.writer.write(
            self.name,
            self.conn_gen,
            "conn_close",
            data={"reason": reason, "detail": detail, "backoff_s": self.backoff_s},
        )
        self.state = "closed"
        self.next_connect_mono = now_mono + self.backoff_s
        self.backoff_s = min(self.backoff_s * 2.0, BACKOFF_MAX_S)

    def shutdown(self, now_mono: float) -> None:
        if self.state == "open" and self._ws is not None and self.sock is not None:
            try:
                self._tls_write(self._ws.send(CloseConnection(code=1000, reason="shutdown")), now_mono)
                self._on_write(now_mono)
            except Exception:
                pass
        self._cleanup_socket(now_mono)
        self.feed.on_disconnect("shutdown")
        self.writer.write(self.name, self.conn_gen, "conn_close", data={"reason": "shutdown"})
        self.state = "closed"

    def _cleanup_socket(self, now_mono: float) -> None:
        if self.usable_since_mono is not None:
            self.total_usable_s += max(0.0, now_mono - self.usable_since_mono)
            self.usable_since_mono = None
        if self.open_since_mono is not None:
            self.total_open_s += max(0.0, now_mono - self.open_since_mono)
            self.open_since_mono = None
        if self.sock is not None:
            try:
                self.selector.unregister(self.sock)
            except Exception:
                pass
            try:
                self.sock.close()
            except Exception:
                pass
            self.sock = None
        self._tls = None
        self._tls_in = None
        self._tls_out = None
        self._ws = None
        self._outbuf.clear()

    def uptime_s(self, now_mono: float) -> float:
        extra = (now_mono - self.open_since_mono) if self.open_since_mono is not None else 0.0
        return self.total_open_s + max(0.0, extra)

    def usable_s(self, now_mono: float) -> float:
        extra = (now_mono - self.usable_since_mono) if self.usable_since_mono is not None else 0.0
        return self.total_usable_s + max(0.0, extra)


class Recorder:
    """Single-threaded dual-venue public WebSocket recorder."""

    def __init__(
        self,
        out_dir: str,
        prefix: str = "cb_okx_ws",
        specs: list[dict] | None = None,
        compress_rotated: bool = True,
        compress_on_exit: bool = False,
    ):
        self.writer = DailyEventWriter(
            out_dir=out_dir, prefix=prefix, compress_rotated=compress_rotated
        )
        self.compress_on_exit = compress_on_exit
        self.selector = selectors.DefaultSelector()
        self.specs = [coinbase_venue_spec(), okx_us_venue_spec()] if specs is None else list(specs)
        self.conns = [VenueConnection(s, self.writer, self.selector) for s in self.specs]
        self._stop = False
        self.started_mono = 0.0

    def request_stop(self) -> None:
        self._stop = True

    def run(self, duration_s: float | None = None) -> dict:
        self.started_mono = time.monotonic()
        deadline = (self.started_mono + duration_s) if duration_s is not None else None
        self.writer.write(
            "recorder",
            0,
            "recorder_start",
            data={
                "session_id": self.writer.session_id,
                "venues": [s["name"] for s in self.specs],
                "duration_s": duration_s,
                "out_dir": self.writer.out_dir,
            },
        )
        for c in self.conns:
            c.start(self.started_mono)

        try:
            while not self._stop:
                now = time.monotonic()
                if deadline is not None and now >= deadline:
                    break
                timeout = 0.5
                if deadline is not None:
                    timeout = min(timeout, max(0.01, deadline - now))
                try:
                    ready = self.selector.select(timeout=timeout)
                except OSError:
                    time.sleep(min(timeout, 0.2))
                    ready = []
                now = time.monotonic()
                for key, mask in ready:
                    key.data.on_socket_event(mask, now)
                for c in self.conns:
                    c.tick(now)
                self.writer.drain_compression_events(emit_to_log=True)
        finally:
            end_mono = time.monotonic()
            for c in self.conns:
                c.shutdown(end_mono)
            self.writer.drain_compression_events(emit_to_log=True)
            pre_summary = self.summary(end_mono, phase="pre_compression", include_pending_stop_event=True)
            self.writer.write("recorder", 0, "recorder_stop", data=pre_summary)
            self.writer.close(compress_final=self.compress_on_exit)
            self.selector.close()
        return self.summary(end_mono, phase="post_compression")

    def summary(
        self,
        now_mono: float | None = None,
        phase: str = "live",
        include_pending_stop_event: bool = False,
    ) -> dict:
        now = time.monotonic() if now_mono is None else now_mono
        elapsed = max(1e-6, now - self.started_mono)
        venues = {}
        for c in self.conns:
            venues[c.name] = {
                "uptime_s": round(c.uptime_s(now), 2),
                "uptime_pct": round(100.0 * c.uptime_s(now) / elapsed, 2),
                "usable_s": round(c.usable_s(now), 2),
                "usable_pct": round(100.0 * c.usable_s(now) / elapsed, 2),
                "reconnects": c.reconnect_count,
                "init_timeouts": c.init_timeouts,
                "seq_gaps": c.feed.seq_gaps,
                "parse_errors": c.feed.parse_errors,
                "sub_acks": c.feed.sub_acks,
                "sub_errors": c.feed.sub_errors,
                "snapshot_recoveries": c.feed.snapshot_recoveries,
                "duplicate_trades": c.feed.duplicate_trade_count,
                "initial_trade_snapshots": c.feed.initial_trade_snapshot_count,
                "bytes_rx": c.bytes_rx,
                "channels": dict(c.feed.channel_counts),
            }
        return {
            "session_id": self.writer.session_id,
            "summary_phase": phase,
            "elapsed_s": round(elapsed, 2),
            "total_events": self.writer.seq + (1 if include_pending_stop_event else 0),
            "bytes_written": self.writer.bytes_written,
            "clock_jumps": self.writer.clock_jumps,
            "write_failures": self.writer.write_failures,
            "compression_failures": self.writer.compression_failures,
            "pending_compression_jobs": self.writer.pending_compression_jobs(),
            "compression_shutdown_clean": self.writer.compression_shutdown_clean,
            "closed_files": list(self.writer.closed_files),
            "compressed_files": list(self.writer.compressed_files),
            "venues": venues,
        }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Public WebSocket market-data recorder for Coinbase USDT-USDC and OKX US USDC-USDT."
    )
    ap.add_argument("--out-dir", default="ws_data", help="Output directory for daily JSONL logs")
    ap.add_argument("--prefix", default="cb_okx_ws", help="Filename prefix")
    ap.add_argument("--duration-s", type=float, default=None, help="Optional bounded run duration in seconds")
    ap.add_argument("--no-compress", action="store_true", help="Disable gzip compression of rotated files")
    ap.add_argument("--compress-on-exit", action="store_true", help="Compress final closed file on exit")
    args = ap.parse_args(argv)

    rec = Recorder(
        out_dir=args.out_dir,
        prefix=args.prefix,
        compress_rotated=not args.no_compress,
        compress_on_exit=args.compress_on_exit,
    )

    def _handle_signal(signum, _frame):
        rec.request_stop()

    signal.signal(signal.SIGINT, _handle_signal)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_signal)

    summary = rec.run(duration_s=args.duration_s)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
