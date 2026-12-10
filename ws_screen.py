"""Stage 2C causal cross-exchange arbitrage opportunity screener (stdlib-only, streaming).

Reads the accepted Stage 2B reconstructed event store (reconstructed_market.sqlite)
in strictly read-only mode (?mode=ro), runs mandatory ISS-008 referential integrity
verification at startup, and evaluates taker-taker and hypothetical maker-taker
cross-exchange opportunities across size, fee, freshness, and execution-delay grids
in a single causal pass using shared-computation caching.

Stage 2C measures observable opportunity economics only; it does NOT simulate maker
fills, queue position, adverse selection, or realized trading profitability (Stage 2D+).

Usage (owner-launched in independent Windows CMD terminal):
    venv\\Scripts\\python.exe ws_screen.py ^
        --db E:\\stat-arb-data\\research\\stage2b_run2\\reconstructed_market.sqlite ^
        --preset primary-7d --out-dir E:\\stat-arb-data\\research\\stage2c_run1
"""

from __future__ import annotations

import argparse
import csv
import datetime
import decimal
from decimal import Decimal, InvalidOperation
import hashlib
import heapq
import json
import math
import os
import sqlite3
import sys
import time

try:
    import ctypes
    import ctypes.wintypes as wt
except Exception:  # pragma: no cover
    ctypes = None
    wt = None

SCREEN_VERSION = "stage2c-1.0.3"
EXPECTED_SCHEMA_VERSION = "stage2b_event_store_v1"

# Explicit Decimal context matching Stage 2B
DECIMAL_PREC = 28
DECIMAL_ROUNDING = decimal.ROUND_HALF_EVEN
DEC_CTX = decimal.Context(prec=DECIMAL_PREC, rounding=DECIMAL_ROUNDING)
TEN_THOUSAND = Decimal("10000")

ACCEPTED_STAGE2B_SCRIPT_SHA256 = "68856EDA88420272CB6D7317D30C504B2FFBC5537F9A631B77EB633C1550389D"
ACCEPTED_PRIMARY_7D_EXCEPTION_MANIFEST_SHA256 = "519F06EFBDCCCDDCD4FC7440C1285F524AA89A9BD9052F6977B72A7FCC8203E5"
ACCEPTED_PRIMARY_7D_RUN1_BINDING = {
    "stage2c_run1_screen_version": "stage2c-1.0.1",
    "stage2c_run1_script_sha256": "2A179A8FEB6482EC4F0F0C9CC56EA533C96B71505273D6E73F4F018010DE8F00",
    "stage2c_run1_report_sha256": "C51CA1CE6EE5CAEBA56A29F06FA469249E650D9909DF0AAA970C2B1ED8ADE506",
}
ALLOWED_EXCEPTION_DEFECT_CATEGORY = "stale_last_book_seq_cross_gen_invalid_book"
ALLOWED_EXCEPTION_DOWNSTREAM_HANDLING = "treat_book_reference_as_unavailable_preserve_trade"
ACCEPTED_PRIMARY_7D_ARCHIVES = (
    {"part": 1, "day": "2026-11-30", "sha256": "5E76BF4FB7C903535C11928E91E03D610C915E1B335CBED69A62D5BA958763C3"},
    {"part": 2, "day": "2026-12-01", "sha256": "B9F70DDB07C97EBD086F217288A1D86FCA2BD497F7C1351AEC2DC78FC1B84CF7"},
    {"part": 3, "day": "2026-12-02", "sha256": "754E255347D3671D164FFD1C0561263C6D7F707DDF94ABA4249676AC9F897AE8"},
    {"part": 4, "day": "2026-12-03", "sha256": "2B5E0E54A1381CEB1DED5E7CC54FC56BFD71C17731257150786B0F3969A383D5"},
    {"part": 5, "day": "2026-12-04", "sha256": "FE59F5F3E66E368B6A6359D432F4C71DC7146DD0A1F3A8B29CBE9F06F5B4A1D1"},
    {"part": 6, "day": "2026-12-05", "sha256": "FA2F8CBEF6580600533F0D5BDE6C35DB6752D9C54B7D457F4051B99D2FFF6C3A"},
    {"part": 7, "day": "2026-12-06", "sha256": "69171D36BA67ABDC0D5498166C50DC76438A3B333428CE992DFCF39E3BD09271"},
    {"part": 8, "day": "2026-12-07", "sha256": "8887A0E441E7050A8A4063F0F593E0DA335C60A93A84A7A77D7471FC9F7AEBAE"},
)

# Stage 2B authoritative primary-7d baseline expectations
PRIMARY_7D_STAGE2B_BASELINE = {
    "session_id": "20261130T221111Z_p3972_ec29bbc6",
    "reconstruct_version": "stage2b-1.0.2",
    "schema_version": EXPECTED_SCHEMA_VERSION,
    "expected_script_sha256": ACCEPTED_STAGE2B_SCRIPT_SHA256,
    "expected_source_archives": ACCEPTED_PRIMARY_7D_ARCHIVES,
    "expected_exception_manifest_sha256": ACCEPTED_PRIMARY_7D_EXCEPTION_MANIFEST_SHA256,
    "expected_run1_binding": ACCEPTED_PRIMARY_7D_RUN1_BINDING,
    "expected_book_events": 2_350_588,
    "expected_live_trades": 1_074_376,
    "expected_validity_intervals": 168,
    "require_completion_marker": True,
}

DIRECTIONS: tuple[str, ...] = (
    "taker_buy_cb_sell_okx",
    "taker_buy_okx_sell_cb",
    "hyp_make_cb_bid_sell_okx",
    "hyp_make_cb_ask_buy_okx",
)
BOOK_MODES: tuple[str, ...] = ("bbo", "depth5")
CB_AGE_MODES: tuple[str, ...] = ("any", "touch")
SIZES_USDT: tuple[Decimal, ...] = (
    Decimal("100"),
    Decimal("250"),
    Decimal("500"),
    Decimal("1000"),
    Decimal("2500"),
    Decimal("5000"),
)
SIZE_LABELS: tuple[str, ...] = ("100", "250", "500", "1000", "2500", "5000")

# Every fee scenario explicitly specifies all 4 fee rates (bps; provisional pending ISS-001)
FEE_SCENARIOS: dict[str, dict[str, Decimal]] = {
    "zero_fee_gross": {
        "cb_maker_bps": Decimal("0"),
        "cb_taker_bps": Decimal("0"),
        "okx_maker_bps": Decimal("0"),
        "okx_taker_bps": Decimal("0"),
    },
    "provisional_base": {
        "cb_maker_bps": Decimal("0"),
        "cb_taker_bps": Decimal("0.1"),
        "okx_maker_bps": Decimal("0"),
        "okx_taker_bps": Decimal("0"),
    },
    "conservative_okx_1bp": {
        "cb_maker_bps": Decimal("0"),
        "cb_taker_bps": Decimal("0.1"),
        "okx_maker_bps": Decimal("0"),
        "okx_taker_bps": Decimal("1.0"),
    },
    "stress_maker_taker": {
        "cb_maker_bps": Decimal("0.5"),
        "cb_taker_bps": Decimal("1.0"),
        "okx_maker_bps": Decimal("0.5"),
        "okx_taker_bps": Decimal("1.0"),
    },
}
FEE_NAMES: tuple[str, ...] = tuple(FEE_SCENARIOS.keys())

FRESHNESS_GRID_MS: tuple[float | None, ...] = (
    100.0, 250.0, 500.0, 1000.0, 2000.0, 5000.0, 10000.0, 30000.0, None
)
FRESHNESS_GRID_NS: tuple[int | None, ...] = tuple(
    None if ms is None else int(ms * 1_000_000) for ms in FRESHNESS_GRID_MS
)
FRESHNESS_LABELS: tuple[str, ...] = (
    "100ms", "250ms", "500ms", "1s", "2s", "5s", "10s", "30s", "inf"
)

DELAY_GRID_MS: tuple[int, ...] = (0, 25, 50, 100, 150, 250, 500)
DELAY_GRID_NS: tuple[int, ...] = tuple(d * 1_000_000 for d in DELAY_GRID_MS)

SPREAD_EDGES_BPS: tuple[float, ...] = (
    -10.0, -5.0, -2.0, -1.0, -0.5, -0.1, 0.0, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 25.0, 50.0
)
DUR_EDGES_MS: tuple[float, ...] = (
    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2000.0, 5000.0, 10000.0, 30000.0, 60000.0
)

MAX_PENDING_DELAY_EVALS = 50_000
MAX_REP_EPISODES_PER_DIR = 20
PRIMARY_DELAY_FRESHNESS_LABELS = ("1s", "5s", "inf")


def _peak_rss_mb() -> tuple[float | None, str | None]:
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


def _utc_day_str(ns: int) -> str:
    return datetime.datetime.fromtimestamp(ns / 1e9, tz=datetime.timezone.utc).strftime("%Y-%m-%d")


def _utc_iso(ns: int | None) -> str | None:
    if ns is None:
        return None
    return datetime.datetime.fromtimestamp(ns / 1e9, tz=datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


class WeightedHistogram:
    """Compact histogram supporting both time-weighted (ns) and event-weighted (count=1) distributions."""

    def __init__(self, edges: tuple[float, ...]):
        self.edges = edges
        self.weights = [0] * (len(edges) + 1)
        self.total_w = 0
        self.weighted_sum = 0.0
        self.min_v: float | None = None
        self.max_v: float | None = None

    def add(self, val: float, weight: int = 1) -> None:
        if weight <= 0 or not math.isfinite(val):
            return
        self.total_w += weight
        self.weighted_sum += val * weight
        if self.min_v is None or val < self.min_v:
            self.min_v = val
        if self.max_v is None or val > self.max_v:
            self.max_v = val
        for idx, edge in enumerate(self.edges):
            if val <= edge:
                self.weights[idx] += weight
                return
        self.weights[-1] += weight

    def summary(self) -> dict:
        if self.total_w <= 0:
            return {"total_weight": 0, "mean": None, "min": None, "p50_le": None, "p95_le": None, "p99_le": None, "max": None}

        def q(p: float) -> float:
            target = p * self.total_w
            acc = 0
            for idx, w in enumerate(self.weights):
                acc += w
                if acc >= target:
                    return self.edges[idx] if idx < len(self.edges) else round(self.max_v or 0.0, 4)
            return round(self.max_v or 0.0, 4)

        return {
            "total_weight": self.total_w,
            "mean": round(self.weighted_sum / self.total_w, 4),
            "min": round(self.min_v or 0.0, 4),
            "p50_le": q(0.50),
            "p95_le": q(0.95),
            "p99_le": q(0.99),
            "max": round(self.max_v or 0.0, 4),
        }


# --- Exact Depth Walking & Per-Leg Fee Economics (Sections 4, 5, 6) ---

def walk_coinbase_usdt_levels(
    levels: list[tuple[Decimal, Decimal]],
    size_usdt: Decimal,
    is_bid_side: bool,
) -> tuple[Decimal | None, Decimal]:
    """Walk Coinbase USDT-USDC levels [(px_usdc_per_usdt, qty_usdt), ...] for exact size_usdt.

    Validates positive prices/quantities and strict price ordering.
    Never extrapolates beyond recorded depth.
    Returns (total_usdc_notional_or_None_if_insufficient, total_available_usdt).
    """
    if not levels or size_usdt <= 0:
        return None, Decimal("0")
    prev_px: Decimal | None = None
    total_avail = Decimal("0")
    rem = size_usdt
    usdc_total = Decimal("0")
    for px, qty in levels:
        if px <= 0 or qty <= 0 or not px.is_finite() or not qty.is_finite():
            return None, Decimal("0")
        if prev_px is not None:
            if is_bid_side and px >= prev_px:
                return None, Decimal("0")
            if (not is_bid_side) and px <= prev_px:
                return None, Decimal("0")
        prev_px = px
        total_avail += qty
        if rem > 0:
            take = qty if qty < rem else rem
            usdc_total += take * px
            rem -= take
    if rem > 0:
        return None, total_avail
    return usdc_total, total_avail


def walk_okx_usdc_usdt_levels_for_usdt(
    orig_levels: list[tuple[Decimal, Decimal]],
    size_usdt: Decimal,
    is_bid_side: bool,
) -> tuple[Decimal | None, Decimal]:
    """Walk original OKX USDC-USDT levels [(px_usdt_per_usdc, qty_usdc), ...] for exact size_usdt.

    Preserves original OKX price & quantity units:
    - Each level holds level_usdt = qty_usdc * px_orig USDT capacity.
    - Consuming take_usdt USDT at px_orig exchanges take_usdt / px_orig USDC (exact RECIPROCAL_CTX division).
    - Selling USDT hits OKX asks (ascending px_orig); buying USDT hits OKX bids (descending px_orig).
    Returns (total_usdc_notional_or_None_if_insufficient, total_available_usdt).
    """
    if not orig_levels or size_usdt <= 0:
        return None, Decimal("0")
    prev_px: Decimal | None = None
    total_avail_usdt = Decimal("0")
    rem_usdt = size_usdt
    usdc_total = Decimal("0")
    for px_o, qty_usdc in orig_levels:
        if px_o <= 0 or qty_usdc <= 0 or not px_o.is_finite() or not qty_usdc.is_finite():
            return None, Decimal("0")
        if prev_px is not None:
            if is_bid_side and px_o >= prev_px:
                return None, Decimal("0")
            if (not is_bid_side) and px_o <= prev_px:
                return None, Decimal("0")
        prev_px = px_o
        lvl_usdt = qty_usdc * px_o
        total_avail_usdt += lvl_usdt
        if rem_usdt > 0:
            if lvl_usdt <= rem_usdt:
                usdc_total += qty_usdc
                rem_usdt -= lvl_usdt
            else:
                usdc_total += DEC_CTX.divide(rem_usdt, px_o)
                rem_usdt = Decimal("0")
    if rem_usdt > 0:
        return None, total_avail_usdt
    return usdc_total, total_avail_usdt


def compute_exact_fee_economics(
    usdc_paid: Decimal,
    usdc_received: Decimal,
    buy_fee_bps: Decimal,
    sell_fee_bps: Decimal,
) -> dict:
    """Explicit quote-currency (USDC) per-leg fee model (Section 4).

    - gross_usdc = usdc_received - usdc_paid
    - buy_fee_usdc = usdc_paid * (buy_fee_bps / 10_000)
    - sell_fee_usdc = usdc_received * (sell_fee_bps / 10_000)
    - net_usdc = gross_usdc - buy_fee_usdc - sell_fee_usdc
    - gross_bps = (gross_usdc / usdc_paid) * 10_000
    - net_bps = (net_usdc / usdc_paid) * 10_000
    """
    if usdc_paid <= 0 or usdc_received <= 0:
        raise ValueError("usdc_paid and usdc_received must be positive")
    gross_usdc = usdc_received - usdc_paid
    buy_fee_usdc = DEC_CTX.divide(usdc_paid * buy_fee_bps, TEN_THOUSAND)
    sell_fee_usdc = DEC_CTX.divide(usdc_received * sell_fee_bps, TEN_THOUSAND)
    net_usdc = gross_usdc - buy_fee_usdc - sell_fee_usdc
    gross_bps = DEC_CTX.divide(gross_usdc * TEN_THOUSAND, usdc_paid)
    net_bps = DEC_CTX.divide(net_usdc * TEN_THOUSAND, usdc_paid)
    return {
        "usdc_paid": usdc_paid,
        "usdc_received": usdc_received,
        "gross_usdc": gross_usdc,
        "buy_fee_usdc": buy_fee_usdc,
        "sell_fee_usdc": sell_fee_usdc,
        "net_usdc": net_usdc,
        "gross_bps": gross_bps,
        "net_bps": net_bps,
    }


def fee_rates_for_direction(direction: str, fee_scenario: str) -> tuple[Decimal, Decimal]:
    """Return (buy_leg_fee_bps, sell_leg_fee_bps) for a direction & fee scenario."""
    fs = FEE_SCENARIOS[fee_scenario]
    if direction == "taker_buy_cb_sell_okx":
        return fs["cb_taker_bps"], fs["okx_taker_bps"]
    if direction == "taker_buy_okx_sell_cb":
        return fs["okx_taker_bps"], fs["cb_taker_bps"]
    if direction == "hyp_make_cb_bid_sell_okx":
        return fs["cb_maker_bps"], fs["okx_taker_bps"]
    if direction == "hyp_make_cb_ask_buy_okx":
        return fs["okx_taker_bps"], fs["cb_maker_bps"]
    raise ValueError(f"Unknown direction: {direction}")


# --- Startup ISS-008 & Stage 2B Baseline Verification (Section 3) ---

def verify_iss008_and_baseline(
    conn: sqlite3.Connection,
    db_path: str,
    baseline_cfg: dict | None = None,
    exception_manifest: dict | None = None,
    exception_manifest_sha256: str | None = None,
    allow_synthetic_exception: bool = False,
) -> tuple[dict, dict]:
    """Read-only startup verification of Stage 2B baseline metadata and ISS-008 trade-to-book references."""
    base_errors: list[str] = []
    iss008_errors: list[str] = []

    meta = dict(conn.execute("SELECT key, value FROM metadata").fetchall())
    for k in ("schema_version", "reconstruct_version", "script_sha256", "session_id", "decimal_prec", "decimal_rounding"):
        if not meta.get(k):
            base_errors.append(f"missing_metadata:{k}")
    if meta.get("schema_version") != EXPECTED_SCHEMA_VERSION:
        base_errors.append(f"unexpected_schema_version:{meta.get('schema_version')}")

    book_cnt = conn.execute("SELECT COUNT(*) FROM book_events").fetchone()[0]
    trade_cnt = conn.execute("SELECT COUNT(*) FROM live_trades").fetchone()[0]
    iv_cnt = conn.execute("SELECT COUNT(*) FROM validity_intervals").fetchone()[0]

    comp_marker_info = None
    recon_report_verified = False
    source_archives_verified = False
    if baseline_cfg:
        if baseline_cfg.get("session_id") and meta.get("session_id") != baseline_cfg["session_id"]:
            base_errors.append(f"session_id_mismatch:{meta.get('session_id')}")
        if baseline_cfg.get("reconstruct_version") and meta.get("reconstruct_version") != baseline_cfg["reconstruct_version"]:
            base_errors.append(f"reconstruct_version_mismatch:{meta.get('reconstruct_version')}")
        exp_sha = baseline_cfg.get("expected_script_sha256")
        if exp_sha:
            actual_sha = (meta.get("script_sha256") or "").upper()
            if actual_sha != exp_sha.upper():
                base_errors.append(f"script_sha256_mismatch:expected={exp_sha.upper()},actual={actual_sha}")
        exp_archives = baseline_cfg.get("expected_source_archives")
        if exp_archives:
            raw_arch = meta.get("source_archives_json")
            if not raw_arch:
                base_errors.append("missing_metadata:source_archives_json")
            else:
                try:
                    parsed_arch = json.loads(raw_arch)
                except Exception:
                    parsed_arch = None
                if not isinstance(parsed_arch, list) or len(parsed_arch) != len(exp_archives):
                    base_errors.append(
                        f"source_archives_count_mismatch:expected={len(exp_archives)},"
                        f"actual={len(parsed_arch) if isinstance(parsed_arch, list) else 'invalid'}"
                    )
                else:
                    by_part = {int(a.get("part")): a for a in parsed_arch if isinstance(a, dict) and "part" in a}
                    arch_ok = True
                    for exp_a in exp_archives:
                        got = by_part.get(int(exp_a["part"]))
                        if (
                            got is None
                            or got.get("day") != exp_a["day"]
                            or str(got.get("sha256") or "").upper() != str(exp_a["sha256"]).upper()
                            or got.get("sha256_match") is False
                        ):
                            base_errors.append(f"source_archive_mismatch:part={exp_a['part']}")
                            arch_ok = False
                    source_archives_verified = arch_ok
        if "expected_book_events" in baseline_cfg and book_cnt != baseline_cfg["expected_book_events"]:
            base_errors.append(f"book_events_mismatch:expected={baseline_cfg['expected_book_events']},actual={book_cnt}")
        if "expected_live_trades" in baseline_cfg and trade_cnt != baseline_cfg["expected_live_trades"]:
            base_errors.append(f"live_trades_mismatch:expected={baseline_cfg['expected_live_trades']},actual={trade_cnt}")
        if "expected_validity_intervals" in baseline_cfg and iv_cnt != baseline_cfg["expected_validity_intervals"]:
            base_errors.append(f"validity_intervals_mismatch:expected={baseline_cfg['expected_validity_intervals']},actual={iv_cnt}")
        if baseline_cfg.get("require_completion_marker"):
            db_dir = os.path.dirname(os.path.abspath(db_path))
            cm_path = os.path.join(db_dir, "RECONSTRUCT_COMPLETE.json")
            if not os.path.exists(cm_path):
                base_errors.append("missing_stage2b_completion_marker")
            else:
                with open(cm_path, "rt", encoding="utf-8") as f:
                    comp_marker_info = json.load(f)
                if comp_marker_info.get("status") != "completed" or comp_marker_info.get("overall_stage2b_readiness") != "PASS_WITH_DOCUMENTED_LIMITATIONS":
                    base_errors.append(f"stage2b_completion_marker_not_pass:{comp_marker_info.get('overall_stage2b_readiness')}")
                if baseline_cfg.get("reconstruct_version") and comp_marker_info.get("reconstruct_version") != baseline_cfg["reconstruct_version"]:
                    base_errors.append(f"completion_marker_version_mismatch:{comp_marker_info.get('reconstruct_version')}")
            rr_path = os.path.join(db_dir, "reconstruction_report.json")
            if os.path.exists(rr_path):
                with open(rr_path, "rt", encoding="utf-8") as f:
                    rr_info = json.load(f)
                if exp_sha and str(rr_info.get("script_sha256") or "").upper() != exp_sha.upper():
                    base_errors.append(f"recon_report_script_sha256_mismatch:{rr_info.get('script_sha256')}")
                if baseline_cfg.get("session_id") and rr_info.get("session_id") != baseline_cfg["session_id"]:
                    base_errors.append(f"recon_report_session_id_mismatch:{rr_info.get('session_id')}")
                if exp_archives:
                    rr_archs = (rr_info.get("physical_input") or {}).get("archives")
                    if not isinstance(rr_archs, list) or len(rr_archs) != len(exp_archives):
                        base_errors.append("recon_report_archives_count_mismatch")
                    else:
                        rr_by_part = {int(a.get("part")): a for a in rr_archs if isinstance(a, dict) and "part" in a}
                        for exp_a in exp_archives:
                            got = rr_by_part.get(int(exp_a["part"]))
                            if (
                                got is None
                                or got.get("day") != exp_a["day"]
                                or str(got.get("sha256") or "").upper() != str(exp_a["sha256"]).upper()
                            ):
                                base_errors.append(f"recon_report_archive_mismatch:part={exp_a['part']}")
                recon_report_verified = True

    # ISS-008 Query 1: Unknown venues in live_trades or book_events
    unk_trade_venues = conn.execute(
        "SELECT COUNT(*) FROM live_trades WHERE venue NOT IN ('coinbase', 'okx_us')"
    ).fetchone()[0]
    unk_book_venues = conn.execute(
        "SELECT COUNT(*) FROM book_events WHERE venue NOT IN ('coinbase', 'okx_us')"
    ).fetchone()[0]
    if unk_trade_venues:
        iss008_errors.append(f"unknown_trade_venues:{unk_trade_venues}")
    if unk_book_venues:
        iss008_errors.append(f"unknown_book_venues:{unk_book_venues}")

    # ISS-008 Query 2: Confirm event_index = 0 unambiguity invariant for referenced book_obs channels
    nonzero_ev_idx = conn.execute(
        "SELECT COUNT(*) FROM book_events WHERE event_kind='book_obs' AND channel IN ('l2_data', 'bbo-tbt') AND event_index != 0"
    ).fetchone()[0]
    if nonzero_ev_idx:
        iss008_errors.append(f"ambiguous_book_obs_event_index_nonzero:{nonzero_ev_idx}")

    # ISS-008 Query 3: Full non-null reference join checking existence, venue, channel, gen,
    #                  strict causal seq, book_ts <= trade_ts, and validity/price reconciliation
    ref_join_sql = """
    SELECT
        SUM(CASE WHEN be.seq IS NULL THEN 1 ELSE 0 END) AS missing_ref,
        SUM(CASE WHEN be.seq IS NOT NULL AND lt.book_seq >= lt.seq THEN 1 ELSE 0 END) AS non_causal_seq,
        SUM(CASE WHEN be.seq IS NOT NULL AND be.t_mono_ns > lt.t_mono_ns THEN 1 ELSE 0 END) AS book_after_trade_ts,
        SUM(CASE WHEN be.seq IS NOT NULL AND lt.book_indep_valid = 1 AND lt.conn_gen != lt.book_conn_gen THEN 1 ELSE 0 END) AS trade_vs_book_gen_mismatch,
        SUM(CASE WHEN be.seq IS NOT NULL AND lt.book_indep_valid != be.indep_valid THEN 1 ELSE 0 END) AS indep_valid_mismatch,
        SUM(CASE WHEN be.seq IS NOT NULL AND be.indep_valid = 1 AND (
            COALESCE(lt.book_norm_bid_px, '') != COALESCE(be.norm_bid_px, '')
            OR COALESCE(lt.book_norm_ask_px, '') != COALESCE(be.norm_ask_px, '')
        ) THEN 1 ELSE 0 END) AS price_reconcile_mismatch,
        COUNT(*) AS non_null_refs_checked,
        SUM(CASE WHEN be.seq IS NOT NULL AND be.indep_valid = 1 AND be.conservative_eligible = 1 THEN 1 ELSE 0 END) AS resolved_usable_book,
        SUM(CASE WHEN be.seq IS NOT NULL AND NOT (be.indep_valid = 1 AND be.conservative_eligible = 1) THEN 1 ELSE 0 END) AS resolved_invalid_or_unusable_book,
        SUM(CASE WHEN (
            be.seq IS NULL
            OR lt.book_seq >= lt.seq
            OR be.t_mono_ns > lt.t_mono_ns
            OR (lt.book_indep_valid = 1 AND lt.conn_gen != lt.book_conn_gen)
            OR lt.book_indep_valid != be.indep_valid
            OR (be.indep_valid = 1 AND (
                COALESCE(lt.book_norm_bid_px, '') != COALESCE(be.norm_bid_px, '')
                OR COALESCE(lt.book_norm_ask_px, '') != COALESCE(be.norm_ask_px, '')
            ))
        ) THEN 1 ELSE 0 END) AS unique_defective_non_null_trades
    FROM live_trades lt
    LEFT JOIN book_events be
      ON be.seq = lt.book_seq
     AND be.event_index = 0
     AND be.venue = lt.venue
     AND be.conn_gen = lt.book_conn_gen
     AND be.channel = CASE
            WHEN lt.venue = 'coinbase' THEN 'l2_data'
            WHEN lt.venue = 'okx_us' THEN 'bbo-tbt'
            ELSE '__INVALID__'
         END
     AND be.event_kind = 'book_obs'
    WHERE lt.book_seq IS NOT NULL
    """
    r = conn.execute(ref_join_sql).fetchone()
    missing_ref = int(r[0] or 0)
    non_causal_seq = int(r[1] or 0)
    book_after_ts = int(r[2] or 0)
    gen_mismatch = int(r[3] or 0)
    valid_mismatch = int(r[4] or 0)
    price_mismatch = int(r[5] or 0)
    non_null_checked = int(r[6] or 0)
    resolved_usable_book = int(r[7] or 0)
    resolved_invalid_or_unusable_book = int(r[8] or 0)
    unique_defective_non_null_trades = int(r[9] or 0)

    for lbl, val in (
        ("missing_or_mismatched_book_ref", missing_ref),
        ("non_causal_book_seq", non_causal_seq),
        ("book_ts_after_trade_ts", book_after_ts),
        ("trade_vs_book_conn_gen_mismatch", gen_mismatch),
        ("indep_valid_mismatch", valid_mismatch),
        ("price_reconcile_mismatch", price_mismatch),
    ):
        if val > 0:
            iss008_errors.append(f"{lbl}:{val}")

    # ISS-008 Query 4: Null reference classification (Checkpoint 015 Section 3)
    # Distinguishes legitimate unavailable-book NULLs from:
    # - unexpected_null_with_valid_flag (book_indep_valid == 1)
    # - unexpected_null_with_ref_price (persisted book_norm_bid_px / book_norm_ask_px / book_conn_gen != NULL)
    # - unexpected_null_with_prior_valid_book (immediately preceding book_events row on same venue/channel
    #   using PK backward seek has same conn_gen, event_kind='book_obs', and indep_valid=1 with no
    #   intervening invalidation — zero unindexed correlated subqueries!)
    null_trade_rows = conn.execute(
        """SELECT seq, venue, conn_gen, book_indep_valid, book_conn_gen, book_norm_bid_px, book_norm_ask_px
           FROM live_trades
           WHERE book_seq IS NULL
           ORDER BY seq, trade_index"""
    ).fetchall()
    legit_null_unavailable = 0
    unexpected_null_valid = 0
    unexpected_null_ref_price = 0
    unexpected_null_prior_valid = 0
    unique_unexpected_null_trades = 0
    null_breakdown_counts: dict[tuple[str, int], int] = {}
    prior_book_sql = """
        SELECT seq, conn_gen, event_kind, indep_valid
        FROM book_events
        WHERE seq < ? AND venue = ? AND channel = ?
        ORDER BY seq DESC, event_index DESC
        LIMIT 1
    """
    for t_seq, v, t_gen, biv, b_gen, b_nb, b_na in null_trade_rows:
        null_breakdown_counts[(v, int(biv))] = null_breakdown_counts.get((v, int(biv)), 0) + 1
        is_unexpected = False
        if biv == 1:
            unexpected_null_valid += 1
            is_unexpected = True
        if b_nb is not None or b_na is not None or b_gen is not None:
            unexpected_null_ref_price += 1
            is_unexpected = True
        if v in ("coinbase", "okx_us"):
            exp_ch = "l2_data" if v == "coinbase" else "bbo-tbt"
            prev_b = conn.execute(prior_book_sql, (t_seq, v, exp_ch)).fetchone()
            if prev_b is not None:
                _p_seq, p_gen, p_kind, p_iv = prev_b
                if p_gen == t_gen and p_kind == "book_obs" and p_iv == 1:
                    unexpected_null_prior_valid += 1
                    is_unexpected = True
        else:
            is_unexpected = True
        if is_unexpected:
            unique_unexpected_null_trades += 1
        else:
            legit_null_unavailable += 1

    null_breakdown = [
        {"venue": v, "book_indep_valid": biv, "count": cnt}
        for (v, biv), cnt in sorted(null_breakdown_counts.items())
    ]
    if unexpected_null_valid > 0:
        iss008_errors.append(f"unexpected_null_book_seq_with_valid_book:{unexpected_null_valid}")
    if unexpected_null_ref_price > 0:
        iss008_errors.append(f"unexpected_null_book_seq_with_ref_price:{unexpected_null_ref_price}")
    if unexpected_null_prior_valid > 0:
        iss008_errors.append(f"unexpected_null_book_seq_with_prior_valid_book:{unexpected_null_prior_valid}")

    strict_other_defects = (
        non_causal_seq + book_after_ts + gen_mismatch + valid_mismatch + price_mismatch
        + nonzero_ev_idx + unk_trade_venues + unk_book_venues
        + unexpected_null_valid + unexpected_null_ref_price + unexpected_null_prior_valid
    )
    strict_failure_count = missing_ref + strict_other_defects

    # Bounded offending reference examples (up to 10 by default, or enough to check manifest + 10)
    offending_samples: list[dict] = []
    if missing_ref > 0 or exception_manifest is not None:
        exp_excs = (
            exception_manifest.get("recognized_exceptions", [])
            if isinstance(exception_manifest, dict)
            else []
        )
        sample_limit = max(10, len(exp_excs) + 10) if isinstance(exp_excs, list) else 10
        sample_sql = f"""
        SELECT lt.seq, lt.trade_index, lt.venue, lt.conn_gen, lt.trade_id,
               lt.book_seq, lt.book_conn_gen, lt.book_indep_valid, lt.book_recorder_valid,
               lt.book_primary_age_ms, lt.book_secondary_age_ms,
               lt.book_norm_bid_px, lt.book_norm_ask_px,
               be.conn_gen AS actual_be_gen
        FROM live_trades lt
        LEFT JOIN book_events be
          ON be.seq = lt.book_seq AND be.event_index = 0
        WHERE lt.book_seq IS NOT NULL
          AND NOT EXISTS (
            SELECT 1 FROM book_events be2
            WHERE be2.seq = lt.book_seq AND be2.event_index = 0
              AND be2.venue = lt.venue AND be2.conn_gen = lt.book_conn_gen
              AND be2.event_kind = 'book_obs'
              AND be2.channel = CASE
                    WHEN lt.venue = 'coinbase' THEN 'l2_data'
                    WHEN lt.venue = 'okx_us' THEN 'bbo-tbt'
                    ELSE '__INVALID__'
                  END
          )
        ORDER BY lt.seq, lt.trade_index
        LIMIT {sample_limit}
        """
        for sr in conn.execute(sample_sql).fetchall():
            offending_samples.append({
                "trade_seq": sr[0],
                "trade_index": sr[1],
                "venue": sr[2],
                "trade_conn_gen": sr[3],
                "trade_id": sr[4],
                "referenced_book_seq": sr[5],
                "persisted_book_conn_gen": sr[6],
                "book_indep_valid": sr[7],
                "book_recorder_valid": sr[8],
                "book_primary_age_ms": sr[9],
                "book_secondary_age_ms": sr[10],
                "book_norm_bid_px": sr[11],
                "book_norm_ask_px": sr[12],
                "actual_referenced_book_conn_gen": sr[13],
            })

    # Explicit exception manifest evaluation (Checkpoint 018 & 019 SCR2C-007)
    recognized_exception_count = 0
    unexpected_failure_count = strict_failure_count
    exception_manifest_applied = False
    exception_manifest_errors: list[str] = []
    if exception_manifest is not None:
        exception_manifest_applied = True
        is_prod_baseline = bool(baseline_cfg and baseline_cfg.get("expected_exception_manifest_sha256"))
        if is_prod_baseline:
            if allow_synthetic_exception:
                exception_manifest_errors.append("production_forbids_synthetic_exception_auth")
            exp_m_sha = str(baseline_cfg["expected_exception_manifest_sha256"]).upper()
            act_m_sha = str(exception_manifest_sha256 or "").upper()
            if not act_m_sha or act_m_sha != exp_m_sha:
                exception_manifest_errors.append(
                    f"exception_manifest_sha256_mismatch:expected={exp_m_sha},actual={act_m_sha or 'MISSING'}"
                )
        elif not allow_synthetic_exception:
            exception_manifest_errors.append("unapproved_exception_manifest_without_authorization")

        if not isinstance(exception_manifest, dict) or exception_manifest.get("manifest_version") != "iss008_exception_manifest_v1":
            exception_manifest_errors.append("invalid_exception_manifest_version")
        else:
            bind = exception_manifest.get("dataset_binding")
            if not isinstance(bind, dict):
                exception_manifest_errors.append("missing_dataset_binding")
            else:
                if bind.get("session_id") != meta.get("session_id"):
                    exception_manifest_errors.append(f"binding_session_id_mismatch:{meta.get('session_id')}")
                if bind.get("schema_version") != meta.get("schema_version"):
                    exception_manifest_errors.append(f"binding_schema_version_mismatch:{meta.get('schema_version')}")
                if bind.get("reconstruct_version") != meta.get("reconstruct_version"):
                    exception_manifest_errors.append(f"binding_reconstruct_version_mismatch:{meta.get('reconstruct_version')}")
                if str(bind.get("reconstruct_script_sha256") or "").upper() != str(meta.get("script_sha256") or "").upper():
                    exception_manifest_errors.append(f"binding_script_sha256_mismatch:{meta.get('script_sha256')}")
                if bind.get("expected_book_events") != book_cnt:
                    exception_manifest_errors.append(f"binding_book_events_mismatch:{book_cnt}")
                if bind.get("expected_live_trades") != trade_cnt:
                    exception_manifest_errors.append(f"binding_live_trades_mismatch:{trade_cnt}")
                if bind.get("expected_validity_intervals") != iv_cnt:
                    exception_manifest_errors.append(f"binding_validity_intervals_mismatch:{iv_cnt}")
                if baseline_cfg and baseline_cfg.get("expected_run1_binding"):
                    exp_r1 = baseline_cfg["expected_run1_binding"]
                    for rk, rv in exp_r1.items():
                        got_v = bind.get(rk)
                        if rk.endswith("_sha256"):
                            if str(got_v or "").upper() != str(rv).upper():
                                exception_manifest_errors.append(f"binding_run1_mismatch:{rk}")
                        elif got_v != rv:
                            exception_manifest_errors.append(f"binding_run1_mismatch:{rk}")

            exp_list = exception_manifest.get("recognized_exceptions")
            if not isinstance(exp_list, list) or len(exp_list) != 1:
                exception_manifest_errors.append(
                    f"must_have_exactly_one_authorized_exception:count={len(exp_list) if isinstance(exp_list, list) else 'invalid'}"
                )
            else:
                exp_e = exp_list[0]
                match_fields = (
                    "venue", "trade_seq", "trade_index", "trade_id", "trade_conn_gen",
                    "referenced_book_seq", "persisted_book_conn_gen", "actual_referenced_book_conn_gen",
                    "book_indep_valid", "book_recorder_valid",
                    "book_norm_bid_px", "book_norm_ask_px",
                    "book_primary_age_ms", "book_secondary_age_ms",
                )
                req_meta_fields = ("defect_category", "downstream_handling")
                if not isinstance(exp_e, dict):
                    exception_manifest_errors.append("invalid_exception_entry_type")
                else:
                    # Require explicit presence of EVERY required field, including NULL-valued fields!
                    missing_keys = [k for k in (*match_fields, *req_meta_fields) if k not in exp_e]
                    if missing_keys:
                        exception_manifest_errors.append(f"missing_required_exception_fields:{missing_keys}")
                    if exp_e.get("defect_category") != ALLOWED_EXCEPTION_DEFECT_CATEGORY:
                        exception_manifest_errors.append(f"unexpected_defect_category:{exp_e.get('defect_category')}")
                    if exp_e.get("downstream_handling") != ALLOWED_EXCEPTION_DOWNSTREAM_HANDLING:
                        exception_manifest_errors.append(f"unexpected_downstream_handling:{exp_e.get('downstream_handling')}")

                if not exception_manifest_errors:
                    for srow in offending_samples:
                        if all(srow.get(k) == exp_e[k] for k in match_fields):
                            recognized_exception_count += 1
                            break
                    unexpected_failure_count = strict_failure_count - recognized_exception_count
                    if strict_failure_count != 1:
                        exception_manifest_errors.append(f"strict_failure_count_not_one:{strict_failure_count}")
                    if recognized_exception_count != 1:
                        exception_manifest_errors.append(
                            f"recognized_exception_count_mismatch:expected=1,actual={recognized_exception_count}"
                        )
                    if unexpected_failure_count != 0:
                        exception_manifest_errors.append(f"unexpected_iss008_failures:{unexpected_failure_count}")
                    if strict_other_defects != 0:
                        exception_manifest_errors.append(f"other_strict_iss008_defects:{strict_other_defects}")

        if exception_manifest_errors:
            iss008_errors.extend(exception_manifest_errors)
            iss008_ok_final = False
        else:
            iss008_ok_final = True
    else:
        iss008_ok_final = len(iss008_errors) == 0

    unique_defective_trades = unique_defective_non_null_trades + unique_unexpected_null_trades
    unique_unexpected_defective_trades = max(0, unique_defective_trades - recognized_exception_count)

    baseline_rep = {
        "ok": len(base_errors) == 0,
        "errors": base_errors,
        "metadata": meta,
        "persisted_counts": {"book_events": book_cnt, "live_trades": trade_cnt, "validity_intervals": iv_cnt},
        "completion_marker_verified": comp_marker_info is not None,
        "recon_report_verified": recon_report_verified,
        "source_archives_verified": source_archives_verified,
    }
    iss008_rep = {
        "ok": iss008_ok_final,
        "status": (
            "PASS_WITH_EXPLICIT_EXCEPTION"
            if (exception_manifest_applied and iss008_ok_final)
            else ("PASS" if iss008_ok_final else "FAIL")
        ),
        "errors": iss008_errors,
        "strict_failure_count": strict_failure_count,
        "recognized_exception_count": recognized_exception_count,
        "unexpected_failure_count": unexpected_failure_count,
        "exception_manifest_applied": exception_manifest_applied,
        "exception_manifest_sha256": exception_manifest_sha256.upper() if exception_manifest_sha256 else None,
        "effective_downstream_reference_availability": {
            "total_live_trades": trade_cnt,
            "resolved_references_total": non_null_checked - missing_ref,
            "resolved_usable_book_trades": resolved_usable_book,
            "resolved_invalid_or_unusable_book_trades": resolved_invalid_or_unusable_book,
            "legitimate_unavailable_null_trades": legit_null_unavailable,
            "recognized_defective_exception_trades": recognized_exception_count,
            "effective_unavailable_book_trades": legit_null_unavailable + recognized_exception_count + resolved_invalid_or_unusable_book,
            "strict_defect_condition_count": strict_failure_count,
            "unexpected_defect_condition_count": unexpected_failure_count,
            "unique_defective_trades": unique_defective_trades,
            "unique_unexpected_defective_trades": unique_unexpected_defective_trades,
            "note": "Resolved reference existence does not imply book usability or execution eligibility; only resolved_usable_book_trades had indep_valid=1 and conservative_eligible=1.",
        },
        "non_null_refs_checked": non_null_checked,
        "missing_or_mismatched_book_ref": missing_ref,
        "non_causal_book_seq": non_causal_seq,
        "book_ts_after_trade_ts": book_after_ts,
        "trade_vs_book_conn_gen_mismatch": gen_mismatch,
        "indep_valid_mismatch": valid_mismatch,
        "price_reconcile_mismatch": price_mismatch,
        "nonzero_book_obs_event_index": nonzero_ev_idx,
        "unknown_trade_venues": unk_trade_venues,
        "unknown_book_venues": unk_book_venues,
        "null_refs_total": len(null_trade_rows),
        "null_refs_legitimate_unavailable": legit_null_unavailable,
        "null_refs_unexpected_valid": unexpected_null_valid,
        "null_refs_unexpected_ref_price": unexpected_null_ref_price,
        "null_refs_unexpected_prior_valid_book": unexpected_null_prior_valid,
        "null_breakdown": null_breakdown,
        "offending_reference_samples": offending_samples[:10],
    }
    return baseline_rep, iss008_rep


# --- Live Reconstructed Book State Held in Memory During Single-Pass Screening ---

class VenueBookSnapshot:
    """In-memory latest reconstructed state for one stream (CB l2_data, OKX bbo-tbt, or OKX books5)."""

    def __init__(self, venue: str, channel: str):
        self.venue = venue
        self.channel = channel
        self.conn_gen: int = 0
        self.indep_valid: bool = False
        self.recorder_valid: bool = False
        self.conservative_eligible: bool = False
        self.last_seq: int | None = None
        self.l2_obs_mono_ns: int | None = None
        self.touch_obs_mono_ns: int | None = None
        # Exact Decimal levels:
        # - For Coinbase: [(px_usdc_per_usdt, qty_usdt), ...]
        # - For OKX: original [(px_usdt_per_usdc, qty_usdc), ...]
        self.bbo_bid: tuple[Decimal, Decimal] | None = None
        self.bbo_ask: tuple[Decimal, Decimal] | None = None
        self.depth5_bids: list[tuple[Decimal, Decimal]] = []
        self.depth5_asks: list[tuple[Decimal, Decimal]] = []
        # Runtime normalization & depth integrity counters (evidence for norm_depth_ok)
        self.norm_price_errors: int = 0
        self.depth_order_errors: int = 0

    def apply_row(self, row: tuple) -> bool:
        """Apply one book_events row. Returns True if prices/quantities or validity changed."""
        (
            seq, _ev_idx, _t_mono, _t_utc, _exch_ts, _venue, _ch, conn_gen,
            event_kind, change_kind, indep_v, rec_v, cons_v,
            ob_px, ob_qty, oa_px, oa_qty, nb_px, _nb_qty, na_px, _na_qty,
            l2_obs, touch_obs, depth5_json,
        ) = row

        prev_valid_tuple = (self.indep_valid, self.recorder_valid, self.conservative_eligible, self.conn_gen)
        self.conn_gen = conn_gen
        self.indep_valid = bool(indep_v)
        self.recorder_valid = bool(rec_v)
        self.conservative_eligible = bool(cons_v)
        self.last_seq = seq
        self.l2_obs_mono_ns = l2_obs
        self.touch_obs_mono_ns = touch_obs

        if event_kind != "book_obs" or not self.indep_valid:
            if not self.indep_valid:
                self.bbo_bid = None
                self.bbo_ask = None
                self.depth5_bids = []
                self.depth5_asks = []
            return True

        # Fast path: unchanged_valid_obs or distant_level_change -> prices/top-5 unchanged!
        if change_kind in ("unchanged_valid_obs", "distant_level_change") and self.bbo_bid is not None:
            return prev_valid_tuple != (self.indep_valid, self.recorder_valid, self.conservative_eligible, self.conn_gen)

        if ob_px is not None and ob_qty is not None and oa_px is not None and oa_qty is not None:
            bp, bq, ap, aq = Decimal(ob_px), Decimal(ob_qty), Decimal(oa_px), Decimal(oa_qty)
            self.bbo_bid = (bp, bq)
            self.bbo_ask = (ap, aq)
            if not (bp.is_finite() and ap.is_finite() and bq.is_finite() and aq.is_finite() and bp > 0 and ap > 0 and bq > 0 and aq > 0 and bp < ap):
                self.norm_price_errors += 1
            elif nb_px is not None and na_px is not None:
                nb_d, na_d = Decimal(nb_px), Decimal(na_px)
                if not (nb_d.is_finite() and na_d.is_finite() and nb_d > 0 and na_d > 0 and nb_d < na_d):
                    self.norm_price_errors += 1
                elif self.venue == "coinbase":
                    if nb_d != bp or na_d != ap:
                        self.norm_price_errors += 1
                elif self.venue == "okx_us":
                    exp_nb = DEC_CTX.divide(Decimal("1"), ap)
                    exp_na = DEC_CTX.divide(Decimal("1"), bp)
                    if abs(exp_nb - nb_d) > Decimal("1e-18") or abs(exp_na - na_d) > Decimal("1e-18"):
                        self.norm_price_errors += 1
        else:
            self.bbo_bid = None
            self.bbo_ask = None
            self.norm_price_errors += 1

        if depth5_json is not None:
            d = json.loads(depth5_json)
            if self.venue == "coinbase":
                self.depth5_bids = [(Decimal(p), Decimal(q)) for p, q in d.get("bids", [])]
                self.depth5_asks = [(Decimal(p), Decimal(q)) for p, q in d.get("asks", [])]
            else:
                self.depth5_bids = [(Decimal(p), Decimal(q)) for p, q in d.get("orig_bids_usdc_usdt", [])]
                self.depth5_asks = [(Decimal(p), Decimal(q)) for p, q in d.get("orig_asks_usdc_usdt", [])]
            # Verify strict level ordering, positive finite values, and uncrossed top-of-depth5
            prev_p: Decimal | None = None
            for p, q in self.depth5_bids:
                if not (p.is_finite() and q.is_finite() and p > 0 and q > 0) or (prev_p is not None and p >= prev_p):
                    self.depth_order_errors += 1
                    break
                prev_p = p
            prev_p = None
            for p, q in self.depth5_asks:
                if not (p.is_finite() and q.is_finite() and p > 0 and q > 0) or (prev_p is not None and p <= prev_p):
                    self.depth_order_errors += 1
                    break
                prev_p = p
            if self.depth5_bids and self.depth5_asks and self.depth5_bids[0][0] >= self.depth5_asks[0][0]:
                self.depth_order_errors += 1
        return True


def evaluate_base_economics(
    direction: str,
    book_mode: str,
    size_usdt: Decimal,
    cb: VenueBookSnapshot,
    okx_bbo: VenueBookSnapshot,
    okx_b5: VenueBookSnapshot,
    override_cb_maker_px: Decimal | None = None,
) -> dict | None:
    """Compute shared gross cash-flow economics (usdc_paid, usdc_received, maker_px, cb_same_side_qty).

    Returns None if insufficient observable liquidity (NEVER extrapolates beyond recorded depth!).
    For hypothetical maker directions (Section 5):
    - Does NOT cap maker size by Coinbase displayed same-side qty (competing queue liquidity).
    - Requires sufficient observed OKX hedge liquidity.
    - Reports Coinbase displayed same-side qty as context only.
    """
    okx = okx_bbo if book_mode == "bbo" else okx_b5
    if not (cb.indep_valid and okx.indep_valid and cb.bbo_bid and cb.bbo_ask and okx.bbo_bid and okx.bbo_ask):
        return None

    cb_bids = [cb.bbo_bid] if book_mode == "bbo" else cb.depth5_bids
    cb_asks = [cb.bbo_ask] if book_mode == "bbo" else cb.depth5_asks
    okx_bids = [okx.bbo_bid] if book_mode == "bbo" else okx.depth5_bids
    okx_asks = [okx.bbo_ask] if book_mode == "bbo" else okx.depth5_asks

    if direction == "taker_buy_cb_sell_okx":
        usdc_paid, cb_avail = walk_coinbase_usdt_levels(cb_asks, size_usdt, is_bid_side=False)
        usdc_recv, okx_avail = walk_okx_usdc_usdt_levels_for_usdt(okx_asks, size_usdt, is_bid_side=False)
        if usdc_paid is None or usdc_recv is None:
            return None
        return {"usdc_paid": usdc_paid, "usdc_received": usdc_recv, "avail_usdt": min(cb_avail, okx_avail), "cb_context_qty": cb.bbo_ask[1], "maker_px": None}

    if direction == "taker_buy_okx_sell_cb":
        usdc_paid, okx_avail = walk_okx_usdc_usdt_levels_for_usdt(okx_bids, size_usdt, is_bid_side=True)
        usdc_recv, cb_avail = walk_coinbase_usdt_levels(cb_bids, size_usdt, is_bid_side=True)
        if usdc_paid is None or usdc_recv is None:
            return None
        return {"usdc_paid": usdc_paid, "usdc_received": usdc_recv, "avail_usdt": min(cb_avail, okx_avail), "cb_context_qty": cb.bbo_bid[1], "maker_px": None}

    if direction == "hyp_make_cb_bid_sell_okx":
        # Hypothetical passive bid at CB touch (or fixed original resting price during delayed eval)
        maker_px = override_cb_maker_px if override_cb_maker_px is not None else cb.bbo_bid[0]
        usdc_paid = size_usdt * maker_px
        usdc_recv, okx_avail = walk_okx_usdc_usdt_levels_for_usdt(okx_asks, size_usdt, is_bid_side=False)
        if usdc_recv is None:
            return None
        return {"usdc_paid": usdc_paid, "usdc_received": usdc_recv, "avail_usdt": okx_avail, "cb_context_qty": cb.bbo_bid[1], "maker_px": maker_px}

    if direction == "hyp_make_cb_ask_buy_okx":
        # Hypothetical passive ask at CB touch (or fixed original resting price during delayed eval)
        maker_px = override_cb_maker_px if override_cb_maker_px is not None else cb.bbo_ask[0]
        usdc_recv = size_usdt * maker_px
        usdc_paid, okx_avail = walk_okx_usdc_usdt_levels_for_usdt(okx_bids, size_usdt, is_bid_side=True)
        if usdc_paid is None:
            return None
        return {"usdc_paid": usdc_paid, "usdc_received": usdc_recv, "avail_usdt": okx_avail, "cb_context_qty": cb.bbo_ask[1], "maker_px": maker_px}

    raise ValueError(f"Unknown direction: {direction}")


class ScenarioAccumulator:
    """Tracks mutually exclusive 7-way elapsed time partition, episodes, and spread/duration distributions."""

    __slots__ = (
        "structural_invalid_ns",
        "recorder_invalid_ns",
        "unknown_ns",
        "freshness_excluded_ns",
        "insufficient_liq_ns",
        "non_positive_ns",
        "positive_ns",
        "positive_spread_tw_bps_ns",
        "episodes",
        "term_reasons",
        "peak_net_bps",
        "peak_net_usdc",
        "dur_hist",
    )

    def __init__(self):
        self.structural_invalid_ns = 0
        self.recorder_invalid_ns = 0
        self.unknown_ns = 0
        self.freshness_excluded_ns = 0
        self.insufficient_liq_ns = 0
        self.non_positive_ns = 0
        self.positive_ns = 0
        self.positive_spread_tw_bps_ns = 0.0
        self.episodes = 0
        self.term_reasons: dict[str, int] = {}
        self.peak_net_bps: float | None = None
        self.peak_net_usdc: float | None = None
        self.dur_hist = WeightedHistogram(DUR_EDGES_MS)

    def total_ns(self) -> int:
        return (
            self.structural_invalid_ns
            + self.recorder_invalid_ns
            + self.unknown_ns
            + self.freshness_excluded_ns
            + self.insufficient_liq_ns
            + self.non_positive_ns
            + self.positive_ns
        )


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


def _verify_persisted_outputs(
    out_dir: str,
    expected_sens_rows: int,
    expected_delay_rows: int,
    expected_daily_rows: int,
) -> list[str]:
    """Post-write verification of persisted Stage 2C artifacts (evidence for output_integrity)."""
    errs: list[str] = []
    csv_specs = (
        ("sensitivity_grid.csv", expected_sens_rows),
        ("execution_delay_sensitivity.csv", expected_delay_rows),
        ("daily_opportunities.csv", expected_daily_rows),
    )
    for fname, exp_n in csv_specs:
        p = os.path.join(out_dir, fname)
        if not os.path.exists(p):
            errs.append(f"missing_output:{fname}")
            continue
        if exp_n > 0 and os.path.getsize(p) == 0:
            errs.append(f"empty_output:{fname}")
            continue
        try:
            with open(p, "rt", encoding="utf-8", newline="") as f:
                if exp_n == 0:
                    actual_n = 0
                else:
                    reader = csv.DictReader(f)
                    if not reader.fieldnames or any(not fn for fn in reader.fieldnames):
                        errs.append(f"invalid_csv_header:{fname}")
                        continue
                    actual_n = sum(1 for _ in reader)
            if actual_n != exp_n:
                errs.append(f"csv_row_count_mismatch:{fname}:expected={exp_n},actual={actual_n}")
        except Exception as exc:
            errs.append(f"csv_read_error:{fname}:{exc}")

    rep_ep_path = os.path.join(out_dir, "representative_episodes.json")
    if not os.path.exists(rep_ep_path) or os.path.getsize(rep_ep_path) == 0:
        errs.append("missing_or_empty_output:representative_episodes.json")
    else:
        try:
            with open(rep_ep_path, "rt", encoding="utf-8") as f:
                obj = json.load(f)
            if not isinstance(obj, dict) or not isinstance(obj.get("episodes_by_direction"), dict):
                errs.append("invalid_json_structure:representative_episodes.json")
        except Exception as exc:
            errs.append(f"json_read_error:representative_episodes.json:{exc}")

    stray_tmps = [n for n in os.listdir(out_dir) if n.endswith(".tmp")]
    if stray_tmps:
        errs.append(f"stray_tmp_files:{stray_tmps}")
    return errs


def run_screening(
    db_path: str,
    out_dir: str,
    baseline_cfg: dict | None = None,
    exception_manifest: dict | None = None,
    exception_manifest_sha256: str | None = None,
    allow_synthetic_exception: bool = False,
    continue_on_startup_fail: bool = False,
    directions: tuple[str, ...] = DIRECTIONS,
    book_modes: tuple[str, ...] = BOOK_MODES,
    sizes_usdt: tuple[Decimal, ...] = SIZES_USDT,
    fee_names: tuple[str, ...] = FEE_NAMES,
    cb_age_modes: tuple[str, ...] = CB_AGE_MODES,
    freshness_labels: tuple[str, ...] = FRESHNESS_LABELS,
    delay_grid_ms: tuple[int, ...] = DELAY_GRID_MS,
    delay_freshness_labels: tuple[str, ...] = PRIMARY_DELAY_FRESHNESS_LABELS,
    progress_every: int = 250_000,
    quiet: bool = False,
) -> dict:
    """Run single-pass causal Stage 2C opportunity screening into a fresh/empty out_dir."""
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

    in_progress_marker = os.path.join(out_dir, "SCREEN_IN_PROGRESS.json")
    complete_marker = os.path.join(out_dir, "SCREEN_COMPLETE.json")
    start_utc = datetime.datetime.now(datetime.timezone.utc)
    t0_wall = time.monotonic()

    with open(in_progress_marker, "wt", encoding="utf-8") as f:
        json.dump({
            "screen_version": SCREEN_VERSION,
            "db_path": os.path.abspath(db_path),
            "started_utc": start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "status": "in_progress",
        }, f, indent=2)

    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        t_iss0 = time.monotonic()
        baseline_rep, iss008_rep = verify_iss008_and_baseline(
            conn,
            db_path,
            baseline_cfg,
            exception_manifest=exception_manifest,
            exception_manifest_sha256=exception_manifest_sha256,
            allow_synthetic_exception=allow_synthetic_exception,
        )
        iss008_runtime_s = round(time.monotonic() - t_iss0, 3)

        # SCR2C-005: Fail-fast mandatory startup integrity gate (aborts before screening loop by default)
        if (not baseline_rep["ok"] or not iss008_rep["ok"]) and not continue_on_startup_fail:
            runtime_s = round(time.monotonic() - t0_wall, 3)
            peak_rss, peak_rss_err = _peak_rss_mb()
            end_utc = datetime.datetime.now(datetime.timezone.utc)
            abort_report = {
                "screen_version": SCREEN_VERSION,
                "script_sha256": _file_sha256(__file__),
                "db_path": os.path.abspath(db_path),
                "execution": {
                    "started_utc": start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "completed_utc": end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "runtime_s": runtime_s,
                    "iss008_runtime_s": iss008_runtime_s,
                    "events_processed": 0,
                    "aborted_at_startup": True,
                    "peak_rss_mb": peak_rss,
                    "peak_rss_error": peak_rss_err,
                },
                "verdicts": {
                    "iss008_reference_integrity": iss008_rep["status"],
                    "input_metadata_and_baseline_integrity": "PASS" if baseline_rep["ok"] else "FAIL",
                    "causal_screening_integrity": "NOT_RUN",
                    "normalization_and_depth_integrity": "NOT_RUN",
                    "fee_arithmetic_integrity": "NOT_RUN",
                    "episode_and_time_accounting_integrity": "NOT_RUN",
                    "execution_delay_integrity": "NOT_RUN",
                    "output_integrity": "PASS",
                    "overall_stage2c_readiness": "FAIL",
                    "note": "Aborted before screening loop due to mandatory startup integrity failure (SCR2C-005).",
                },
                "baseline_verification": baseline_rep,
                "iss008_verification": iss008_rep,
            }
            _write_json(os.path.join(out_dir, "screen_report.json"), abort_report)
            tmp_complete = complete_marker + ".tmp"
            with open(tmp_complete, "wt", encoding="utf-8") as f:
                json.dump({
                    "status": "aborted_at_startup",
                    "screen_version": SCREEN_VERSION,
                    "db_path": os.path.abspath(db_path),
                    "completed_utc": end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "overall_stage2c_readiness": "FAIL",
                    "outputs": ["SCREEN_COMPLETE.json", "screen_report.json"],
                }, f, indent=2)
            os.replace(tmp_complete, complete_marker)
            if os.path.exists(in_progress_marker):
                os.remove(in_progress_marker)
            return abort_report

        # Map requested freshness labels to ns thresholds
        lbl_to_ns = dict(zip(FRESHNESS_LABELS, FRESHNESS_GRID_NS))
        active_fresh_ns = [lbl_to_ns[lbl] for lbl in freshness_labels]
        delay_fresh_set = set(delay_freshness_labels)

        # Initialize scenario accumulators keyed by (dir, mode, size_str, fee, cb_age, fresh_lbl)
        size_strs = [str(s) for s in sizes_usdt]
        sc_acc: dict[tuple, ScenarioAccumulator] = {}
        for d in directions:
            for bm in book_modes:
                for sz_s in size_strs:
                    for fn in fee_names:
                        for cba in cb_age_modes:
                            for fl in freshness_labels:
                                sc_acc[(d, bm, sz_s, fn, cba, fl)] = ScenarioAccumulator()

        # Exact algebraic factorization counters (100% lossless vs brute-force 3,456-scenario loop):
        # Shared time-partition buckets independent of (dir, size, fee)
        shared_struct_invalid_ns: dict[str, int] = {bm: 0 for bm in book_modes}
        shared_rec_invalid_ns: dict[str, int] = {bm: 0 for bm in book_modes}
        shared_unknown_ns: dict[tuple[str, str], int] = {
            (bm, cba): 0 for bm in book_modes for cba in cb_age_modes
        }
        shared_fresh_excl_ns: dict[tuple[str, str, str], int] = {
            (bm, cba, fl): 0 for bm in book_modes for cba in cb_age_modes for fl in freshness_labels
        }
        shared_eligible_fresh_ns: dict[tuple[str, str, str], int] = {
            (bm, cba, fl): 0 for bm in book_modes for cba in cb_age_modes for fl in freshness_labels
        }
        # Illiquidity depends only on (dir, bm, size_str, cba, fl), not fee_scenario
        illiq_ns: dict[tuple[str, str, str, str, str], int] = {
            (d, bm, sz_s, cba, fl): 0
            for d in directions for bm in book_modes for sz_s in size_strs
            for cba in cb_age_modes for fl in freshness_labels
        }

        # Spread distributions (time-weighted & event-weighted) for reported baseline (bbo, 1000, provisional_base)
        spread_tw_hists: dict[tuple, WeightedHistogram] = {}
        spread_ev_hists: dict[tuple, WeightedHistogram] = {}
        if "bbo" in book_modes and "1000" in size_strs and "provisional_base" in fee_names:
            for d in directions:
                spread_tw_hists[(d, "bbo", "1000", "provisional_base")] = WeightedHistogram(SPREAD_EDGES_BPS)
                spread_ev_hists[(d, "bbo", "1000", "provisional_base")] = WeightedHistogram(SPREAD_EDGES_BPS)

        # Active open episodes: key -> dict, plus per-mode index for O(|active|) updates
        active_eps: dict[tuple, dict] = {}
        active_eps_by_mode: dict[str, set[tuple]] = {bm: set() for bm in book_modes}
        ep_id_counter = 0
        rep_episodes: dict[str, list[dict]] = {d: [] for d in directions}
        daily_pos_ns: dict[str, dict[str, int]] = {}
        daily_window_ns: dict[str, int] = {}

        # Execution-delay evaluation tracking (Section 8)
        # Heap items: (eval_mono_ns, tie_id, payload_dict)
        pending_heap: list[tuple[int, int, dict]] = []
        pending_tie = 0
        pending_delay_overflow = 0
        # Active episode id -> list of pending payload dicts (for taker & repriced_cb_touch_px)
        ep_to_pending: dict[int, list[dict]] = {}
        # Independent fixed-original-maker-price pending items per book_mode (Checkpoint 015 Section 5)
        active_fixed_maker_pending: dict[str, list[dict]] = {bm: [] for bm in book_modes}
        delay_stats: dict[tuple, dict] = {}
        fee_econ_errors = 0
        walk_qty_errors = 0

        def _get_delay_bucket(key: tuple) -> dict:
            if key not in delay_stats:
                delay_stats[key] = {
                    "evaluated": 0,
                    "continuously_surviving": 0,
                    "reopened_positive_at_eval": 0,
                    "no_longer_positive": 0,
                    "insufficient_liquidity": 0,
                    "invalid_or_stale": 0,
                    "beyond_recording_window": 0,
                    "sum_initial_bps": 0.0,
                    "sum_initial_bps_conditional": 0.0,
                    "sum_delayed_bps": 0.0,
                    "sum_decay_bps": 0.0,
                    "delayed_bps_count": 0,
                }
            return delay_stats[key]

        cb = VenueBookSnapshot("coinbase", "l2_data")
        okx_bbo = VenueBookSnapshot("okx_us", "bbo-tbt")
        okx_b5 = VenueBookSnapshot("okx_us", "books5")

        # Shared economics cache + sparse active lists per book_mode:
        # base_econ[(d, bm, sz_s)] -> dict or None
        # fee_econ[(d, bm, sz_s, fn)] -> (net_bps_float, net_usdc_float, gross_bps_float, gross_usdc_float) or None
        base_econ: dict[tuple, dict | None] = {}
        fee_econ: dict[tuple, tuple[float, float, float, float] | None] = {}
        illiquid_base_keys: dict[str, list[tuple[str, str]]] = {
            bm: [(d, sz_s) for d in directions for sz_s in size_strs] for bm in book_modes
        }
        positive_fee_keys: dict[str, list[tuple[str, str, str, float, float, Decimal | None]]] = {
            bm: [] for bm in book_modes
        }

        def _recompute_mode(bm: str) -> None:
            nonlocal fee_econ_errors, walk_qty_errors
            illiq_list: list[tuple[str, str]] = []
            pos_list: list[tuple[str, str, str, float, float, Decimal | None]] = []
            for d in directions:
                for sz, sz_s in zip(sizes_usdt, size_strs):
                    be = evaluate_base_economics(d, bm, sz, cb, okx_bbo, okx_b5)
                    base_econ[(d, bm, sz_s)] = be
                    if be is None:
                        illiq_list.append((d, sz_s))
                        for fn in fee_names:
                            fee_econ[(d, bm, sz_s, fn)] = None
                    else:
                        if be["avail_usdt"] < sz or be["usdc_paid"] <= 0 or be["usdc_received"] <= 0:
                            walk_qty_errors += 1
                        maker_px = be["maker_px"]
                        for fn in fee_names:
                            bf, sf = fee_rates_for_direction(d, fn)
                            ec = compute_exact_fee_economics(be["usdc_paid"], be["usdc_received"], bf, sf)
                            if (
                                ec["buy_fee_usdc"] < 0
                                or ec["sell_fee_usdc"] < 0
                                or ec["net_usdc"] != ec["gross_usdc"] - ec["buy_fee_usdc"] - ec["sell_fee_usdc"]
                                or (fn == "zero_fee_gross" and (ec["buy_fee_usdc"] != 0 or ec["sell_fee_usdc"] != 0 or ec["net_usdc"] != ec["gross_usdc"]))
                            ):
                                fee_econ_errors += 1
                            net_bps_f = float(ec["net_bps"])
                            net_usdc_f = float(ec["net_usdc"])
                            fee_econ[(d, bm, sz_s, fn)] = (
                                net_bps_f,
                                net_usdc_f,
                                float(ec["gross_bps"]),
                                float(ec["gross_usdc"]),
                            )
                            if net_bps_f > 0.0:
                                pos_list.append((d, sz_s, fn, net_bps_f, net_usdc_f, maker_px))
            illiquid_base_keys[bm] = illiq_list
            positive_fee_keys[bm] = pos_list

        def _check_fixed_maker_continuity(bm: str, t_mono_ns: int, okx_changed: bool) -> None:
            """Update continuous_ok for fixed_orig_maker_px items based on fixed-price economics (Section 5)."""
            plist = active_fixed_maker_pending[bm]
            if not plist:
                return
            okx = okx_bbo if bm == "bbo" else okx_b5
            cons_ok = cb.conservative_eligible and okx.conservative_eligible
            kept: list[dict] = []
            for item in plist:
                if item["done"]:
                    continue
                if item["continuous_ok"]:
                    if not cons_ok or cb.conn_gen != item["cb_gen"] or okx.conn_gen != item["okx_gen"]:
                        item["continuous_ok"] = False
                    else:
                        cb_obs = cb.l2_obs_mono_ns if item["cb_age_mode"] == "any" else cb.touch_obs_mono_ns
                        okx_obs = okx.l2_obs_mono_ns
                        h_ns = item["fresh_ns"]
                        if cb_obs is None or okx_obs is None or (h_ns is not None and (t_mono_ns - min(cb_obs, okx_obs)) > h_ns):
                            item["continuous_ok"] = False
                        elif okx_changed:
                            be = evaluate_base_economics(
                                item["direction"], bm, item["size_usdt"], cb, okx_bbo, okx_b5,
                                override_cb_maker_px=item["orig_maker_px"],
                            )
                            if be is None:
                                item["continuous_ok"] = False
                            else:
                                bf, sf = fee_rates_for_direction(item["direction"], item["fee_scenario"])
                                ec = compute_exact_fee_economics(be["usdc_paid"], be["usdc_received"], bf, sf)
                                if ec["net_bps"] <= 0:
                                    item["continuous_ok"] = False
                if item["continuous_ok"]:
                    kept.append(item)
            active_fixed_maker_pending[bm] = kept

        def _close_episode(skey: tuple, end_mono_ns: int, end_seq: int, reason: str) -> None:
            ep = active_eps.pop(skey, None)
            if ep is None:
                return
            active_eps_by_mode[skey[1]].discard(skey)
            dur_ns = max(0, end_mono_ns - ep["start_mono_ns"])
            acc = sc_acc[skey]
            acc.episodes += 1
            acc.term_reasons[reason] = acc.term_reasons.get(reason, 0) + 1
            acc.dur_hist.add(dur_ns / 1e6, 1)

            # Mark any pending delayed evaluations linked to this episode as no longer continuously surviving
            plist = ep_to_pending.pop(ep["ep_id"], None)
            if plist:
                for pitem in plist:
                    pitem["continuous_ok"] = False

            # Keep bounded representative episodes (provisional_base, bbo, 1000 USDT, inf freshness, any cb age)
            d, bm, sz_s, fn, cba, fl = skey
            if bm == "bbo" and sz_s == "1000" and fn == "provisional_base" and cba == "any" and fl == "inf":
                rlist = rep_episodes[d]
                entry = {
                    "direction": d, "book_mode": bm, "size_usdt": sz_s, "fee_scenario": fn,
                    "start_seq": ep["start_seq"], "end_seq": end_seq,
                    "start_utc": _utc_iso(ep["start_utc_ns"]), "duration_ms": round(dur_ns / 1e6, 3),
                    "peak_net_bps": round(ep["peak_net_bps"], 4), "peak_net_usdc": round(ep["peak_net_usdc"], 6),
                    "termination_reason": reason,
                }
                if len(rlist) < MAX_REP_EPISODES_PER_DIR:
                    rlist.append(entry)
                else:
                    min_i = min(range(len(rlist)), key=lambda idx: rlist[idx]["peak_net_bps"])
                    if entry["peak_net_bps"] > rlist[min_i]["peak_net_bps"]:
                        rlist[min_i] = entry

        def _evaluate_delayed_item(item: dict, eval_mono_ns: int, beyond_window: bool = False) -> None:
            item["done"] = True
            d = item["direction"]
            bm = item["book_mode"]
            sz = item["size_usdt"]
            sz_s = item["size_str"]
            fn = item["fee_scenario"]
            cba = item["cb_age_mode"]
            fl = item["fresh_label"]
            h_ns = item["fresh_ns"]
            delay_ms = item["delay_ms"]
            price_variant = item["price_variant"]

            bkey = (d, bm, sz_s, fn, cba, fl, delay_ms, price_variant)
            bkt = _get_delay_bucket(bkey)
            bkt["evaluated"] += 1
            bkt["sum_initial_bps"] += item["initial_net_bps"]

            if beyond_window:
                bkt["beyond_recording_window"] += 1
                return

            okx = okx_bbo if bm == "bbo" else okx_b5
            cb_obs = cb.l2_obs_mono_ns if cba == "any" else cb.touch_obs_mono_ns
            okx_obs = okx.l2_obs_mono_ns

            # Check validity, conn_gen continuity, and freshness at exact eval_mono_ns
            if not (cb.conservative_eligible and okx.conservative_eligible and cb_obs is not None and okx_obs is not None):
                bkt["invalid_or_stale"] += 1
                return
            if h_ns is not None and (eval_mono_ns - min(cb_obs, okx_obs)) > h_ns:
                bkt["invalid_or_stale"] += 1
                return

            override_px = item["orig_maker_px"] if price_variant == "fixed_orig_maker_px" else None
            if override_px is None:
                fe = fee_econ.get((d, bm, sz_s, fn))
                if fe is None:
                    bkt["insufficient_liquidity"] += 1
                    return
                del_bps = fe[0]
            else:
                be = evaluate_base_economics(d, bm, sz, cb, okx_bbo, okx_b5, override_cb_maker_px=override_px)
                if be is None:
                    bkt["insufficient_liquidity"] += 1
                    return
                bf, sf = fee_rates_for_direction(d, fn)
                ec = compute_exact_fee_economics(be["usdc_paid"], be["usdc_received"], bf, sf)
                del_bps = float(ec["net_bps"])
            bkt["sum_initial_bps_conditional"] += item["initial_net_bps"]
            bkt["sum_delayed_bps"] += del_bps
            bkt["sum_decay_bps"] += (del_bps - item["initial_net_bps"])
            bkt["delayed_bps_count"] += 1

            same_gens = (cb.conn_gen == item["cb_gen"] and okx.conn_gen == item["okx_gen"])
            if del_bps > 0:
                if item["continuous_ok"] and same_gens:
                    bkt["continuously_surviving"] += 1
                else:
                    bkt["reopened_positive_at_eval"] += 1
            else:
                bkt["no_longer_positive"] += 1

        def _schedule_delays(skey: tuple, ep: dict, trig_mono_ns: int, init_bps: float, maker_px: Decimal | None) -> None:
            nonlocal pending_tie, pending_delay_overflow
            d, bm, sz_s, fn, cba, fl = skey
            if fl not in delay_fresh_set:
                return
            sz = Decimal(sz_s)
            h_ns = lbl_to_ns[fl]
            okx = okx_bbo if bm == "bbo" else okx_b5
            variants = ("fixed_orig_maker_px", "repriced_cb_touch_px") if d.startswith("hyp_make_") else ("taker",)

            for pv in variants:
                for d_ms, d_ns in zip(delay_grid_ms, [x * 1_000_000 for x in delay_grid_ms]):
                    item = {
                        "direction": d, "book_mode": bm, "size_usdt": sz, "size_str": sz_s,
                        "fee_scenario": fn, "cb_age_mode": cba, "fresh_label": fl, "fresh_ns": h_ns,
                        "delay_ms": d_ms, "price_variant": pv,
                        "initial_net_bps": init_bps, "orig_maker_px": maker_px,
                        "cb_gen": cb.conn_gen, "okx_gen": okx.conn_gen,
                        "continuous_ok": True, "done": False,
                    }
                    if d_ms == 0:
                        # Zero-delay evaluated immediately AFTER causal application of triggering event!
                        _evaluate_delayed_item(item, trig_mono_ns, beyond_window=False)
                    else:
                        if len(pending_heap) >= MAX_PENDING_DELAY_EVALS:
                            pending_delay_overflow += 1
                            continue
                        eval_t = trig_mono_ns + d_ns
                        pending_tie += 1
                        heapq.heappush(pending_heap, (eval_t, pending_tie, item))
                        if pv == "fixed_orig_maker_px":
                            active_fixed_maker_pending[bm].append(item)
                        else:
                            ep_to_pending.setdefault(ep["ep_id"], []).append(item)

        def _advance_time(t0_ns: int, t1_ns: int, utc_day: str, seq_at_t1: int) -> None:
            """Advance mutually exclusive 7-way time partition and causal freshness expirations over [t0_ns, t1_ns].

            Uses exact algebraic factorization: shared per-(bm, cba, fl) counters plus sparse
            updates only for currently illiquid base keys and positive-spread fee keys.
            Mathematically identical (to the nanosecond) to updating all 3,456 accumulators.
            """
            if t1_ns <= t0_ns:
                return
            dt = t1_ns - t0_ns
            daily_window_ns[utc_day] = daily_window_ns.get(utc_day, 0) + dt

            for bm in book_modes:
                okx = okx_bbo if bm == "bbo" else okx_b5
                if not (cb.indep_valid and okx.indep_valid):
                    shared_struct_invalid_ns[bm] += dt
                    continue
                if not (cb.recorder_valid and okx.recorder_valid):
                    shared_rec_invalid_ns[bm] += dt
                    continue

                illiq_keys = illiquid_base_keys[bm]
                pos_keys = positive_fee_keys[bm]

                for cba in cb_age_modes:
                    cb_obs = cb.l2_obs_mono_ns if cba == "any" else cb.touch_obs_mono_ns
                    okx_obs = okx.l2_obs_mono_ns
                    if cb_obs is None or okx_obs is None:
                        shared_unknown_ns[(bm, cba)] += dt
                        continue

                    min_obs = cb_obs if cb_obs < okx_obs else okx_obs
                    fresh_dts: list[tuple[str, int, int, int | None]] = []
                    exp_map: dict[str, tuple[int, int, int | None]] = {}
                    for fl, h_ns in zip(freshness_labels, active_fresh_ns):
                        if h_ns is None:
                            fdt, sdt, exp_ns = dt, 0, None
                        else:
                            exp_ns = min_obs + h_ns
                            if exp_ns <= t0_ns:
                                fdt, sdt = 0, dt
                            elif exp_ns >= t1_ns:
                                fdt, sdt = dt, 0
                            else:
                                fdt = exp_ns - t0_ns
                                sdt = dt - fdt
                        shared_fresh_excl_ns[(bm, cba, fl)] += sdt
                        shared_eligible_fresh_ns[(bm, cba, fl)] += fdt
                        fresh_dts.append((fl, fdt, sdt, exp_ns))
                        if sdt > 0 and exp_ns is not None:
                            exp_map[fl] = (fdt, sdt, exp_ns)

                    if bm == "bbo" and cba == "any" and spread_tw_hists:
                        for d in directions:
                            fe = fee_econ.get((d, "bbo", "1000", "provisional_base"))
                            if fe is not None:
                                spread_tw_hists[(d, "bbo", "1000", "provisional_base")].add(fe[0], dt)

                    if illiq_keys:
                        for fl, fdt, _sdt, _exp in fresh_dts:
                            if fdt > 0:
                                for d, sz_s in illiq_keys:
                                    illiq_ns[(d, bm, sz_s, cba, fl)] += fdt

                    if pos_keys:
                        for fl, fdt, sdt, exp_ns in fresh_dts:
                            if fdt > 0:
                                for d, sz_s, fn, net_bps, _net_usdc, _mpx in pos_keys:
                                    skey = (d, bm, sz_s, fn, cba, fl)
                                    acc = sc_acc[skey]
                                    acc.positive_ns += fdt
                                    acc.positive_spread_tw_bps_ns += net_bps * fdt
                                    if bm == "bbo" and sz_s == "1000" and fn == "provisional_base" and cba == "any" and fl == "inf":
                                        dmap = daily_pos_ns.setdefault(utc_day, {})
                                        dmap[d] = dmap.get(d, 0) + fdt
                                    if sdt > 0 and exp_ns is not None and skey in active_eps:
                                        _close_episode(skey, exp_ns, seq_at_t1, "freshness_expired")

                    # Also close any active episode whose freshness expired right at or before t0_ns (fdt == 0, sdt > 0)
                    if exp_map and active_eps_by_mode[bm]:
                        for skey in list(active_eps_by_mode[bm]):
                            if skey[4] == cba and skey[5] in exp_map:
                                fdt_e, _sdt_e, exp_ns_e = exp_map[skey[5]]
                                if fdt_e == 0 and exp_ns_e is not None:
                                    _close_episode(skey, max(t0_ns, exp_ns_e), seq_at_t1, "freshness_expired")
                    # Break continuity for any fixed_orig_maker_px pending item whose freshness expired in [t0_ns, t1_ns]
                    if exp_map and active_fixed_maker_pending[bm]:
                        for fitem in active_fixed_maker_pending[bm]:
                            if fitem["continuous_ok"] and fitem["cb_age_mode"] == cba and fitem["fresh_label"] in exp_map:
                                fitem["continuous_ok"] = False

        # Stream book_events in strict causal order
        cur = conn.execute(
            """SELECT seq, event_index, t_mono_ns, t_utc_ns, exch_ts_ns, venue, channel, conn_gen,
                      event_kind, change_kind, indep_valid, recorder_valid, conservative_eligible,
                      orig_bid_px, orig_bid_qty, orig_ask_px, orig_ask_qty,
                      norm_bid_px, norm_bid_qty_usdt, norm_ask_px, norm_ask_qty_usdt,
                      l2_obs_mono_ns, touch_obs_mono_ns, depth5_json
               FROM book_events
               ORDER BY seq, event_index"""
        )

        prev_mono_ns: int | None = None
        prev_utc_ns: int | None = None
        first_mono_ns: int | None = None
        last_mono_ns: int | None = None
        last_seq: int = 0
        events_processed = 0
        causal_violations = 0

        # Use validity_intervals bounds for exact window start/end if present
        iv_bounds = conn.execute("SELECT MIN(start_mono_ns), MAX(end_mono_ns) FROM validity_intervals").fetchone()

        while True:
            rows = cur.fetchmany(10_000)
            if not rows:
                break
            for row in rows:
                seq = row[0]
                t_mono_ns = row[2]
                t_utc_ns = row[3]
                venue = row[5]
                channel = row[6]
                events_processed += 1
                last_seq = seq

                if progress_every and not quiet and (events_processed % progress_every == 0):
                    dt_w = max(1e-6, time.monotonic() - t0_wall)
                    print(
                        f"[{dt_w:6.1f}s] book_events={events_processed:,} ({events_processed/dt_w:,.0f}/s) "
                        f"| active_eps={len(active_eps)} | pending_delays={len(pending_heap)}",
                        file=sys.stderr,
                        flush=True,
                    )

                if first_mono_ns is None:
                    first_mono_ns = t_mono_ns
                if prev_mono_ns is not None and t_mono_ns < prev_mono_ns:
                    causal_violations += 1

                # Boundary convention (Section 8): process all pending delayed evals with eval_mono_ns <= t_mono_ns
                # BEFORE mutating book state with the event at t_mono_ns!
                while pending_heap and pending_heap[0][0] <= t_mono_ns:
                    eval_t, _tie, pitem = heapq.heappop(pending_heap)
                    if prev_mono_ns is not None and eval_t > prev_mono_ns:
                        seg_day = _utc_day_str(prev_utc_ns if prev_utc_ns is not None else t_utc_ns)
                        _advance_time(prev_mono_ns, eval_t, seg_day, seq)
                        prev_mono_ns = eval_t
                    _evaluate_delayed_item(pitem, eval_t, beyond_window=False)

                # Advance time up to t_mono_ns BEFORE mutating book state
                if prev_mono_ns is not None and t_mono_ns > prev_mono_ns:
                    seg_day = _utc_day_str(prev_utc_ns if prev_utc_ns is not None else t_utc_ns)
                    _advance_time(prev_mono_ns, t_mono_ns, seg_day, seq)

                prev_mono_ns = t_mono_ns
                prev_utc_ns = t_utc_ns
                last_mono_ns = t_mono_ns

                # Apply event to the single affected stream
                changed_modes: tuple[str, ...] = ()
                if venue == "coinbase" and channel == "l2_data":
                    if cb.apply_row(row):
                        changed_modes = book_modes
                elif venue == "okx_us" and channel == "bbo-tbt":
                    if okx_bbo.apply_row(row) and "bbo" in book_modes:
                        changed_modes = ("bbo",)
                elif venue == "okx_us" and channel == "books5":
                    if okx_b5.apply_row(row) and "depth5" in book_modes:
                        changed_modes = ("depth5",)

                for bm in changed_modes:
                    _recompute_mode(bm)
                    if bm == "bbo" and spread_ev_hists:
                        for d in directions:
                            fe = fee_econ.get((d, "bbo", "1000", "provisional_base"))
                            if fe is not None:
                                spread_ev_hists[(d, "bbo", "1000", "provisional_base")].add(fe[0], 1)

                # Update independent continuity for any pending fixed_orig_maker_px delay items
                modes_to_check = book_modes if venue == "coinbase" else (("bbo",) if channel == "bbo-tbt" else ("depth5",))
                for bm in modes_to_check:
                    if bm in book_modes and active_fixed_maker_pending[bm]:
                        _check_fixed_maker_continuity(bm, t_mono_ns, okx_changed=(venue == "okx_us" and bm in changed_modes))

                # Update open/closed episodes for affected modes (sparse: O(|positive_fee_keys| + |active_eps|))
                for bm in modes_to_check:
                    if bm not in book_modes:
                        continue
                    okx = okx_bbo if bm == "bbo" else okx_b5
                    cons_ok = cb.conservative_eligible and okx.conservative_eligible
                    if not cons_ok:
                        if active_eps_by_mode[bm]:
                            for skey in list(active_eps_by_mode[bm]):
                                _close_episode(skey, t_mono_ns, seq, "structural_invalidated")
                        continue

                    pos_keys = positive_fee_keys[bm]
                    pos_now: set[tuple] = set()
                    fresh_ok_by_cba: dict[str, dict[str, bool]] = {}
                    for cba in cb_age_modes:
                        cb_obs = cb.l2_obs_mono_ns if cba == "any" else cb.touch_obs_mono_ns
                        okx_obs = okx.l2_obs_mono_ns
                        min_obs = (cb_obs if cb_obs < okx_obs else okx_obs) if (cb_obs is not None and okx_obs is not None) else None
                        fmap = {
                            fl: (min_obs is not None) and (h_ns is None or (t_mono_ns - min_obs) <= h_ns)
                            for fl, h_ns in zip(freshness_labels, active_fresh_ns)
                        }
                        fresh_ok_by_cba[cba] = fmap
                        if not pos_keys or min_obs is None:
                            continue
                        for d, sz_s, fn, net_bps, net_usdc, maker_px in pos_keys:
                            for fl in freshness_labels:
                                if fmap[fl]:
                                    skey = (d, bm, sz_s, fn, cba, fl)
                                    pos_now.add(skey)
                                    acc = sc_acc[skey]
                                    if acc.peak_net_bps is None or net_bps > acc.peak_net_bps:
                                        acc.peak_net_bps = net_bps
                                    if acc.peak_net_usdc is None or net_usdc > acc.peak_net_usdc:
                                        acc.peak_net_usdc = net_usdc
                                    if skey not in active_eps:
                                        ep_id_counter += 1
                                        ep = {
                                            "ep_id": ep_id_counter,
                                            "start_mono_ns": t_mono_ns,
                                            "start_utc_ns": t_utc_ns,
                                            "start_seq": seq,
                                            "peak_net_bps": net_bps,
                                            "peak_net_usdc": net_usdc,
                                        }
                                        active_eps[skey] = ep
                                        active_eps_by_mode[bm].add(skey)
                                        _schedule_delays(skey, ep, t_mono_ns, net_bps, maker_px)
                                    else:
                                        ep = active_eps[skey]
                                        if net_bps > ep["peak_net_bps"]:
                                            ep["peak_net_bps"] = net_bps
                                        if net_usdc > ep["peak_net_usdc"]:
                                            ep["peak_net_usdc"] = net_usdc

                    if active_eps_by_mode[bm]:
                        for skey in list(active_eps_by_mode[bm]):
                            if skey not in pos_now:
                                d_e, bm_e, sz_e, fn_e, cba_e, fl_e = skey
                                if not fresh_ok_by_cba[cba_e][fl_e]:
                                    reason = "freshness_expired"
                                elif fee_econ.get((d_e, bm_e, sz_e, fn_e)) is None:
                                    reason = "insufficient_liquidity"
                                else:
                                    reason = "spread_closed"
                                _close_episode(skey, t_mono_ns, seq, reason)

        # Advance final segment up to exact Stage 2B window end (if validity_intervals ended after last book_event)
        win_end_ns = last_mono_ns
        if iv_bounds and iv_bounds[1] is not None and (win_end_ns is None or iv_bounds[1] > win_end_ns):
            win_end_ns = iv_bounds[1]
        if prev_mono_ns is not None and win_end_ns is not None and win_end_ns > prev_mono_ns:
            # Flush any pending delays falling <= win_end_ns before closing window!
            while pending_heap and pending_heap[0][0] <= win_end_ns:
                eval_t, _tie, pitem = heapq.heappop(pending_heap)
                if eval_t > prev_mono_ns:
                    seg_day = _utc_day_str(prev_utc_ns) if prev_utc_ns is not None else "unknown"
                    _advance_time(prev_mono_ns, eval_t, seg_day, last_seq)
                    prev_mono_ns = eval_t
                _evaluate_delayed_item(pitem, eval_t, beyond_window=False)
            if win_end_ns > prev_mono_ns:
                seg_day = _utc_day_str(prev_utc_ns) if prev_utc_ns is not None else "unknown"
                _advance_time(prev_mono_ns, win_end_ns, seg_day, last_seq)

        # Close all remaining open episodes at window_end
        if win_end_ns is not None:
            for skey in list(active_eps.keys()):
                _close_episode(skey, win_end_ns, last_seq, "window_end")

        # Mark remaining pending delayed evaluations as beyond_recording_window!
        while pending_heap:
            eval_t, _tie, pitem = heapq.heappop(pending_heap)
            _evaluate_delayed_item(pitem, eval_t, beyond_window=True)

        total_window_ns = (win_end_ns - first_mono_ns) if (first_mono_ns is not None and win_end_ns is not None and win_end_ns >= first_mono_ns) else 0

        # Materialize exact 7-way time partition for all scenarios from factorized counters
        partition_mismatches = 0
        for (d, bm, sz_s, fn, cba, fl), acc in sc_acc.items():
            acc.structural_invalid_ns = shared_struct_invalid_ns[bm]
            acc.recorder_invalid_ns = shared_rec_invalid_ns[bm]
            acc.unknown_ns = shared_unknown_ns[(bm, cba)]
            acc.freshness_excluded_ns = shared_fresh_excl_ns[(bm, cba, fl)]
            acc.insufficient_liq_ns = illiq_ns[(d, bm, sz_s, cba, fl)]
            acc.non_positive_ns = shared_eligible_fresh_ns[(bm, cba, fl)] - acc.insufficient_liq_ns - acc.positive_ns
            if acc.non_positive_ns < 0 or acc.total_ns() != total_window_ns:
                partition_mismatches += 1

        # Build output CSV rows
        sens_rows: list[dict] = []
        for (d, bm, sz_s, fn, cba, fl), acc in sorted(sc_acc.items()):
            tot = acc.total_ns()
            elig_ns = acc.insufficient_liq_ns + acc.non_positive_ns + acc.positive_ns
            def pct(ns: int, denom: int) -> float:
                return round(100.0 * ns / denom, 4) if denom > 0 else 0.0
            ds = acc.dur_hist.summary()
            sens_rows.append({
                "direction": d, "book_mode": bm, "size_usdt": sz_s, "fee_scenario": fn,
                "cb_age_mode": cba, "freshness_h": fl,
                "positive_s": round(acc.positive_ns / 1e9, 4),
                "positive_pct_total": pct(acc.positive_ns, tot),
                "positive_pct_conditional_eligible": pct(acc.positive_ns, elig_ns),
                "episodes": acc.episodes,
                "dur_p50_le_ms": ds["p50_le"], "dur_p95_le_ms": ds["p95_le"], "dur_max_ms": ds["max"],
                "peak_net_bps": round(acc.peak_net_bps, 4) if acc.peak_net_bps is not None else None,
                "peak_net_usdc": round(acc.peak_net_usdc, 6) if acc.peak_net_usdc is not None else None,
                "tw_mean_pos_bps": round(acc.positive_spread_tw_bps_ns / acc.positive_ns, 4) if acc.positive_ns > 0 else None,
                "structural_invalid_pct": pct(acc.structural_invalid_ns, tot),
                "recorder_invalid_pct": pct(acc.recorder_invalid_ns, tot),
                "freshness_excluded_pct": pct(acc.freshness_excluded_ns, tot),
                "insufficient_liq_pct": pct(acc.insufficient_liq_ns, tot),
                "non_positive_pct": pct(acc.non_positive_ns, tot),
                "unknown_pct": pct(acc.unknown_ns, tot),
            })

        delay_rows: list[dict] = []
        for (d, bm, sz_s, fn, cba, fl, d_ms, pv), bkt in sorted(delay_stats.items()):
            ev_n = bkt["evaluated"]
            def dpct(c: int) -> float:
                return round(100.0 * c / ev_n, 4) if ev_n > 0 else 0.0
            dcnt = bkt["delayed_bps_count"]
            delay_rows.append({
                "direction": d, "book_mode": bm, "size_usdt": sz_s, "fee_scenario": fn,
                "cb_age_mode": cba, "freshness_h": fl, "delay_ms": d_ms, "price_variant": pv,
                "episodes_evaluated": ev_n,
                "delayed_bps_count": dcnt,
                "continuously_surviving_pct": dpct(bkt["continuously_surviving"]),
                "reopened_positive_pct": dpct(bkt["reopened_positive_at_eval"]),
                "no_longer_positive_pct": dpct(bkt["no_longer_positive"]),
                "insufficient_liq_pct": dpct(bkt["insufficient_liquidity"]),
                "invalid_or_stale_pct": dpct(bkt["invalid_or_stale"]),
                "beyond_window_pct": dpct(bkt["beyond_recording_window"]),
                "mean_initial_bps": round(bkt["sum_initial_bps"] / ev_n, 4) if ev_n else None,
                "mean_initial_bps_conditional": round(bkt["sum_initial_bps_conditional"] / dcnt, 4) if dcnt else None,
                "mean_delayed_bps": round(bkt["sum_delayed_bps"] / dcnt, 4) if dcnt else None,
                "mean_decay_bps": round(bkt["sum_decay_bps"] / dcnt, 4) if dcnt else None,
            })

        daily_rows: list[dict] = []
        for day in sorted(daily_window_ns.keys()):
            w_ns = daily_window_ns[day]
            dmap = daily_pos_ns.get(day, {})
            row_d = {"utc_day": day, "window_s": round(w_ns / 1e9, 4)}
            for d in directions:
                pns = dmap.get(d, 0)
                row_d[f"{d}_pos_s"] = round(pns / 1e9, 4)
                row_d[f"{d}_pos_pct"] = round(100.0 * pns / w_ns, 4) if w_ns > 0 else 0.0
            daily_rows.append(row_d)

        # Evidence-based normalization, depth & liquidity monotonicity checks (Checkpoint 015 Section 2)
        norm_price_errors = cb.norm_price_errors + okx_bbo.norm_price_errors + okx_b5.norm_price_errors
        depth_order_errors = cb.depth_order_errors + okx_bbo.depth_order_errors + okx_b5.depth_order_errors
        liq_monotonicity_errors = 0
        sorted_sz_pairs = sorted(zip(sizes_usdt, size_strs), key=lambda x: x[0])
        if len(sorted_sz_pairs) > 1:
            for d in directions:
                for bm in book_modes:
                    for cba in cb_age_modes:
                        for fl in freshness_labels:
                            prev_illiq = -1
                            for _sz, sz_s in sorted_sz_pairs:
                                cur_illiq = illiq_ns[(d, bm, sz_s, cba, fl)]
                                if cur_illiq < prev_illiq:
                                    liq_monotonicity_errors += 1
                                prev_illiq = cur_illiq

        # Evidence-based fee-tier monotonicity checks (Checkpoint 015 Section 2)
        fee_monotonicity_errors = 0
        fee_chain = [fn for fn in ("zero_fee_gross", "provisional_base", "conservative_okx_1bp") if fn in fee_names]
        if len(fee_chain) > 1:
            for d in directions:
                for bm in book_modes:
                    for sz_s in size_strs:
                        for cba in cb_age_modes:
                            for fl in freshness_labels:
                                for i_fc in range(len(fee_chain) - 1):
                                    lo_acc = sc_acc[(d, bm, sz_s, fee_chain[i_fc], cba, fl)]
                                    hi_acc = sc_acc[(d, bm, sz_s, fee_chain[i_fc + 1], cba, fl)]
                                    if hi_acc.positive_ns > lo_acc.positive_ns:
                                        fee_monotonicity_errors += 1
                                    if (
                                        hi_acc.peak_net_bps is not None
                                        and lo_acc.peak_net_bps is not None
                                        and hi_acc.peak_net_bps > lo_acc.peak_net_bps + 1e-9
                                    ):
                                        fee_monotonicity_errors += 1

        # Write data artifacts first so output_integrity is evaluated AFTER persistence (Section 2)
        _write_csv(os.path.join(out_dir, "sensitivity_grid.csv"), sens_rows)
        _write_csv(os.path.join(out_dir, "execution_delay_sensitivity.csv"), delay_rows)
        _write_csv(os.path.join(out_dir, "daily_opportunities.csv"), daily_rows)
        _write_json(os.path.join(out_dir, "representative_episodes.json"), {
            "note": "Bounded top representative episodes (bbo, 1000 USDT, provisional_base, inf freshness, any CB age); hypothetical maker spreads are conditional on a hypothetical fill.",
            "episodes_by_direction": rep_episodes,
        })
        output_errors = _verify_persisted_outputs(out_dir, len(sens_rows), len(delay_rows), len(daily_rows))

        # Separate evidence-based acceptance verdicts (Section 2)
        iss008_ok = bool(iss008_rep["ok"])
        base_ok = bool(baseline_rep["ok"])
        causal_ok = causal_violations == 0
        norm_depth_ok = (
            norm_price_errors == 0
            and depth_order_errors == 0
            and walk_qty_errors == 0
            and liq_monotonicity_errors == 0
        )
        fee_ok = (fee_econ_errors == 0 and fee_monotonicity_errors == 0)
        ep_time_ok = partition_mismatches == 0 and len(active_eps) == 0
        delay_ok = pending_delay_overflow == 0 and len(pending_heap) == 0
        output_ok = len(output_errors) == 0
        overall = (
            "PASS_WITH_DOCUMENTED_LIMITATIONS"
            if (iss008_ok and base_ok and causal_ok and norm_depth_ok and fee_ok and ep_time_ok and delay_ok and output_ok)
            else "FAIL"
        )

        runtime_s = round(time.monotonic() - t0_wall, 3)
        peak_rss, peak_rss_err = _peak_rss_mb()
        end_utc = datetime.datetime.now(datetime.timezone.utc)

        report = {
            "screen_version": SCREEN_VERSION,
            "script_sha256": _file_sha256(__file__),
            "db_path": os.path.abspath(db_path),
            "execution": {
                "started_utc": start_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "completed_utc": end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "runtime_s": runtime_s,
                "iss008_runtime_s": iss008_runtime_s,
                "events_processed": events_processed,
                "peak_rss_mb": peak_rss,
                "peak_rss_error": peak_rss_err,
            },
            "verdicts": {
                "iss008_reference_integrity": iss008_rep["status"],
                "input_metadata_and_baseline_integrity": "PASS" if base_ok else "FAIL",
                "causal_screening_integrity": "PASS" if causal_ok else "FAIL",
                "normalization_and_depth_integrity": "PASS" if norm_depth_ok else "FAIL",
                "fee_arithmetic_integrity": "PASS" if fee_ok else "FAIL",
                "episode_and_time_accounting_integrity": "PASS" if ep_time_ok else "FAIL",
                "execution_delay_integrity": "PASS" if delay_ok else "FAIL",
                "output_integrity": "PASS" if output_ok else "FAIL",
                "overall_stage2c_readiness": overall,
                "note": "Stage 2C reports observable opportunity economics on an observational 7-day sample; it does NOT establish achievable fills or executable profitability.",
            },
            "gate_evidence": {
                "norm_price_errors": norm_price_errors,
                "depth_order_errors": depth_order_errors,
                "walk_qty_errors": walk_qty_errors,
                "liq_monotonicity_errors": liq_monotonicity_errors,
                "fee_econ_errors": fee_econ_errors,
                "fee_monotonicity_errors": fee_monotonicity_errors,
                "output_errors": output_errors,
            },
            "baseline_verification": baseline_rep,
            "iss008_verification": iss008_rep,
            "screening_summary": {
                "total_window_s": round(total_window_ns / 1e9, 4),
                "scenario_count": len(sc_acc),
                "partition_mismatches": partition_mismatches,
                "pending_delay_overflow": pending_delay_overflow,
                "histogram_edges_bps": list(SPREAD_EDGES_BPS),
                "duration_edges_ms": list(DUR_EDGES_MS),
                "fee_currency_assumption": "Provisional quote-currency (USDC) per-leg fee model; actual exchange fee settlement currency & API fee tiers remain unverified (ISS-001).",
                "delay_boundary_convention": "0ms delay evaluated immediately after triggering (seq, event_index); positive delays evaluated at eval_mono_ns <= next_event.t_mono_ns strictly before applying next_event. fixed_orig_maker_px continuous survival tracks fixed-price economics independently of CB touch repricing.",
            },
            "spread_distributions_1000_bbo_provisional": {
                d: {
                    "time_weighted_bps": spread_tw_hists[(d, "bbo", "1000", "provisional_base")].summary()
                    if (d, "bbo", "1000", "provisional_base") in spread_tw_hists else None,
                    "event_weighted_bps": spread_ev_hists[(d, "bbo", "1000", "provisional_base")].summary()
                    if (d, "bbo", "1000", "provisional_base") in spread_ev_hists else None,
                }
                for d in directions
            },
        }

        report_path = os.path.join(out_dir, "screen_report.json")
        _write_json(report_path, report)
        # Verify finalized screen_report.json itself parses cleanly before completion marker
        try:
            with open(report_path, "rt", encoding="utf-8") as rf:
                parsed_rep = json.load(rf)
            if parsed_rep.get("verdicts", {}).get("overall_stage2c_readiness") != overall:
                raise ValueError("screen_report.json verdict mismatch after write")
        except Exception as exc:
            report["gate_evidence"]["output_errors"].append(f"screen_report_verify_error:{exc}")
            report["verdicts"]["output_integrity"] = "FAIL"
            report["verdicts"]["overall_stage2c_readiness"] = "FAIL"
            overall = "FAIL"
            _write_json(report_path, report)

        completed_outputs = sorted(
            {
                name
                for name in os.listdir(out_dir)
                if name != "SCREEN_IN_PROGRESS.json" and not name.endswith(".tmp")
            }
            | {"SCREEN_COMPLETE.json"}
        )
        tmp_complete = complete_marker + ".tmp"
        with open(tmp_complete, "wt", encoding="utf-8") as f:
            json.dump({
                "status": "completed",
                "screen_version": SCREEN_VERSION,
                "db_path": os.path.abspath(db_path),
                "completed_utc": end_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "overall_stage2c_readiness": overall,
                "outputs": completed_outputs,
            }, f, indent=2)
        os.replace(tmp_complete, complete_marker)
        if os.path.exists(in_progress_marker):
            os.remove(in_progress_marker)
        return report
    finally:
        conn.close()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Stage 2C causal cross-exchange opportunity screener.")
    ap.add_argument("--db", required=True, help="Path to Stage 2B reconstructed_market.sqlite (opened read-only)")
    ap.add_argument("--preset", choices=["primary-7d"], help="Verify against accepted primary-7d Stage 2B baseline")
    ap.add_argument("--iss008-exception-manifest", help="Optional explicit ISS-008 exception manifest JSON path")
    ap.add_argument("--continue-on-startup-fail", action="store_true", help="Diagnostic only: continue loop after startup failure (verdict remains FAIL)")
    ap.add_argument("--out-dir", required=True, help="Fresh output directory (must be empty or non-existent)")
    ap.add_argument("--progress-every", type=int, default=250_000, help="Progress log interval (book_events)")
    ap.add_argument("--quiet", action="store_true", help="Suppress stderr progress lines")
    args = ap.parse_args(argv)

    baseline_cfg = dict(PRIMARY_7D_STAGE2B_BASELINE) if args.preset == "primary-7d" else None
    exc_manifest = None
    exc_manifest_sha = None
    if args.iss008_exception_manifest:
        exc_manifest_sha = _file_sha256(args.iss008_exception_manifest)
        with open(args.iss008_exception_manifest, "rt", encoding="utf-8") as f:
            exc_manifest = json.load(f)
    try:
        rep = run_screening(
            db_path=args.db,
            out_dir=args.out_dir,
            baseline_cfg=baseline_cfg,
            exception_manifest=exc_manifest,
            exception_manifest_sha256=exc_manifest_sha,
            allow_synthetic_exception=False,
            continue_on_startup_fail=args.continue_on_startup_fail,
            progress_every=args.progress_every,
            quiet=args.quiet,
        )
    except FileExistsError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    print(json.dumps(rep["verdicts"], indent=2))
    return 0 if rep["verdicts"]["overall_stage2c_readiness"] != "FAIL" else 1


if __name__ == "__main__":
    raise SystemExit(main())
