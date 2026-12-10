# Persistent Engineering Issue Register (`stat-arb`)

**Last Updated:** December 9, 2026  
**Scope:** Cross-exchange Coinbase Advanced (`USDT-USDC`) – OKX US (`USDC-USDT`) research track and frozen Level 1 baseline.  
**Policy:** Track confirmed bugs, accepted limitations, unresolved questions, and deferred verifications persistently across stages. Do not drop known limitations merely because a recording or stage completes.

---

## 1. Tracked Issues & Deferred Verifications

### ISS-001 — Unverified API Fee Eligibility (Coinbase Advanced & OKX US)
- **Category:** Deferred verification
- **Evidence:** Owner verified live UI fees on Nov 29, 2026 (Coinbase `USDT-USDC`: `0.00%` maker / `0.001%` taker, matching published pair-specific table; OKX US `USDC-USDT`: `0.00%` maker / `0.00%` taker). Authenticated API endpoints (`GET /api/v3/brokerage/transaction_summary`, `GET /api/v5/account/trade-fee`) have not been queried (`docs/okx_level1_research.md`).
- **Severity:** High
- **Research Impact:** Directly determines net executable P&L in Stage 2C–2F. Earlier screening may use explicitly labeled fee assumptions and sensitivity analysis, but API fee eligibility must be verified before definitive economic conclusions or live execution authorization.
- **Status:** Open (Deferred)
- **Deferral Rationale:** Private API requests are not authorized during Stage 1 or Stage 2A.
- **Revisit Trigger:** Before Stage 2F economic feasibility sign-off or any paper/live execution authorization.
- **Verification Required Before Closure:** Authenticated read-only fee-tier query on both US accounts confirming API maker/taker rates match UI rates.

### ISS-002 — Unverified Cross-Exchange Transfer & Rebalancing Mechanics
- **Category:** Deferred verification
- **Evidence:** Owner confirmed Coinbase USDC free withdrawals (Arbitrum, Base, Polygon), OKX US low-cost USDC/USDT withdrawals, and asymmetric Coinbase USDT network support (Arbitrum receive-only; Polygon, Tempo, Ethereum send/receive). Coinbase USDT send fees, OKX US receiving networks, Coinbase USDC receiving networks, exact `USDT0` contract compatibility, minimums, and true end-to-end settlement times remain unverified.
- **Severity:** High
- **Research Impact:** Governs Stage 2E rebalancing drag, minimum economic batch size, and in-transit capital lockup.
- **Status:** Open (Deferred)
- **Deferral Rationale:** Synchronized market-data opportunity screening (Stages 2A–2D) is prioritized before transfer testing.
- **Revisit Trigger:** Stage 2E (only if Stages 2C–2D show economically meaningful gross edge).
- **Verification Required Before Closure:** Verified two-way network/contract/fee matrix for both exchanges plus owner-approved small live test transfer.

### ISS-003 — Local Receive Timestamps vs. Exchange-Side Simultaneity
- **Category:** Accepted limitation
- **Evidence:** `ws_record.py` captures `t_utc_ns` and `t_mono_ns` upon complete WebSocket text message assembly before `json.loads()` (`docs/ws_recording.md`). Network transit jitter, TLS framing, and exchange clock skew remain.
- **Severity:** Medium
- **Research Impact:** Constrains sub-50ms crossed-market duration and exact simultaneous-execution claims in Stages 2B–2C.
- **Status:** Accepted (Stage 1 / Stage 2A)
- **Deferral Rationale:** Fundamental physical limitation of remote public WebSocket recording.
- **Revisit Trigger:** Stage 2B–2C synchronization and latency-sensitivity analysis.
- **Verification Required Before Closure:** Sensitivity analysis across explicit latency/clock-offset tolerances (`0–500ms`) in Stage 2C.

### ISS-004 — Single OKX `parse_error` (`channel: null`) During Seven-Day Collection
- **Category:** Resolved Stage 2A investigation (benign server control notice; subsequent disconnect documented)
- **Evidence:** `stage2a_run2/anomaly_register.json` captured the exact raw frame at `seq 186017` (`part002.jsonl.gz:157508`, `2026-12-01T09:31:17.931172Z`, `okx_us` gen `2`, `channel: null`): `{"event":"notice","msg":"The connection will soon be closed for a service upgrade. Please reconnect.","code":"64008","connId":"f50a1034"}`. `ws_record.py` logged `parse_error` (`seq 186018`) because the frame lacked `"data"` and did not immediately invalidate state. `63.48s` later (`09:32:21.410598Z`, `seq 186338`), the peer closed TCP (`reason: "eof"`) and the recorder reconnected cleanly on `conn_gen = 3` (`outage_s = 2.7058s`, `recovery_s = 0.3113s`).
- **Severity:** Low (resolved)
- **Research Impact:** The `parse_error` itself was an OKX v5 service-upgrade advance control notice (`code 64008`), not corrupted market data. This does **not** establish zero upstream market-data loss; the subsequent `2.7058s` disconnect and `0.3113s` recovery outage remain documented in `outages_and_recoveries.csv`.
- **Status:** Resolved (Stage 2A Closure; deferred recorder hardening tracked under `REC-002`)
- **Verification Completed:** Exact raw payload inspected via `stage2a_run2/anomaly_register.json` (`preceding_ws_in`) and independently reviewed in Checkpoint 007.

### ISS-005 — Opposite Exchange Trade-Side Conventions & Reciprocal Pair Orientation
- **Category:** Accepted limitation / Design invariant (high risk if misapplied)
- **Evidence:** Empirically verified against live BBO on Nov 30, 2026 (`docs/ws_recording.md`): Coinbase `market_trades` reports **maker** side (`"SELL"` = ask lifted by buyer; `"BUY"` = bid hit by seller), whereas OKX US `trades` reports **taker/aggressor** side (`"buy"` = ask lifted; `"sell"` = bid hit). Additionally, OKX `USDC-USDT` is reciprocal to Coinbase `USDT-USDC`, flipping economic trade direction when normalized.
- **Severity:** High (if misapplied in downstream analyzers)
- **Research Impact:** Misinterpreting either convention would invert queue-turnover, trade-through, and adverse-selection metrics in Stages 2B–2D.
- **Status:** Documented (Raw preserved unmodified)
- **Deferral Rationale:** Raw exchange payloads are intentionally preserved verbatim at record time.
- **Revisit Trigger:** Stage 2B–2D analyzer and simulator implementation.
- **Verification Required Before Closure:** Unit tests in Stage 2B/2D explicitly verifying normalized aggressor direction on both venues against known BBO fixtures.

### ISS-006 — Frozen Level 1 Candle Engine Limitations (`cb_backtest.py`)
- **Category:** Accepted limitation (frozen baseline)
- **Evidence:** `cb_backtest.py` slices bars to `[since, until)` before computing `rolling_zscore` (in-window warm-up) and groups daily returns by `America/New_York` calendar dates (`docs/okx_level1_research.md`).
- **Severity:** Low (legacy candle screening only)
- **Research Impact:** Does not affect Stage 2 WebSocket research pipeline; affects only legacy Level 1 candle backtests.
- **Status:** Accepted (Frozen)
- **Deferral Rationale:** Level 1 engine is frozen at `ef0ebae` as a reproducible baseline.
- **Revisit Trigger:** Only if Level 1 candle engine is unfrozen for future candle-based research.
- **Verification Required Before Closure:** Regression tests verifying pre-window warm-up and UTC calendar-day grouping if ever unfrozen.

### ISS-007 — Coinbase `limit_only` Marketable Limit TIF Compatibility
- **Category:** Deferred verification
- **Evidence:** Public product metadata confirms `USDT-USDC` has `limit_only = True` (market orders rejected). Coinbase Advanced docs list `limit_limit_fok`, `sor_limit_ioc`, and `limit_limit_gtc`, but product-level acceptance on `USDT-USDC` is unverified live.
- **Severity:** Medium
- **Research Impact:** Governs taker-leg execution feasibility if taker–taker or OKX-maker/CB-taker strategies are evaluated in Stage 2D/2F.
- **Status:** Open (Deferred)
- **Deferral Rationale:** No live orders or private API calls authorized during Stage 1–2A.
- **Revisit Trigger:** Stage 2D/2F if Coinbase taker execution is pursued.
- **Verification Required Before Closure:** Confirmed TIF acceptance via official product rules or owner-approved test order.

---

## 2. Retained Recorder & Data-Model Limitations (Accepted for Stage 1/2A)

| ID | Limitation | Category | Impact & Stage Where Addressed |
|---|---|---|---|
| **LIM-001** | **Bounded recorder trade-ID cache (`10,000` IDs/venue):** `ws_record.py`'s in-memory `OrderedDict` persists across reconnects for lightweight diagnostics only; it does not provide exact 7-day deduplication. | Accepted limitation | Addressed in Stage 2A via disk-backed SQLite exact deduplication (`ws_audit.py`). |
| **LIM-002** | **OKX snapshot sequence jumps do not establish upstream completeness:** `bbo-tbt` and `books5` are change-only/throttled snapshots without `prevSeqId`; positive `seqId` jumps are normal and cannot distinguish quiet non-top-5 activity from a silent upstream drop. | Accepted limitation | Documented in Stage 2A; cross-checked against `trades` and `ping`/`pong` health. |
| **LIM-003** | **Limited visible order-book depth on OKX (`books5` = top 5 levels):** Sufficient for small-to-medium stablecoin sizes (`$100–$5,000`), but constrains deep-book queue modeling beyond level 5. | Accepted limitation | Constrained explicitly in Stage 2B–2D depth sweeps. |
| **LIM-004** | **Coinbase `market_trades` 250ms batching:** Coinbase batches trade executions over 250ms windows, limiting sub-250ms arrival timing resolution for individual fills (though each trade retains its exchange `time`). | Accepted limitation | Accounted for in Stage 2B/2D trade-through and queue modeling. |
| **LIM-005** | **Abrupt process termination or power loss:** While `ws_record.py` flushes every line, an OS crash or power loss could leave an incomplete trailing JSON line or an uncompressed `.jsonl` file. | Accepted limitation | Checked explicitly by Stage 2A physical/JSONL integrity audit (`malformed_lines`, `gzip_crc_ok`). |
| **LIM-006** | **Pre-compression vs. post-compression summary timing:** The in-stream `recorder_stop` event necessarily precedes final `writer.close()` and `--compress-on-exit`, so its `compressed_files` list omits the final part compressed during shutdown; `summary_*.json` captures post-compression state. | Accepted limitation | Explicitly reconciled in Stage 2A (`ws_audit.py` `_build_reconciliation`). |
| **LIM-007** | **Local receive timestamps vs. exchange-side simultaneity:** Same as `ISS-003`; local timestamps also differ slightly between pre-parse `ws_in` capture and write-time lifecycle capture. | Accepted limitation | Every monotonic timestamp regression is flagged verbatim with record context in Stage 2A (`mono_regressions`); no uncalibrated tolerance is applied. |

---

## 3. Confirmed Stage 2A Audit Implementation Issues (Checkpoint 003 Independent Review)

### AUD-001 — Unsupported 50 ms Monotonic Timestamp Inversion Tolerance
- **Category:** Confirmed audit implementation defect (Checkpoint 003 Correction A)
- **Original Evidence:** `ws_audit.py` v1.0.0 exempted monotonic regressions with `abs(d_mono) <= 50 ms` between lifecycle events and `ws_in` as `legit_emission_inversions` instead of flagging them as `mono_regressions`, despite the single-threaded frozen recorder (`ws_record.py`) providing no verified basis for a generic 50 ms tolerance.
- **Research Impact:** Could silently suppress genuine sub-50 ms monotonic clock anomalies or event-ordering bugs in Stage 2A.
- **Correction:** Removed the 50 ms tolerance and `legit_emission_inversions` bucket (`ws_audit.py` lines 1203–1213). Every `d_mono < 0` is now recorded as `mono_regression` with `prev_mono_ns`, `t_mono_ns`, `delta_ns`, and `prev_type`, and fails `record_and_sequence_integrity`.
- **Regression-Test Evidence:** `test_09_mono_regression_under_50ms_is_flagged_and_fails` in `tests/test_ws_audit.py` verifies a `-2 ms` regression increments `mono_regressions == 1` and fails both `record_and_sequence_integrity` and `overall_stage2a_readiness`.
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-002 — Unprotected Interrupted Audit Output Directory & Destructive SQLite Cleanup
- **Category:** Confirmed audit implementation defect (Checkpoint 003 Correction B)
- **Original Evidence:** `ws_audit.py` v1.0.0 only checked for `AUDIT_COMPLETE.json` / `integrity_report.json` before starting, and `ExactTradeDeduplicator.__init__()` unconditionally called `os.remove(db_path)`. Re-running into an interrupted directory containing `AUDIT_IN_PROGRESS.json` and partial `trade_dedup.sqlite` (`-wal`/`-shm`) would overwrite/destroy forensic artifacts.
- **Research Impact:** Risk of silently destroying interrupted audit evidence or reusing corrupted partial SQLite state.
- **Correction:** `run_audit()` now refuses execution (`FileExistsError`, CLI exit code `2`) if `out_dir` already exists and is non-empty (`ws_audit.py` lines 980–991). Removed `os.remove(db_path)` from `ExactTradeDeduplicator.__init__()`, which now raises `FileExistsError` if `db_path`, `-wal`, or `-shm` already exists (`ws_audit.py` lines 253–256).
- **Regression-Test Evidence:** `test_10_and_11_interrupted_output_dir_refused_and_preserved_byte_for_byte` verifies SHA-256 byte-for-byte preservation of `AUDIT_IN_PROGRESS.json`, `trade_dedup.sqlite`, `-wal`, and `-shm` after both API and CLI refusal.
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-003 — Implicit Max-Part Archive Discovery Instead of Explicit Dataset Manifest
- **Category:** Confirmed audit implementation defect (Checkpoint 003 Correction C)
- **Original Evidence:** `ws_audit.py` v1.0.0 inferred expected part numbers from `range(1, max(found_parts) + 1)`, so a missing final archive (e.g., `part008` missing while `part001–part007` are present) passed archive discovery undetected.
- **Research Impact:** Silent omission of trailing recording day(s) would pass `physical_archive_integrity`.
- **Correction:** Replaced inferred discovery with `discover_and_validate_manifest()` (`ws_audit.py` lines 876–967) driven by explicit `PRIMARY_7D_MANIFEST` (`--preset primary-7d`) or `--manifest-json <path>`, validating exact `session_id`, expected part numbers, UTC date-to-part mapping, missing/duplicate/unexpected parts, `.gz` requirement, and external summary identity/phase.
- **Regression-Test Evidence:** `test_01_missing_final_archive_blocked_by_manifest` proves a missing final archive fails `physical_archive_integrity` and `overall_stage2a_readiness`.
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-004 — Silent Summary Field Skipping, Optional External Summary & Missing BOM Decoding
- **Category:** Confirmed audit implementation defect (Checkpoint 003 Correction D)
- **Original Evidence:** `_build_reconciliation()` in v1.0.0 skipped absent fields silently, did not fail when the external `summary_*.json` was missing, and opened summaries as plain UTF-8 without handling PowerShell `Tee-Object` UTF-16 LE / UTF-8 BOM encodings.
- **Research Impact:** Incomplete, wrong-phase, wrong-session, or PowerShell-encoded summaries could bypass reconciliation or fail to load.
- **Correction:** Added `load_json_with_bom()` (`ws_audit.py` lines 121–137) supporting UTF-8, UTF-8 BOM, and UTF-16 LE/BE BOM. Rewrote `_build_reconciliation()` (`ws_audit.py` lines 1807–1929) to require both external `post_compression` and in-stream `pre_compression` summaries, fail on any missing required field (`missing_required_field`), reconcile all reconstructable counters including per-channel counts and exact pre/post `recorder_stop` byte delta, document unreconstructable counters (`write_failures`, `bytes_rx`, `post_close_compression_failures`), and gate `overall_stage2a_readiness` on `summary_reconciliation`.
- **Regression-Test Evidence:** `test_02` through `test_05`, `test_13`, and `test_14` in `tests/test_ws_audit.py`.
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-005 — Lifecycle State Accounting Gaps (Repeated Snapshot Usability Loss & Pre-Usable Init Failures)
- **Category:** Confirmed audit implementation defect (Checkpoint 003 Correction E)
- **Original Evidence:** In `ws_audit.py` v1.0.0, a repeated `snapshot_recovered` event with `usable_two_sided=False` did not close an active `usable_since_ns` interval, and `init_failures_before_usable` checked `not self.usable_book` at `conn_close` rather than whether the connection generation had *ever* reached usable state.
- **Research Impact:** Could overstate usable coverage after a degraded repeated snapshot and overcount `init_failures_before_usable` on normal post-usable disconnects.
- **Correction:** Added `ever_usable_in_gen` tracking and explicit `_leave_usable()` + `repeated_snapshot_lost_usability` handling in `VenueLifecycle` (`ws_audit.py` lines 527–729). Also added `boundary_basis` reporting (`recorder_start_to_recorder_stop` vs. `first_to_last_observed_event_approximate`).
- **Regression-Test Evidence:** `test_07_init_failure_before_first_usable_state_vs_post_usable_close` and `test_12_repeated_snapshot_losing_usable_state_closes_interval`.
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-006 — Unbounded Pending Anomaly Context Queue & Unbounded Single-Line Read
- **Category:** Confirmed audit implementation defect (Checkpoint 003 Correction F)
- **Original Evidence:** `AnomalyCollector._pending_after` was an unbounded Python list and `stream.readline()` had no line-length cap; earlier documentation also overstated a hard `120 MB` memory bound without enforcing one.
- **Research Impact:** An anomaly burst or corrupted newline-free gzip stream could cause unbounded memory growth.
- **Correction:** Bounded `_pending_after` per venue to `deque(maxlen=MAX_PENDING_ANOMALY_CONTEXTS = 50)` (`ws_audit.py` lines 44, 782–786) and enforced `MAX_RECORD_BYTES = 16 MiB` on `stream.readline(MAX_RECORD_BYTES + 1)` (`ws_audit.py` lines 45, 1102, 1117–1133). Documented actual memory-growth structures honestly (bounded streaming histograms/rings/anomalies + small `O(outages)` / `O(intervals)` lists; SQLite exact dedup lives on disk).
- **Regression-Test Evidence:** Verified via full offline test suite and code inspection.
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-007 — Schema Mismatch Between Recovered and Unrecovered Outage CSV Rows
- **Category:** Confirmed audit implementation defect (caught during Checkpoint 003 synthetic testing)
- **Original Evidence:** `VenueLifecycle.on_event()` omitted `"unrecovered_at_end": False` on recovered outages while `finalize()` added `"unrecovered_at_end": True` on trailing unrecovered outages, causing `csv.DictWriter` to raise `ValueError` when both occurred in the same run.
- **Research Impact:** Would crash `ws_audit.py` when writing `outages_and_recoveries.csv` on any recording containing both a recovered outage and an unrecovered trailing outage.
- **Correction:** Added `"unrecovered_at_end": False` to recovered outage rows (`ws_audit.py` line 664) and hardened `_write_csv()` to take the ordered union of row keys (`ws_audit.py` lines 2060–2066).
- **Regression-Test Evidence:** `test_07_init_failure_before_first_usable_state_vs_post_usable_close`.
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-008 — Initialization Timeout Double-Counting on Paired Recorder Invalidation Events
- **Category:** Confirmed audit implementation defect (Checkpoint 004 / 005)
- **Original Evidence:** Stage 2A `stage2a_run1` failed `summary_reconciliation` solely on `external.coinbase.init_timeouts` (`reported: 2`, `audited: 4`, `diff: +2`). Frozen `ws_record.py` increments `self.init_timeouts += 1` once (`ws_record.py#L1357`), writes a first `state_invalid(reason="init_timeout", detail=...)` (`#L1360-L1365`), and then calls `_close_and_schedule()` → `feed.on_disconnect("init_timeout")` (`#L1384`, `#L660-L667`), which writes a second `state_invalid(reason="init_timeout")` when `snapshot_received=True`, followed by `conn_close(reason="init_timeout")` (`#L1385-L1390`). `ws_audit.py` v1.1.0 counted every `state_invalid(reason="init_timeout")`.
- **Severity:** High (blocked Stage 2A readiness verdict on a false-positive mismatch)
- **Research Impact:** Blocked Stage 2A summary reconciliation despite exact agreement on all other counters across 4,074,217 records.
- **Correction:** Count unique `init_timeouts` incidents on `conn_close(reason="init_timeout")` while preserving all raw `state_invalid` events and separately reporting `init_timeout_invalidation_events`, `init_timeout_duplicate_invalidations`, `init_timeouts_before_usable`, `init_timeouts_after_usable`, and `incomplete_init_timeout_lifecycles` (`ws_audit.py` lines 555–563, 723–754, 777–780). Valid coverage interval calculations remain unchanged.
- **Regression-Test Evidence:** `test_15_aud008_init_timeout_single_vs_paired_multi_gen_after_usable_and_incomplete` + mutation proof #10 in `scratch/mutate_ws_audit.py`.
- **Closure Requirement:** Independent review and clean `stage2a_run2` reconciliation (`external.coinbase.init_timeouts == 2`).
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-009 — Windows 64-Bit Peak RSS Telemetry Returned `null`
- **Category:** Confirmed audit telemetry defect (Checkpoint 004 / 005)
- **Original Evidence:** `stage2a_run1/integrity_report.json` reported `"peak_rss_mb": null` because `_peak_rss_mb()` did not set `argtypes` / `restype = wt.HANDLE` on `kernel32.GetCurrentProcess` and `psapi.GetProcessMemoryInfo` (`ws_audit.py` v1.1.0 lines 86–110), causing 64-bit Windows handle truncation.
- **Severity:** Low
- **Research Impact:** Prevented recording actual peak process RSS during `stage2a_run1`.
- **Correction:** Added explicit 64-bit `ctypes` `argtypes`/`restype` signatures (`wt.HANDLE`, `ctypes.POINTER(PMC)`, `wt.DWORD`, `wt.BOOL`) and explicit `peak_rss_error` reporting (`ws_audit.py` lines 86–119).
- **Regression-Test Evidence:** `test_16_aud009_windows_peak_rss_mb_measurement` verified positive float RSS and `peak_rss_error is None` locally on Windows.
- **Closure Requirement:** Positive numeric `peak_rss_mb` observed in `stage2a_run2`.
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-010 — Transient Marker Files Listed in `AUDIT_COMPLETE.json` Inventory
- **Category:** Confirmed minor audit metadata defect (Checkpoint 004 / 005)
- **Original Evidence:** `stage2a_run1/AUDIT_COMPLETE.json` listed `AUDIT_COMPLETE.json.tmp` and `AUDIT_IN_PROGRESS.json` in `outputs` because `os.listdir(out_dir)` was evaluated before `os.replace()` and `os.remove()`.
- **Severity:** Low
- **Research Impact:** Confusing completion-marker metadata even though atomic publication succeeded on disk.
- **Correction:** Filtered transient `AUDIT_IN_PROGRESS.json` and `*.tmp` entries and included `AUDIT_COMPLETE.json` explicitly while preserving atomic `os.replace()` semantics (`ws_audit.py` lines 1898–1918).
- **Regression-Test Evidence:** `test_17_aud010_completion_marker_inventory_excludes_transient_files`.
- **Closure Requirement:** Clean `outputs` list in `stage2a_run2/AUDIT_COMPLETE.json`.
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

### AUD-011 — Overstated Causal Attribution on Subsequent Anomaly Lifecycle Events
- **Category:** Confirmed minor audit reporting defect (Checkpoint 004 / 005)
- **Original Evidence:** In `stage2a_run1/anomaly_register.json`, the OKX `parse_error` (`seq 186018`) was tagged `state_invalidated_after: true, affected_usable_coverage: true` because peer TCP `eof` occurred `63.48s` later (`seq 186338`), even though `ws_record.py` did not invalidate state on that `parse_error`. Additionally, the preceding `ws_in` raw payload (`seq 186017`) was not attached to the `parse_error` entry.
- **Severity:** Low–Medium
- **Research Impact:** Could misattribute an unrelated or merely temporally associated disconnect to an earlier `parse_error`, and left exact OKX `parse_error` raw text uncaptured in `anomaly_register.json`.
- **Correction:** Replaced causal flags with explicit temporal-association fields (`subsequent_state_invalid_observed`, `subsequent_state_invalid_elapsed_s`, `subsequent_state_invalid_same_gen`, `subsequent_reconnect_observed`, `subsequent_reconnect_elapsed_s`, `attribution_note`) and added O(1) `observe_ws_in()` to attach the immediately preceding matching `ws_in` raw payload (`preceding_ws_in`) when an anomaly lacks its own `raw` field (`ws_audit.py` lines 808–940, 1345).
- **Regression-Test Evidence:** `test_18_aud011_anomaly_temporal_attribution_and_preceding_ws_in_raw`.
- **Closure Requirement:** Verified in `stage2a_run2/anomaly_register.json` (including capturing the exact raw frame for OKX `seq 186017`).
- **Status:** Closed (Independently Verified in `stage2a_run2`, `stage2a-1.1.1`)

---

## 4. Observed Frozen-Recorder & Dataset Caveats (Open / Retained for Stage 2B+)

### REC-001 — Mid-Connection Coinbase `init_timeout` Events After Previously Usable State
- **Category:** Empirically explained recorded-feed structural invalidity (pending `stage2b_run2` automated acceptance & final sign-off)
- **Evidence:** `stage2b_run1/rec001_investigation.json` established both incidents verbatim from the recorded feed:
  - `seq 283276` (`2026-12-01T15:17:15.099940Z`, `coinbase` gen `3`): valid `l2_data` `update` containing `81` zero-quantity level updates, emptying all `28` bid and `53` ask levels (`post_bb = null`, `post_ba = null`) while `reconstruction_integrity` remained `True`, followed by reconnect and fresh snapshot at `seq 283300` (`2.585s`).
  - `seq 337661` (`2026-12-01T17:52:22.702485Z`, `coinbase` gen `5`): valid `l2_data` `update` containing `80` zero-quantity level updates, emptying all `29` bid and `51` ask levels (`post_bb = null`, `post_ba = null`) while `reconstruction_integrity` remained `True`, followed by reconnect and fresh snapshot at `seq 337673` (`2.505s`).
- **Scope Caveat:** This establishes the state of the recorded feed and reconstructed book only; it does **not** imply that Coinbase's underlying matching-engine order book was actually empty, nor does it establish why Coinbase emitted the full-book deletion messages.
- **Severity:** Medium (rare: 2 events / ~5.1s total across 7 days; excluded from execution eligibility)
- **Status:** Closed (Empirically Explained & Independently Verified in `stage2b_run2`, `stage2b-1.0.2`; scope caveat retained)
- **Verification Completed:** Clean `stage2b_run2` automated `independent_validity_and_rec001: PASS` (both incidents classified as `confirmed_structural_invalidity`, recovered via `reconnect_and_fresh_snapshot` on `sub_ack`, `post_buffer_truncated = False`) and independent sign-off in Checkpoint 013.

### REC-002 — Explicit Handling of OKX Service-Upgrade Control Notices (`code 64008`)
- **Category:** Deferred recorder hardening (future recorder versions only; frozen `ws_record.py` unmodified)
- **Evidence:** During the seven-day recording (`2026-12-01T09:31:17.931Z`, `seq 186017`), OKX US sent `{"event":"notice","msg":"The connection will soon be closed for a service upgrade. Please reconnect.","code":"64008","connId":"f50a1034"}`, which frozen `ws_record.py` classified as `parse_error` (`channel: null`, `"okx message missing data list"`).
- **Severity:** Low
- **Research Impact:** None on existing seven-day dataset (raw frame preserved verbatim and subsequent peer `eof` handled cleanly). Future recorder versions should recognize OKX `event: "notice"` frames explicitly as control events rather than `parse_error`.
- **Status:** Open (Deferred to future recorder versions)
- **Verification Required Before Closure:** Unit test verifying OKX `event: "notice"` handling if a new recorder version is ever authorized.

### Retained Stage 2A Empirical Caveats (Must Remain Documented Across Stage 2B–2F)
- **UTC vs. monotonic clock divergence:** Over the 7-day window, monotonic elapsed time (`604,800.0273s`) exceeded UTC wall-clock elapsed time (`604,789.2785s`) by `+10.7488s`, with `5` small UTC backward steps (`0` monotonic regressions, max single-step drift `177.87 ms < 250 ms`). The root cause of the divergence (e.g., OS clock discipline/slewing vs. crystal frequency offset) is **not** independently verified; downstream intra-session timing must use `t_mono_ns` rather than assuming `t_utc_ns` is monotonic or uniform.
- **Exchange-to-local timestamp offsets are not independently measured network latency:** Observed offsets (Coinbase mean `16.51 ms`, OKX US mean `113.76 ms`, max `~9.7–10.0s`) combine host clock skew, exchange clock offset, batching/throttling, TLS/OS scheduling, and one-way network transit; they do not establish measured round-trip execution latency or exchange-side simultaneity.
- **Lifecycle-derived coverage does not establish continuously valid or sufficiently fresh executable books:** `99.9825%` simultaneous usable coverage reflects recorder lifecycle state only; it does not prove continuous book freshness, absence of transient crossed/stale states, absence of silent upstream drops (`LIM-002`), or executable liquidity at target trade sizes (evaluated in Stage 2B–2D).

---

## 5. Confirmed Stage 2B Reconstruction Implementation Issues (Checkpoint 009 Independent Review)

### REC2B-001 — Unconditional `rec001_ok = True` Acceptance Gate
- **Category:** Confirmed Stage 2B implementation defect (Checkpoint 009 Section 2)
- **Original Evidence:** `ws_reconstruct.py` v1.0.0 assigned `rec001_ok = True` unconditionally without verifying capture, classification, buffer completeness, or recovery of expected `REC-001` targets (Dec 1 `15:17:15Z` gen `3` and `17:52:22Z` gen `5`).
- **Severity:** High
- **Research Impact:** Missing or truncated `REC-001` diagnostic evidence could silently pass Stage 2B readiness.
- **Correction:** Added `expected_rec001_targets` to `PRIMARY_7D_STAGE2B_MANIFEST`, increased post-event buffer to `REC001_MAX_POST_EVENTS = 200` with explicit `post_buffer_truncated` tracking, and implemented evidence-based `classify_and_evaluate_rec001()` (`ws_reconstruct.py` lines 93–96, 1456–1521).
- **Regression-Test Evidence:** `test_17_rec001_gate_fails_on_missing_or_incomplete_target_and_passes_on_classified_recovery` + mutation proof #8.
- **Closure Requirement:** Independent review and clean `stage2b_run1` execution.
- **Status:** Closed (Independently Verified in `stage2b_run2`, `stage2b-1.0.2`)

### REC2B-002 — Weak Event-Store Integrity Gate (No Persisted SQLite Verification)
- **Category:** Confirmed Stage 2B implementation defect (Checkpoint 009 Section 3)
- **Original Evidence:** `ws_reconstruct.py` v1.0.0 only checked `os.path.exists(db_path)` and the in-memory `store.trade_rows_written` counter.
- **Severity:** High
- **Research Impact:** Omitted `book_events` rows, corrupted metadata, missing indexes, or non-causal persisted trade rows would not fail `event_store_integrity`.
- **Correction:** Added lightweight post-finalization `verify_event_store()` verifying `PRAGMA quick_check`, exact persisted counts of `book_events`, `book_obs`, lifecycle events, `live_trades`, and `validity_intervals`, zero persisted `book_seq >= seq` rows, required `metadata` keys/schema version, and all 4 indexes (`ws_reconstruct.py` lines 1370–1453).
- **Regression-Test Evidence:** `test_18_event_store_integrity_gate_detects_omitted_book_event` + mutation proof #9.
- **Closure Requirement:** Independent review and clean `stage2b_run1` execution.
- **Status:** Closed (Independently Verified in `stage2b_run2`, `stage2b-1.0.2`)

### REC2B-003 — Unused `unknown_ns` Coverage Counter
- **Category:** Confirmed Stage 2B implementation defect (Checkpoint 009 Section 4)
- **Original Evidence:** `TimeWeightedFreshnessAccumulator` initialized `unknown_ns = 0` but never incremented it in `advance()`.
- **Severity:** Medium
- **Research Impact:** Ambiguous mid-stream states (e.g., `ws_in` without prior `conn_open`) would be misreported as `0.0s` unknown coverage.
- **Correction:** Added `state_ambiguous` tracking to `CoinbaseL2Reconstructor` and `OkxSnapshotChannel`, updated `advance()` to accumulate `unknown_ns`, and added explicit 3-way partition invariant verification (`venue_valid_ns + venue_invalid_known_ns + unknown_ns == total_window_ns`, `ws_reconstruct.py` lines 960–1035).
- **Regression-Test Evidence:** `test_19_unknown_coverage_accounting_and_exact_partition_invariant`.
- **Closure Requirement:** Independent review and `partition_invariant_ok == True` in `stage2b_run1`.
- **Status:** Closed (Independently Verified in `stage2b_run2`, `stage2b-1.0.2`)

### REC2B-004 — Recording Window Extension by Post-Stop Bookkeeping Events
- **Category:** Confirmed Stage 2B implementation defect (Checkpoint 009 Section 5)
- **Original Evidence:** `ws_reconstruct.py` v1.0.0 advanced freshness and `window_end_mono_ns` for every record with timestamps, allowing post-stop bookkeeping events (e.g., `compress_done` after `recorder_stop`) to extend market observation coverage and open validity intervals.
- **Severity:** Medium
- **Research Impact:** Could distort the coverage denominator relative to Stage 2A's `recorder_start_to_recorder_stop` window.
- **Correction:** Added explicit `window_stopped` handling on `recorder_stop` that closes all open validity intervals at `recorder_stop.t_mono_ns` and excludes post-stop bookkeeping from coverage while retaining them in `total_records` physical parity (`ws_reconstruct.py` lines 1872–1913).
- **Regression-Test Evidence:** `test_20_post_stop_bookkeeping_excluded_from_coverage_but_counted_in_parity` + mutation proof #10.
- **Closure Requirement:** Exact `elapsed_mono_s` denominator parity with Stage 2A in `stage2b_run1`.
- **Status:** Closed (Independently Verified in `stage2b_run2`, `stage2b-1.0.2`)

### REC2B-005 — Daily Output CSV Contained Event Counts Without Coverage/Freshness Metrics
- **Category:** Confirmed Stage 2B implementation defect (Checkpoint 009 Section 6)
- **Original Evidence:** `freshness_and_validity_daily.csv` in v1.0.0 wrote only per-day message/trade/crossed counts without per-day validity %, freshness %, unknown coverage, or quote-age quantiles.
- **Severity:** Low–Medium
- **Research Impact:** Omitted promised daily freshness and validity diagnostics.
- **Correction:** Added per-UTC-day coverage, freshness (`1s`, `5s`), unknown seconds, and `p50` age accumulators inside `TimeWeightedFreshnessAccumulator` and merged them into `freshness_and_validity_daily.csv` (`ws_reconstruct.py` lines 965–1140, 2560–2569).
- **Regression-Test Evidence:** `test_21_daily_freshness_and_validity_csv_contains_actual_coverage_metrics`.
- **Closure Requirement:** Verified in `stage2b_run1/freshness_and_validity_daily.csv`.
- **Status:** Closed (Independently Verified in `stage2b_run2`, `stage2b-1.0.2`)

### REC2B-006 — `REC-001` Diagnostic Recovery Missed When `sub_ack` Arrived After `snapshot_recovered`
- **Category:** Confirmed Stage 2B diagnostic tracking defect (Checkpoint 010 / 011)
- **Original Evidence:** In `stage2b_run1`, both Coinbase `REC-001` incidents (`seq 283276` gen `3`, `seq 337661` gen `5`) reconnected and received `l2_data` (`snapshot`) and `snapshot_recovered` `~1.2–1.5 ms` *before* the final `sub_ack` (`market_trades`) completed `cb_rec.recorder_valid = True`. Because `ws_reconstruct.py` v1.0.1 checked `REC-001` recovery only on `snapshot_recovered` and not on `sub_ack`, both traces stayed open until hitting `REC001_MAX_POST_EVENTS = 200` (`post_buffer_truncated = True`, `recovered = False`), failing `independent_validity_and_rec001`. Additionally, `_open_rec001` + `state_invalid` double-appended paired `state_invalid` `seq`s in `post_events`.
- **Severity:** Medium (blocked Stage 2B `independent_validity_and_rec001` gate; zero impact on `reconstructed_market.sqlite` rows or coverage metrics)
- **Research Impact:** Blocked automated Stage 2B sign-off until diagnostic recovery tracking evaluates all recovery-capable transitions (`l2_data`, `snapshot_recovered`, `sub_ack`).
- **Correction:** Added `update_rec001_recovery()` (`ws_reconstruct.py` lines 1459–1505) evaluated on `l2_data`, `snapshot_recovered`, and `sub_ack` (diagnostic tracker only — zero changes to `book_events`, `live_trades`, `validity_intervals`, or coverage), preserving separate first-causal-observation timestamps for structural, recorder-init, and conservative recovery, rejecting wrong `conn_gen`, and removing duplicate `seq` appends in `_open_rec001`.
- **Regression-Test Evidence:** `test_22`–`test_25` in `tests/test_ws_reconstruct.py` + mutation proof #11 in `scratch/mutate_ws_reconstruct.py`.
- **Closure Requirement:** Independent review and clean `stage2b_run2` execution matching all `stage2b_run1` baseline counts/metrics.
- **Status:** Closed (Independently Verified in `stage2b_run2`, `stage2b-1.0.2`)

### ISS-008 — Downstream Event-Store Reference Integrity Verification (Stage 2C Prerequisite)
- **Category:** Deferred downstream verification requirement (Checkpoint 011 Section 5)
- **Evidence:** `stage2c_run1` executed full `ISS-008` verification over all `1,074,376` `live_trades` in `stage2b_run2/reconstructed_market.sqlite` (`50.842 s`) and detected exactly **1** failing row (`missing_or_mismatched_book_ref = 1`, all other strict counters `= 0`, `null_refs_total = 0`). Checkpoint 017 bounded diagnostic (`2.982 s`) confirmed this single row is `(seq=1663351, trade_index=0, venue=okx_us, trade_id=62360676, conn_gen=11, book_seq=1663339 [gen 10], book_conn_gen=11, book_indep_valid=0, NULL prices/ages)`, caused by `REC2B-007`.
- **Severity:** Medium
- **Research Impact:** Zero impact on Stage 2C order-book screening (which never reads `live_trades`); mandatory safety guard required for Stage 2D maker-fill simulation.
- **Status:** Conditionally Resolved for Stage 2C Observational Screening via explicit exception manifest (`docs/stage2b_run2_iss008_exception_manifest.json`); Guarded for Stage 2D (original strict `stage2c_run1` verdict preserved as `FAIL`).
- **Verification Required Before Full Closure:** In Stage 2D, enforce exception-aware startup verification (`strict_failure_count=1, recognized_exception_count=1, unexpected_failure_count=0`) and treat any `book_indep_valid == 0` or cross-generation trade reference as unavailable (`None`).

### REC2B-007 — Stale `last_book_seq` Persisted on Reconnect-Boundary Trade Before First Snapshot
- **Category:** Confirmed Stage 2B reconstruction defect (Checkpoint 017 / 018; frozen `stage2b-1.0.2` preserved unchanged)
- **Evidence:** `CoinbaseL2Book.clear_for_new_gen_or_disconnect()` (`ws_reconstruct.py:485-494`) and `OkxSnapshotChannel.clear_for_new_gen_or_disconnect()` (`ws_reconstruct.py:705-716`) clear `indep_valid`, `last_obs_mono_ns`, and book levels on disconnect/new-gen, but omit `self.last_book_seq = None`. On `2026-12-04T04:19:43.884507Z` (`seq=1663351`), OKX live trade `62360676` arrived on gen `11` `34.9 ms` before gen `11`'s first `bbo-tbt` snapshot (`seq=1663352`), causing `ws_reconstruct.py:2373` to persist `book_seq=1663339` (gen `10`) with `book_conn_gen=11` and `book_indep_valid=0`.
- **Severity:** Medium (affects 1 of `1,074,376` `live_trades` reference columns; zero impact on `book_events` or `validity_intervals`).
- **Status:** Open — Frozen Baseline Documented Exception (`docs/stage2b_run2_iss008_exception_manifest.json`); Deferred Fix for Any Future Reconstruction.
- **Future Correction & Verification:** Reset `self.last_book_seq = None` in both `clear_for_new_gen_or_disconnect()` methods, represent unavailable references as `(book_seq=NULL, book_conn_gen=NULL)`, and add synthetic tests for both Coinbase and OKX reconnect-before-snapshot trades.

---

## 6. Stage 2C Review Corrections & Accepted Limitations (`stage2c-1.0.1` → `stage2c-1.0.2`)

### SCR2C-001 — Unconditional `True` Acceptance Gates (`norm_depth_ok`, `fee_ok`, `output_ok`)
- **Category:** Confirmed Stage 2C implementation defect (Checkpoint 015 Section 2)
- **Correction (`stage2c-1.0.1`):** Replaced with runtime + aggregate evidence checks and post-write output verification (`test_22`, mutations `M8`–`M10` killed; verified `PASS` with `0` errors in `stage2c_run1`).
- **Status:** Closed (Independently Verified in `stage2c_run1`)

### SCR2C-002 — Incomplete `ISS-008` Null-Reference Classification
- **Category:** Confirmed Stage 2C implementation defect (Checkpoint 015 Section 3)
- **Correction (`stage2c-1.0.1`):** Implemented `null_refs_unexpected_ref_price` and PK backward-seek `null_refs_unexpected_prior_valid_book` (`test_23`; verified `0` unexpected NULLs in `stage2c_run1`).
- **Status:** Closed (Independently Verified in `stage2c_run1`)

### SCR2C-003 — Missing Accepted `stage2b-1.0.2` Script SHA-256 & Source Archive Hash Verification
- **Category:** Confirmed Stage 2C implementation defect (Checkpoint 015 Section 4)
- **Correction (`stage2c-1.0.1`):** Enforced exact `68856EDA...` SHA-256 and all 8 archive hashes against SQLite metadata and sibling reports (`test_24`; verified `PASS` in `stage2c_run1`).
- **Status:** Closed (Independently Verified in `stage2c_run1`)

### SCR2C-004 — `fixed_orig_maker_px` Continuous Survival Coupled to Repriced Touch Episode
- **Category:** Confirmed Stage 2C delay-classification defect (Checkpoint 015 Section 5)
- **Correction (`stage2c-1.0.1`):** Decoupled `fixed_orig_maker_px` continuity into `active_fixed_maker_pending[bm]` (`test_25`, mutation `M11` killed; verified in `stage2c_run1`).
- **Status:** Closed (Independently Verified in `stage2c_run1`)

### SCR2C-005 — Mandatory Startup Integrity Gate Failed to Abort Screening
- **Category:** Confirmed Stage 2C control-flow defect (Checkpoint 016 / 018 Section 4)
- **Evidence:** In `stage2c_run1` (`stage2c-1.0.1`), `verify_iss008_and_baseline()` failed in `50.842 s`, but `run_screening()` deferred verdict evaluation until finalization (`7,314.064 s` total) and omitted sample offending rows.
- **Correction (`stage2c-1.0.2`):** `run_screening()` aborts immediately before the `book_events` loop on startup failure (returning exit code `1`, `aborted_at_startup = True`, `events_processed = 0`, and up to 10 `offending_reference_samples`), unless explicit `--continue-on-startup-fail` is passed (which still forces `overall_stage2c_readiness = "FAIL"`).
- **Regression & Mutation Evidence:** `test_28_startup_fail_fast_aborts_before_screening_loop` + mutation `M14` (killed).
- **Status:** Closed (Independently Accepted in Checkpoint 019)

### SCR2C-006 — Delay CSV Omitted Conditional Initial Mean & Observable Count (`dcnt`)
- **Category:** Confirmed Stage 2C reporting clarity defect (Checkpoint 017 / 018 Section 6)
- **Evidence:** `stage2c_run1/execution_delay_sensitivity.csv` emitted unconditional `mean_initial_bps` (over all `ev_n` episodes) alongside conditional `mean_delayed_bps` and paired `mean_decay_bps` (over the `dcnt` observable subset), causing `mean_delayed_bps - mean_initial_bps != mean_decay_bps` whenever attrition was non-random.
- **Correction (`stage2c-1.0.2`):** Added `delayed_bps_count` and `mean_initial_bps_conditional` columns so `mean_delayed_bps - mean_initial_bps_conditional == mean_decay_bps` within rounding precision. Existing `stage2c_run1` CSV preserved unchanged.
- **Regression & Mutation Evidence:** `test_29_delay_report_conditional_denominator_reconciliation` + mutation `M15` (killed).
- **Status:** Closed (Independently Accepted in Checkpoint 019)

### SCR2C-007 — Production Exception Manifest Authorization & Downstream Availability Distinction
- **Category:** Confirmed Stage 2C exception-authorization weakness (Checkpoint 019 Sections 2–3)
- **Evidence:** `ws_screen.py` v1.0.2 matched a supplied exception manifest against DB rows without verifying that the manifest file's SHA-256 equaled the specific owner-approved exception (`519F06EFBDCCCDDCD4FC7440C1285F524AA89A9BD9052F6977B72A7FCC8203E5`), without verifying `stage2c_run1` report identity, without requiring explicit presence of NULL-valued keys / `defect_category` / `downstream_handling` / `len(recognized_exceptions) == 1`, and without separating resolved-but-unusable books from usable books or defect-condition counts from unique affected trades.
- **Correction (`stage2c-1.0.3`):** Hard-bound `PRIMARY_7D_STAGE2B_BASELINE` to `ACCEPTED_PRIMARY_7D_EXCEPTION_MANIFEST_SHA256` and `ACCEPTED_PRIMARY_7D_RUN1_BINDING` (non-bypassable via CLI; forbids `allow_synthetic_exception=True` in production), enforced explicit key presence (including NULLs), `len == 1`, `strict_failure_count == 1`, `defect_category`, and `downstream_handling`, and expanded `effective_downstream_reference_availability` to report `resolved_usable_book_trades`, `resolved_invalid_or_unusable_book_trades`, `legitimate_unavailable_null_trades`, `recognized_defective_exception_trades`, `strict_defect_condition_count`, and `unique_defective_trades` separately.
- **Regression & Mutation Evidence:** `test_30_scr2c007_production_exception_authorization_and_downstream_availability` + mutations `M16`–`M19` (all killed).
- **Status:** Closed (Independently Accepted for Reviewed Baseline, Checkpoint 019)

### LIM-008 — `45.80 ms` Window Boundary Offset Between Stage 2B and Stage 2C
- **Category:** Accepted boundary limitation (Checkpoint 017 / 018 Section 7)
- **Evidence:** Stage 2B spans `recorder_start` (`seq=1`) to `recorder_stop` (`seq=4,074,217`) = `604,800.0273 s`; Stage 2C spans `first book_event` (`seq=2`) to `last book_event / max validity_interval end` (`seq=4,074,216`) = `604,799.9815 s` (`42.08 ms` before `seq=2` + `3.72 ms` after `seq=4,074,216` = `45.80 ms`; both venues closed/invalid during those `45.80 ms`).
- **Status:** Accepted & Documented (`docs/stage2c_baseline.md`)

### Downstream Requirements Retained for Future Baseline Acceptance & Stage 2D (Checkpoint 019 Closure)
1. **Original Report Byte Verification:** Future baseline acceptance utilities must hash and verify the **actual on-disk bytes** of the original `stage2c_run1/screen_report.json` against the pinned fingerprint (`C51CA1CE6EE5CAEBA56A29F06FA469249E650D9909DF0AAA970C2B1ED8ADE506`), rather than only matching the manifest's declared string.
2. **Stage 2D Receipt-Time Book Validity:** Stage 2D maker-fill simulation must establish book validity **at trade receipt time**, explicitly checking for intervening lifecycle invalidations (`state_invalid`, `conn_close`, disconnects, or generation changes) between `book_seq` and `trade.seq`. Reference existence and `indep_valid == 1` at the earlier observation `book_seq` are insufficient.
