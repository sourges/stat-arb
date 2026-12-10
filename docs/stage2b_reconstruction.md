# Stage 2B — Causal Order-Book & Trade Reconstruction (`ws_reconstruct.py`)

**Version:** `stage2b-1.0.2` | **Schema:** `stage2b_event_store_v1`  
**Scope:** Independent, causally valid reconstruction of Coinbase Advanced (`USDT-USDC`) L2 books, OKX US (`USDC-USDT`) separate `bbo-tbt` and `books5` books, and deduplicated live trades from frozen `ws_record.py` archives.  
**Non-Goal:** Stage 2B does **not** screen arbitrage profitability, simulate execution, or optimize strategy parameters.

---

## 1. Input Integrity & Exact Stage 2A Manifest Parity

- Validates all eight primary archives (`part001–part008`) against `PRIMARY_7D_STAGE2B_MANIFEST` (or `--manifest-json`), including **exact archive SHA-256 verification** during single-pass streaming (`HashingReader`).
- Enforces `MAX_RECORD_BYTES = 16 MiB` per line and reconciles Stage 2A parity targets (`4,074,217` total records, `116,500` Coinbase unique live trades, `957,876` OKX unique live trades, and exact per-venue channel counts). Any mismatch fails Stage 2B readiness.
- Requires a fresh/empty `--out-dir` (refuses any non-empty directory or existing SQLite/WAL/SHM file with exit code `2`, preserving prior files byte-for-byte).

---

## 2. Final SQLite Event-Store Schema (`reconstructed_market.sqlite`)

All inserts use explicit plain `INSERT` (never `INSERT OR IGNORE`), so any key collision fails loudly.

| Table | Primary Key | Purpose & Key Columns |
|---|---|---|
| `metadata` | `key` | `schema_version`, `reconstruct_version`, `script_sha256`, `session_id`, `decimal_prec` (`28`), `decimal_rounding` (`ROUND_HALF_EVEN`), `reciprocal_rel_err_bound` (`5e-28`), `source_archives_json`, `freshness_grid_ms_json`, `config_json`. |
| `book_events` | `(seq, event_index)` | Composite PK allows multiple channel transitions on one `seq` (e.g., OKX `conn_close` invalidating both `bbo-tbt` and `books5`). Stores `t_mono_ns`, `t_utc_ns`, `exch_ts_ns`, `venue`, `channel`, `conn_gen`, `event_kind`, `change_kind`, `indep_valid`, `recorder_valid`, `conservative_eligible`, exact `TEXT` original & normalized BBO prices/quantities, `l2_obs_mono_ns`, `touch_obs_mono_ns`, and `depth5_json` (top-5 levels on `l2_data` / `books5` depth changes). |
| `live_trades` | `(seq, trade_index)` | Composite PK preserves all trades within multi-trade WebSocket messages in deterministic order without inventing distinct local receipt timestamps. Stores `trade_id`, `orig_side`, `aggressor_side_usdt`, exact `TEXT` original & normalized px/qty, `exec_count`, and strictly causal pre-trade book state (`book_seq < seq`, `book_conn_gen`, `book_indep_valid`, `book_recorder_valid`, `book_primary_age_ms`, `book_secondary_age_ms`, `book_norm_bid_px`, `book_norm_ask_px`). |
| `trade_dedup_index` | `(venue, trade_id)` | Exact Stage 2A-compatible deduplication state (`seen_in_snapshot`, `seen_in_live`, `first_live_seq`, `live_dup_count`). Coinbase historical snapshots never emit live rows and never suppress first live updates. |
| `validity_intervals` | `interval_id` | Exact `(stream, state_kind, conn_gen, start_mono_ns, end_mono_ns, start_seq, end_seq)` intervals for fast Stage 2C interval-intersection queries. |

**Indexes created on clean finalize:** `idx_book_events_mono(t_mono_ns, seq, event_index)`, `idx_book_events_venue_ch(venue, channel, seq)`, `idx_live_trades_mono(t_mono_ns, seq, trade_index)`, `idx_live_trades_venue(venue, seq)`.

### Event-Store Verification Split
- **Write-time checks:** Plain `INSERT` composite primary key enforcement (`book_events(seq, event_index)`, `live_trades(seq, trade_index)`), and in-stream causal trade alignment check (`book_seq < seq`).
- **Post-finalization checks (`verify_event_store()`):** Read-only SQLite verification of `PRAGMA quick_check`, exact persisted counts of `book_events`, `book_obs`, lifecycle events, `live_trades` (vs. trade parity), and `validity_intervals`, zero persisted non-causal trade references (`book_seq >= seq`), required `metadata` keys & `schema_version`, and all 4 required indexes.

### Window Boundaries, Unknown Coverage & `REC-001` Gate
- **Window boundaries:** Coverage starts at `recorder_start` and closes (along with all open `validity_intervals`) at `recorder_stop`. Post-stop bookkeeping events (e.g., `compress_done`) still count in physical/record parity (`total_records`) but do **not** extend market coverage (`post_stop_records_excluded_from_coverage`).
- **Unknown coverage & partition invariant:** Mid-stream `ws_in` arriving while `conn_open == False` marks `state_ambiguous = True` until explicit `conn_open`/`conn_close`, accumulating `unknown_ns` and enforcing `venue_valid_ns + venue_invalid_known_ns + unknown_ns == total_window_ns`.
- **Evidence-based `REC-001` gate (`update_rec001_recovery()` + `classify_and_evaluate_rec001()`):** Evaluates recovery across `l2_data`, `snapshot_recovered`, and `sub_ack` (diagnostic tracker only — zero changes to event-store rows or coverage), preserving separate first-causal-observation timestamps for structural, recorder-init, and conservative recovery (never backdating full recovery to an earlier snapshot and rejecting wrong `conn_gen`). Classifies each incident as `confirmed_structural_invalidity`, `reconstruction_integrity_loss`, `recorder_only_invalidation`, or `unresolved_or_insufficient_evidence` (tracking `post_buffer_truncated` up to `REC001_MAX_POST_EVENTS = 200`).
- **Daily coverage CSV (`freshness_and_validity_daily.csv`):** Reports per-UTC-day event counts **and** actual per-day `covered_s`, `cb_indep_valid_pct`, `okx_bbo_valid_pct`, `okx_books5_valid_pct`, `simul_bbo_indep_pct`, `simul_bbo_1s_pct`, `simul_bbo_5s_pct`, `cb_unknown_s`, `okx_unknown_s`, and time-weighted `p50` quote ages.

---

## 3. Causal Processing, Independent Validity & Freshness Semantics

- **Strict causality:** Single-pass local `seq` order using `t_mono_ns` for all elapsed durations and quote ages (immune to the observed `+10.7488s` monotonic-vs-UTC divergence and 5 UTC regressions). Trades align strictly to book state with `book_seq < seq`.
- **Independent validity vs. recorder validity vs. conservative eligibility:**
  - `indep_valid`: reconstructed book has intact `reconstruction_integrity` and is two-sided uncrossed (`best_bid < best_ask`). A recorder `state_invalid` event alone does **not** erase `indep_valid`; only `conn_close`, `conn_gen` change, malformed updates, sequence breaks, or crossed/empty book state invalidate it.
  - Temporarily crossed or empty-sided Coinbase books retain `reconstruction_integrity = True` and may recover through subsequent valid incremental updates without a fresh snapshot, whereas malformed updates or sequence gaps clear `reconstruction_integrity = False` and require a fresh snapshot.
  - `conservative_eligible = indep_valid AND recorder_valid AND conn_open`.
- **Observation & freshness semantics:**
  - **OKX `bbo-tbt` and `books5`:** Strictly separated; never merged. Unchanged valid snapshots refresh `last_obs_mono_ns` (`change_kind = "unchanged_valid_obs"`). Cross-channel comparisons distinguish contemporaneous (`<= 5.0 ms` separation) from asynchronous observations.
  - **Coinbase L2:** Distinguishes `last_l2_obs_mono_ns` (any valid `l2_data` message, including `distant_level_change`) from `last_touch_obs_mono_ns` (explicit touch observation/change or snapshot). Heartbeats update `last_liveness_mono_ns` only and **never** refresh quote prices.
  - **Exact time-weighted freshness:** Integrated continuously over `[t_0, t_1]` with exact causal expiration at `t_obs + H` for `H ∈ {100 ms, 250 ms, 500 ms, 1 s, 2 s, 5 s, 10 s, 30 s, inf}`, plus separately labeled event-weighted distributions.

---

## 4. Reciprocal Arithmetic Precision & Error Bounds

- Explicit `decimal.Context(prec=28, rounding=ROUND_HALF_EVEN)` (`RECIPROCAL_CTX`), never rounded to Coinbase's `0.0001` tick.
- Original OKX prices and quantities are stored verbatim alongside normalized `USDT-USDC` values:
  - `bid_norm_px = 1 / ask_orig_px`, `bid_norm_qty_usdt = ask_orig_qty_usdc * ask_orig_px` (exact `Decimal` product).
  - `ask_norm_px = 1 / bid_orig_px`, `ask_norm_qty_usdt = bid_orig_qty_usdc * bid_orig_px`.
- Relative rounding error bound on `1 / p`: `<= 5e-28` (`~5e-24 bp`); empirical max round-trip `|px_norm * px_orig - 1|` is tracked and gated (`<= 1e-26`).

---

## 5. Memory Growth & Measured Resource Estimates (Calibrated from `stage2b_run1`)

- **Memory growth:** `O(L)` Coinbase L2 levels (~30–100 levels via `bisect` — no full-book sorting), `O(1)` OKX top-5 snapshots, `O(1)` time-weighted freshness accumulators, bounded anomaly list (`MAX_INMEM_ANOMALIES = 2,000`), bounded `REC-001` pre/post context buffers (`60`/`200` events), and `SQLITE_BATCH_SIZE = 25,000` row insert buffers. Trade dedup lives on disk in `trade_dedup_index`.
- **Revised estimates for `stage2b_run2` (calibrated from measured `stage2b_run1` telemetry on the 7-day dataset):**
  - **Runtime:** `~12–13 minutes` single-threaded (`stage2b_run1` measured `746.407s`, ~`5,458 records/s`).
  - **CPU:** `1` logical core (~`6–12%` total system CPU).
  - **Peak RAM:** `~180–200 MB` (`stage2b_run1` measured `183.29 MB`).
  - **Disk usage on `E:`:** Final `reconstructed_market.sqlite` `~2.10 GiB` (`stage2b_run1` measured `2,258,989,056 B`) + `< 1 MB` JSON/CSV reports; allow **`~4.5–5.5 GiB` free space on `E:`** for `stage2b_run2` to cover the new `2.10 GiB` DB plus `~1.5–2.5 GiB` peak temporary WAL/index-build space while preserving `stage2b_run1` (`2.10 GiB`) intact.
