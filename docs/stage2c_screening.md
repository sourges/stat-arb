# Stage 2C — Causal Cross-Exchange Opportunity Screening (`ws_screen.py`)

**Version:** `stage2c-1.0.3`  
**Date:** December 9, 2026  
**Repository:** `stat-arb` (`C:\Users\sourg\Desktop\Programing\stat-arb`)  
**Prerequisite Input:** Stage 2B accepted event store (`stage2b_run2/reconstructed_market.sqlite`, `stage2b-1.0.2`, SHA-256 `68856EDA88420272CB6D7317D30C504B2FFBC5537F9A631B77EB633C1550389D`)  
**Scope:** Causal observational cross-exchange opportunity economics only. Does **not** simulate maker fills, queue position, order arrival latency, inventory constraints, or rebalancing transfers, and does **not** establish executable profitability.

> **v1.0.2–v1.0.3 Updates (Checkpoints 018–019):** Added fail-fast startup abort (`SCR2C-005`), paired delay denominator columns `delayed_bps_count` + `mean_initial_bps_conditional` (`SCR2C-006`), and production SHA-256-authorized `ISS-008` exception manifest verification (`SCR2C-007`: pinned `519F06EF...`, exact `stage2c_run1` binding, explicit NULL-key presence, `len == 1`, `defect_category`/`downstream_handling` checks, strict production-vs-synthetic separation, and resolved-usable vs. resolved-unusable downstream availability breakdown).

---

## 1. Read-Only Startup Baseline & `ISS-008` Verification

Before streaming any `book_events`, `ws_screen.py` opens the SQLite database strictly read-only (`file:<db_path>?mode=ro`, `uri=True`) and executes `verify_iss008_and_baseline()`:

1. **Stage 2B Baseline Validation (`--preset primary-7d`):**
   - Verifies `RECONSTRUCT_COMPLETE.json` (`status == "completed"`, `overall_stage2b_readiness == "PASS_WITH_DOCUMENTED_LIMITATIONS"`, `reconstruct_version == "stage2b-1.0.2"`).
   - Verifies SQLite `metadata` (`schema_version == "stage2b_event_store_v1"`, `reconstruct_version == "stage2b-1.0.2"`, exact `script_sha256 == 68856EDA88420272CB6D7317D30C504B2FFBC5537F9A631B77EB633C1550389D`, `session_id == "20261130T221111Z_p3972_ec29bbc6"`, `decimal_prec == "28"`, `decimal_rounding == "ROUND_HALF_EVEN"`).
   - Verifies all 8 source archive `(part, day, sha256)` entries in `metadata["source_archives_json"]` and, when present, in sibling `reconstruction_report.json` (`script_sha256`, `session_id`, `physical_input.archives`).
   - Verifies exact persisted row counts (`book_events == 2,350,588`, `live_trades == 1,074,376`, `validity_intervals == 168`).
2. **Frozen Reconstruction Invariant (`event_index = 0`):**
   - Verified from frozen `ws_reconstruct.py`: every `book_obs` row is emitted at `event_index = 0` (only multi-channel lifecycle invalidations emit `event_index > 0`).
   - Startup check verifies `COUNT(*) WHERE event_kind = 'book_obs' AND channel IN ('l2_data', 'bbo-tbt') AND event_index != 0 == 0`.
   - Unknown venue values in `book_events` and `live_trades` (`venue NOT IN ('coinbase', 'okx_us')`) are counted explicitly and fail `ISS-008` rather than defaulting to OKX.
3. **Non-Null `live_trades.book_seq` Join Verification:**
   - Single `LEFT JOIN` against `book_events be ON be.seq = lt.book_seq AND be.event_index = 0` (SQLite query plan: `SCAN lt` + `SEARCH be USING INDEX sqlite_autoindex_book_events_1 (seq=? AND event_index=?)`) checking existence, `event_kind = 'book_obs'`, venue, expected channel (`l2_data` / `bbo-tbt`), `conn_gen`, strict causal `lt.book_seq < lt.seq`, `be.t_mono_ns <= lt.t_mono_ns`, validity, and price reconciliation.
4. **Null `live_trades.book_seq` Classification:**
   - Distinguishes `null_refs_legitimate_unavailable` from three unexpected defect classes:
     - `null_refs_unexpected_valid`: `book_indep_valid == 1`.
     - `null_refs_unexpected_ref_price`: persisted `book_norm_bid_px`, `book_norm_ask_px`, or `book_conn_gen` is non-null.
     - `null_refs_unexpected_prior_valid_book`: PK backward seek (`SELECT seq, conn_gen, event_kind, indep_valid FROM book_events WHERE seq < ? AND venue = ? AND channel = ? ORDER BY seq DESC, event_index DESC LIMIT 1`) finds an immediately preceding `book_obs` with `indep_valid == 1` in the same `conn_gen` and no intervening invalidation (zero unindexed correlated subqueries).
   - Any defect blocks `iss008_reference_integrity` and `overall_stage2c_readiness`.

---

## 2. Reciprocal Normalization & Multi-Level Depth Walk

- **Coinbase (`USDT-USDC`):** Native price is USDC per 1 USDT; native quantity is USDT.
  - `walk_coinbase_usdt_levels(levels, target_usdt)` consumes exact USDT size across price levels with partial final-level consumption and returns total USDC paid/received (`None` if insufficient depth).
- **OKX US (`USDC-USDT`):** Native price $P_{\text{okx}}$ is USDT per 1 USDC; native quantity $Q_{\text{usdc}}$ is USDC.
  - Each level supplies $Q_{\text{usdt}} = Q_{\text{usdc}} \times P_{\text{okx}}$ USDT at an effective USDC-per-USDT rate of $1 / P_{\text{okx}}$.
  - `walk_okx_usdc_usdt_levels_for_usdt(levels, target_usdt)` walks OKX levels in **original OKX units** (no premature price rounding, exact partial final-level `take_usdc = remaining_usdt / P_okx`), returning exact total USDC spent or received (`None` if cumulative depth `< target_usdt`; never extrapolates beyond available levels).
  - **OKX BBO vs. `books5` separation:** `bbo` mode uses `bbo-tbt` top-of-book only; `depth5` mode uses `books5` top-5 levels. Both are reported separately across all trade sizes (`$100, $500, $1,000, $2,500, $5,000, $10,000` USDT).

---

## 3. Exact Per-Leg Quote-Currency (USDC) Fee Model

All economics are evaluated in `Decimal` (`prec=28`, `ROUND_HALF_EVEN`) using explicit per-leg quote-currency (USDC) fee deductions — never approximate basis-point subtraction:

- Let $C_{\text{buy}}$ (`usdc_paid`) be gross USDC paid to acquire $Q$ USDT on the buy venue (fee $f_{\text{buy}}$ in bps).
- Let $R_{\text{sell}}$ (`usdc_received`) be gross USDC received for selling $Q$ USDT on the sell venue (fee $f_{\text{sell}}$ in bps).
- **Gross profit (USDC):** $\Pi_{\text{gross}} = R_{\text{sell}} - C_{\text{buy}}$.
- **Buy-leg fee (USDC):** $F_{\text{buy}} = C_{\text{buy}} \cdot (f_{\text{buy}} / 10{,}000)$.
- **Sell-leg fee (USDC):** $F_{\text{sell}} = R_{\text{sell}} \cdot (f_{\text{sell}} / 10{,}000)$.
- **Exact net profit (USDC):** $\Pi_{\text{net}} = \Pi_{\text{gross}} - F_{\text{buy}} - F_{\text{sell}}$.
- **Exact net return (bps, on gross buy outlay):**
  $$\text{net\_bps} = \frac{\Pi_{\text{net}}}{C_{\text{buy}}} \times 10{,}000$$

> **Provisional Assumption (`ISS-001`):** This model assumes fees are billed in quote currency (USDC) at the scenario rate. Actual API fee tiers and fee-settlement currency conventions remain unverified.

### Four Fully Specified Fee Scenarios

| Scenario | CB Maker | CB Taker | OKX Maker | OKX Taker | Purpose |
|---|---:|---:|---:|---:|---|
| `zero_fee_gross` | 0.000% | 0.000% | 0.000% | 0.000% | Frictionless gross reference |
| `provisional_base` | 0.000% | 0.001% (0.1 bp) | 0.000% | 0.000% | Owner UI-confirmed base rates |
| `conservative_okx_1bp` | 0.000% | 0.001% (0.1 bp) | 0.000% | 0.010% (1.0 bp) | Stress if OKX API taker is 1 bp |
| `stress_maker_taker` | 0.005% (0.5 bp) | 0.010% (1.0 bp) | 0.005% (0.5 bp) | 0.010% (1.0 bp) | Adverse fee stress |

### Worked Example (`taker_buy_cb_sell_okx`, `$1,000` USDT, `provisional_base`)

- Coinbase ask = `0.9990` USDC/USDT $\Rightarrow C_{\text{buy}} = 999.000000$ USDC; $f_{\text{buy}} = 0.1$ bp $\Rightarrow F_{\text{buy}} = 0.009990$ USDC.
- OKX ask = `1.00080` USDT/USDC $\Rightarrow R_{\text{sell}} = 1000 / 1.00080 = 999.2006394884092725819344524$ USDC; $f_{\text{sell}} = 0 \Rightarrow F_{\text{sell}} = 0$.
- $\Pi_{\text{net}} = (999.200639488... - 999.000000) - 0.009990 = 0.1906494884...$ USDC; $\text{net\_bps} = (0.1906494884... / 999.000000) \times 10{,}000 = 1.908403...$ bps. When a sell-leg fee is also nonzero (e.g., `conservative_okx_1bp` with $f_{\text{sell}} = 1.0$ bp), $F_{\text{sell}} = R_{\text{sell}} \cdot 10^{-4} \neq C_{\text{buy}} \cdot 10^{-4}$, so exact per-leg USDC deduction diverges from naive `gross_bps - (f_buy + f_sell)`.

---

## 4. Strategy Directions & Maker-Taker Semantics

1. `taker_buy_cb_sell_okx`: Taker buy USDT at Coinbase ask; taker sell USDT into OKX ask (buying USDC on OKX).
2. `taker_buy_okx_sell_cb`: Taker buy USDT into OKX bid (selling USDC on OKX); taker sell USDT at Coinbase bid.
3. `hyp_make_cb_bid_sell_okx`: **Hypothetical** passive maker buy at Coinbase best bid, conditioned on an immediate OKX taker hedge.
4. `hyp_make_cb_ask_buy_okx`: **Hypothetical** passive maker sell at Coinbase best ask, conditioned on an immediate OKX taker hedge.

**Maker-Taker Liquidity Rule:** For `hyp_make_*`, Coinbase same-side displayed touch quantity is recorded strictly as **queue/depth context**, never as a fill-capacity cap for a hypothetical resting maker order. Liquidity eligibility for `hyp_make_*` requires only a valid Coinbase resting touch price plus sufficient **OKX hedge-leg depth** for the target USDT size.

---

## 5. Causal Episodes, 7-Way Time Partition, and Execution-Delay Semantics

### 7-Way Mutually Exclusive Elapsed-Time Partition

Every nanosecond of `[first_mono_ns, win_end_ns]` is assigned to exactly one of seven mutually exclusive states per scenario:
1. `structural_invalid_ns`
2. `recorder_invalid_ns`
3. `unknown_ns`
4. `freshness_excluded_ns`
5. `insufficient_liq_ns`
6. `non_positive_ns`
7. `positive_ns`

Conservation is enforced across all scenarios (`partition_mismatches == 0` required for `episode_and_time_accounting_integrity = PASS`). Freshness expiration inside an inter-event interval `[t0_ns, t1_ns]` splits the segment at the exact causal expiration timestamp `exp_ns = min(cb_obs, okx_obs) + H` and closes any open episode at `exp_ns` with reason `freshness_expired`.

### Execution-Delay Sensitivity (`0, 25, 50, 100, 150, 250, 500 ms`)

- **Strict Causal Boundary Convention:**
  - `0 ms` delay is evaluated immediately **after** applying the triggering `(seq, event_index)` row.
  - Positive delays $d > 0$ are scheduled on a min-heap at `eval_mono_ns = trig_mono_ns + d * 1_000_000` and popped/evaluated for all `eval_mono_ns <= next_event.t_mono_ns` **strictly before** mutating book state with `next_event` (zero lookahead).
- **Six Mutually Exclusive Delay Outcomes:**
  1. `continuously_surviving`: positive at `eval_mono_ns`, episode never closed/invalidated/expired in between, and both venues remain in the same `conn_gen`.
  2. `reopened_positive_at_eval`: positive at `eval_mono_ns`, but the original episode closed or experienced a `conn_gen` change before reopening.
  3. `no_longer_positive`: valid, fresh, liquid at `eval_mono_ns`, but `net_bps <= 0`.
  4. `insufficient_liquidity`: valid and fresh at `eval_mono_ns`, but insufficient depth.
  5. `invalid_or_stale`: book invalid or freshness exceeded at `eval_mono_ns`.
  6. `beyond_recording_window`: `eval_mono_ns > win_end_ns`.
- **Maker Delay Variants:** Reported separately for `fixed_orig_maker_px` (original resting CB limit price vs. delayed OKX hedge book) and `repriced_cb_touch_px` (current CB touch vs. delayed OKX hedge book).
- **Memory Bound:** Pending delay queue is capped at `MAX_PENDING_DELAY_EVALS = 50,000`; any overflow increments `pending_delay_overflow` and fails `execution_delay_integrity` rather than silently dropping evaluations or growing unboundedly.

---

## 6. Complexity & Exact Algebraic Factorization

A naive implementation evaluating all `3,456` scenarios (`4 dirs × 2 book_modes × 6 sizes × 4 fees × 2 CB-age modes × 9 freshness thresholds`) on every one of `2,350,588` events would perform `~8.12 × 10^9` inner evaluations.

`ws_screen.py` uses **exact, 100% lossless algebraic factorization** (verified to the nanosecond against a brute-force reference in `test_18`):
- Economics are computed only when the affected book stream's state changes (`_recompute_mode(bm)`), computing at most `4 × 6 = 24` base walks and `96` fee evaluations per changed mode.
- Time-partition buckets independent of `(dir, size, fee)` are accumulated in shared per-`(bm)`, per-`(bm, cba)`, and per-`(bm, cba, fl)` counters (`<= 36` counters).
- Illiquidity is tracked per `(d, bm, sz_s, cba, fl)` only for currently illiquid `(d, sz_s)` pairs.
- Positive duration and episode transitions touch only currently positive fee keys `positive_fee_keys[bm]` and currently open episodes `active_eps_by_mode[bm]`.
- At finalization, `non_positive_ns = shared_eligible_fresh_ns - insufficient_liq_ns - positive_ns` is materialized exactly for every scenario and checked for `>= 0` and exact conservation against `total_window_ns`.
- Non-override delay evaluations (`taker` and `repriced_cb_touch_px`) reuse the current cached `fee_econ[(d, bm, sz_s, fn)]` directly without redundant depth walks.

---

## 7. Lightweight Synthetic Performance Measurements & Run1 Estimates

Measured offline in `TempDir` across the full `3,456`-scenario grid + `7` execution delays (zero access to `E:`):

| Synthetic Workload | Events | Wall Time | Measured Rate | Peak RSS | Partition Mismatches | Extrapolated `2,350,588` Events |
|---|---:|---:|---:|---:|---:|---:|
| Zero-positive baseline (`0%` positive) | 5,003 | 4.614 s | 1,084.2 ev/s | 38.24 MB | 0 | ~36.1 min |
| Persistent maker-positive (`100%` maker pos) | 5,003 | 9.320 s | 536.8 ev/s | 47.64 MB | 0 | ~73.0 min |
| High-churn stress (`~14%` spike churn, 32k+ eps/500 ev) | 2,003 | 7.698 s | 260.2 ev/s | 48.75 MB | 0 | ~150.6 min |

**Extrapolation Limitations & `stage2c_run1` Resource Estimates:**
- Real runtime on `E:\stat-arb-data\research\stage2b_run2\reconstructed_market.sqlite` (`2.26 GB`) depends on: (a) `ISS-008` startup join across `1,074,376` `live_trades` and `2,350,588` `book_events` (~30–120 s depending on `E:` I/O cache), (b) real `books5` JSON parsing frequency, and (c) real positive-spread duty cycle and episode churn density.
- **Estimated `stage2c_run1` budget:** ~`35–90 min` wall time (single CPU core), `< 150 MB` peak RAM, `< 15 MB` output disk space in `E:\stat-arb-data\research\stage2c_run1` (`screen_report.json`, `sensitivity_grid.csv`, `execution_delay_sensitivity.csv`, `daily_opportunities.csv`, `representative_episodes.json`, `SCREEN_COMPLETE.json`).
