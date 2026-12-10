# Stage 2C Baseline — Conditional Acceptance of Observational Screening Results

**Date:** December 9, 2026  
**Repository:** `stat-arb` (`C:\Users\sourg\Desktop\Programing\stat-arb`, `main`)  
**Frozen Recorder:** `ws_record.py` (`cd4f10074c6082d47dca84b38beb9bcc3035abcd`, SHA-256 `AB18A2703D1A4958FE1408DFC1D5D4CECF69DA7B9DF13D79BEDC73323F2B6CED`)  
**Frozen Stage 2B Reconstructor:** `ws_reconstruct.py` (`stage2b-1.0.2`, SHA-256 `68856EDA88420272CB6D7317D30C504B2FFBC5537F9A631B77EB633C1550389D`)  
**Stage 2C Run1 Screener:** `ws_screen.py` (`stage2c-1.0.1`, SHA-256 `2A179A8FEB6482EC4F0F0C9CC56EA533C96B71505273D6E73F4F018010DE8F00`)  
**Stage 2C Post-Closure Screener:** `ws_screen.py` (`stage2c-1.0.3`, fail-fast + SHA-256-authorized exception manifest `SCR2C-007` + conditional delay columns)  
**Approved Exception Manifest SHA-256:** `519F06EFBDCCCDDCD4FC7440C1285F524AA89A9BD9052F6977B72A7FCC8203E5` (`docs/stage2b_run2_iss008_exception_manifest.json`)  
**Original Stage 2C Run1 Verdict:** **`FAIL`** (preserved unchanged in `E:\stat-arb-data\research\stage2c_run1`)  
**Conditional Acceptance Status:** **Observational order-book screening results CONDITIONALLY ACCEPTED** under explicit exception manifest `docs/stage2b_run2_iss008_exception_manifest.json` (Checkpoint 018, Strengthened Option A). **Complete trade-reference integrity is NOT certified** due to 1 confirmed stale-reference row (`REC2B-007`).

---

## 1. Original Run Identity, Artifacts & Seven Passing Gates

- **Authoritative Input Event Store (preserved unchanged):** `E:\stat-arb-data\research\stage2b_run2\reconstructed_market.sqlite` (`2,258,989,056 B`, `session_id = 20261130T221111Z_p3972_ec29bbc6`, 8 verified `.jsonl.gz` parts).
- **Preserved Stage 2C Run1 Directory:** `E:\stat-arb-data\research\stage2c_run1` (`screen_report.json` SHA-256 `C51CA1CE6EE5CAEBA56A29F06FA469249E650D9909DF0AAA970C2B1ED8ADE506`).
- **Independently Verified Results Archive:** `stat-arb-stage2c-run1-results-20261209.zip` (`304,225 B`, SHA-256 `AB07C2EF12BA30731D74F6721931F6F8B0D62BF5AF37C636F087AE4BDD67DABB`).
- **Seven Passing Acceptance Gates (`stage2c_run1`):**
  1. `input_metadata_and_baseline_integrity`: **PASS** (exact `68856EDA...` SHA-256, all 8 source archive hashes, `RECONSTRUCT_COMPLETE.json`, `reconstruction_report.json`, and row counts `2,350,588` / `1,074,376` / `168`).
  2. `causal_screening_integrity`: **PASS** (`0` violations).
  3. `normalization_and_depth_integrity`: **PASS** (`0` norm price, depth order, walk qty, or liquidity monotonicity errors).
  4. `fee_arithmetic_integrity`: **PASS** (`0` fee identity or fee-tier monotonicity errors).
  5. `episode_and_time_accounting_integrity`: **PASS** (`0` partition mismatches across all `3,456` scenarios).
  6. `execution_delay_integrity`: **PASS** (`0` pending delay overflows).
  7. `output_integrity`: **PASS** (`0` output errors).
- **Sole Failed Gate:** `iss008_reference_integrity`: **FAIL** (`missing_or_mismatched_book_ref = 1` out of `1,074,376` live trades; all other `ISS-008` defect counters `= 0`).

---

## 2. Exact `ISS-008` / `REC2B-007` Defect & Conditional Acceptance Rationale

- **Confirmed Offending Row (`live_trades`):** `venue = "okx_us"`, `seq = 1663351`, `trade_index = 0`, `trade_id = "62360676"`, `conn_gen = 11`, `t_utc = 2026-12-04T04:19:43.884507Z`, `book_seq = 1663339` (actual `book_events` gen `10`, `2026-12-04T04:19:40.941153Z`), `book_conn_gen = 11`, `book_indep_valid = 0`, `book_recorder_valid = 0`, `book_norm_bid_px = NULL`, `book_norm_ask_px = NULL`, `book_primary_age_ms = NULL`, `book_secondary_age_ms = NULL`.
- **Root Cause (`REC2B-007`):** `ws_reconstruct.py` (`clear_for_new_gen_or_disconnect()` lines 485–494, 705–716) omitted `self.last_book_seq = None`. Trade `1663351` arrived on OKX gen `11` `34.9 ms` before gen `11`'s first `bbo-tbt` snapshot (`seq = 1663352`), inheriting stale `last_book_seq = 1663339` from gen `10` paired with `conn_gen = 11`.
- **Exception Manifest:** `docs/stage2b_run2_iss008_exception_manifest.json` (`manifest_version = "iss008_exception_manifest_v1"`), strictly bound to `stage2b_run2` metadata and `stage2c_run1` identity. Requires **exact 14-field match** on this 1 row and `0` unexpected defects.
- **Conditional Acceptance Rationale:** Stage 2C (`ws_screen.py`) consumes **only `book_events` and `validity_intervals`** during screening and never reads `live_trades`. The defect is strictly isolated to two reference columns on 1 single `live_trades` row already flagged `book_indep_valid = 0` with `NULL` prices/ages. Therefore, all `stage2c_run1` observational order-book screening metrics are mathematically unaffected and conditionally accepted without repeating the 122-minute screening run.

---

## 3. Execution Telemetry & Window Boundaries (`LIM-008`)

- **Runtime:** `7,314.064 s` (`121.90 min`) total (`50.842 s` `ISS-008` startup + `7,263.222 s` screening loop).
- **Throughput:** `321.4 events/s` overall (`2,350,588` `book_events` across `3,456` scenarios + `7` delays).
- **Peak RSS:** `85.02 MB` | **Pending delay overflows:** `0`.
- **Recording Boundaries (`LIM-008`):** Stage 2B spans `recorder_start` (`seq=1`) to `recorder_stop` (`seq=4,074,217`) = **`604,800.0273 s`**. Stage 2C spans `first book_event` (`seq=2`) to `last book_event / max validity_interval end` (`seq=4,074,216`) = **`604,799.9815 s`**. The **`45.80 ms`** difference (`42.08 ms` at start + `3.72 ms` at end) occurred while neither venue had an open connection or valid book; the two windows are preserved as distinct exact durations.

---

## 4. Provisional Observational Economic Findings (`stage2c_run1`)

> **Disclaimer:** Observational 7-day sample (`Nov 30 – Dec 7, 2026`) only. Hypothetical maker opportunities (`hyp_make_*`) assume a hypothetical passive fill at Coinbase touch and do **not** represent executable fills, queue priority, or realized profits.

- **Directional Asymmetry & Inventory Imbalance:** Coinbase `USDT-USDC` traded systematically slightly cheaper than OKX `USDC-USDT` reciprocal across all 8 calendar days (`$1,000` BBO, `provisional_base`, `inf` freshness):
  - `taker_buy_cb_sell_okx`: `54.70%` positive (`5,385` eps, TW positive mean `0.400 bps`, overall TW mean `+0.046 bps`, max `2.928 bps`); `depth5`: `56.67%` positive, `0.00%` illiquid.
  - `taker_buy_okx_sell_cb`: `1.81%` positive (`358` eps, TW positive mean `0.668 bps`, overall TW mean `-1.358 bps`, max `6.790 bps`; `0%` on Nov 30–Dec 2, concentrated Dec 3–7).
  - `hyp_make_cb_bid_sell_okx`: `94.65%` positive (`7,293` eps, TW positive mean `1.202 bps`, overall TW mean `+1.154 bps`, max `6.535 bps`).
  - `hyp_make_cb_ask_buy_okx`: `24.43%` positive (`2,535` eps, TW positive mean `0.442 bps`, overall TW mean `-0.255 bps`, max `7.892 bps`).
  - **Implication:** Any one-sided capture (buying USDT on Coinbase, selling USDT on OKX) will rapidly deplete Coinbase USDC and OKX USDT, making low-cost cross-exchange rebalancing (`ISS-002`) a first-order economic constraint.
- **Decisive Fee Sensitivity (`ISS-001`):** Under `conservative_okx_1bp` (if OKX API taker is `1.0 bp` instead of `0%`), `taker_buy_cb_sell_okx` collapses from `54.70%` to `2.45%` and `hyp_make_cb_ask_buy_okx` from `24.43%` to `2.09%`, while `hyp_make_cb_bid_sell_okx` drops from `94.65%` to `64.74%` (`0.446 bps` TW mean).
- **Freshness & Execution-Delay Sensitivity:** Conditional positive rates remain stable across freshness thresholds (`52.3%–54.7%` for `taker_buy_cb_sell_okx`), while total-window % scales with simultaneous quote-freshness coverage. At `500 ms` delay on BBO (`$1,000`, `provisional_base`), continuous survival is `70.8%–77.9%` (`+8.2%–9.0%` reopened), with BBO top-of-book liquidity flickering (`10.6%–20.1%`) dominating price reversal (`0.11%–3.07%`). *(Note: `stage2c_run1` delay CSV reports unconditional `mean_initial_bps` over `ev_n` alongside paired `mean_decay_bps` over `dcnt`; `stage2c-1.0.2` adds `delayed_bps_count` and `mean_initial_bps_conditional` under `SCR2C-006`.)*

---

## 5. Remaining Limitations & Mandatory Stage 2D Prerequisites

### Retained Open Limitations (`docs/issues.md`)
- `ISS-001` (unverified API fee tiers & settlement currency — highest-impact economic unknown), `ISS-002` (rebalancing networks, minimums, and latency), `ISS-003`/`LIM-007` (local vs. exchange timing), `ISS-005` (opposite trade-side conventions), `ISS-007` (Coinbase `limit_only` marketable-limit TIF), `REC-002`, `REC2B-007`, and `LIM-001`–`LIM-008`.

### Mandatory Stage 2D Maker-Fill Simulation Safety Requirements (Checkpoint 018 Section 3)
1. **Never use an invalid or cross-generation book reference:** Any `live_trades` row with `book_indep_valid == 0` or `book_conn_gen != book_events.conn_gen` MUST have its book reference treated as unavailable (`None`).
2. **Explicit handling of `REC2B-007` row `(seq=1663351, trade_index=0)`:** Treat trade `62360676` as having no usable associated book, while **preserving the trade itself** in the recorded trade population.
3. **No fills against invalid books:** Never use trade `1663351` (or any trade during an invalid book interval) as evidence of a simulated fill against an invalid book.
4. **Generation-boundary order lifecycle:** Prevent pending simulated maker orders from carrying across invalid connection generations without an explicitly modeled disconnect/cancel/re-post lifecycle.
5. **Receipt-time book validity (Checkpoint 019 Closure Requirement):** Stage 2D must establish book validity **at trade receipt time**, including any intervening lifecycle invalidations (`state_invalid`, `conn_close`, or generation transitions) between `book_seq` and `trade.seq`. Reference existence and validity at the earlier observation `book_seq` are insufficient.
6. **Original report byte verification (Checkpoint 019 Closure Requirement):** Any future baseline-acceptance verifier must verify the actual on-disk bytes of `stage2c_run1/screen_report.json` against the pinned SHA-256 (`C51CA1CE6EE5CAEBA56A29F06FA469249E650D9909DF0AAA970C2B1ED8ADE506`).
