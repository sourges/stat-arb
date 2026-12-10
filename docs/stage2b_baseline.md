# Stage 2B Baseline — Seven-Day Causal Order-Book & Trade Reconstruction

**Date:** December 9, 2026  
**Repository:** `stat-arb`  
**Frozen Recorder Commit:** `cd4f10074c6082d47dca84b38beb9bcc3035abcd` (`ws_record.py`, unchanged)  
**Stage 2A Baseline Auditor:** `ws_audit.py` (`stage2a-1.1.1`, unchanged)  
**Stage 2B Reconstructor:** `ws_reconstruct.py` (`stage2b-1.0.2`, schema `stage2b_event_store_v1`)  
**Reconstructor SHA-256:** `68856EDA88420272CB6D7317D30C504B2FFBC5537F9A631B77EB633C1550389D`  
**Formal Stage 2B Verdict:** **`PASS_WITH_DOCUMENTED_LIMITATIONS`** (independently signed off, Checkpoint 013)

---

## 1. Preserved Dataset & Event-Store Artifacts

- **Raw recording directory (immutable):** `E:\stat-arb-data\cb_okx_7d` (`session_id = 20261130T221111Z_p3972_ec29bbc6`, 8 `.jsonl.gz` parts verified against Stage 2A SHA-256 hashes, `4,074,217` records, `2,169,890,528 B` decompressed).
- **Stage 2B Run1 (preserved):** `E:\stat-arb-data\research\stage2b_run1` (`stage2b-1.0.1`, `reconstructed_market.sqlite`: `2,258,989,056 B`).
- **Stage 2B Run2 (authoritative baseline):** `E:\stat-arb-data\research\stage2b_run2` (`stage2b-1.0.2`, `reconstructed_market.sqlite`: `2,258,989,056 B`).
- **Independently reviewed results archive:** `stat-arb-stage2b-run2-results-20261209.zip` (`11,731 B`, SHA-256: `256652231212DD3BD6C1E01DAF12E9930E7A84E0D7259828B520596B3C3C1A1A`).
- *(Note: Run1 and Run2 matched across all 12 report/parity/count checks, including identical SQLite row counts; raw SQLite files were not byte-compared and are not claimed to be byte-identical.)*

---

## 2. Final Acceptance Gate Results (`stage2b_run2`)

All **7 / 7** gates reported `PASS`:
- `physical_input_integrity`: `PASS` (`0` hash/gzip/malformed/oversized/seq/mono errors)
- `reconstruction_integrity`: `PASS` (`0` crossed, `0` malformed, `0` seq gaps/regressions)
- `causal_observation_integrity`: `PASS` (`0` non-causal trade-to-book references)
- `trade_and_channel_parity`: `PASS` (`116,500` CB unique live trades, `957,876` OKX unique live trades, exact channel counts)
- `normalization_integrity`: `PASS` (`prec=28, ROUND_HALF_EVEN`, `0` order violations, `max_observed_roundtrip_rel_err = 0`)
- `event_store_integrity`: `PASS` (`PRAGMA quick_check = ok`, `2,350,588` `book_events` = `2,350,342` `book_obs` + `246` lifecycle, `1,074,376` `live_trades`, `168` `validity_intervals`, all metadata & 4 indexes verified)
- `independent_validity_and_rec001`: `PASS` (`0` gate errors, `partition_invariant_ok = True`)

---

## 3. Independent Validity, Freshness & Channel Consistency

- **Window (`recorder_start_to_recorder_stop`):** `2026-11-30T22:11:11.856248Z` → `2026-12-07T22:11:01.134782Z` (`604,800.0273s`, `0` post-stop records).
- **Structural validity & partition:** Coinbase `99.9898%`, OKX `bbo-tbt` `99.9922%`, OKX `books5` `99.9922%`, Simultaneous BBO `99.9825%`, `unknown_s = 0.0s` on both venues, `partition_invariant_ok = True`, independent vs. recorder disagreement `0.108s` (CB) / `0.0081s` (OKX).
- **Time-weighted freshness coverage (descriptive only):**
  - `cb_l2_any`: `100ms 3.77%`, `1s 20.18%`, `5s 52.83%`, `30s 90.85%`, `inf 99.99%` (`p50 <= 5s`, `p95 <= 60s`).
  - `cb_l2_touch`: `100ms 2.10%`, `1s 12.15%`, `5s 34.05%`, `30s 73.73%`, `inf 99.99%` (`p50 <= 30s`, `p95 <= 300s`).
  - `okx_bbo`: `100ms 12.88%`, `1s 59.97%`, `5s 94.24%`, `30s 99.97%`, `inf 99.99%` (`p50 <= 1s`, `p95 <= 10s`).
  - `simul_bbo_indep_any`: `100ms 0.69%`, `1s 13.44%`, `5s 50.41%`, `30s 90.82%`, `inf 99.98%` (peaked at `22.05%` / `68.30%` on Dec 3–4).
- **OKX `bbo-tbt` vs. `books5` (`2,099,630` comparisons):** Contemporaneous (`<= 5 ms`, `103,982` pairs) bid/ask price agreement `99.9865%` / `99.9885%`; asynchronous (`1,995,648` pairs) `98.1335%` / `98.1329%`.

---

## 4. `REC-001` Resolution Summary

- **Incident 1 (`seq 283276`, `2026-12-01T15:17:15.099940Z`, gen `3`):** `81` zero-quantity `l2_data` updates emptied all `28` bid / `53` ask levels (`confirmed_structural_invalidity`, `reconstruction_integrity = True`). Structural recovery on gen `4` snapshot `seq 283300` (`2.584566s`); full conservative recovery on `sub_ack` `seq 283306` (`2.586850s`, `post_buffer_truncated = False`).
- **Incident 2 (`seq 337661`, `2026-12-01T17:52:22.702485Z`, gen `5`):** `80` zero-quantity `l2_data` updates emptied all `29` bid / `51` ask levels (`confirmed_structural_invalidity`, `reconstruction_integrity = True`). Structural recovery on gen `6` snapshot `seq 337673` (`2.505267s`); full conservative recovery on `sub_ack` `seq 337679` (`2.506928s`, `post_buffer_truncated = False`).
- *Retained caveat:* Establishes recorded-feed / reconstructed-book emptiness only — does not prove the exchange matching engine was empty, and Coinbase's reason for emitting full-book deletion updates remains unknown.

---

## 5. Measured Resource Usage (`stage2b_run2`) & Remaining Limitations

- **Runtime:** `763.942s` (`5,333.1 records/s`) | **Peak RSS:** `181.93 MB` | **SQLite DB:** `2,258,989,056 B` (`2.10 GiB`, `0` WAL/tmp files) | **Test suite:** `170 / 170` passing + `11 / 11` mutation proofs.
- **Remaining limitations & open issues (`docs/issues.md`):**
  - `ISS-008` (Open — Stage 2C prerequisite): Verify every non-null `live_trades.book_seq` resolves unambiguously to an existing `book_events` row matching `(venue, channel, conn_gen)`.
  - `ISS-001` (API fees), `ISS-002` (rebalancing), `ISS-003`/`LIM-007` (local vs. exchange timing & unverified `+10.7488s` mono-vs-UTC divergence), `ISS-005` (opposite trade sides), `ISS-007` (Coinbase `limit_only` TIF), `REC-002` (future OKX notice handling), and `LIM-002`–`LIM-004`.
  - Stage 2B validates causal reconstruction only — it does **not** establish executable or profitable arbitrage.
