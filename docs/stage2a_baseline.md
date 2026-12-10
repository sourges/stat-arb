# Stage 2A Baseline — Seven-Day Coinbase–OKX Dataset Integrity Audit

**Date:** December 9, 2026  
**Repository:** `stat-arb`  
**Frozen Recorder Commit:** `cd4f10074c6082d47dca84b38beb9bcc3035abcd` (`ws_record.py`, unchanged)  
**Stage 2A Auditor:** `ws_audit.py` (`stage2a-1.1.1`)  
**Auditor SHA-256:** `36646DEDA49E3B3B9A087D3B0E7A7FCF5EAFC2B798C9DB65C11FFF25E907208B`  
**Formal Stage 2A Verdict:** **`PASS_WITH_DOCUMENTED_LIMITATIONS`** (independently reviewed, Checkpoint 007)

---

## 1. Preserved Dataset & Audit Artifacts

- **Raw recording directory (immutable):** `E:\stat-arb-data\cb_okx_7d`
- **Primary session ID:** `20261130T221111Z_p3972_ec29bbc6`
- **External summary:** `summary_20261130T221111Z.json` (SHA-256: `3E48E2B854F13FD62E6F1CE6554F830F3ED1C8585E7F4DF0395D161B030B7A75`)
- **Stage 2A Run1 (preserved):** `E:\stat-arb-data\research\stage2a_run1` (`stage2a-1.1.0`, `trade_dedup.sqlite`: `116,682,752 B`)
- **Stage 2A Run2 (authoritative baseline):** `E:\stat-arb-data\research\stage2a_run2` (`stage2a-1.1.1`, `trade_dedup.sqlite`: `116,682,752 B`)
- **Independently reviewed results archive:** `stat-arb-stage2a-run2-results-20261209.zip` (`14,400 B`, SHA-256: `DB2B3146741F5BD22132A5C8005FB5E53CDE1666FA046BF5C96D12FCC8ABA87E`)

### Primary Archive Manifest (`part001`–`part008`, all `gzip_crc_ok = true`)

| Part | UTC Day | Lines | Seq Range | Compressed (B) | Decompressed (B) | SHA-256 |
|---:|---|---:|---|---:|---:|---|
| 1 | 2026-11-30 | 28,509 | `1..28509` | 1,156,112 | 15,064,805 | `5E76BF4FB7C903535C11928E91E03D610C915E1B335CBED69A62D5BA958763C3` |
| 2 | 2026-12-01 | 403,174 | `28510..431683` | 15,705,823 | 211,760,636 | `B9F70DDB07C97EBD086F217288A1D86FCA2BD497F7C1351AEC2DC78FC1B84CF7` |
| 3 | 2026-12-02 | 363,848 | `431684..795531` | 14,468,775 | 189,875,305 | `754E255347D3671D164FFD1C0561263C6D7F707DDF94ABA4249676AC9F897AE8` |
| 4 | 2026-12-03 | 775,956 | `795532..1571487` | 29,637,369 | 414,156,027 | `2B5E0E54A1381CEB1DED5E7CC54FC56BFD71C17731257150786B0F3969A383D5` |
| 5 | 2026-12-04 | 826,653 | `1571488..2398140` | 31,483,844 | 438,569,776 | `FE59F5F3E66E368B6A6359D432F4C71DC7146DD0A1F3A8B29CBE9F06F5B4A1D1` |
| 6 | 2026-12-05 | 692,149 | `2398141..3090289` | 26,222,346 | 372,119,296 | `FA2F8CBEF6580600533F0D5BDE6C35DB6752D9C54B7D457F4051B99D2FFF6C3A` |
| 7 | 2026-12-06 | 493,482 | `3090290..3583771` | 18,892,265 | 262,501,833 | `69171D36BA67ABDC0D5498166C50DC76438A3B333428CE992DFCF39E3BD09271` |
| 8 | 2026-12-07 | 490,446 | `3583772..4074217` | 18,896,148 | 265,842,850 | `8887A0E441E7050A8A4063F0F593E0DA335C60A93A84A7A77D7471FC9F7AEBAE` |
| **Total** | **8 parts** | **4,074,217** | **`1..4074217`** | **156,462,682** | **2,169,890,528** | *(4 pre-launch non-primary files excluded cleanly)* |

---

## 2. Final Acceptance Gate Results (`stage2a_run2`)

- **Physical archive integrity:** `PASS` (`0` manifest/gzip/malformed/oversized/session-ID errors)
- **Record & sequence integrity:** `PASS` (`0` local/cross-archive seq breaks, `0` monotonic regressions, `0` unlogged CB/OKX sequence violations, `0` exchange timestamp regressions)
- **Lifecycle coverage adequacy (`>= 99.0%`):** `PASS`
  - Simultaneous usable book (exact interval intersection): **`604,693.9853s` (`99.9825%`)**
  - Coinbase: connected `99.9900%`, usable `99.9898%`, unknown `0.0s`, `26` reconnects (`21 eof`, `3 recv_error`, `2 init_timeout` after previously usable state), `69` snapshot recoveries (`42` repeated).
  - OKX US: connected `99.9930%`, usable `99.9922%`, unknown `0.0s`, `16` reconnects (`13 eof`, `3 recv_error`, `0 init_timeout`), `34` snapshot recoveries.
  - Overlapping outages: `1` (`2.1899s`, `2026-12-02T10:24:22.9Z`).
- **Summary reconciliation:** `PASS` (`0` unexplained mismatches; exact `2,665 B` pre-/post-compression `recorder_stop` byte delta).
- **Exact trade deduplication:**
  - Coinbase (`USDT-USDC`, maker side): `116,500` unique live trades (`129` snapshot-only, `6,735` snapshot+live, `4,900` live dups, `0` payload conflicts; bounded-cache dups `12,371` exact match; initial snapshots `7,600` exact match).
  - OKX US (`USDC-USDT`, taker side): `957,876` unique live trades (`0` dups, `0` conflicts; `1,267,934` underlying executions across `957,876` records, `83,117` with `count > 1`, `max_count = 67`).
- **Execution telemetry:** Runtime `208.091s`, measured peak RSS `38.95 MB` (`peak_rss_error: null`), SQLite DB `116,682,752 B`.
- **Run1 vs. Run2 invariance:** All 8 archive hashes, physical/sequence/trade/coverage numbers, and CSV outputs matched bit-for-bit; only the 4 targeted Checkpoint 005 fixes (`AUD-008`–`AUD-011`) changed.
- **Test suite:** `152 / 152` tests passing (`tests/test_ws_audit.py`: `23` tests) + `10 / 10` offline mutation proofs proven.

---

## 3. Anomaly Resolution & Retained Acceptance Limitations

- **`ISS-004` resolved:** OKX `parse_error` (`seq 186018`) was caused by `seq 186017` (`{"event":"notice","msg":"The connection will soon be closed for a service upgrade. Please reconnect.","code":"64008","connId":"f50a1034"}`), an OKX v5 advance control notice (`63.48s` before peer TCP `eof`, `2.7058s` outage). Deferred recorder hardening is tracked as `REC-002`. This does **not** establish zero upstream market-data loss.
- **`REC-001` open for Stage 2B:** Two mid-connection Coinbase `init_timeout` events (`2026-12-01T15:17:15Z` gen `3` and `17:52:22Z` gen `5`) after previously usable state must be investigated via independent L2 replay in Stage 2B.
- **Retained limitations (see `docs/issues.md`):**
  - Stage 2A validates recording integrity only — it does **not** establish executable or profitable arbitrage.
  - Cumulative monotonic-vs-UTC divergence (`+10.7488s`, `5` UTC regressions `< 178 ms`; root cause unverified) requires using `t_mono_ns` for intra-session timing.
  - Exchange-to-local offsets (`CB 16.51 ms`, `OKX 113.76 ms` mean) are not independently measured network or execution latency.
  - Lifecycle-derived coverage does not establish continuous book freshness, non-crossed depth, or absence of silent OKX upstream drops (`LIM-002`).
  - API fee eligibility (`ISS-001`), transfer/rebalancing costs (`ISS-002`), and Coinbase `limit_only` TIF compatibility (`ISS-007`) remain open.
