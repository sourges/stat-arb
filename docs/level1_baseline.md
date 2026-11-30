# Level 1 Screening Engine Baseline (`stat-arb`)

- **Repository:** `sourges/stat-arb` (`main`)
- **Base commit:** `5722229bef409e552f4d89a6487b66258ed6ef73` (`5722229 Coinbase 1-minute candles in fetch.py`)
- **Baseline date:** 2026-11-29
- **Status:** Provisional Level 1 opportunity screening baseline (frozen). **Not** an execution simulator; no reported results represent validated executable profitability.

---

## 1. Changed Files Summary

| Status | File | Summary |
|---|---|---|
| Modified | `stats.py` | Added optional `min_periods=None` parameter to `rolling_zscore` (defaults to `window` for backward compatibility). |
| Modified | `backtest.py` | Passes `min_periods = max(2, math.ceil(window * 0.8))` (when `window >= 3`) so single missed minutes do not blank out `z` for the entire rolling window. |
| Modified | `candles.py` | Added `load_ohlcv(path, pair, interval=1, source="coinbase")` returning a regular UTC grid with `NaN` for missing/quiet minutes. |
| Modified | `tests/test_stats.py` | Added `test_min_periods_tolerates_missed_minute`. |
| New | `cb_backtest.py` | Level 1 0%-maker opportunity screening engine (`--mode cex` and `--mode cross`), incorporating P0 A–F corrections and the continuous resting-order model. |
| New | `tests/test_cb_backtest.py` | 26 unit and regression tests covering CEX simulation, forced-exit pricing, MTM drawdown, stale suppression, P0 A–F corrections, and continuous resting-order behavior. |

---

## 2. P0 A–F Corrections & Continuous Resting-Order Model

### P0 Corrections Implemented in `cb_backtest.py`
- **P0-A (Exchange & product identity):** `load_cross_frame()` inspects `PRAGMA table_info(cex_quotes)`, raises `ValueError` if `venue`, `path`, or `product` is missing (no silent path-only fallback), and filters explicitly by `WHERE venue = ? AND path = ? AND product = ?`.
- **P0-B (Quote provenance):** Within each floored 1-minute UTC bucket, `load_cross_frame()` deterministically keeps only the latest recorder round (`ts == max(ts)` per minute; **not** guaranteed complete if any pool failed or was parked), selects per-side winning rows via `idxmax`/`idxmin`, preserves `base_bid_ts`, `base_bid_pool`, `base_ask_ts`, `base_ask_pool`, and keeps missing quote sides as `NaN`. Pools in the same round share collection-start `ts`, which does not imply they executed on the same Base block.
- **P0-C (Chronological simulation):** `simulate_cross()` uses a strict 3-state chronological machine per side (`IDLE -> PENDING_ORDER -> UNHEDGED -> IDLE`). Completed candle `i - 1` is evaluated at minute `i` (`fill_candle_start = times[i-1]`, `fill_candle_end = times[i-1] + 60s`; true intraminute fill time is unknown). Future candle `i + 1` is never inspected during iteration `i`. `rejected_order_resting` is counted separately from `rejected_while_unhedged`.
- **P0-D (Hedge timing):** Rejects `hedge_delay < 1` (`ValueError`) and requires `base_quote_ts >= fill_candle_end + min_hedge_buffer_s` (predetermined primary assumption: `2.0s`). Missing Base quotes, missing timestamps, or too-early quotes never erase a simulated Coinbase fill and never produce a validated hedge; exposure stays `UNHEDGED` until a valid quote arrives (`hedged_delayed`) or remains explicitly `unhedged` at end of test.
- **P0-E (Quantity-consistent P&L):** `_cross_cashflow()` computes exact quote-USD cash flow on `fill_qty = size_usd / (cb_px * quote_usd)` for both `buy_cb` and `sell_cb`, used identically for signal edge and realized modeled P&L (assuming fixed `quote_usd` and nominal dollar-sized Base quotes). CEX `rich` book preserves home-token-A return convention (`(entry_px / exit_px - 1) * 1e4`), approximated in USD via `size_usd`.
- **P0-F (Screening verdicts):** Replaced `WORKS` / `DOESN'T WORK` with pre-registered Level 1 verdicts: `INVALID_DATA`, `UNRESOLVED_EXPOSURE` (distinct from `INVALID_DATA`), `CANDIDATE_FOR_SIM` (`>= 7` days, `>= 10` completed trades, `>= ceil(6/7 * days)` positive days, `mean > 2 * SE`), `REJECTED_BY_SCREEN` (symmetric negative), and `INSUFFICIENT_EVIDENCE` (default).

### Continuous Resting-Order Model (`--cross-order-ttl`)
- **P0 one-candle model (`order_ttl = 1`, default):** Preserved as a reproducible baseline.
- **Continuous resting-order model (`order_ttl > 1`, predetermined comparison `order_ttl = 5`):**
  - Unfilled orders remain active across consecutive eligible candles `[sig_i + 1 .. sig_i + order_ttl]` at their **original resting limit price** (never silently repriced).
  - **Causal signal-deterioration cancellation:** If the resting limit price's edge against minute `i`'s Base quote falls below `min_edge_bp` (or Base quote is missing), cancellation is scheduled for the **end of candle `i`** (`i + 1:00`); the order remains exposed during candle `i` and cancels only if unfilled.
  - Prevents overlapping same-side orders, never evaluates candles preceding order arrival, and preserves all P0 hedge-timing and unhedged-exposure safeguards.

---

## 3. Established Research Configuration Assumptions (Frozen, Not Tuned)

| Parameter | Established Value | Notes |
|---|---|---|
| Primary hedge buffer (`--hedge-buffer-s`) | `2.0s` | Predetermined research assumption (not measured latency) |
| Hedge-buffer sensitivity set | `0, 1, 2, 5, 60` seconds | Evaluated without selecting best performer |
| P0 one-candle order TTL (`--cross-order-ttl`) | `1` minute | Preserved baseline |
| Continuous resting-order TTL (`--cross-order-ttl`) | `5` minutes | Predetermined comparison model |
| Hedge delay (`--hedge-delay`) | `1` minute (`>= 1` required) | `0` rejected as non-causal on minute-floored data |
| Maker fill rule | Strict cross-through (`low < limit_px` / `high > limit_px`) | `--non-strict` disabled |
| Volume filter (`--vol-mult`) | `3.0x` (`vol * close * quote_usd >= 3 * size_usd`) | Coarse full-bar feasibility filter |
| CEX forced-exit assumptions | `taker=1.0 bp`, `spread=1.0 bp`, `slippage=0.5 bp` | Flagged `estimated_forced_exit` when BBO unavailable |
| CEX stale suppression (`--max-stale-min`) | `0` minutes | Requires actual candle on signal minute |
| CEX baseline parameters (`USDT-USDC`) | `window=240` & `720`, `entry=2.0`, `exit=0.0`, `size=$1,000/book` (`$2,000` total), `maker=0.0 bp`, `max_hold=1440m` | Period: `2026-10-26 21:36` → `2026-11-30 00:57 UTC` (34.1 days) |
| Cross baseline parameters | `min_edge=1.0 bp`, `maker=0.0 bp`, `gas=$0.001`, `pools=aero1-ts1,aerov3-ts1,univ3-100`; `CBETH-ETH` at `$100` & `$1,000` (`quote_usd=1650`), `USDT-USDC` at `$1,000` (`quote_usd=1.0`) | Period: `2026-11-25 21:30` → `2026-11-30 00:38 UTC` (4.1 days) |

---

## 4. Historical Baseline Results (Theoretical / Preliminary Only)

### A. CEX Mode (`USDT-USDC`, 34.1 days, `$1,000/book` = `$2,000` total)

| Config | Trades | Win % | Total bp (`$`) | Realized DD | MTM DD (incl. open) | Est. Forced Exits | Verdict |
|---|---:|---:|---:|---:|---:|---:|---|
| `240m / 2.0` | 61 | 56% | `-11.49 bp` (`-$1.15`) | `-22.01 bp` (`-$2.20`) | `-26.52 bp` (`-$2.65`) | 5 | `INSUFFICIENT_EVIDENCE` |
| `720m / 2.0` | 37 | 70% | `+21.04 bp` (`+$2.10`) | `-9.00 bp` (`-$0.90`) | `-16.01 bp` (`-$1.60`) | 2 | `INSUFFICIENT_EVIDENCE` |

### B. Cross-Venue 3-Way Comparison (4.1 days, `hedge_delay=1m`, primary `buffer=2.0s`)

| Pair / Size | Model | Elig Sigs | Orders | Resting Cov% | Fills | Canc / Exp | Rej Rest / Unh | Imm / Del / Unh | Gross bp | Net bp (`$`) | Avg Adv | Verdict |
|---|---|---:|---:|---:|---:|---|---|---|---:|---:|---:|---|
| `CBETH-ETH` `$1k` | Pre-P0 (`0s`) | 3,329 | 3,329 | — | 0 | — | — / 0 | `0 / 0 / 0` | +0.00 | +0.00 (`$0.00`) | — | `NOT ENOUGH EVIDENCE` |
| `CBETH-ETH` `$1k` | P0 1-candle (`2s`) | 3,329 | 1,721 | 28.9% | 0 | `0 / 1721` | `1608 / 0` | `0 / 0 / 0` | +0.00 | +0.00 (`$0.00`) | — | `INSUFFICIENT_EVIDENCE` |
| `CBETH-ETH` `$1k` | Cont TTL=5 (`2s`) | 3,329 | 624 | 52.3% | 0 | `1 / 623` | `2705 / 0` | `0 / 0 / 0` | +0.00 | +0.00 (`$0.00`) | — | `INSUFFICIENT_EVIDENCE` |
| `CBETH-ETH` `$100` | Pre-P0 (`0s`) | 3,157 | 3,157 | — | 4 | — | — / 4* | `4 / 0 / 0` | +15.00 | +14.60 (`+$0.15`) | -0.04 | `NOT ENOUGH EVIDENCE` |
| `CBETH-ETH` `$100` | P0 1-candle (`2s`) | 3,165 | 1,640 | 27.6% | 2 | `0 / 1638` | `1521 / 2` | `0 / 2 / 0` | +7.22 | +7.02 (`+$0.07`) | -0.08 | `INSUFFICIENT_EVIDENCE` |
| `CBETH-ETH` `$100` | Cont TTL=5 (`2s`) | 3,165 | 604 | 50.0% | 5 | `7 / 592` | `2554 / 3` | `2 / 3 / 0` | +14.18 | +13.68 (`+$0.14`) | +0.00 | `INSUFFICIENT_EVIDENCE` |
| `USDT-USDC` `$1k` | Pre-P0 (`0s`) | 5,716 | 5,716 | — | 17 | — | — / 17* | `17 / 0 / 0` | +79.92 | +79.75 (`+$7.98`) | +0.02 | `NOT ENOUGH EVIDENCE` |
| `USDT-USDC` `$1k` | P0 1-candle (`2s`) | 5,750 | 2,871 | 48.3% | 6 | `0 / 2865` | `2868 / 5` | `1 / 5 / 0` | +24.67 | +24.61 (`+$2.46`) | +0.26 | `INSUFFICIENT_EVIDENCE` |
| `USDT-USDC` `$1k` | Cont TTL=5 (`2s`) | 5,750 | 963 | 80.2% | 12 | `3 / 948` | `4764 / 11` | `1 / 11 / 0` | +58.81 | +58.69 (`+$5.87`) | -0.01 | `INSUFFICIENT_EVIDENCE` |

*\*Pre-P0 counted minute `i+1` resting rejections as `rejected_while_unhedged`.*

### C. Hedge-Buffer Sensitivity (`0, 1, 2, 5, 60` seconds)

| Pair / Size | Model | `0s` | `1s` | `2s` (primary) | `5s` | `60s` |
|---|---|---|---|---|---|---|
| `CBETH-ETH` `$1k` | P0 1-candle & Cont TTL=5 | 0 fills | 0 fills | 0 fills | 0 fills | 0 fills |
| `CBETH-ETH` `$100` | P0 1-candle | 2 imm (`+7.03 bp`) | 2 imm (`+7.03 bp`) | 2 del (`+7.02 bp`) | 2 del (`+7.02 bp`) | 2 del (`+7.02 bp`) |
| `CBETH-ETH` `$100` | Cont TTL=5 | 5 imm (`+13.68 bp`) | 5 imm (`+13.68 bp`) | 2 imm / 3 del (`+13.68 bp`) | 5 del (`+13.68 bp`) | 5 del (`+13.68 bp`) |
| `USDT-USDC` `$1k` | P0 1-candle | 8 imm (`+31.66 bp`) | 5 imm / 5 del (`+48.17 bp`) | 1 imm / 5 del (`+24.61 bp`) | 5 del (`+19.79 bp`) | 5 del (`+19.79 bp`) |
| `USDT-USDC` `$1k` | Cont TTL=5 | 15 imm (`+83.50 bp`) | 9 imm / 6 del (`+75.65 bp`) | 1 imm / 11 del (`+58.69 bp`) | 13 del (`+67.62 bp`) | 13 del (`+67.62 bp`) |

---

## 5. Reproducibility Commands & Historical Source Availability

Run from `stat-arb` with venv active (`venv\Scripts\activate`):
```powershell
# Complete test suite (107 tests)
python -m unittest

# CEX baselines
python cb_backtest.py --mode cex --pair USDT-USDC --size 1000 --window 240 --entry 2.0
python cb_backtest.py --mode cex --pair USDT-USDC --size 1000 --window 720 --entry 2.0

# Cross-venue P0 one-candle baselines (primary buffer=2.0s)
python cb_backtest.py --mode cross --pair CBETH-ETH --base-pair cbETH/WETH --size 1000 --quote-usd 1650 --min-edge 1.0 --hedge-delay 1 --hedge-buffer-s 2.0 --cross-order-ttl 1
python cb_backtest.py --mode cross --pair CBETH-ETH --base-pair cbETH/WETH --size 100  --quote-usd 1650 --min-edge 1.0 --hedge-delay 1 --hedge-buffer-s 2.0 --cross-order-ttl 1
python cb_backtest.py --mode cross --pair USDT-USDC --base-pair USDT/USDC  --size 1000 --quote-usd 1.0  --min-edge 1.0 --hedge-delay 1 --hedge-buffer-s 2.0 --cross-order-ttl 1

# Cross-venue continuous resting-order baselines (TTL=5, primary buffer=2.0s; vary --hedge-buffer-s 0, 1, 2, 5, 60)
python cb_backtest.py --mode cross --pair CBETH-ETH --base-pair cbETH/WETH --size 1000 --quote-usd 1650 --min-edge 1.0 --hedge-delay 1 --hedge-buffer-s 2.0 --cross-order-ttl 5
python cb_backtest.py --mode cross --pair CBETH-ETH --base-pair cbETH/WETH --size 100  --quote-usd 1650 --min-edge 1.0 --hedge-delay 1 --hedge-buffer-s 2.0 --cross-order-ttl 5
python cb_backtest.py --mode cross --pair USDT-USDC --base-pair USDT/USDC  --size 1000 --quote-usd 1.0  --min-edge 1.0 --hedge-delay 1 --hedge-buffer-s 2.0 --cross-order-ttl 5
```

**Historical source version availability (explicit limitation):**
- **P0 one-candle (`--cross-order-ttl 1`)** and **Continuous resting-order (`--cross-order-ttl 5`)** are both directly reproducible from this committed `cb_backtest.py`.
- **Pre-P0 `cb_backtest.py`:** That intermediate version was never committed to Git and was updated in place during P0 implementation. Its verbatim source is preserved outside Git in the archived review artifact (`stat-arb-backups/level1_2026-11-29/artifacts/stat_arb_audit_followup.md`), not as a Git commit in `stat-arb`.

---

## 6. Frozen Databases & Backup Locations (Kept Out of Git)

| File | Size (bytes) | SHA-256 | Backup Location |
|---|---:|---|---|
| `candles.sqlite` | `4,247,552` | `ADC762CEC60B7B5C509E858443C0735610F02C7354B0F0B2AEDA414B53588457` | `C:\Users\sourg\Desktop\Programing\stat-arb-backups\level1_2026-11-29\candles.sqlite` |
| `arb_scanner_snapshot.sqlite` | `920,305,664` | `F2EEF22ADBCD22DF0EC8059D9BEE4F95AA483D2B837D6086D433F9C9EF87EF73` | `C:\Users\sourg\Desktop\Programing\stat-arb-backups\level1_2026-11-29\arb_scanner_snapshot.sqlite` |
| `cross_trades_review.csv` & `cross_quotes_sample.csv` | — | Verified copy | `C:\Users\sourg\Desktop\Programing\stat-arb-backups\level1_2026-11-29\` |
| Audit & checkpoint reports | — | Archived | `C:\Users\sourg\Desktop\Programing\stat-arb-backups\level1_2026-11-29\artifacts\` |

---

## 7. Accepted Level 1 Screening Limitations

1. Candle-based maker-fill approximation (`low < limit_px` / `high > limit_px` + `3x` full-bar volume filter).
2. Unknown actual order arrival and queue position within 1-minute candles.
3. Collection-start timestamps (`now`) from `recorder.py` rather than exchange/node receipt timestamps.
4. No per-venue inventory or capital constraints in cross-venue mode.
5. No modeled rebalancing costs or transfer lockup times.
6. Conservative 1-minute gaps following order expiration.
7. Limited historical observations (4.1 days cross-venue; 34.1 days CEX).
8. Sensitivity to order timing and hedge-delay assumptions.

*Note:* Zero simulated `CBETH-ETH` fills at `$1,000` demonstrate scarcity under the current dataset and model assumptions, not universal inability to execute that size.

---

## 8. Rebalancing Research Notes (Deferred to Level 2)

- **Verified facts:**
  - Owner-verified Coinbase USDT receive networks: Ethereum (~3m), Arbitrum (~4m), Polygon (~3m), Tempo (~9s).
  - Coinbase charges `$0` inbound deposit fee for crypto deposits; Coinbase → Base USDC withdrawals pass through raw Base gas without platform markup.
  - Standard token contracts: Base USDT `0xfde4C96c8593536E31F229EA8f37b2ADa2699bb2`, Arbitrum USDT `0xFd086bC7CD5C481DCC9C85ebE478A1C0b69FCbb9`, Polygon USDT `0xc2132D05D31c914a87C6611C10748AEb04B58e8F` (always verify exact contracts on Coinbase's receive screen before sending).
- **Unverified estimates (must be quoted live before Level 2 decisions):**
  - L2 intent bridges (e.g., Across/Stargate) typically charge ~`5–12 bp` percentage relayer fees + `~$0.02–$0.05` L2 gas (percentage fees do not amortize via batching).
  - Base → Tempo `USDT0` bridge availability/fees and intermediary flat-fee CEX routes (`~$0.10–$1.00` flat fee, batchable at `$5k+`) remain unverified.
  - Natural reverse-arbitrage rebalancing was not observed (`0` `buy_cb` fills in 4.1 days due to persistent `+5.8 bp` Coinbase USDT premium).
