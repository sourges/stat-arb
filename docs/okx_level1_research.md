# OKX US Single-Exchange Level 1 Research (`stat-arb`)

- **Repository:** `sourges/stat-arb` (`main`)
- **Base commit (frozen Level 1 baseline):** `ef0ebae6c3b9d74bdecd7b2c55fbca161ea020e9` (`level1-baseline-2026-11-29`)
- **Research date:** 2026-11-29 / 2026-11-30 UTC
- **Venue / Instrument:** OKX US (`okx_us`) `USDC-USDT` (1-minute OHLCV candles)
- **Status:** **Closed (Level 1).** Weak positive mean-reversion evidence for the `720m` configuration, but insufficient statistical and economic evidence to advance to live execution or Level 2 development. No further parameter optimization authorized.

---

## 1. Integration Summary (No Frozen-Engine Changes)

No files belonging to the frozen Level 1 screening engine (`cb_backtest.py`, `candles.py`, `backtest.py`, `stats.py`) were modified.

| Status | File | Summary |
|---|---|---|
| New | `okx.py` | Minimal OKX US public REST client (`https://us.okx.com/api/v5/market/history-candles`), storing only completed candles (`confirm == "1"`), preserving native base-currency volume in USDC, converting ms timestamps to UTC seconds, with backward `after` pagination, duplicate-boundary deduplication, stalled-cursor detection (`OkxError`), rate-limit handling, and malformed-row rejection. |
| Modified | `config.py` | Added `OKX_CANDLES_PATH`, `OKX_FETCH = [("USDC-USDT", 1)]`, `OKX_BACKFILL_DAYS = 62`, and `OKX_PAUSE_S = 0.20`. |
| Modified | `fetch.py` | Added `fetch_okx_one()` and `--source okx_us` CLI support writing to `candles_okx.sqlite` while preserving existing Kraken and Coinbase behavior. |
| New | `tests/test_okx.py` | 5 offline unit tests covering parsing/filtering (`confirm == "1"`), ms-to-s conversion, pagination direction, duplicate-boundary handling, missing-interval preservation, empty replies, stalled-cursor errors, HTTP/rate-limit errors, and CLI isolation into a separate SQLite database. |
| New | `docs/okx_level1_research.md` | This research preservation and closure report. |

---

## 2. Historical Data Source & Database Fingerprint

- **Endpoint:** `https://us.okx.com/api/v5/market/history-candles?instId=USDC-USDT&bar=1m&limit=100`
- **Local database (git-ignored):** `candles_okx.sqlite`
- **External backup:** `C:\Users\sourg\Desktop\Programing\stat-arb-backups\okx_level1_2026-11-29\candles_okx.sqlite`
- **Size:** `10,067,968` bytes
- **SHA-256 (original & backup verified identical):** `C0E1B59247B43A917A827C6B62E34A5B353CA47B703831AD274F00E8D3470FC5`
- **Coverage:** `2026-09-29 03:11 UTC` → `2026-11-30 03:10 UTC` (`89,280 / 89,280` 1m candles)
- **Data quality audit:**
  - Missing candles: `0` | Duplicates: `0` | Non-aligned timestamps: `0` | Invalid OHLC / negative volume: `0` | Zero-volume candles: `2`
  - Tick-size regime: homogeneous `0.00001` increment across all 63 UTC days (`99.6%–100.0%` of candles per day contain 5th-decimal prices; `0` candles exceed 5 decimal places).
- **Source-code SHA-256 fingerprints at evaluation:**
  - `cb_backtest.py`: `369684C88B13C537DFF489A49AFF0695AB8770BC60E7A5A85C52731AAF45DF46`
  - `candles.py`: `84E2DEE572D1D99436E593B960C3066CE4E70405A7CA91BDCF9EE259FEA7D18B`
  - `okx.py`: `43B4E4EFA61CD64EE4906B9509FF032BDD91AEC67BEB5E4CDF95E2A3966B2687`
  - `fetch.py`: `D71DBD7F987D245F3B32C1BE231AFF9ABBB665E095A7496F25F5FB506DEB70E7`
  - `config.py`: `4100FE4A5294F3AF2C9F058008442BC136A1D6FC62680EDA5E2A06DDB9B813F6`
  - `tests/test_okx.py`: `1FB15E52AF56AD0462B5286B6F8ED1B5D6DB6D8BB31F2C0E42499BFD704D71C4`

---

## 3. Effective Strategy Configuration & Reproducibility Verification

Inspection of `cb_backtest.py` (`main()`, lines 1041–1109) confirms the exact effective parameters used across the Reference, Held-Out Evaluation, and Combined 60-day runs were **identical** apart from date boundaries:

| Parameter | CLI Flag | `cb_backtest.py` Default | Effective Value |
|---|---|---|---|
| Mode | `--mode` | `cex` | `cex` |
| Database path | `--candles` | `config.CANDLES_PATH` | `candles_okx.sqlite` |
| Source / Pair | `--source`, `--pair` | `coinbase`, `USDT-USDC` | `okx_us`, `USDC-USDT` |
| Side | `--side` | `both` | `both` (`$1,000/book` = `$2,000` total) |
| Size | `--size` | `1000.0` | `1000.0` |
| Rolling window | `--window` | `240` | `240` or `720` minutes |
| Entry / Exit z-score | `--entry`, `--exit` | `2.0`, `0.0` | `2.0`, `0.0` |
| Passive limit offset | `--offset` | `0.0` | `0.0 bp` |
| Maker fee | `--maker-bp` | `0.0` | `0.0 bp` |
| Fill rule | `--non-strict` (omitted) | `strict=True` | `strict=True` (cross-through) |
| Volume filter | `--vol-mult` | `3.0` | `3.0x` |
| Entry delay | `--delay` | `1` | `1` minute |
| Order TTL | `--order-ttl` | `30` | `30` minutes |
| Maximum hold | `--max-hold` | `1440` | `1440` minutes |
| Maximum stale minutes | `--max-stale-min` | `0` | `0` minutes |
| Quote USD | `--quote-usd` | `1.0` | `1.0` |
| **Scenario A (Conservative)** | `--taker-bp`, `--exit-spread-bp`, `--exit-slippage-bp` | `1.0`, `1.0`, `0.5` | `1.0 bp`, `1.0 bp`, `0.5 bp` |
| **Scenario B (Provisional OKX)** | `--taker-bp`, `--exit-spread-bp`, `--exit-slippage-bp` | `1.0`, `1.0`, `0.5` | `0.0 bp`, `0.1 bp`, `0.2 bp` |

### Exact UTC Periods & Local CLI Date Boundaries (`America/New_York`, across 2026-11-01 DST end)

| Period | Exact UTC Range | Local CLI Flags (`--since` / `--until`) | 1m Bars |
|---|---|---|---|
| **Reference (30d)** | `[2026-10-01 00:00, 2026-10-31 00:00 UTC)` | `--since "2026-09-30 20:00" --until "2026-10-30 20:00"` | `43,200` |
| **Held-Out Eval (30d)** | `[2026-10-31 00:00, 2026-11-30 00:00 UTC)` | `--since "2026-10-30 20:00" --until "2026-11-29 19:00"` | `43,200` |
| **Combined (60d)** | `[2026-10-01 00:00, 2026-11-30 00:00 UTC)` | `--since "2026-09-30 20:00" --until "2026-11-29 19:00"` | `86,400` |

### Verified Reproduction Commands

Run from `stat-arb` (substitute `--window 240` or `720`, Scenario A/B cost flags, and the period `--since`/`--until` above):

```powershell
# Scenario A (Conservative: taker=1.0, spread=1.0, slippage=0.5)
.\venv\Scripts\python.exe cb_backtest.py --mode cex --source okx_us --pair USDC-USDT --candles candles_okx.sqlite --side both --size 1000 --window 720 --entry 2.0 --exit 0.0 --maker-bp 0.0 --taker-bp 1.0 --exit-spread-bp 1.0 --exit-slippage-bp 0.5 --vol-mult 3.0 --order-ttl 30 --max-hold 1440 --max-stale-min 0 --since "2026-10-30 20:00" --until "2026-11-29 19:00"

# Scenario B (Provisional OKX: taker=0.0, spread=0.1, slippage=0.2)
.\venv\Scripts\python.exe cb_backtest.py --mode cex --source okx_us --pair USDC-USDT --candles candles_okx.sqlite --side both --size 1000 --window 720 --entry 2.0 --exit 0.0 --maker-bp 0.0 --taker-bp 0.0 --exit-spread-bp 0.1 --exit-slippage-bp 0.2 --vol-mult 3.0 --order-ttl 30 --max-hold 1440 --max-stale-min 0 --since "2026-10-30 20:00" --until "2026-11-29 19:00"
```

---

## 4. Complete Screening Results (Reference, Held-Out, and Combined 60-Day)

Total allocated capital for `--side both --size 1000` is **\$2,000** (\$1,000 per book).

### A. `window=240m`, `entry=2.0`

| Scenario | Period | Trades | Win % | Total P&L (bp / \$) | Return on \$2k | Avg Net / Trade | Realized / MTM DD | Maker Markouts (+5m/+15m/+60m) | Est. Forced (max-h/end) | Pos Days | Mean Daily ± SE | Verdict |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **Scen. A** *(Cons.)* | Reference (30d) | 138 | 64% | `-18.50 bp` / `-$1.85` | `-0.0925%` | `-0.13 bp` | `-25.98` / `-27.88 bp` | `+0.01 / +0.01 / +0.05` | `9` (`8`/`1`) | `16/31` | `-0.60 ± 0.48` | `INSUFFICIENT_EVIDENCE` |
| **Scen. A** *(Cons.)* | Held-Out (30d) | 167 | 70% | `+1.31 bp` / `+$0.13` | `+0.0066%` | `+0.01 bp` | `-19.78` / `-20.78 bp` | `-0.07 / -0.09 / -0.03` | `4` (`3`/`1`) | `18/31` | `+0.04 ± 0.54` | `INSUFFICIENT_EVIDENCE` |
| **Scen. A** *(Cons.)* | **Combined (60d)** | **304** | **67%** | **`-17.08 bp` / `-$1.71`** | **`-0.0854%`** | **`-0.06 bp`** | **`-39.17` / `-39.37 bp`** | **`-0.04 / -0.05 / +0.01`** | **`12` (`11`/`1`)** | **`34/61`** | **`-0.28 ± 0.36`** | **`INSUFFICIENT_EVIDENCE`** |
| **Scen. B** *(Prov.)* | Reference (30d) | 138 | 64% | `+1.30 bp` / `+$0.13` | `+0.0065%` | `+0.01 bp` | `-17.58` / `-20.18 bp` | `+0.01 / +0.01 / +0.05` | `9` (`8`/`1`) | `18/31` | `+0.04 ± 0.37` | `INSUFFICIENT_EVIDENCE` |
| **Scen. B** *(Prov.)* | Held-Out (30d) | 167 | 70% | `+10.11 bp` / `+$1.01` | `+0.0506%` | `+0.06 bp` | `-13.97` / `-17.57 bp` | `-0.07 / -0.09 / -0.03` | `4` (`3`/`1`) | `19/31` | `+0.33 ± 0.50` | `INSUFFICIENT_EVIDENCE` |
| **Scen. B** *(Prov.)* | **Combined (60d)** | **304** | **67%** | **`+9.32 bp` / `+$0.93`** | **`+0.0466%`** | **`+0.03 bp`** | **`-24.27` / `-25.07 bp`** | **`-0.04 / -0.05 / +0.01`** | **`12` (`11`/`1`)** | **`37/61`** | **`+0.15 ± 0.31`** | **`INSUFFICIENT_EVIDENCE`** |

### B. `window=720m`, `entry=2.0`

| Scenario | Period | Trades | Win % | Total P&L (bp / \$) | Return on \$2k | Avg Net / Trade | Realized / MTM DD | Maker Markouts (+5m/+15m/+60m) | Est. Forced (max-h/end) | Pos Days | Mean Daily ± SE | Verdict |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| **Scen. A** *(Cons.)* | Reference (30d) | 61 | 70% | `+10.39 bp` / `+$1.04` | `+0.0520%` | `+0.17 bp` | `-7.20` / `-13.48 bp` | `+0.04 / -0.03 / +0.07` | `3` (`3`/`0`) | `20/31` | `+0.34 ± 0.27` | `INSUFFICIENT_EVIDENCE` |
| **Scen. A** *(Cons.)* | Held-Out (30d) | 73 | 78% | `+22.19 bp` / `+$2.22` | `+0.1109%` | `+0.30 bp` | `-6.99` / `-12.57 bp` | `-0.08 / -0.14 / +0.00` | `1` (`0`/`1`) | `19/31` | `+0.72 ± 0.41` | `INSUFFICIENT_EVIDENCE` |
| **Scen. A** *(Cons.)* | **Combined (60d)** | **134** | **75%** | **`+32.57 bp` / `+$3.26`** | **`+0.1629%`** | **`+0.24 bp`** | **`-7.20` / `-13.48 bp`** | **`-0.02 / -0.09 / +0.03`** | **`4` (`3`/`1`)** | **`39/61`** | **`+0.53 ± 0.25`** | **`INSUFFICIENT_EVIDENCE`** |
| **Scen. B** *(Prov.)* | Reference (30d) | 61 | 70% | `+16.98 bp` / `+$1.70` | `+0.0850%` | `+0.28 bp` | `-6.59` / `-13.48 bp` | `+0.04 / -0.03 / +0.07` | `3` (`3`/`0`) | `22/31` | `+0.55 ± 0.21` | `INSUFFICIENT_EVIDENCE` |
| **Scen. B** *(Prov.)* | Held-Out (30d) | 73 | 78% | `+24.39 bp` / `+$2.44` | `+0.1219%` | `+0.33 bp` | `-6.99` / `-12.57 bp` | `-0.08 / -0.14 / +0.00` | `1` (`0`/`1`) | `19/31` | `+0.79 ± 0.39` | `INSUFFICIENT_EVIDENCE` |
| **Scen. B** *(Prov.)* | **Combined (60d)** | **134** | **75%** | **`+41.37 bp` / `+$4.14`** | **`+0.2069%`** | **`+0.31 bp`** | **`-6.99` / `-13.48 bp`** | **`-0.02 / -0.09 / +0.03`** | **`4` (`3`/`1`)** | **`41/61`** | **`+0.68 ± 0.22`** | **`INSUFFICIENT_EVIDENCE`** |

*Note: Combined 60-day trade counts differ slightly from the sum of the two 30-day windows because the combined run eliminates the Oct 31 `00:00 UTC` boundary forced close and the second in-window warm-up.*

---

## 5. Frozen-Engine Limitations & Fee Disclaimers

1. **In-window rolling warm-up:** `cb_backtest.py` slices bars to `[since, until)` before computing `rolling_zscore`, so the first `240` or `720` minutes of each run serve as warm-up.
2. **Local calendar-day grouping:** `daily_stats` aggregates realized P&L by `America/New_York` calendar dates, producing `31` NY dates for a 30.0-day UTC window and `61` NY dates for a 60.0-day UTC window.
3. **Unverified API fee eligibility:** OKX US API eligibility for `0%` maker / `0%` taker fees on `USDC-USDT` remains **unverified** via an authenticated US account (`GET /api/v5/account/trade-fee`). Scenario B (`taker_bp=0.0`, `exit_spread_bp=0.1`, `exit_slippage_bp=0.2`) is provisional only.
4. **Actual fees vs. estimated execution costs:** `maker_bp` and `taker_bp` model explicit exchange fees; `exit_spread_bp` and `exit_slippage_bp` are estimated execution penalties applied only to forced exits when historical BBO is unavailable.
5. **Level 1 candle approximation:** Queue priority, partial fills, and intraminute adverse selection are not modeled.

---

## 6. Research Conclusion

Weak positive mean-reversion evidence was observed for the `720m / 2.0` configuration across both the Reference and Held-Out periods (`+32.57 bp` / `+$3.26` Conservative and `+41.37 bp` / `+$4.14` Provisional OKX over 60 days on `$2,000` allocated capital, or `+0.1629%` to `+0.2069%` over 60 days — roughly `1.0%–1.3%` annualized before queue/fill friction). However, **all configurations returned `INSUFFICIENT_EVIDENCE`** under the frozen Level 1 screen, short-horizon maker markouts were slightly negative (`-0.02 bp` at `+5m`, `-0.09 bp` at `+15m`), and economic returns are far too small to justify live execution or Level 2 development. OKX single-exchange mean-reversion research is closed at Level 1.
