# Coinbase–OKX Public WebSocket Recording (`ws_record.py`)

## 1. Scope & Boundaries

`ws_record.py` is a minimal, read-only public market-data recorder inside `stat-arb` for synchronized observation of:
- **Coinbase Advanced:** `USDT-USDC` via `wss://advanced-trade-ws.coinbase.com:443/`
- **OKX US:** `USDC-USDT` via `wss://wsus.okx.com:443/ws/v5/public`

No API keys, private channels, order placement, or cross-repo imports are used. Frozen Level 1 files (`cb_backtest.py`, `candles.py`, `backtest.py`, `stats.py`), `arb-scanner`, and `mm-stack` are untouched.

## 2. Verified Public Channels, Trade-Side Conventions & Sequence Semantics

Official documentation inspected:
- Coinbase Advanced WS endpoints & heartbeats: `https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-endpoints`, `https://docs.cdp.coinbase.com/api-reference/advanced-trade-api/websocket/heartbeats`
- OKX WS port 8443 discontinuation (port `443` required): `https://www.okx.com/en-eu/help/okx-websocket-port-8443-discontinuation-announcement`
- OKX order-book checksum deprecation (Demo June 2, 2026; Production June 23, 2026): `https://www.okx.com/en-us/help/okx-order-book-channels-checksum-field-deprecation`
- OKX API v5 WS public channels (`bbo-tbt`, `books5`, `trades`): `https://www.okx.com/docs-v5/trick_en/`

| Venue | Endpoint | Channels | Sequence / Health Semantics |
|---|---|---|---|
| **Coinbase Advanced** | `wss://advanced-trade-ws.coinbase.com:443/` | `heartbeats` (1s), `level2` (emits `l2_data` snapshot + deltas), `market_trades` (initial historical `snapshot` + 250ms live `update`) | Connection-global monotonic `sequence_num` starting at `0` (`+1` per message across all subscribed channels). Any gap, malformed `l2_data` update, or `sub_error` invalidates book state and triggers a clean reconnect for a fresh snapshot. |
| **OKX US** | `wss://wsus.okx.com:443/ws/v5/public` | `bbo-tbt` (top-1 snapshot, 10ms throttle), `books5` (top-5 snapshot, 100ms throttle), `trades` (tick-by-tick executions) | `seqId` is an instrument-level matching-engine ID. **Positive jumps (`seqId > prev + 1`) and repeated `seqId` (`seqId == prev`) are legitimate.** On regression (`seqId < prev`), the raw message is preserved, `seq_gap` (`regression_or_reset`) + `state_invalid` are logged, the regressed snapshot is **not** applied, and a clean reconnect resets sequence tracking and requires fresh snapshots. Deprecated `checksum` (fixed to `0`) is ignored. Connection health uses text `"ping"` / `"pong"` keepalives. |

### Trade-Side Conventions & Reciprocal Orientation (CRITICAL)
Raw trade `side` strings are preserved verbatim in `"raw"` and **never modified** at record time. Offline analyzers must account for **two** sign conventions:
1. **Opposite exchange definitions (empirically verified against live BBO on Nov 30, 2026):**
   - **Coinbase `market_trades` reports the MAKER side:** In the overnight pilot (`BBO 0.9989 / 0.9990`), all `21` trades at the ask (`0.9990`) carried `"side": "SELL"` (`0` carried `"BUY"`), while `50` trades at the bid (`0.9989`) carried `"side": "BUY"`. Thus `"SELL"` = resting ask lifted by an aggressive buyer; `"BUY"` = resting bid hit by an aggressive seller.
   - **OKX US `trades` reports the TAKER (aggressor) side:** In the same pilot (`BBO 1.00098 / 1.00099`), `440` trades at the bid (`1.00098`) carried `"side": "sell"` (aggressive seller hitting bid) and `418` trades at the ask (`1.00099`) carried `"side": "buy"` (aggressive buyer lifting ask).
2. **Reciprocal pair orientation (`USDT-USDC` vs. `USDC-USDT`):**
   - Normalizing OKX `USDC-USDT` into Coinbase's `USDT-USDC` orientation (`USDT` as base, `USDC` as quote) also **flips** the economic direction of a trade: an OKX taker `"buy"` of `USDC` (paying `USDT`) is economically selling `USDT` for `USDC` (equivalent to an aggressive **sell** of `USDT` in `USDT-USDC` orientation), and an OKX taker `"sell"` of `USDC` is economically buying `USDT`.

## 3. Session Isolation, Event Envelope & Timestamps

### Collision-Safe Filenames & Replay Session Boundaries
- Each `DailyEventWriter` generates a unique `session_id` (`YYYYMMDDTHHMMSSZ_p<pid>_<8hex>`) and creates files exclusively (`"xb"`) named:
  `ws_data/<prefix>_YYYY-MM-DD_<session_id>_partNNN.jsonl`
- Same-day restarts always create new files and **never** append a reset-`seq` session to an earlier file or overwrite an existing `.jsonl.gz` archive (`compress_closed_file` raises `FileExistsError` if the target `.gz` already exists).
- Rotation is strictly forward-only (`day > current_day`); a backward wall-clock jump across UTC midnight logs `clock_jump` and continues writing to the active file rather than reopening a closed/queued file.
- **Offline replay identification:** Group files by `session_id` (present in both the filename and every JSON event envelope), order parts by `_partNNN`, and verify monotonic `seq` within each `session_id` (bounded by `recorder_start` and `recorder_stop`).

### Event Envelope & Timestamp Capture Point
```json
{"session_id":"20261130T203200Z_p1234_a1b2c3d4","seq":1,"t_utc_ns":1796011638303123456,"t_mono_ns":1234567890123,"conn":"coinbase","conn_gen":1,"channel":"l2_data","type":"ws_in","raw":"..."}
```
- **Exact timestamp capture point:** `t_utc_ns` and `t_mono_ns` are captured in `VenueConnection._feed_ws()` immediately upon complete WebSocket text message assembly (`ev.message_finished`), **prior to JSON parsing** (`json.loads`). They are local host receive timestamps and **do not establish exact exchange-side simultaneity**.
- **Local sequence caveat:** Monotonic `seq` proves only zero dropped lines between `DailyEventWriter` and disk within a `session_id`; **it does not establish complete upstream exchange delivery**.
- **Bounded trade-ID diagnostic cache:** `FeedState` keeps a bounded FIFO/LRU cache (`MAX_SEEN_TRADE_IDS = 10,000` per venue) solely for lightweight duplicate diagnostics. Raw trades are always preserved verbatim; exact historical deduplication belongs in offline analysis.

## 4. Health, Usability & Shutdown Summary Semantics

- **Atomic book validation, malformed framing & two-sided usability:** Coinbase `l2_data` and OKX `bbo-tbt`/`books5` events are validated completely (required integer `sequence_num`/`seqId`, finite `Decimal`, non-negative qty, positive price, expected instrument ID) before mutating book state. Malformed JSON, non-object top-level messages, missing/malformed sequence numbers on book channels, or malformed book payloads preserve the raw message, invalidate the affected venue, and trigger a clean reconnect without disrupting the other venue. Structural snapshot receipt (`snapshot_received`) is distinguished from book usability (`state_valid` = usable two-sided book(s) with `bids.best() < asks.best()`), while `is_initialized()` additionally requires all subscription acknowledgments (`required_channels <= acked_channels`).
- **Initialization timeout & backoff:** Each connection must receive all required subscription acks and usable initial book snapshots within `INIT_TIMEOUT_S` (`15s`). Heartbeats or ping/pong alone do **not** satisfy initialization. Backoff (`2s..30s`) resets only after `30s` of sustained **usable** book state, preventing reconnect storms on persistent subscription rejection. `summary()` reports `uptime_s` (WS open) separately from `usable_s` (usable two-sided book active).
- **Non-blocking async compression:** On UTC midnight rollover, the new day's file is opened first (`"xb"`), then the closed file is submitted to a bounded single-worker `BackgroundCompressor` (`max_queue=8`, deduplicated). Results (`compress_done` / `compress_error`) are drained strictly on the main thread. Failed compression unlinks `.gz.tmp`, preserves the original `.jsonl`, and never halts recording.
- **Pre- vs. post-compression shutdown summaries:** The `recorder_stop` event written inside the log necessarily precedes `writer.close()`, so its payload is tagged `"summary_phase": "pre_compression"` (with `total_events` including the `recorder_stop` event itself). `Recorder.run()` returns (and `main()` prints) the final `"summary_phase": "post_compression"` summary after `writer.close()` finishes, reflecting actual `closed_files`, `compressed_files`, `compression_failures`, `pending_compression_jobs`, and `compression_shutdown_clean`.

## 5. Usage

```powershell
# Proposed unattended 7-day recording (604,800 seconds, daily UTC rotation + async gzip)
.\venv\Scripts\python.exe ws_record.py --out-dir ws_data\run_7d --prefix cb_okx_7d --duration-s 604800 --compress-on-exit
```
