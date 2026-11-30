"""OKX US historical candles from the public v5 REST API (no API key).

GET https://us.okx.com/api/v5/market/history-candles
    ?instId=USDC-USDT&bar=1m&limit=300&after=<unix_ms>
reply: {"code": "0", "msg": "", "data": [
    [ts_ms, open, high, low, close, vol_base, vol_ccy, vol_ccy_quote, confirm], ...
]}  (newest-first)

- Only completed candles (confirm == "1") are kept; in-progress candles ("0") are dropped.
- Timestamps are converted from milliseconds to integer seconds UTC (candle open time).
- Volume is stored in native base currency (e.g. USDC for USDC-USDT), matching coinbase.py.
- Pagination steps backward with `after=<oldest_ts_ms>` and guards against stalled cursors
  and maximum page limits to prevent infinite loops.
- Validates OHLC consistency (low <= open/close <= high), nonnegative volume, and
  interval-aligned timestamps.
"""
import time
import urllib.parse

import kraken   # for http_get_json (plain HTTPS GET -> JSON)

BASE_URL = "https://us.okx.com"
HISTORY_CANDLES_PATH = "/api/v5/market/history-candles"
PAGE = 300
BAR = {
    1: "1m", 3: "3m", 5: "5m", 15: "15m", 30: "30m",
    60: "1H", 120: "2H", 240: "4H", 360: "6H", 720: "12H", 1440: "1D",
}
MAX_PAGES = 2000


class OkxError(Exception):
    pass


def candles_url(inst_id, interval, limit=PAGE, after_ms=None, base_url=BASE_URL):
    iv = int(interval)
    if iv not in BAR:
        raise ValueError(f"OKX intervals (minutes) are {sorted(BAR)}")
    params = {"instId": inst_id, "bar": BAR[iv], "limit": int(limit)}
    if after_ms is not None:
        params["after"] = int(after_ms)
    return base_url.rstrip("/") + HISTORY_CANDLES_PATH + "?" + urllib.parse.urlencode(params)


def parse_candles(reply, interval=1):
    """Parse OKX v5 history-candles reply -> [(ts_s, o, h, l, c, vwap=None, vol_base, trades=None)],
    oldest first. Keeps only completed candles (confirm == '1') passing OHLC/volume/alignment checks.
    """
    if not isinstance(reply, dict):
        raise OkxError("reply is not a JSON object")
    code = str(reply.get("code", ""))
    if code != "0":
        raise OkxError(f"OKX API error code={code}: {reply.get('msg') or 'unknown error'}")
    data = reply.get("data")
    if not isinstance(data, list):
        raise OkxError("reply has no data list")

    step_s = int(interval) * 60
    rows = []
    for item in data:
        if not isinstance(item, (list, tuple)) or len(item) < 9:
            raise OkxError(f"malformed candle row: {item!r}")
        if str(item[8]) != "1":
            continue   # drop incomplete / in-progress candle
        try:
            ts_ms = int(item[0])
            o = float(item[1])
            h = float(item[2])
            l = float(item[3])
            c = float(item[4])
            vol = float(item[5])   # native base-currency volume (USDC for USDC-USDT)
        except (TypeError, ValueError) as e:
            raise OkxError(f"invalid numeric field in candle row {item!r}: {e}") from e
        if ts_ms % 1000 != 0:
            raise OkxError(f"non-second-aligned timestamp: {ts_ms}")
        ts_s = ts_ms // 1000
        if ts_s % step_s != 0:
            raise OkxError(f"timestamp {ts_s} not aligned to {interval}m interval")
        if vol < 0:
            raise OkxError(f"negative volume {vol} at ts={ts_s}")
        if not (l <= o <= h and l <= c <= h and l > 0):
            raise OkxError(f"inconsistent OHLC ({o}, {h}, {l}, {c}) at ts={ts_s}")
        rows.append((ts_s, o, h, l, c, None, vol, None))
    return sorted(rows, key=lambda r: r[0])


def fetch_range(inst_id, interval, start_s, end_s, get=kraken.http_get_json,
                pause=0.0, sleep=time.sleep, max_pages=MAX_PAGES, base_url=BASE_URL):
    """Fetch completed candles with start_s <= ts < end_s, paging backward from end_s.

    Returns deduplicated rows sorted oldest-first. Stops cleanly on empty replies,
    reaching start_s, stalled pagination cursor, or max_pages.
    """
    start_s, end_s = int(start_s), int(end_s)
    if end_s <= start_s:
        return []

    rows = {}
    cursor_ms = end_s * 1000   # OKX `after` returns rows strictly older than cursor_ms
    for page in range(max_pages):
        if page and pause:
            sleep(pause)
        reply = get(candles_url(inst_id, interval, limit=PAGE, after_ms=cursor_ms, base_url=base_url))
        raw_data = reply.get("data") if isinstance(reply, dict) else None
        parsed = parse_candles(reply, interval=interval)
        if not raw_data:
            break

        # Advance cursor using the oldest raw timestamp returned (even if confirm=='0' was filtered)
        try:
            oldest_ms = min(int(item[0]) for item in raw_data)
        except (TypeError, ValueError, IndexError) as e:
            raise OkxError(f"cannot determine pagination cursor: {e}") from e

        for r in parsed:
            if start_s <= r[0] < end_s:
                rows[r[0]] = r

        if oldest_ms >= cursor_ms:
            raise OkxError(f"pagination cursor stalled at {oldest_ms} (expected < {cursor_ms})")
        cursor_ms = oldest_ms
        if cursor_ms <= start_s * 1000:
            break

    return [rows[k] for k in sorted(rows)]
