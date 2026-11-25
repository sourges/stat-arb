"""Coinbase candles from the public Advanced Trade API (no key).

GET https://api.coinbase.com/api/v3/brokerage/market/products/{product}/candles
    ?start=<unix>&end=<unix>&granularity=ONE_MINUTE&limit=350
reply: {"candles": [{"start": "1639508050", "low": "...", "high": "...", "open": "...",
                     "close": "...", "volume": "..."}, ...]}   (all strings, order not promised)

- At most 350 candles per request, so a range is fetched in pages of 350 candles.
- Coinbase only makes a candle for a minute that had a trade: quiet minutes are simply
  missing. The backtest needs exactly that (did the market trade through my order's price?).
- A candle whose minute hasn't finished yet is dropped, never stored.
"""
import time
import urllib.parse

import kraken   # for http_get_json (plain HTTPS GET -> JSON)

CANDLES_URL = "https://api.coinbase.com/api/v3/brokerage/market/products/{product}/candles"
PAGE = 350
GRANULARITY = {1: "ONE_MINUTE", 5: "FIVE_MINUTE", 15: "FIFTEEN_MINUTE", 30: "THIRTY_MINUTE",
               60: "ONE_HOUR", 120: "TWO_HOUR", 240: "FOUR_HOUR", 360: "SIX_HOUR",
               1440: "ONE_DAY"}


class CoinbaseError(Exception):
    pass


def candles_url(product, interval, start, end):
    if int(interval) not in GRANULARITY:
        raise ValueError(f"Coinbase intervals (minutes) are {sorted(GRANULARITY)}")
    q = urllib.parse.urlencode({"start": int(start), "end": int(end),
                                "granularity": GRANULARITY[int(interval)], "limit": PAGE})
    return CANDLES_URL.format(product=urllib.parse.quote(product)) + "?" + q


def parse_candles(reply):
    """Reply -> [(ts, open, high, low, close, vwap=None, volume, trades=None)], oldest first."""
    if not isinstance(reply, dict) or not isinstance(reply.get("candles"), list):
        msg = reply.get("message") or reply.get("error") if isinstance(reply, dict) else None
        raise CoinbaseError(msg or "reply has no candle list")
    rows = []
    for c in reply["candles"]:
        rows.append((int(c["start"]), float(c["open"]), float(c["high"]), float(c["low"]),
                     float(c["close"]), None, float(c["volume"]), None))
    return sorted(rows)


def fetch_range(product, interval, start, end, get=kraken.http_get_json, now=time.time,
                pause=0.0, sleep=time.sleep):
    """Finished candles with start <= ts < end, paging 350 at a time. Oldest first, no repeats."""
    step = PAGE * int(interval) * 60
    finished_before = (int(now()) // (int(interval) * 60)) * int(interval) * 60
    end = min(int(end), finished_before)       # a candle starting here isn't finished
    rows, t = {}, int(start)
    first = True
    while t < end:
        if not first and pause:
            sleep(pause)
        first = False
        page_end = min(t + step, end)
        for r in parse_candles(get(candles_url(product, interval, t, page_end))):
            if t <= r[0] < page_end:
                rows[r[0]] = r
        t = page_end
    return [rows[k] for k in sorted(rows)]
