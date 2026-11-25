"""Coinbase candles: parsing, paging, the still-forming minute, and fetch.py --source coinbase.

Fake Coinbase, 1-minute candles. Minute k starts at T0 + 60k; "now" is 30 s into minute 1000,
so minute 1000 is still forming and minutes 0..999 are finished.
    Every minute has a trade (a candle) except multiples of 7 (quiet minutes: no candle).
    close of minute k = 1.144 + k / 1e6
Fetching minutes 0..999 at 350 per page takes 3 requests ([0,350), [350,700), [700,1000)),
returns the 857 minutes that aren't multiples of 7 (1000 - 143), oldest first, no repeats.
The fake answers newest first, and also hands back minute 1000 (forming) whenever asked
about it: it must never be stored.
"""
import io
import os
import tempfile
import unittest
import urllib.parse
from contextlib import redirect_stdout
from unittest import mock

import candles
import coinbase
import config
import fetch

T0 = 1_795_000_020 - 1_795_000_020 % 60
NOW = T0 + 1000 * 60 + 30


class FakeCoinbase:
    def __init__(self, products=("CBETH-ETH",), last_minute=1000):
        self.products = set(products)
        self.last_minute = last_minute
        self.urls = []

    def candle(self, k):
        c = 1.144 + k / 1e6
        return {"start": str(T0 + 60 * k), "low": f"{c - 1e-5:.7f}", "high": f"{c + 1e-5:.7f}",
                "open": f"{c:.7f}", "close": f"{c:.7f}", "volume": "2.5"}

    def __call__(self, url):
        self.urls.append(url)
        path, query = url.split("?")
        product = path.split("/products/")[1].split("/")[0]
        if product not in self.products:
            return {"error": "NOT_FOUND", "message": "product not found"}
        q = urllib.parse.parse_qs(query)
        start, end = int(q["start"][0]), int(q["end"][0])
        ks = [k for k in range(0, self.last_minute + 1)
              if k % 7 and start <= T0 + 60 * k <= end]      # Coinbase's end is inclusive-ish
        return {"candles": [self.candle(k) for k in sorted(ks, reverse=True)]}


class TestParse(unittest.TestCase):
    def test_strings_to_numbers_oldest_first(self):
        fake = FakeCoinbase()
        rows = coinbase.parse_candles({"candles": [fake.candle(2), fake.candle(1)]})
        self.assertEqual([r[0] for r in rows], [T0 + 60, T0 + 120])
        ts, o, h, l, c, vwap, vol, trades = rows[0]
        self.assertAlmostEqual(c, 1.144001)
        self.assertAlmostEqual(h, 1.144011)
        self.assertEqual((vwap, vol, trades), (None, 2.5, None))

    def test_error_reply(self):
        with self.assertRaises(coinbase.CoinbaseError) as e:
            coinbase.parse_candles({"error": "NOT_FOUND", "message": "product not found"})
        self.assertIn("product not found", str(e.exception))
        with self.assertRaises(coinbase.CoinbaseError):
            coinbase.parse_candles(["nope"])

    def test_url(self):
        url = coinbase.candles_url("CBETH-ETH", 1, 100, 200)
        self.assertTrue(url.startswith(
            "https://api.coinbase.com/api/v3/brokerage/market/products/CBETH-ETH/candles?"))
        q = urllib.parse.parse_qs(url.split("?")[1])
        self.assertEqual((q["start"], q["end"], q["granularity"], q["limit"]),
                         (["100"], ["200"], ["ONE_MINUTE"], ["350"]))
        with self.assertRaises(ValueError):
            coinbase.candles_url("CBETH-ETH", 7, 100, 200)


class TestFetchRange(unittest.TestCase):
    def test_pages_gaps_and_forming_minute(self):
        fake = FakeCoinbase()
        sleeps = []
        rows = coinbase.fetch_range("CBETH-ETH", 1, T0, NOW, get=fake, now=lambda: NOW,
                                    pause=0.25, sleep=sleeps.append)
        self.assertEqual(len(fake.urls), 3)                       # 350 + 350 + 300 minutes
        self.assertEqual(sleeps, [0.25, 0.25])                    # a pause between pages only
        self.assertEqual(len(rows), 857)                          # quiet minutes are missing
        ts = [r[0] for r in rows]
        self.assertEqual(ts, sorted(set(ts)))                     # oldest first, no repeats
        self.assertEqual((ts[0], ts[-1]), (T0 + 60, T0 + 999 * 60))
        self.assertNotIn(T0 + 1000 * 60, ts)                      # still forming: dropped

    def test_page_boundaries(self):
        fake = FakeCoinbase()
        coinbase.fetch_range("CBETH-ETH", 1, T0, NOW, get=fake, now=lambda: NOW)
        spans = [(int(urllib.parse.parse_qs(u.split("?")[1])["start"][0]),
                  int(urllib.parse.parse_qs(u.split("?")[1])["end"][0])) for u in fake.urls]
        self.assertEqual(spans, [(T0, T0 + 350 * 60), (T0 + 350 * 60, T0 + 700 * 60),
                                 (T0 + 700 * 60, T0 + 1000 * 60)])

    def test_nothing_to_fetch(self):
        fake = FakeCoinbase()
        self.assertEqual(coinbase.fetch_range("CBETH-ETH", 1, NOW, NOW, get=fake, now=lambda: NOW), [])
        self.assertEqual(fake.urls, [])


class TestFetchCommand(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.tmp.name, "c.sqlite")

    def tearDown(self):
        self.tmp.cleanup()

    def run_main(self, argv, fake, now):
        buf = io.StringIO()
        with redirect_stdout(buf), \
                mock.patch.object(config, "COINBASE_FETCH", [("CBETH-ETH", 1)]), \
                mock.patch.object(config, "COINBASE_BACKFILL_DAYS", 1000 / 1440):
            fetch.main(["--db", self.db, "--source", "coinbase", *argv], get=fake,
                       sleep=lambda s: None, now=lambda: now)
        return buf.getvalue()

    def test_backfill_then_incremental(self):
        fake = FakeCoinbase()
        out = self.run_main([], fake, NOW)                         # backfill = last 1000 minutes
        self.assertIn("coinbase CBETH-ETH      1 min  +857", out)
        first_start = int(urllib.parse.parse_qs(fake.urls[0].split("?")[1])["start"][0])
        self.assertEqual(first_start, NOW - 1000 * 60)             # COINBASE_BACKFILL_DAYS back
        fake.last_minute, fake.urls = 1010, []
        out = self.run_main([], fake, NOW + 10 * 60)               # ten minutes later
        start = int(urllib.parse.parse_qs(fake.urls[0].split("?")[1])["start"][0])
        self.assertEqual(start, T0 + 1000 * 60)                    # right after the newest stored
        self.assertIn("+8 ", out)                                  # 1000..1009 minus 1001 and 1008 (quiet)
        conn = candles.connect(self.db)
        (row,) = candles.summary(conn)
        conn.close()
        self.assertEqual(row[:4], ("coinbase", "CBETH-ETH", 1, 865))
        listed = [x for x in out.splitlines() if x.startswith("coinbase") and "865" in x]
        self.assertEqual(len(listed), 1)                           # the --list row, columns apart
        self.assertTrue(listed[0].startswith("coinbase CBETH-ETH"))

    def test_bad_product_fails_alone(self):
        fake = FakeCoinbase()
        out = self.run_main(["--pair", "NOPE-ETH"], fake, NOW)
        self.assertIn("coinbase NOPE-ETH       1 min  FAILED: CoinbaseError: product not found", out)
        self.assertIn("1 fetch(es) failed", out)


if __name__ == "__main__":
    unittest.main()
