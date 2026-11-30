"""Offline unit tests for okx.py and fetch.py --source okx_us integration."""
import math
import os
import tempfile
import unittest

import candles
import fetch
import okx


def row(ts_s, o="1.00101", h="1.00103", l="1.00100", c="1.00102",
        vol="1234.5", vol_ccy="1235.7", confirm="1"):
    return [str(ts_s * 1000), o, h, l, c, vol, vol_ccy, vol_ccy, confirm]


class TestOkxParseAndValidation(unittest.TestCase):
    def test_completed_candle_filtering_and_ms_to_s_and_base_volume(self):
        reply = {
            "code": "0",
            "msg": "",
            "data": [
                row(1795403220, vol="999.0", vol_ccy="1000.0", confirm="0"),  # incomplete -> drop
                row(1795403160, vol="500.25", vol_ccy="500.75", confirm="1"), # newest completed
                row(1795403100, vol="250.50", vol_ccy="250.75", confirm="1"), # older completed
            ],
        }
        out = okx.parse_candles(reply, interval=1)
        self.assertEqual(len(out), 2)
        # Sorted oldest-first, timestamps in seconds, volume = index 5 (base USDC, not volCcy)
        self.assertEqual(out[0][0], 1795403100)
        self.assertAlmostEqual(out[0][6], 250.50)
        self.assertEqual(out[1][0], 1795403160)
        self.assertAlmostEqual(out[1][6], 500.25)

    def test_rejects_api_errors_malformed_and_invalid_ohlc_or_volume(self):
        with self.assertRaises(okx.OkxError):
            okx.parse_candles({"code": "50011", "msg": "rate limit", "data": []})
        with self.assertRaises(okx.OkxError):
            okx.parse_candles(["not-a-dict"])
        with self.assertRaises(okx.OkxError):
            okx.parse_candles({"code": "0", "data": "not-a-list"})
        with self.assertRaises(okx.OkxError):
            okx.parse_candles({"code": "0", "data": [["1795403100000", "1.0"]]})  # short row
        # Negative volume
        with self.assertRaises(okx.OkxError):
            okx.parse_candles({"code": "0", "data": [row(1795403100, vol="-1.0")]})
        # Inconsistent OHLC (low > high)
        with self.assertRaises(okx.OkxError):
            okx.parse_candles({"code": "0", "data": [row(1795403100, o="1.001", h="1.000", l="1.002", c="1.001")]})
        # Non-aligned timestamp (30s offset on 1m bar)
        with self.assertRaises(okx.OkxError):
            okx.parse_candles({"code": "0", "data": [row(1795403130)]}, interval=1)


class TestOkxPaginationAndFetch(unittest.TestCase):
    def test_pagination_direction_boundaries_dedup_and_missing_interval_preservation(self):
        # Range [1795403100, 1795403400): 5 minutes (3100, 3160, 3220 [MISSING], 3280, 3340)
        # Page 1 returns 3340, 3280 (plus out-of-range 3400); Page 2 returns duplicate 3280, 3160, 3100 (plus 3040)
        calls = []
        pages = [
            {"code": "0", "msg": "", "data": [row(1795403400), row(1795403340), row(1795403280)]},
            {"code": "0", "msg": "", "data": [row(1795403280), row(1795403160), row(1795403100), row(1795403040)]},
        ]

        def fake_get(url):
            calls.append(url)
            return pages[len(calls) - 1]

        out = okx.fetch_range("USDC-USDT", 1, 1795403100, 1795403400, get=fake_get)
        self.assertEqual(len(calls), 2)
        self.assertIn("https://us.okx.com/api/v5/market/history-candles", calls[0])
        self.assertIn("after=1795403400000", calls[0])
        self.assertIn("after=1795403280000", calls[1])
        # Exact boundary [start, end): 3400 and 3040 excluded, 3280 deduplicated, 3220 missing
        self.assertEqual([r[0] for r in out], [1795403100, 1795403160, 1795403280, 1795403340])

        # Verify missing minute 3220 stays NaN in candles.load_ohlcv (never fabricated)
        with tempfile.TemporaryDirectory() as d:
            db_path = os.path.join(d, "okx.sqlite")
            conn = candles.connect(db_path)
            candles.insert(conn, "okx_us", "USDC-USDT", 1, out)
            conn.close()
            df = candles.load_ohlcv(db_path, "USDC-USDT", 1, source="okx_us")
            self.assertEqual(len(df), 5)
            self.assertTrue(math.isnan(df["close"].iloc[2]))  # minute 3220 is NaN

    def test_empty_reply_stalled_cursor_http_error_and_max_pages(self):
        # Empty reply terminates cleanly
        self.assertEqual(
            okx.fetch_range("USDC-USDT", 1, 1795403100, 1795403400,
                            get=lambda url: {"code": "0", "msg": "", "data": []}),
            [],
        )
        # Stalled cursor raises OkxError (prevents infinite loop)
        with self.assertRaises(okx.OkxError):
            okx.fetch_range("USDC-USDT", 1, 1795403000, 1795403400,
                            get=lambda url: {"code": "0", "msg": "", "data": [row(1795403400)]})
        # HTTP / transport error propagates
        with self.assertRaises(RuntimeError):
            okx.fetch_range("USDC-USDT", 1, 1795403100, 1795403400,
                            get=lambda url: (_ for _ in ()).throw(RuntimeError("HTTP 429")))
        # max_pages caps pagination
        seen = []
        def endless(url):
            seen.append(url)
            ts = 1795403400 - len(seen) * 60
            return {"code": "0", "msg": "", "data": [row(ts)]}
        okx.fetch_range("USDC-USDT", 1, 1795400000, 1795403400, get=endless, max_pages=3)
        self.assertEqual(len(seen), 3)

    def test_fetch_cli_okx_us_writes_to_separate_db(self):
        with tempfile.TemporaryDirectory() as d:
            db_path = os.path.join(d, "candles_okx.sqlite")
            now_s = 1795403400
            pages = [
                {"code": "0", "msg": "", "data": [row(1795403340), row(1795403280)]},
                {"code": "0", "msg": "", "data": []},
            ]
            def fake_get(url):
                return pages.pop(0)
            fetch.main(
                ["--db", db_path, "--source", "okx_us", "--pair", "USDC-USDT", "--interval", "1"],
                get=fake_get,
                sleep=lambda _: None,
                now=lambda: now_s,
            )
            conn = candles.connect(db_path)
            summ = candles.summary(conn)
            conn.close()
            self.assertEqual(len(summ), 1)
            self.assertEqual(summ[0][:4], ("okx_us", "USDC-USDT", 1, 2))


if __name__ == "__main__":
    unittest.main()
