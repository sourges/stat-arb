"""stat-arb settings. Edit on the main PC and push.

Data comes from arb-scanner SNAPSHOTS, never the live database:
on the 24/7 PC, in arb-scanner:   python export_db.py
then copy arb_scanner_snapshot.sqlite into this folder (or pass its path to analyze.py).
"""

# Default snapshot location (analyze.py also takes a path argument).
SNAPSHOT_PATH = "arb_scanner_snapshot.sqlite"

# Rolling window for the z-score, in minutes (the recorder logs one row a minute).
Z_WINDOW_MIN = 60

# Below this many minutes of data, analyze.py marks a pair "(little data)":
# a day is the least that says anything; a week is better.
MIN_MINUTES = 1440

# A pair "reverts" in the report when the ADF test p-value is below this.
ADF_PVALUE_MAX = 0.05

# ---- backtest.py defaults (all can be changed on the command line) ----------------
# Trade ONE deep pool's own bid/ask (not the best-across-pools mid).
BT_PAIR = "USDT/USDC"
BT_POOL = "aero1-ts1"          # ~0.2 bp round trip at $100, ~0.5 bp at $1,000
BT_WINDOW_MIN = 240            # rolling window for z, minutes
BT_ENTRY_Z = 2.0               # enter when |z| is beyond this
BT_EXIT_Z = 0.0                # exit when z is back to this (0 = the rolling mean)
BT_SIZE_USD = 100.0            # > QUOTE_SIZE_USD uses the recorder's depth quotes
BT_GAS_USD = 0.001             # per swap; arb-scanner shows ~$0.0003-0.001 per leg
BT_DELAY_MIN = 1               # signal at minute t fills at minute t + 1
BT_MAX_HOLD_MIN = 1440         # give up after a day; None = hold until it reverts

# The size of arb-scanner's normal pegged quotes (bid/ask columns).
QUOTE_SIZE_USD = 100.0

# ---- Kraken candles (fetch.py, pairs.py) ---------------------------------------
# stat-arb's own database for exchange history (git-ignored like every *.sqlite).
CANDLES_PATH = "candles.sqlite"
# ETHXBT is the market you'd actually trade (ETH priced in BTC, one order per swap);
# XBTUSD and ETHUSD let pairs.py estimate the hedge ratio from the two USD prices.
FETCH_PAIRS = ["ETHXBT", "XBTUSD", "ETHUSD"]
FETCH_INTERVALS = [60, 240, 1440]     # hourly (30 days), 4-hour (120 days), daily (~2 years)
FETCH_PAUSE_S = 1.5                   # seconds between API calls

# Coinbase products (public candles, no key): (product, interval in minutes). These books
# charge 0% maker for you and are limit-only, so the backtest needs the 1-minute highs/lows
# to tell whether the market traded through an order's price. Coinbase only makes a candle
# for a minute with a trade, so quiet minutes are missing.
COINBASE_FETCH = [("CBETH-ETH", 1), ("USDT-USDC", 1)]
COINBASE_BACKFILL_DAYS = 30           # first run: about 124 requests per product at 1 minute
COINBASE_PAUSE_S = 0.25               # between Coinbase pages

# OKX US products (public v5 history-candles, no key): (instId, interval in minutes).
# Kept in a separate database (OKX_CANDLES_PATH) so frozen Level 1 DBs are never overwritten.
OKX_CANDLES_PATH = "candles_okx.sqlite"
OKX_FETCH = [("USDC-USDT", 1)]
OKX_BACKFILL_DAYS = 62                # covers Oct 1 - Nov 30 + warm-up in 0.00001 tick regime
OKX_PAUSE_S = 0.20                    # well below OKX's 20 req / 2s IP rate limit

# Your Kraken fees, % per order (Nov 25, 2026: maker 0.28%, next tier 0.20%).
KRAKEN_MAKER_PCT = 0.28
KRAKEN_TAKER_PCT = 0.60
