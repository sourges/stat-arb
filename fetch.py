"""Fetch Kraken and Coinbase candles into candles.sqlite (stat-arb's own database; safe to re-run).

Run on the MAIN PC, in stat-arb with the venv active:
  python fetch.py                                   Kraken (config.FETCH_*) and Coinbase (config.COINBASE_FETCH)
  python fetch.py --source coinbase                 just Coinbase
  python fetch.py --pair ETHXBT --interval 60       just one Kraken pair (add --source coinbase for a
                                                    Coinbase product, e.g. --pair CBETH-ETH --interval 1)
  python fetch.py --import ETHXBT_60.csv --pair ETHXBT --interval 60
                                                    load one of Kraken's full-history CSV files
  python fetch.py --list                            what's stored

Kraken's API gives only the newest 720 candles, so hourly history grows by running this
again at least every 30 days (4-hour: 120 days, daily: ~2 years). Coinbase pages back as far
as you like: the first run fetches config.COINBASE_BACKFILL_DAYS, later runs only what's new.
Each run adds the candles finished since the last one.
"""
import argparse
import time

import candles
import coinbase
import config
import kraken
import okx


def fetch_one(conn, pair, interval, get=kraken.http_get_json):
    """Fetch new finished candles for one pair/interval. Returns (written, newest ts)."""
    since = candles.last_ts(conn, "kraken", pair, interval)
    rows = kraken.fetch_ohlc(pair, interval, since=since, get=get)
    written = candles.insert(conn, "kraken", pair, interval, rows)
    return written, candles.last_ts(conn, "kraken", pair, interval)


def fetch_coinbase_one(conn, product, interval, get=kraken.http_get_json, now=time.time,
                       sleep=time.sleep):
    """New finished Coinbase candles for one product. First run: the last
    COINBASE_BACKFILL_DAYS days. Returns (written, newest ts)."""
    since = candles.last_ts(conn, "coinbase", product, interval)
    start = since + interval * 60 if since is not None else \
        int(now()) - config.COINBASE_BACKFILL_DAYS * 86400
    rows = coinbase.fetch_range(product, interval, start, now(), get=get, now=now,
                                pause=config.COINBASE_PAUSE_S, sleep=sleep)
    written = candles.insert(conn, "coinbase", product, interval, rows)
    return written, candles.last_ts(conn, "coinbase", product, interval)


def fetch_okx_one(conn, inst_id, interval, get=kraken.http_get_json, now=time.time,
                  sleep=time.sleep):
    """New completed OKX US candles for one instrument. First run: the last
    OKX_BACKFILL_DAYS days. Returns (written, newest ts)."""
    since = candles.last_ts(conn, "okx_us", inst_id, interval)
    end_s = (int(now()) // (int(interval) * 60)) * int(interval) * 60
    start_s = since + int(interval) * 60 if since is not None else \
        end_s - config.OKX_BACKFILL_DAYS * 86400
    rows = okx.fetch_range(inst_id, interval, start_s, end_s, get=get,
                           pause=config.OKX_PAUSE_S, sleep=sleep)
    written = candles.insert(conn, "okx_us", inst_id, interval, rows)
    return written, candles.last_ts(conn, "okx_us", inst_id, interval)


def fmt_ts(ts):
    return time.strftime("%Y-%m-%d %H:%M", time.gmtime(ts)) + " UTC" if ts else "-"


def print_list(conn):
    print(f"{'source':<9}{'pair':<10}{'interval':>9}{'candles':>9}  {'first':<22}{'last':<22}")
    for source, pair, interval, n, first, last in candles.summary(conn):
        print(f"{source:<9}{pair:<10}{interval:>9}{n:>9}  {fmt_ts(first):<22}{fmt_ts(last):<22}")


def main(argv=None, get=kraken.http_get_json, sleep=time.sleep, now=time.time):
    ap = argparse.ArgumentParser(description="Fetch Kraken and Coinbase candles into candles.sqlite.")
    ap.add_argument("--db", default=config.CANDLES_PATH)
    ap.add_argument("--source", choices=["kraken", "coinbase", "okx_us", "all"],
                    help="default: all (kraken+coinbase), or kraken when --pair is given")
    ap.add_argument("--pair")
    ap.add_argument("--interval", type=int)
    ap.add_argument("--import", dest="import_csv", metavar="CSV")
    ap.add_argument("--list", action="store_true")
    args = ap.parse_args(argv)

    conn = candles.connect(args.db)
    try:
        if args.list:
            print_list(conn)
            return
        if args.import_csv:
            if not args.pair or not args.interval:
                ap.error("--import needs --pair and --interval")
            n = candles.insert(conn, "kraken", args.pair, args.interval, kraken.read_csv(args.import_csv))
            print(f"imported {n} candles: {args.pair} {args.interval} min from {args.import_csv}")
            return
        source = args.source or ("kraken" if args.pair else "all")
        jobs = []                                 # (source, pair, interval)
        if source in ("kraken", "all"):
            pairs = [args.pair] if args.pair else config.FETCH_PAIRS
            intervals = [args.interval] if args.interval else config.FETCH_INTERVALS
            jobs += [("kraken", p, iv) for p in pairs for iv in intervals]
        if source in ("coinbase", "all"):
            if args.pair:
                jobs.append(("coinbase", args.pair, args.interval or 1))
            else:
                jobs += [("coinbase", p, iv) for p, iv in config.COINBASE_FETCH]
        if source == "okx_us":
            if args.pair:
                jobs.append(("okx_us", args.pair, args.interval or 1))
            else:
                jobs += [("okx_us", p, iv) for p, iv in config.OKX_FETCH]
        failed = 0
        for i, (src, pair, interval) in enumerate(jobs):
            if i:
                sleep(config.FETCH_PAUSE_S)      # be polite to the public APIs
            try:
                if src == "kraken":
                    n, newest = fetch_one(conn, pair, interval, get)
                elif src == "coinbase":
                    n, newest = fetch_coinbase_one(conn, pair, interval, get, now, sleep)
                else:
                    n, newest = fetch_okx_one(conn, pair, interval, get, now, sleep)
                print(f"{src:<9}{pair:<10}{interval:>6} min  +{n:<6} newest {fmt_ts(newest)}")
            except Exception as e:               # one bad pair shouldn't stop the rest
                failed += 1
                print(f"{src:<9}{pair:<10}{interval:>6} min  FAILED: {type(e).__name__}: {e}")
        print()
        print_list(conn)
        if failed:
            print(f"\n{failed} fetch(es) failed; re-run later, nothing was lost.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
