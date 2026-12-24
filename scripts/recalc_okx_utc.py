#!/usr/bin/env python3
"""
One-off repair of the stored OKX candles.

Until the switch to bar=1Dutc, OKX daily candles opened at 16:00 UTC, so each one carried 16 hours of
the following day into the aggregate. This replaces them with 00:00 UTC candles and recomputes, for the
affected days only, aggregated_usd_daily, exchange_weights and premiums_daily from the stored candles of
the other exchanges and the stored USD/KRW rate.

    python scripts/recalc_okx_utc.py                      # measure only, on a read-only connection
    python scripts/recalc_okx_utc.py --apply BACKUP_DIR   # back up the affected rows, then write
    python scripts/recalc_okx_utc.py --revert BACKUP_DIR  # restore that backup

Writes happen in a single transaction. The last stored day is left alone: it may be partial, and the
pipeline rewrites it on its next run. Do not run it while the pipeline is running.
"""

import argparse
import os
import sys

import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import btc_spot_pipeline as p  # noqa: E402

OKX_SYMBOLS = ("BTC/USDT", "BTC/USDC")
UTC_TIME = "(o.timestamp AT TIME ZONE 'UTC')::time"

# Backup queries (exact decimals as text) and the statement that restores each one
BACKUPS = {
    "ohlcv_daily": (
        f"""SELECT o.exchange_id, o.symbol_id, o.timestamp::text, o.open::text, o.high::text, o.low::text,
                   o.close::text, o.volume::text, o.created_at::text
            FROM ohlcv_daily o JOIN exchanges e ON e.id = o.exchange_id
            WHERE e.name = 'OKX' AND (({UTC_TIME} <> '00:00') OR (o.timestamp >= %(start)s AND o.timestamp < %(end)s))""",
        "(exchange_id, symbol_id, timestamp)", ("open", "high", "low", "close", "volume")),
    "aggregated_usd_daily": (
        """SELECT timestamp::text, open::text, high::text, low::text, close::text, volume_usd::text, created_at::text
           FROM aggregated_usd_daily WHERE timestamp >= %(start)s AND timestamp < %(end)s""",
        "(timestamp)", ("open", "high", "low", "close", "volume_usd")),
    "exchange_weights": (
        """SELECT date::text, exchange_id, symbol_id, notional_usd::text, weight::text, created_at::text
           FROM exchange_weights WHERE date >= %(start)s::date AND date < %(end)s::date""",
        "(date, exchange_id, symbol_id)", ("notional_usd", "weight")),
    "premiums_daily": (
        """SELECT date::text, coinbase_premium_pct::text, kimchi_premium_pct::text, usdkrw_rate::text, created_at::text
           FROM premiums_daily WHERE date >= %(start)s::date AND date < %(end)s::date""",
        "(date)", ("coinbase_premium_pct", "kimchi_premium_pct", "usdkrw_rate")),
}


def read_sql(conn, sql, params=None) -> pd.DataFrame:
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return pd.DataFrame(cur.fetchall(), columns=[c[0] for c in cur.description])


def affected_window(conn):
    """Days to rewrite: from the first misdated OKX candle up to the last stored day, excluded."""
    row = read_sql(conn, f"""
        SELECT (SELECT min(o.timestamp) FROM ohlcv_daily o JOIN exchanges e ON e.id = o.exchange_id
                WHERE e.name = 'OKX' AND {UTC_TIME} <> '00:00') AS first_bad,
               (SELECT max(timestamp) FROM aggregated_usd_daily) AS last_day""").iloc[0]
    if pd.isna(row["first_bad"]):
        return None
    start = pd.Timestamp(row["first_bad"]).tz_convert("UTC").floor("D")
    end = pd.Timestamp(row["last_day"]).tz_convert("UTC").floor("D")
    return start, end


def load_candles(conn, start, end) -> pd.DataFrame:
    df = read_sql(conn, """
        SELECT o.timestamp, o.open::float8, o.high::float8, o.low::float8, o.close::float8, o.volume::float8,
               s.name AS symbol, e.name AS exchange
        FROM ohlcv_daily o JOIN exchanges e ON e.id = o.exchange_id JOIN symbols s ON s.id = o.symbol_id
        WHERE o.timestamp >= %s AND o.timestamp < %s""", (start.to_pydatetime(), end.to_pydatetime()))
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    return df


def load_fx(conn, start, end) -> pd.DataFrame:
    fx = read_sql(conn, """SELECT date, usdkrw_rate::float8 AS "USDKRW" FROM premiums_daily
                           WHERE date >= %s AND date < %s AND usdkrw_rate IS NOT NULL ORDER BY date""",
                  (start.date(), end.date()))
    fx["date"] = pd.to_datetime(fx["date"], utc=True)
    return fx.set_index("date")


def fetch_okx_utc(start, end) -> pd.DataFrame:
    """Download the UTC candles of the window; fail if a single day is missing."""
    days = pd.date_range(start, end, inclusive="left")
    parts = []
    for symbol in OKX_SYMBOLS:
        df = p.OKXFetcher.fetch(symbol, start_ms=p.to_ms(start.to_pydatetime()))
        if not df.empty:
            df = df[(df["timestamp"] >= start) & (df["timestamp"] < end)]
        missing = len(days.difference(pd.DatetimeIndex(df["timestamp"]))) if not df.empty else len(days)
        if missing or len(df) != len(days):
            raise SystemExit(f"OKX {symbol}: {missing} of {len(days)} days missing; nothing was written")
        parts.append(df)
    return pd.concat(parts, ignore_index=True)


def compute(candles: pd.DataFrame, fx: pd.DataFrame):
    """Same calculation as the pipeline, from candles of every exchange."""
    named = []
    for (exch, sym), df in candles.groupby(["exchange", "symbol"]):
        if exch != "Upbit":
            named.append(("Hyperliquid BTC/USD" if exch == "Hyperliquid" else f"{exch} {sym}", df))
    coinbase = candles[candles["exchange"] == "Coinbase"]
    cb = p.compute_coinbase_premium(coinbase, [df for name, df in named if not name.startswith("Coinbase")])
    ref = cb[["date", "ref_close"]].rename(columns={"ref_close": "close"})
    kimchi = p.compute_kimchi_premium(candles[candles["exchange"] == "Upbit"], ref, fx)
    return p.aggregate_usd_candles([df for _, df in named]), p.compute_daily_weights(named), cb, kimchi


def summarize(old, new):
    """Print how much each derived table changes."""
    a = old[0].set_index("timestamp").join(new[0].set_index("timestamp"), lsuffix="_old", rsuffix="_new")
    print(f"\nDays: {len(a)}")
    for col in ("open", "high", "low", "close", "volume_usd"):
        d = (a[f"{col}_new"] / a[f"{col}_old"] - 1) * 100
        print(f"  {col:<10} change %: mean {d.mean():+.4f} | mean abs {d.abs().mean():.4f} | "
              f"p95 abs {d.abs().quantile(0.95):.4f} | max abs {d.abs().max():.4f} ({d.abs().idxmax().date()})")
    keys = ["date", "name"]
    w = old[1].set_index(keys)["weight"].to_frame("old").join(new[1].set_index(keys)["weight"].rename("new"), how="outer")
    w = w.fillna(0).reset_index()
    w["is_okx"] = w["name"].str.startswith("OKX")
    okx = w[w["is_okx"]].groupby("date")[["old", "new"]].sum() * 100
    d = okx["new"] - okx["old"]
    print(f"  OKX weight: {okx['old'].mean():.2f}% -> {okx['new'].mean():.2f}% | mean abs change {d.abs().mean():.2f} pp "
          f"| max {d.abs().max():.2f} pp ({d.abs().idxmax().date()})")
    for label, i, col in (("Coinbase premium", 2, "coinbase_premium_pct"), ("Kimchi premium", 3, "kimchi_pct")):
        d = new[i].set_index("date")[col] - old[i].set_index("date")[col]
        print(f"  {label}: mean abs change {d.abs().mean():.4f} pp | max {d.abs().max():.4f} pp ({d.abs().idxmax().date()})")


def upsert(cur, table, columns, conflict, updates, rows):
    import psycopg2.extras
    sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in updates)
    psycopg2.extras.execute_values(
        cur, f"INSERT INTO {table} ({', '.join(columns)}) VALUES %s ON CONFLICT {conflict} DO UPDATE SET {sets}", rows)
    print(f"[DB] {table}: {len(rows)} rows")


def delete_okx(cur, start, end):
    cur.execute(f"""DELETE FROM ohlcv_daily o USING exchanges e WHERE e.id = o.exchange_id AND e.name = 'OKX'
                    AND (({UTC_TIME} <> '00:00') OR (o.timestamp >= %s AND o.timestamp < %s))""", (start, end))
    print(f"[DB] ohlcv_daily: {cur.rowcount} OKX rows deleted")


def write_backup(conn, folder, start, end):
    os.makedirs(folder, exist_ok=True)
    if os.listdir(folder):
        raise SystemExit(f"{folder} is not empty; nothing was written")
    for table, (sql, _, _) in BACKUPS.items():
        df = read_sql(conn, sql, {"start": start, "end": end})
        df.to_csv(os.path.join(folder, f"{table}.csv"), index=False)
        print(f"[backup] {table}: {len(df)} rows")
    pd.DataFrame([{"start": start, "end": end}]).to_csv(os.path.join(folder, "window.csv"), index=False)


def write_new(conn, okx, new, start, end):
    agg, weights, cb, kimchi = new
    with conn.cursor() as cur:
        cur.execute("SELECT name, id FROM exchanges")
        exchanges = dict(cur.fetchall())
        cur.execute("SELECT name, id FROM symbols")
        symbols = dict(cur.fetchall())
        delete_okx(cur, start, end)
        upsert(cur, "ohlcv_daily", ("exchange_id", "symbol_id", "timestamp", "open", "high", "low", "close", "volume"),
               *BACKUPS["ohlcv_daily"][1:],
               [(exchanges["OKX"], symbols[r.symbol], r.timestamp, r.open, r.high, r.low, r.close, r.volume)
                for r in okx.itertuples()])
        upsert(cur, "aggregated_usd_daily", ("timestamp", "open", "high", "low", "close", "volume_usd"),
               *BACKUPS["aggregated_usd_daily"][1:],
               [(r.timestamp, r.open, r.high, r.low, r.close, r.volume_usd) for r in agg.itertuples()])
        rows = []
        for r in weights.itertuples():
            exch, sym = r.name.split(" ", 1)
            rows.append((r.date.date(), exchanges[exch], symbols[sym], r.notional_usd, r.weight))
        upsert(cur, "exchange_weights", ("date", "exchange_id", "symbol_id", "notional_usd", "weight"),
               *BACKUPS["exchange_weights"][1:], rows)
        prem = cb.merge(kimchi[["date", "kimchi_pct"]], on="date", how="inner")
        upsert(cur, "premiums_daily", ("date", "coinbase_premium_pct", "kimchi_premium_pct"),
               "(date)", ("coinbase_premium_pct", "kimchi_premium_pct"),
               [(r.date.date(), r.coinbase_premium_pct, r.kimchi_pct) for r in prem.itertuples()])


def revert(conn, folder):
    window = pd.read_csv(os.path.join(folder, "window.csv")).iloc[0]
    with conn.cursor() as cur:
        delete_okx(cur, window["start"], window["end"])
        for table, (_, conflict, updates) in BACKUPS.items():
            df = pd.read_csv(os.path.join(folder, f"{table}.csv"), dtype=str, keep_default_na=False)
            rows = [tuple(v if v != "" else None for v in r) for r in df.itertuples(index=False)]
            upsert(cur, table, list(df.columns), conflict, updates, rows)


def run(args) -> int:
    conn = p.get_db_connection()
    try:
        if args.revert:
            revert(conn, args.revert)
            conn.commit()
            print("Reverted.")
            return 0
        if not args.apply:
            conn.set_session(readonly=True)
        window = affected_window(conn)
        if window is None:
            print("No misdated OKX candles: nothing to do.")
            return 0
        start, end = window
        print(f"Window: {start.date()} to {(end - pd.Timedelta(days=1)).date()}")
        stored, fx = load_candles(conn, start, end), load_fx(conn, start, end)
        okx = fetch_okx_utc(start, end)
        others = stored[stored["exchange"] != "OKX"]
        new = compute(pd.concat([others, okx], ignore_index=True), fx)
        summarize(compute(stored, fx), new)
        print(f"\nRows: {len(okx)} OKX candles, {len(new[0])} aggregated, {len(new[1])} weights, {len(new[2])} premiums")
        if not args.apply:
            print("Measure only: nothing was written.")
            return 0
        write_backup(conn, args.apply, start, end)
        write_new(conn, okx, new, start, end)
        conn.commit()
        print("Applied.")
        return 0
    finally:
        conn.close()  # rolls back anything uncommitted


def main() -> int:
    parser = argparse.ArgumentParser(description="Replace misdated OKX candles and recompute the affected days.")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--apply", metavar="BACKUP_DIR", help="write the changes, after a backup to this empty folder")
    group.add_argument("--revert", metavar="BACKUP_DIR", help="restore the backup made by --apply")
    try:
        return p.db_operation(run)(parser.parse_args())
    except p.DatabaseError as e:
        print(f"FAILED, nothing was written: {e}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
