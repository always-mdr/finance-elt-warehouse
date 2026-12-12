import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd
import yfinance as yf

from ingestion.db import ensure_raw_tables, get_connection

TICKERS = ["VOO", "AAPL", "MSFT", "GLD"]
START_DATE = "2025-12-01"
LANDING_DIR = Path("/workspace/data/raw/market_prices")


def fetch_market_prices(tickers: list[str], start_date: str, end_date: str) -> pd.DataFrame:
    """Fetch daily OHLCV market prices per ticker via yfinance."""
    frames: list[pd.DataFrame] = []
    for ticker in tickers:
        yt = yf.Ticker(ticker)
        hist = yt.history(start=start_date, end=end_date, auto_adjust=True)
        if hist.empty:
            continue

        currency = "USD"
        try:
            fast_info = yt.fast_info
            if fast_info and "currency" in fast_info and fast_info["currency"]:
                currency = str(fast_info["currency"])
        except Exception:
            pass

        df = hist.reset_index().copy()
        date_col = "Date" if "Date" in df.columns else df.columns[0]
        df["price_date"] = pd.to_datetime(df[date_col]).dt.tz_localize(None).dt.date
        df["ticker"] = ticker
        df["open_price"] = df["Open"].astype(float).round(6)
        df["high_price"] = df["High"].astype(float).round(6)
        df["low_price"] = df["Low"].astype(float).round(6)
        df["close_price"] = df["Close"].astype(float).round(6)
        df["volume"] = df["Volume"].fillna(0).astype("int64")
        df["currency"] = currency

        frames.append(
            df[
                [
                    "price_date",
                    "ticker",
                    "open_price",
                    "high_price",
                    "low_price",
                    "close_price",
                    "volume",
                    "currency",
                ]
            ]
        )

    if not frames:
        raise RuntimeError("No market price rows fetched from yfinance.")

    return pd.concat(frames, ignore_index=True)


def save_parquet(df: pd.DataFrame) -> Path:
    """Persist raw extract to local Parquet landing zone (simulating S3)."""
    LANDING_DIR.mkdir(parents=True, exist_ok=True)
    out_path = LANDING_DIR / f"market_prices_{date.today().isoformat()}.parquet"
    df.to_parquet(out_path, index=False)
    return out_path


def upsert_market_prices(df: pd.DataFrame) -> tuple[int, int]:
    """Idempotently upsert market prices into raw.market_prices."""
    rows = [
        (
            row.price_date,
            row.ticker,
            float(row.open_price),
            float(row.high_price),
            float(row.low_price),
            float(row.close_price),
            int(row.volume),
            row.currency,
        )
        for row in df.itertuples(index=False)
    ]

    upsert_sql = """
        INSERT INTO raw.market_prices (
            price_date, ticker, open_price, high_price, low_price, close_price, volume, currency
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (price_date, ticker) DO UPDATE SET
            open_price = EXCLUDED.open_price,
            high_price = EXCLUDED.high_price,
            low_price = EXCLUDED.low_price,
            close_price = EXCLUDED.close_price,
            volume = EXCLUDED.volume,
            currency = EXCLUDED.currency,
            loaded_at = NOW();
    """

    with get_connection() as conn:
        ensure_raw_tables(conn)
        with conn.cursor() as cur:
            cur.executemany(upsert_sql, rows)
            cur.execute("SELECT COUNT(*) FROM raw.market_prices;")
            total_count = int(cur.fetchone()[0])
        conn.commit()

    return len(rows), total_count


def main() -> dict[str, int | str]:
    end_date = (date.today() + timedelta(days=1)).isoformat()
    df = fetch_market_prices(TICKERS, START_DATE, end_date)
    parquet_path = save_parquet(df)
    upserted, total_count = upsert_market_prices(df)
    print(
        f"[market_prices] fetched={len(df)} upserted={upserted} "
        f"total_in_db={total_count} parquet={parquet_path}"
    )
    return {
        "fetched": len(df),
        "upserted": upserted,
        "total_in_db": total_count,
        "parquet_path": str(parquet_path),
    }


if __name__ == "__main__":
    main()
