import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pandas as pd
import requests

from ingestion.db import ensure_raw_tables, get_connection

BASE_CURRENCY = "USD"
QUOTE_CURRENCIES = ["EUR", "INR", "GBP"]
START_DATE = "2025-12-01"
LANDING_DIR = Path("/workspace/data/raw/fx_rates")


def fetch_fx_rates(start_date: str, end_date: str) -> pd.DataFrame:
    """Fetch daily FX rates from Frankfurter API and flatten nested JSON."""
    symbols = ",".join(QUOTE_CURRENCIES)
    url = f"https://api.frankfurter.dev/v1/{start_date}..{end_date}"
    resp = requests.get(
        url,
        params={"base": BASE_CURRENCY, "symbols": symbols},
        timeout=30,
    )
    resp.raise_for_status()
    payload = resp.json()

    rates_by_date = payload.get("rates", {})
    records: list[dict[str, object]] = []
    for rate_date_str, currency_map in sorted(rates_by_date.items()):
        rate_dt = date.fromisoformat(rate_date_str)
        for quote_currency, rate_val in sorted(currency_map.items()):
            records.append(
                {
                    "rate_date": rate_dt,
                    "base_currency": BASE_CURRENCY,
                    "quote_currency": quote_currency,
                    "exchange_rate": round(float(rate_val), 6),
                }
            )

    if not records:
        raise RuntimeError("No FX rate rows fetched from Frankfurter API.")

    return pd.DataFrame(records)


def save_parquet(df: pd.DataFrame) -> Path:
    """Persist raw FX extract to local Parquet landing zone (simulating S3)."""
    LANDING_DIR.mkdir(parents=True, exist_ok=True)
    out_path = LANDING_DIR / f"fx_rates_{date.today().isoformat()}.parquet"
    df.to_parquet(out_path, index=False)
    return out_path


def upsert_fx_rates(df: pd.DataFrame) -> tuple[int, int]:
    """Idempotently upsert FX rates into raw.fx_rates."""
    rows = [
        (
            row.rate_date,
            row.base_currency,
            row.quote_currency,
            float(row.exchange_rate),
        )
        for row in df.itertuples(index=False)
    ]

    upsert_sql = """
        INSERT INTO raw.fx_rates (
            rate_date, base_currency, quote_currency, exchange_rate
        )
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (rate_date, base_currency, quote_currency) DO UPDATE SET
            exchange_rate = EXCLUDED.exchange_rate,
            loaded_at = NOW();
    """

    with get_connection() as conn:
        ensure_raw_tables(conn)
        with conn.cursor() as cur:
            cur.executemany(upsert_sql, rows)
            cur.execute("SELECT COUNT(*) FROM raw.fx_rates;")
            total_count = int(cur.fetchone()[0])
        conn.commit()

    return len(rows), total_count


def main() -> dict[str, int | str]:
    end_date = date.today().isoformat()
    df = fetch_fx_rates(START_DATE, end_date)
    parquet_path = save_parquet(df)
    upserted, total_count = upsert_fx_rates(df)
    print(
        f"[fx_rates] fetched={len(df)} upserted={upserted} "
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
