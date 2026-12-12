import os
import psycopg


def get_connection() -> psycopg.Connection:
    """Create a PostgreSQL connection using environment variables."""
    return psycopg.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "finance_dw"),
        user=os.environ.get("POSTGRES_USER", "de_user"),
        password=os.environ.get("POSTGRES_PASSWORD", "de_password"),
    )


def ensure_raw_tables(conn: psycopg.Connection) -> None:
    """Create raw schema and ingestion target tables if they do not exist."""
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.market_prices (
                price_date DATE NOT NULL,
                ticker TEXT NOT NULL,
                open_price NUMERIC(18, 6),
                high_price NUMERIC(18, 6),
                low_price NUMERIC(18, 6),
                close_price NUMERIC(18, 6),
                volume BIGINT,
                currency TEXT,
                loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (price_date, ticker)
            );
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.fx_rates (
                rate_date DATE NOT NULL,
                base_currency TEXT NOT NULL,
                quote_currency TEXT NOT NULL,
                exchange_rate NUMERIC(18, 6) NOT NULL,
                loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (rate_date, base_currency, quote_currency)
            );
            """
        )
    conn.commit()
