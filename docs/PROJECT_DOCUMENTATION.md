# Technical Design Document & End-to-End Execution Playbook
## Personal Finance, Market & FX ELT Data Warehouse (`finance-elt-warehouse`)

---

## 1. Document Control & Executive Summary

| Field | Value |
|---|---|
| **Project Name** | Personal Finance, Market & FX ELT Data Warehouse |
| **Repository** | `https://github.com/always-mdr/finance-elt-warehouse` |
| **Owner / Author** | `always-mdr` |
| **Document Version** | `1.0` |
| **Status** | Live / Verified (Docker Phase 1 Complete) |
| **Primary Stack** | Python 3.12, PostgreSQL 16, dbt Core (`1.13.0-b1` / `dbt-postgres 1.11.0`), Docker Compose, Adminer |
| **Data Sources** | Yahoo Finance (`yfinance`), Frankfurter ECB FX API (`api.frankfurter.dev`), CSV Trade Ledger |
| **Last Updated** | `2026-12-14` |

### 1.1 Business Problem
Investors holding multi-asset portfolios (equities, ETFs, commodities) across multiple reporting currencies (`USD`, `INR`, `EUR`, `GBP`) cannot rely on raw broker trade logs or raw market price feeds to answer daily analytical questions:
1. Stock markets close on weekends and public holidays, and the European Central Bank (ECB) does not publish FX rates on weekends. Joining raw trades to raw prices/FX directly drops weekend valuation days.
2. Trade ledgers record isolated `BUY` and `SELL` events—not daily share balances, weighted-average cost basis, or unrealized profit and loss (`P&L`).
3. Re-running daily ingestion scripts naively creates duplicate rows unless ingestion is explicitly designed to be **idempotent**.

### 1.2 Project Objectives & Analytical Questions Answered
This project implements a production-style **Batch ELT (Extract, Load, Transform)** pipeline and **Kimball Star Schema** data warehouse that answers:
- **Daily Portfolio Valuation:** What is the exact market value of each holding and the total portfolio on *every calendar day* in `USD`, `INR`, `EUR`, and `GBP`?
- **Cost Basis & Unrealized P&L:** After multiple buys and partial sells, what is the current average cost per share, remaining cost basis, and unrealized P&L (`$` and `%`)?
- **Market Performance & Risk:** What are each asset's daily return (`%`), 7-day moving average, 30-day moving average, and 30-day rolling volatility?

### 1.3 Project Scope
- **Phase 1 (Implemented & Verified — This Document):** 100% local containerized warehouse in Docker (`postgres`, `adminer`, `app`) with Parquet raw archival, idempotent Python EL, 3-layer dbt transformations, 73 automated data tests, and lineage docs.
- **Phase 2 (Blueprinted in Section 7):** Lift-and-shift migration to **AWS S3** (raw landing) + **Snowflake** (cloud warehouse + Snowpipe/`COPY INTO`) + **GitHub Actions** (CI/CD & daily scheduling).

---

## 2. System Architecture & Architecture Decision Records (ADRs)

### 2.1 End-to-End Architecture

```mermaid
flowchart LR
    YF["Yahoo Finance (yfinance API)"] -->|"Python Extract"| PQ1["Local Landing (data/raw/market_prices/*.parquet)"]
    FF["Frankfurter API (api.frankfurter.dev)"] -->|"Python Extract"| PQ2["Local Landing (data/raw/fx_rates/*.parquet)"]
    CSV["Seed CSVs (asset_metadata & transactions)"] -->|"dbt seed"| RAW

    PQ1 -->|"psycopg Upsert (ON CONFLICT)"| RAW["PostgreSQL: raw Schema"]
    PQ2 -->|"psycopg Upsert (ON CONFLICT)"| RAW

    RAW -->|"dbt views"| STG["PostgreSQL: staging Schema (stg_*)"]
    STG -->|"dbt views (Date Spine + Forward-Fill)"| INT["PostgreSQL: intermediate Schema (int_*)"]
    INT -->|"dbt tables (Star Schema)"| MARTS["PostgreSQL: marts Schema (dim_* & fct_*)"]

    MARTS -->|"73 Automated Tests"| TEST["dbt test & Singular SQL Assertions"]
    MARTS -->|"Browser SQL UI :8080"| ADM["Adminer / BI Consumers"]
```

### 2.2 Warehouse Schema Layering

| Schema | Layer Role | Materialization | Who/What Writes Here | Downstream Consumer |
|---|---|---|---|---|
| `raw` | Immutable landing zone for raw API extracts & seed CSVs | Tables | Python (`ingestion/*.py`) + `dbt seed` | `staging` models only |
| `staging` | 1:1 source cleanup: type casting, trimming, casing, derived row flags | Views | `dbt` | `intermediate` models |
| `intermediate` | Business logic building blocks: calendar spine, weekend forward-fill, running balances | Views | `dbt` | `marts` models |
| `marts` | Analytics-ready Kimball Star Schema (`dim_*` and `fct_*`) | Physical Tables | `dbt` | Adminer, SQL analysts, BI tools |

### 2.3 Architecture Decision Records (ADRs)

| ID | Decision | Why We Chose It (Engineering Rationale) | Trade-Off / Future Evolution |
|---|---|---|---|
| **ADR-01** | **ELT over ETL** (`pandas` only for E&L; SQL/dbt for T) | Keeping joins, window functions, and P&L math in SQL lets the warehouse engine optimize execution and gives us automatic dbt lineage, modularity, and automated testing. `pandas` is used strictly as thin glue because `yfinance` returns a DataFrame. | For massive datasets (100M+ rows), `pandas` in Python can be swapped for `pyarrow`, `polars`, or `dlt` without touching any SQL downstream. |
| **ADR-02** | **Docker-first local environment** | Pins `Python 3.12`, `PostgreSQL 16`, `dbt-postgres`, and `Adminer` in reproducible containers so there are zero "works on my machine" dependency conflicts and zero cloud trial/billing pressure during development. | Switching to cloud later only swaps the storage/adapter target (`dbt-postgres` → `dbt-snowflake`). |
| **ADR-03** | **Idempotent upserts + Parquet landing files** | Re-running ingestion uses `INSERT ... ON CONFLICT DO UPDATE` on composite primary keys, guaranteeing zero duplicate rows if a job retries. Writing `data/raw/*.parquet` creates an immutable audit trail mirroring an AWS S3 raw zone. | In Snowflake, Snowpipe is append-only; moving to Snowpipe means shifting deduplication into `staging` using `QUALIFY ROW_NUMBER()`. |
| **ADR-04** | **Custom `generate_schema_name` macro** | By default, dbt concatenates `target.schema` with custom schemas (creating `public_staging` instead of `staging`). Overriding the macro keeps schemas clean (`raw`, `staging`, `intermediate`, `marts`)—matching enterprise warehouse conventions. | In multi-developer environments, teams often switch the macro back to prefix dev schemas (e.g., `alice_marts`) while keeping `prod` unprefixed. |
| **ADR-05** | **`COUNT` + `FIRST_VALUE` forward-fill** | PostgreSQL 16 does **not** support `LAST_VALUE(col IGNORE NULLS)` (which Snowflake/BigQuery support). Using a gaps-and-islands `COUNT(col)` group + `FIRST_VALUE(col)` produces identical forward-fill behavior in pure ANSI/Postgres SQL. | Can be simplified to `LAST_VALUE(col) IGNORE NULLS` when migrating SQL dialect to Snowflake. |
| **ADR-06** | **Weighted-Average Cost Basis in SQL** | Real-world portfolios have multiple buys at different prices plus partial sells. Tracking `cumulative_buy_cost_usd / cumulative_buy_shares` in `int_daily_positions` gives an accurate, auditable cost basis without procedural loops. | Assumes average-cost accounting (rather than FIFO lot matching, which would require recursive/lot-level matching). |

---

## 3. Data Model, Star Schema & Data Dictionary

### 3.1 Marts Star Schema (Entity-Relationship Diagram)

```mermaid
erDiagram
    dim_dates ||--o{ fct_daily_prices : "price_date = date_day"
    dim_assets ||--o{ fct_daily_prices : "ticker = ticker"
    dim_dates ||--o{ fct_portfolio_daily : "valuation_date = date_day"
    dim_assets ||--o{ fct_portfolio_daily : "ticker = ticker"

    dim_dates {
        date date_day PK
        int year
        int quarter
        int month
        text month_name
        int day_of_week
        text day_name
        boolean is_weekend
    }

    dim_assets {
        text ticker PK
        text asset_name
        text asset_class
        text sector
        text quote_currency
    }

    fct_daily_prices {
        text daily_price_id PK
        date price_date FK
        text ticker FK
        numeric close_price_usd
        boolean is_trading_day
        numeric prev_close_price_usd
        numeric daily_return_pct
        numeric ma_7d_usd
        numeric ma_30d_usd
        numeric volatility_30d_pct
    }

    fct_portfolio_daily {
        text portfolio_daily_id PK
        date valuation_date FK
        text ticker FK
        numeric shares_held
        numeric close_price_usd
        numeric market_value_usd
        numeric cost_basis_usd
        numeric unrealized_pnl_usd
        numeric unrealized_pnl_pct
        numeric usd_to_inr_rate
        numeric market_value_inr
        numeric usd_to_eur_rate
        numeric market_value_eur
        numeric usd_to_gbp_rate
        numeric market_value_gbp
    }
```

### 3.2 dbt Transformation Lineage (DAG)

```mermaid
flowchart LR
    S_MP["source: raw.market_prices"] --> STG_MP["stg_market_prices"]
    S_FX["source: raw.fx_rates"] --> STG_FX["stg_fx_rates"]
    SEED_TX["seed: portfolio_transactions"] --> STG_TX["stg_transactions"]
    SEED_AS["seed: asset_metadata"] --> STG_AS["stg_assets"]

    STG_MP --> INT_DS["int_date_spine"]
    INT_DS --> INT_PF["int_prices_filled"]
    STG_AS --> INT_PF
    STG_MP --> INT_PF

    INT_DS --> INT_FF["int_fx_filled"]
    STG_FX --> INT_FF

    INT_DS --> INT_DP["int_daily_positions"]
    STG_AS --> INT_DP
    STG_TX --> INT_DP

    INT_DS --> DIM_D["marts.dim_dates"]
    STG_AS --> DIM_A["marts.dim_assets"]
    INT_PF --> FCT_P["marts.fct_daily_prices"]
    INT_DP --> FCT_PF["marts.fct_portfolio_daily"]
    INT_PF --> FCT_PF
    INT_FF --> FCT_PF

    FCT_P --> T1["test: assert_positive_prices"]
    INT_DP --> T2["test: assert_no_negative_holdings"]
```

### 3.3 Complete Data Dictionary (All 16 Warehouse Objects)

| Schema | Object | Type | Grain / Primary Key | Verified Rows | Description & Key Columns |
|---|---|---|---:|---:|---|
| `raw` | `market_prices` | Table | `(price_date, ticker)` | 1,040 | Raw OHLCV stock/ETF prices (`open_price`, `high_price`, `low_price`, `close_price`, `volume`, `currency`, `loaded_at`) |
| `raw` | `fx_rates` | Table | `(rate_date, base_currency, quote_currency)` | 792 | Raw ECB daily exchange rates (`USD` → `EUR`, `INR`, `GBP`, `exchange_rate`, `loaded_at`) |
| `raw` | `asset_metadata` | Seed Table | `ticker` | 4 | Static asset attributes (`asset_name`, `asset_class`, `sector`, `quote_currency`) |
| `raw` | `portfolio_transactions` | Seed Table | `transaction_id` | 12 | Mock personal trade ledger (`trade_date`, `ticker`, `side`, `quantity`, `trade_price_usd`, `account`) |
| `staging` | `stg_market_prices` | View | `(price_date, ticker)` | 1,040 | Standardized types, upper/trimmed `ticker` & `currency`, filters null close prices |
| `staging` | `stg_fx_rates` | View | `(rate_date, base_currency, quote_currency)` | 792 | Standardized types and upper/trimmed currency codes |
| `staging` | `stg_transactions` | View | `transaction_id` | 12 | Adds `signed_quantity` (`+` BUY / `-` SELL) and `gross_amount_usd` |
| `staging` | `stg_assets` | View | `ticker` | 4 | Standardized asset metadata view |
| `intermediate` | `int_date_spine` | View | `date_day` | 376 | Continuous calendar from `min(price_date)` (`2025-12-01`) to `max(price_date)` (`2026-12-11`) |
| `intermediate` | `int_prices_filled` | View | `price_day_id` (`date_day \| ticker`) | 1,504 | `376 days × 4 tickers`, weekend/holiday gaps forward-filled; flags `is_trading_day` |
| `intermediate` | `int_fx_filled` | View | `fx_day_id` (`date_day \| base \| quote`) | 1,128 | `376 days × 3 currencies`, weekend/holiday ECB gaps forward-filled; flags `is_published_day` |
| `intermediate` | `int_daily_positions` | View | `position_day_id` (`date_day \| ticker`) | 1,285 | Running `shares_held`, `avg_cost_per_share_usd`, and `cost_basis_usd` from each asset's first trade date |
| `marts` | `dim_dates` | Table | `date_day` | 376 | Calendar dimension (`year`, `quarter`, `month`, `month_name`, `day_of_week`, `day_name`, `is_weekend`) |
| `marts` | `dim_assets` | Table | `ticker` | 4 | Asset dimension (`VOO`, `AAPL`, `MSFT`, `GLD`) |
| `marts` | `fct_daily_prices` | Table | `daily_price_id` (`price_date \| ticker`) | 1,504 | Daily prices + `prev_close_price_usd`, `daily_return_pct`, `ma_7d_usd`, `ma_30d_usd`, `volatility_30d_pct` |
| `marts` | `fct_portfolio_daily` | Table | `portfolio_daily_id` (`valuation_date \| ticker`) | 1,285 | Daily active holdings (`shares_held > 0`), USD market value, cost basis, unrealized P&L, and INR/EUR/GBP values |

---

## 4. Prerequisites & Workstation Setup

Before executing the build from scratch, ensure the following are installed and running on your machine:

1. **Docker Desktop** (includes Docker Engine + Docker Compose v2) — must be running in the background.
2. **Git** — for version control and pushing to GitHub.
3. **Web Browser** — to inspect tables in Adminer (`http://localhost:8080`) or view dbt lineage docs.
4. **Ports Available:** `5432` (PostgreSQL) and `8080` (Adminer) must not already be bound by another local Postgres or web server.

Verify your prerequisites in a terminal:

```bash
docker --version
docker compose version
docker info >/dev/null 2>&1 && echo "Docker daemon is running"
git --version
lsof -i :5432 -i :8080
```

---

## 5. End-to-End Step-by-Step Build & Execution Playbook

Follow Phases 1 through 8 in exact order to build, run, verify, and ship the entire project from an empty directory.

---

### Phase 1 — Project Directory, Secrets & Git Hygiene

#### What & Why
We create a clean directory structure separating database init SQL, Python ingestion, and dbt transformations. We also isolate credentials in `.env` and exclude secrets, generated build artifacts, and raw local data dumps via `.gitignore` so credentials never leak to GitHub.

#### How
**Step 1.1:** Create the project folder tree:

```bash
mkdir -p finance-elt-warehouse/{sql,ingestion,docs,dbt/{macros,models/{staging,intermediate,marts},seeds,tests}}
cd finance-elt-warehouse
```

**Step 1.2:** Create `.env` (used locally by Docker Compose) and `.env.example` (safe template committed to Git):

`.env` (and `.env.example`):
```env
POSTGRES_USER=de_user
POSTGRES_PASSWORD=de_password
POSTGRES_DB=finance_dw
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
```

**Step 1.3:** Create `.gitignore`:

```gitignore
.env
__pycache__/
*.pyc
data/raw/
dbt/target/
dbt/dbt_packages/
dbt/logs/
dbt/.user.yml
```

> **Why each entry is ignored:** `.env` holds credentials; `data/raw/` holds re-fetchable binary Parquet extracts; `dbt/target/` & `dbt/logs/` are generated on `dbt build`; `dbt/.user.yml` stores dbt's local telemetry UUID.

---

### Phase 2 — Docker Infrastructure & Warehouse Schemas

#### What & Why
We spin up 3 containers on an isolated Docker Compose network:
1. **`postgres` (`postgres:16-alpine`)**: Our local data warehouse, with persistent named volume `pg_data` so data survives container restarts.
2. **`adminer` (`adminer:latest`)**: A lightweight browser SQL client on port `8080`.
3. **`app` (custom `python:3.12-slim` image)**: Our isolated Python + dbt execution container with the project folder live-mounted at `/workspace`.

#### How
**Step 2.1:** Create `sql/init.sql` (runs automatically the first time Postgres initializes its volume):

```sql
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS intermediate;
CREATE SCHEMA IF NOT EXISTS marts;
```

**Step 2.2:** Create `Dockerfile`:

```dockerfile
FROM python:3.12-slim

WORKDIR /workspace

# git is needed for dbt packages compatibility
RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    dbt-postgres \
    yfinance \
    requests \
    psycopg[binary] \
    pandas \
    pyarrow

# Keep container alive so we can exec Python & dbt commands interactively
CMD ["sleep", "infinity"]
```

**Step 2.3:** Create `docker-compose.yml`:

```yaml
services:
  postgres:
    image: postgres:16-alpine
    env_file: .env
    ports:
      - "5432:5432"
    volumes:
      - pg_data:/var/lib/postgresql/data
      - ./sql/init.sql:/docker-entrypoint-initdb.d/init.sql:ro
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $$POSTGRES_USER -d $$POSTGRES_DB"]
      interval: 5s
      timeout: 5s
      retries: 5

  adminer:
    image: adminer:latest
    ports:
      - "8080:8080"
    depends_on:
      postgres:
        condition: service_healthy

  app:
    build: .
    env_file: .env
    volumes:
      - .:/workspace
    depends_on:
      postgres:
        condition: service_healthy

volumes:
  pg_data:
```

> **Key engineering details:**
> - `condition: service_healthy` ensures `app` and `adminer` wait until Postgres is actually accepting connections—preventing race-condition crashes on startup.
> - Inside `docker-compose.yml`, `$$POSTGRES_USER` escapes the `$` so Docker Compose passes `$POSTGRES_USER` into the Postgres container shell rather than expanding it on the host.

**Step 2.4:** Build and start the stack:

```bash
# Optional precaution if Docker BuildKit hits a registry TLS error on base image metadata:
docker pull python:3.12-slim

# Build app image and start all 3 services in the background
docker compose up -d --build

# Check container health and ports
docker compose ps
```

#### Verification Checkpoint (Expected Output)
```text
NAME                               IMAGE                       SERVICE    STATUS
finance-elt-warehouse-adminer-1    adminer:latest              adminer    Up
finance-elt-warehouse-app-1        finance-elt-warehouse-app   app        Up
finance-elt-warehouse-postgres-1   postgres:16-alpine          postgres   Up (healthy)
```

---

### Phase 3 — Idempotent Python Extract & Load Pipeline

#### What & Why
We write modular Python scripts in `ingestion/` to pull daily stock/ETF prices and FX rates, archive raw extracts to local Parquet files (simulating an AWS S3 raw landing zone), and load them into Postgres **idempotently** using `INSERT ... ON CONFLICT DO UPDATE`. Running the pipeline once or 100 times produces the exact same warehouse state with zero duplicate rows.

#### How
**Step 3.1:** Create an empty package marker `ingestion/__init__.py`.

**Step 3.2:** Create `ingestion/db.py` (database connection & DDL setup):

```python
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
```

**Step 3.3:** Create `ingestion/extract_market_prices.py`:
- Fetches each ticker individually with `yf.Ticker(ticker).history(..., auto_adjust=True)` to avoid MultiIndex column bugs that `yf.download()` introduces when passed multiple tickers.
- Adds `Path(__file__).resolve().parent.parent` to `sys.path` so `python /workspace/ingestion/extract_market_prices.py` works cleanly without needing manual `PYTHONPATH` exports.

```python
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
```

**Step 3.4:** Create `ingestion/extract_fx_rates.py`:

```python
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
```

**Step 3.5:** Create `ingestion/run_all.py`:

```python
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ingestion import extract_fx_rates, extract_market_prices


def main() -> None:
    print("=== Starting Extract & Load (EL) Pipeline ===")
    market_summary = extract_market_prices.main()
    fx_summary = extract_fx_rates.main()
    print("=== EL Pipeline Complete ===")
    print(
        f"Summary -> market_prices: {market_summary['total_in_db']} rows | "
        f"fx_rates: {fx_summary['total_in_db']} rows"
    )


if __name__ == "__main__":
    main()
```

**Step 3.6:** Execute the pipeline **twice** back-to-back to verify idempotency and inspect the generated Parquet files:

```bash
docker compose exec -T app python /workspace/ingestion/run_all.py
docker compose exec -T app python /workspace/ingestion/run_all.py
ls -lh data/raw/market_prices data/raw/fx_rates
```

#### Verification Checkpoint (Expected Output)
Both runs must report the **exact same `total_in_db`** (`1040` and `792` as of `2026-12-12`):
```text
=== RUN 1 ===
[market_prices] fetched=1040 upserted=1040 total_in_db=1040 parquet=/workspace/data/raw/market_prices/market_prices_2026-12-12.parquet
[fx_rates] fetched=792 upserted=792 total_in_db=792 parquet=/workspace/data/raw/fx_rates/fx_rates_2026-12-12.parquet
Summary -> market_prices: 1040 rows | fx_rates: 792 rows

=== RUN 2 ===
[market_prices] fetched=1040 upserted=1040 total_in_db=1040 parquet=/workspace/data/raw/market_prices/market_prices_2026-12-12.parquet
[fx_rates] fetched=792 upserted=792 total_in_db=792 parquet=/workspace/data/raw/fx_rates/fx_rates_2026-12-12.parquet
Summary -> market_prices: 1040 rows | fx_rates: 792 rows
```

---

### Phase 4 — dbt Core Configuration, Custom Macro & Seed Data

#### What & Why
Now we wire up **dbt Core** inside `dbt/`:
- `dbt_project.yml` defines layer materializations (`staging` and `intermediate` as lightweight views; `marts` as fast physical tables).
- `profiles.yml` reads database credentials from environment variables via `env_var(...)`.
- `macros/generate_schema_name.sql` forces dbt to create schemas named `raw`, `staging`, `intermediate`, `marts` directly (without `public_` prefixes).
- `seeds/` stores version-controlled static CSVs (`asset_metadata.csv` and `portfolio_transactions.csv`) loaded into `raw` via `dbt seed`.

#### How
**Step 4.1:** Create `dbt/dbt_project.yml`:

```yaml
name: 'finance_elt_warehouse'
version: '1.0.0'
config-version: 2

profile: 'finance_elt_warehouse'

model-paths: ["models"]
seed-paths: ["seeds"]
test-paths: ["tests"]
macro-paths: ["macros"]

clean-targets:
  - "target"
  - "dbt_packages"

seeds:
  finance_elt_warehouse:
    +schema: raw

models:
  finance_elt_warehouse:
    staging:
      +materialized: view
      +schema: staging
    intermediate:
      +materialized: view
      +schema: intermediate
    marts:
      +materialized: table
      +schema: marts
```

**Step 4.2:** Create `dbt/profiles.yml`:

```yaml
finance_elt_warehouse:
  target: dev
  outputs:
    dev:
      type: postgres
      host: "{{ env_var('POSTGRES_HOST') }}"
      user: "{{ env_var('POSTGRES_USER') }}"
      password: "{{ env_var('POSTGRES_PASSWORD') }}"
      port: "{{ env_var('POSTGRES_PORT') | int }}"
      dbname: "{{ env_var('POSTGRES_DB') }}"
      schema: public
      threads: 4
```

**Step 4.3:** Create `dbt/macros/generate_schema_name.sql`:

```sql
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}
```

**Step 4.4:** Create seed CSVs and seed schema config under `dbt/seeds/`:

`dbt/seeds/asset_metadata.csv`:
```csv
ticker,asset_name,asset_class,sector,quote_currency
VOO,Vanguard S&P 500 ETF,ETF,Broad Equity,USD
AAPL,Apple Inc.,Equity,Technology,USD
MSFT,Microsoft Corporation,Equity,Technology,USD
GLD,SPDR Gold Shares,ETF,Commodities,USD
```

`dbt/seeds/portfolio_transactions.csv`:
```csv
transaction_id,trade_date,ticker,side,quantity,trade_price_usd,account
TXN-001,2026-01-05,VOO,BUY,10.000000,545.200000,Brokerage
TXN-002,2026-01-12,AAPL,BUY,15.000000,236.500000,Brokerage
TXN-003,2026-02-02,MSFT,BUY,8.000000,418.750000,Brokerage
TXN-004,2026-02-18,GLD,BUY,12.000000,268.400000,Brokerage
TXN-005,2026-03-10,VOO,BUY,5.000000,522.800000,Brokerage
TXN-006,2026-04-15,AAPL,BUY,10.000000,214.300000,Brokerage
TXN-007,2026-05-18,AAPL,SELL,5.000000,229.100000,Brokerage
TXN-008,2026-06-22,MSFT,BUY,4.000000,432.600000,Brokerage
TXN-009,2026-07-20,GLD,BUY,6.000000,285.900000,Brokerage
TXN-010,2026-08-24,VOO,BUY,6.000000,564.100000,Brokerage
TXN-011,2026-10-05,MSFT,SELL,2.000000,451.400000,Brokerage
TXN-012,2026-11-16,GLD,SELL,3.000000,298.500000,Brokerage
```

`dbt/seeds/schema.yml`:
```yaml
version: 2

seeds:
  - name: asset_metadata
    description: "Reference metadata for tracked stocks and ETFs."
    columns:
      - name: ticker
        tests:
          - unique
          - not_null
      - name: asset_name
        tests:
          - not_null
      - name: asset_class
        tests:
          - not_null
          - accepted_values:
              values: ['ETF', 'Equity']
      - name: quote_currency
        tests:
          - not_null

  - name: portfolio_transactions
    description: "Mock personal portfolio buy/sell trade ledger."
    config:
      column_types:
        transaction_id: text
        trade_date: date
        ticker: text
        side: text
        quantity: numeric(18,6)
        trade_price_usd: numeric(18,6)
        account: text
    columns:
      - name: transaction_id
        tests:
          - unique
          - not_null
      - name: trade_date
        tests:
          - not_null
      - name: ticker
        tests:
          - not_null
          - accepted_values:
              values: ['VOO', 'AAPL', 'MSFT', 'GLD']
      - name: side
        tests:
          - not_null
          - accepted_values:
              values: ['BUY', 'SELL']
      - name: quantity
        tests:
          - not_null
      - name: trade_price_usd
        tests:
          - not_null
```

**Step 4.5:** Verify dbt connectivity before writing SQL models:

```bash
docker compose exec -T app dbt debug --project-dir /workspace/dbt --profiles-dir /workspace/dbt
```

#### Verification Checkpoint (Expected Output)
```text
Configuration:
  profiles.yml file [OK found and valid]
  dbt_project.yml file [OK found and valid]
Required dependencies:
 - git [OK found]
Connection:
  Connection test: [OK connection ok]
All checks passed!
```

---

### Phase 5 — dbt SQL Models (Staging → Intermediate → Marts)

#### 5.1 Staging Layer (`dbt/models/staging/`)

**What & Why:** Staging models form a clean boundary between raw ingestion and business modeling. They register raw sources, cast explicit types, standardize text (`upper(trim(...))`), and add simple row-level helper columns (like `signed_quantity` and `gross_amount_usd`).

`dbt/models/staging/_sources.yml`:
```yaml
version: 2

sources:
  - name: raw
    schema: raw
    description: "Raw tables populated idempotently by Python ingestion scripts."
    tables:
      - name: market_prices
        description: "Daily OHLCV prices fetched from yfinance."
      - name: fx_rates
        description: "Daily FX exchange rates fetched from Frankfurter API."
```

`dbt/models/staging/stg_market_prices.sql`:
```sql
with source as (
    select * from {{ source('raw', 'market_prices') }}
)

select
    price_date::date as price_date,
    upper(trim(ticker)) as ticker,
    open_price::numeric(18, 6) as open_price,
    high_price::numeric(18, 6) as high_price,
    low_price::numeric(18, 6) as low_price,
    close_price::numeric(18, 6) as close_price,
    volume::bigint as volume,
    upper(trim(currency)) as currency,
    loaded_at
from source
where close_price is not null
```

`dbt/models/staging/stg_fx_rates.sql`:
```sql
with source as (
    select * from {{ source('raw', 'fx_rates') }}
)

select
    rate_date::date as rate_date,
    upper(trim(base_currency)) as base_currency,
    upper(trim(quote_currency)) as quote_currency,
    exchange_rate::numeric(18, 6) as exchange_rate,
    loaded_at
from source
where exchange_rate is not null
```

`dbt/models/staging/stg_transactions.sql`:
```sql
with source as (
    select * from {{ ref('portfolio_transactions') }}
)

select
    trim(transaction_id) as transaction_id,
    trade_date::date as trade_date,
    upper(trim(ticker)) as ticker,
    upper(trim(side)) as side,
    quantity::numeric(18, 6) as quantity,
    case
        when upper(trim(side)) = 'BUY' then quantity::numeric(18, 6)
        else -quantity::numeric(18, 6)
    end as signed_quantity,
    trade_price_usd::numeric(18, 6) as trade_price_usd,
    (quantity * trade_price_usd)::numeric(18, 6) as gross_amount_usd,
    trim(account) as account
from source
```

`dbt/models/staging/stg_assets.sql`:
```sql
with source as (
    select * from {{ ref('asset_metadata') }}
)

select
    upper(trim(ticker)) as ticker,
    trim(asset_name) as asset_name,
    trim(asset_class) as asset_class,
    trim(sector) as sector,
    upper(trim(quote_currency)) as quote_currency
from source
```

`dbt/models/staging/_staging.yml`:
```yaml
version: 2

models:
  - name: stg_market_prices
    description: "Cleaned daily OHLCV market prices."
    columns:
      - name: price_date
        tests: [not_null]
      - name: ticker
        tests: [not_null]
      - name: close_price
        tests: [not_null]
      - name: currency
        tests: [not_null]

  - name: stg_fx_rates
    description: "Cleaned daily FX exchange rates."
    columns:
      - name: rate_date
        tests: [not_null]
      - name: base_currency
        tests:
          - not_null
          - accepted_values:
              values: ['USD']
      - name: quote_currency
        tests:
          - not_null
          - accepted_values:
              values: ['EUR', 'INR', 'GBP']
      - name: exchange_rate
        tests: [not_null]

  - name: stg_transactions
    description: "Cleaned portfolio trades with signed quantity and gross USD value."
    columns:
      - name: transaction_id
        tests: [unique, not_null]
      - name: trade_date
        tests: [not_null]
      - name: ticker
        tests: [not_null]
      - name: side
        tests:
          - not_null
          - accepted_values:
              values: ['BUY', 'SELL']

  - name: stg_assets
    description: "Cleaned asset reference dimension staging view."
    columns:
      - name: ticker
        tests: [unique, not_null]
```

---

#### 5.2 Intermediate Layer (`dbt/models/intermediate/`)

**What & Why:** This layer solves the three hardest data engineering problems in financial analytics:
1. **Calendar Spine (`int_date_spine`):** Generates every single calendar day (including weekends and holidays) so time-series charts have zero gaps.
2. **Weekend/Holiday Forward-Fill (`int_prices_filled` & `int_fx_filled`):** Because PostgreSQL 16 lacks `LAST_VALUE(... IGNORE NULLS)`, we use a two-step **gaps-and-islands** window function pattern:
   - Step A: `COUNT(close_price) OVER (PARTITION BY ticker ORDER BY date_day)` increments by `1` on every trading day and stays flat on weekends/holidays, creating a `price_grp` ID for each trading day and its trailing weekend.
   - Step B: `FIRST_VALUE(close_price) OVER (PARTITION BY ticker, price_grp ORDER BY date_day)` broadcasts Friday's non-null price to Saturday and Sunday!

   | `date_day` | Day | Raw `close_price` | `price_grp` (`COUNT`) | `close_price_filled` (`FIRST_VALUE` per `price_grp`) | `is_trading_day` |
   |---|---|---:|---:|---:|---|
   | `2026-12-04` | Fri | `669.37` | `253` | `669.37` | `true` |
   | `2026-12-05` | Sat | `NULL` | `253` | `669.37` | `false` |
   | `2026-12-06` | Sun | `NULL` | `253` | `669.37` | `false` |
   | `2026-12-07` | Mon | `662.89` | `254` | `662.89` | `true` |

3. **Running Positions & Cost Basis (`int_daily_positions`):** Uses cumulative `SUM(...) OVER (PARTITION BY ticker ORDER BY date_day)` to compute daily `shares_held` and weighted-average cost per share (`cumulative_buy_cost_usd / cumulative_buy_shares`), multiplied by current `shares_held` to get `cost_basis_usd`.

`dbt/models/intermediate/int_date_spine.sql`:
```sql
with bounds as (
    select
        min(price_date) as min_date,
        max(price_date) as max_date
    from {{ ref('stg_market_prices') }}
)

select
    gs::date as date_day
from bounds,
    generate_series(bounds.min_date, bounds.max_date, interval '1 day') as gs
```

`dbt/models/intermediate/int_prices_filled.sql`:
```sql
with calendar as (
    select date_day
    from {{ ref('int_date_spine') }}
),

assets as (
    select ticker
    from {{ ref('stg_assets') }}
),

prices as (
    select
        price_date,
        ticker,
        close_price
    from {{ ref('stg_market_prices') }}
),

joined as (
    select
        c.date_day,
        a.ticker,
        p.close_price,
        (p.close_price is not null) as is_trading_day,
        count(p.close_price) over (
            partition by a.ticker
            order by c.date_day
            rows between unbounded preceding and current row
        ) as price_grp
    from calendar c
    cross join assets a
    left join prices p
        on c.date_day = p.price_date
        and a.ticker = p.ticker
),

filled as (
    select
        md5(date_day::text || '|' || ticker) as price_day_id,
        date_day,
        ticker,
        is_trading_day,
        first_value(close_price) over (
            partition by ticker, price_grp
            order by date_day
        ) as close_price_filled
    from joined
)

select
    price_day_id,
    date_day,
    ticker,
    is_trading_day,
    close_price_filled::numeric(18, 6) as close_price_filled
from filled
where close_price_filled is not null
```

`dbt/models/intermediate/int_fx_filled.sql`:
```sql
with calendar as (
    select date_day
    from {{ ref('int_date_spine') }}
),

currencies as (
    select distinct
        base_currency,
        quote_currency
    from {{ ref('stg_fx_rates') }}
),

fx as (
    select
        rate_date,
        base_currency,
        quote_currency,
        exchange_rate
    from {{ ref('stg_fx_rates') }}
),

joined as (
    select
        c.date_day,
        cur.base_currency,
        cur.quote_currency,
        f.exchange_rate,
        (f.exchange_rate is not null) as is_published_day,
        count(f.exchange_rate) over (
            partition by cur.base_currency, cur.quote_currency
            order by c.date_day
            rows between unbounded preceding and current row
        ) as fx_grp
    from calendar c
    cross join currencies cur
    left join fx f
        on c.date_day = f.rate_date
        and cur.base_currency = f.base_currency
        and cur.quote_currency = f.quote_currency
),

filled as (
    select
        md5(date_day::text || '|' || base_currency || '|' || quote_currency) as fx_day_id,
        date_day,
        base_currency,
        quote_currency,
        is_published_day,
        first_value(exchange_rate) over (
            partition by base_currency, quote_currency, fx_grp
            order by date_day
        ) as exchange_rate_filled
    from joined
)

select
    fx_day_id,
    date_day,
    base_currency,
    quote_currency,
    is_published_day,
    exchange_rate_filled::numeric(18, 6) as exchange_rate_filled
from filled
where exchange_rate_filled is not null
```

`dbt/models/intermediate/int_daily_positions.sql`:
```sql
with daily_trades as (
    select
        trade_date,
        ticker,
        sum(signed_quantity) as net_quantity,
        sum(case when side = 'BUY' then quantity else 0 end) as buy_quantity,
        sum(case when side = 'BUY' then gross_amount_usd else 0 end) as buy_cost_usd
    from {{ ref('stg_transactions') }}
    group by trade_date, ticker
),

first_trade as (
    select
        ticker,
        min(trade_date) as min_trade_date
    from {{ ref('stg_transactions') }}
    group by ticker
),

calendar as (
    select date_day
    from {{ ref('int_date_spine') }}
),

assets as (
    select ticker
    from {{ ref('stg_assets') }}
),

daily_grid as (
    select
        c.date_day,
        a.ticker,
        coalesce(dt.net_quantity, 0)::numeric(18, 6) as net_quantity,
        coalesce(dt.buy_quantity, 0)::numeric(18, 6) as buy_quantity,
        coalesce(dt.buy_cost_usd, 0)::numeric(18, 6) as buy_cost_usd
    from calendar c
    cross join assets a
    inner join first_trade ft
        on a.ticker = ft.ticker
        and c.date_day >= ft.min_trade_date
    left join daily_trades dt
        on c.date_day = dt.trade_date
        and a.ticker = dt.ticker
),

running_totals as (
    select
        date_day,
        ticker,
        sum(net_quantity) over (
            partition by ticker
            order by date_day
            rows between unbounded preceding and current row
        ) as shares_held,
        sum(buy_quantity) over (
            partition by ticker
            order by date_day
            rows between unbounded preceding and current row
        ) as cumulative_buy_shares,
        sum(buy_cost_usd) over (
            partition by ticker
            order by date_day
            rows between unbounded preceding and current row
        ) as cumulative_buy_cost_usd
    from daily_grid
)

select
    md5(date_day::text || '|' || ticker) as position_day_id,
    date_day,
    ticker,
    shares_held::numeric(18, 6) as shares_held,
    cumulative_buy_shares::numeric(18, 6) as cumulative_buy_shares,
    cumulative_buy_cost_usd::numeric(18, 6) as cumulative_buy_cost_usd,
    (cumulative_buy_cost_usd / nullif(cumulative_buy_shares, 0))::numeric(18, 6) as avg_cost_per_share_usd,
    (shares_held * (cumulative_buy_cost_usd / nullif(cumulative_buy_shares, 0)))::numeric(18, 6) as cost_basis_usd
from running_totals
```

`dbt/models/intermediate/_intermediate.yml`:
```yaml
version: 2

models:
  - name: int_date_spine
    description: "Continuous daily calendar spine covering all market price dates."
    columns:
      - name: date_day
        tests: [unique, not_null]

  - name: int_prices_filled
    description: "Daily asset prices forward-filled across weekends and market holidays."
    columns:
      - name: price_day_id
        tests: [unique, not_null]
      - name: date_day
        tests: [not_null]
      - name: ticker
        tests: [not_null]
      - name: close_price_filled
        tests: [not_null]

  - name: int_fx_filled
    description: "Daily USD FX rates forward-filled across weekends and ECB holidays."
    columns:
      - name: fx_day_id
        tests: [unique, not_null]
      - name: date_day
        tests: [not_null]
      - name: quote_currency
        tests: [not_null]
      - name: exchange_rate_filled
        tests: [not_null]

  - name: int_daily_positions
    description: "Running daily share balance and weighted-average cost basis per ticker."
    columns:
      - name: position_day_id
        tests: [unique, not_null]
      - name: date_day
        tests: [not_null]
      - name: ticker
        tests: [not_null]
      - name: shares_held
        tests: [not_null]
```

---

#### 5.3 Marts Layer — Kimball Star Schema (`dbt/models/marts/`)

**What & Why:** Marts are materialized as **physical Postgres tables** so BI tools and SQL analysts query pre-computed star schemas with fast reads and enforced foreign-key relationships (`relationships` tests).

`dbt/models/marts/dim_dates.sql`:
```sql
select
    date_day,
    extract(year from date_day)::int as year,
    extract(quarter from date_day)::int as quarter,
    extract(month from date_day)::int as month,
    trim(to_char(date_day, 'Month')) as month_name,
    extract(isodow from date_day)::int as day_of_week,
    trim(to_char(date_day, 'Day')) as day_name,
    (extract(isodow from date_day) in (6, 7)) as is_weekend
from {{ ref('int_date_spine') }}
```

`dbt/models/marts/dim_assets.sql`:
```sql
select
    ticker,
    asset_name,
    asset_class,
    sector,
    quote_currency
from {{ ref('stg_assets') }}
```

`dbt/models/marts/fct_daily_prices.sql`:
```sql
with prices as (
    select
        date_day as price_date,
        ticker,
        close_price_filled as close_price_usd,
        is_trading_day
    from {{ ref('int_prices_filled') }}
),

with_lag as (
    select
        price_date,
        ticker,
        close_price_usd,
        is_trading_day,
        lag(close_price_usd) over (
            partition by ticker
            order by price_date
        ) as prev_close_price_usd
    from prices
),

with_returns as (
    select
        price_date,
        ticker,
        close_price_usd,
        is_trading_day,
        prev_close_price_usd,
        round(
            ((close_price_usd - prev_close_price_usd) / nullif(prev_close_price_usd, 0)) * 100.0,
            4
        ) as daily_return_pct
    from with_lag
)

select
    md5(price_date::text || '|' || ticker) as daily_price_id,
    price_date,
    ticker,
    close_price_usd,
    is_trading_day,
    prev_close_price_usd,
    daily_return_pct,
    round(
        avg(close_price_usd) over (
            partition by ticker
            order by price_date
            rows between 6 preceding and current row
        ),
        4
    ) as ma_7d_usd,
    round(
        avg(close_price_usd) over (
            partition by ticker
            order by price_date
            rows between 29 preceding and current row
        ),
        4
    ) as ma_30d_usd,
    round(
        stddev_samp(daily_return_pct) over (
            partition by ticker
            order by price_date
            rows between 29 preceding and current row
        ),
        4
    ) as volatility_30d_pct
from with_returns
```

`dbt/models/marts/fct_portfolio_daily.sql`:
```sql
with positions as (
    select
        date_day as valuation_date,
        ticker,
        shares_held,
        cost_basis_usd
    from {{ ref('int_daily_positions') }}
    where shares_held > 0
),

prices as (
    select
        date_day as valuation_date,
        ticker,
        close_price_filled as close_price_usd
    from {{ ref('int_prices_filled') }}
),

fx_pivoted as (
    select
        date_day as valuation_date,
        max(case when quote_currency = 'INR' then exchange_rate_filled end) as usd_to_inr_rate,
        max(case when quote_currency = 'EUR' then exchange_rate_filled end) as usd_to_eur_rate,
        max(case when quote_currency = 'GBP' then exchange_rate_filled end) as usd_to_gbp_rate
    from {{ ref('int_fx_filled') }}
    group by date_day
)

select
    md5(pos.valuation_date::text || '|' || pos.ticker) as portfolio_daily_id,
    pos.valuation_date,
    pos.ticker,
    pos.shares_held,
    p.close_price_usd,
    round(pos.shares_held * p.close_price_usd, 2) as market_value_usd,
    round(pos.cost_basis_usd, 2) as cost_basis_usd,
    round((pos.shares_held * p.close_price_usd) - pos.cost_basis_usd, 2) as unrealized_pnl_usd,
    round(
        (((pos.shares_held * p.close_price_usd) - pos.cost_basis_usd) / nullif(pos.cost_basis_usd, 0)) * 100.0,
        2
    ) as unrealized_pnl_pct,
    fx.usd_to_inr_rate,
    round((pos.shares_held * p.close_price_usd) * fx.usd_to_inr_rate, 2) as market_value_inr,
    fx.usd_to_eur_rate,
    round((pos.shares_held * p.close_price_usd) * fx.usd_to_eur_rate, 2) as market_value_eur,
    fx.usd_to_gbp_rate,
    round((pos.shares_held * p.close_price_usd) * fx.usd_to_gbp_rate, 2) as market_value_gbp
from positions pos
inner join prices p
    on pos.valuation_date = p.valuation_date
    and pos.ticker = p.ticker
inner join fx_pivoted fx
    on pos.valuation_date = fx.valuation_date
```

`dbt/models/marts/_marts.yml`:
```yaml
version: 2

models:
  - name: dim_dates
    description: "Calendar dimension table."
    columns:
      - name: date_day
        tests: [unique, not_null]

  - name: dim_assets
    description: "Asset reference dimension table."
    columns:
      - name: ticker
        tests: [unique, not_null]

  - name: fct_daily_prices
    description: "Fact table of daily asset prices, returns, moving averages, and rolling 30d volatility (grain: price_date + ticker)."
    columns:
      - name: daily_price_id
        tests: [unique, not_null]
      - name: price_date
        tests:
          - not_null
          - relationships:
              to: ref('dim_dates')
              field: date_day
      - name: ticker
        tests:
          - not_null
          - relationships:
              to: ref('dim_assets')
              field: ticker
      - name: close_price_usd
        tests: [not_null]

  - name: fct_portfolio_daily
    description: "Fact table of daily portfolio valuation, cost basis, unrealized P&L, and multi-currency values (grain: valuation_date + ticker)."
    columns:
      - name: portfolio_daily_id
        tests: [unique, not_null]
      - name: valuation_date
        tests:
          - not_null
          - relationships:
              to: ref('dim_dates')
              field: date_day
      - name: ticker
        tests:
          - not_null
          - relationships:
              to: ref('dim_assets')
              field: ticker
      - name: market_value_usd
        tests: [not_null]
      - name: market_value_inr
        tests: [not_null]
      - name: market_value_eur
        tests: [not_null]
      - name: market_value_gbp
        tests: [not_null]
```

---

### Phase 6 — Data Quality Tests, Full Build & Lineage Docs

#### What & Why
Generic YAML tests validate schema contracts (`unique`, `not_null`, `accepted_values`, `relationships`). **Singular SQL tests** validate domain invariants—a dbt singular test passes only if the query returns **0 rows**.

#### How
**Step 6.1:** Create `dbt/tests/assert_positive_prices.sql`:

```sql
select
    daily_price_id,
    price_date,
    ticker,
    close_price_usd
from {{ ref('fct_daily_prices') }}
where close_price_usd <= 0
```

**Step 6.2:** Create `dbt/tests/assert_no_negative_holdings.sql`:

```sql
select
    position_day_id,
    date_day,
    ticker,
    shares_held
from {{ ref('int_daily_positions') }}
where shares_held < 0
```

**Step 6.3:** Run the entire dbt DAG (seeds + models + 73 tests) in topological order and generate the catalog/lineage docs:

```bash
docker compose exec -T app dbt build --project-dir /workspace/dbt --profiles-dir /workspace/dbt
docker compose exec -T app dbt docs generate --project-dir /workspace/dbt --profiles-dir /workspace/dbt
```

*(Optional: To browse the interactive dbt lineage graph in your browser, expose port `8081` or run `dbt docs serve --port 8081` inside the container if port-mapped.)*

#### Verification Checkpoint (Expected Output)
```text
Finished running 2 seeds, 4 table models, 73 data tests, 8 view models in 0 hours 0 minutes and 4.64 seconds (4.64s).
Completed successfully
Done. PASS=87 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=87
...
Building catalog
Catalog written to /workspace/dbt/target/catalog.json
```

---

### Phase 7 — Warehouse Verification & Business Analytics Queries

#### How (Option A — Browser SQL UI via Adminer)
1. Open `http://localhost:8080` in your browser.
2. Enter these exact credentials:
   - **System:** `PostgreSQL`
   - **Server:** `postgres` *(Important: use the Docker service name `postgres`, NOT `localhost`, because Adminer runs inside its own container on the Docker network.)*
   - **Username:** `de_user`
   - **Password:** `de_password`
   - **Database:** `finance_dw`
3. Click **SQL command** or select schemas (`raw`, `staging`, `intermediate`, `marts`) on the left.

#### How (Option B — Terminal `psql` Verification Queries)

**Query 1 — Full Row-Count Audit Across All 16 Objects:**
```bash
docker compose exec -T postgres psql -U de_user -d finance_dw -c "
SELECT 'raw.market_prices' AS object_name, COUNT(*) AS row_count FROM raw.market_prices
UNION ALL SELECT 'raw.fx_rates', COUNT(*) FROM raw.fx_rates
UNION ALL SELECT 'raw.asset_metadata', COUNT(*) FROM raw.asset_metadata
UNION ALL SELECT 'raw.portfolio_transactions', COUNT(*) FROM raw.portfolio_transactions
UNION ALL SELECT 'staging.stg_market_prices', COUNT(*) FROM staging.stg_market_prices
UNION ALL SELECT 'staging.stg_fx_rates', COUNT(*) FROM staging.stg_fx_rates
UNION ALL SELECT 'staging.stg_transactions', COUNT(*) FROM staging.stg_transactions
UNION ALL SELECT 'staging.stg_assets', COUNT(*) FROM staging.stg_assets
UNION ALL SELECT 'intermediate.int_date_spine', COUNT(*) FROM intermediate.int_date_spine
UNION ALL SELECT 'intermediate.int_prices_filled', COUNT(*) FROM intermediate.int_prices_filled
UNION ALL SELECT 'intermediate.int_fx_filled', COUNT(*) FROM intermediate.int_fx_filled
UNION ALL SELECT 'intermediate.int_daily_positions', COUNT(*) FROM intermediate.int_daily_positions
UNION ALL SELECT 'marts.dim_dates', COUNT(*) FROM marts.dim_dates
UNION ALL SELECT 'marts.dim_assets', COUNT(*) FROM marts.dim_assets
UNION ALL SELECT 'marts.fct_daily_prices', COUNT(*) FROM marts.fct_daily_prices
UNION ALL SELECT 'marts.fct_portfolio_daily', COUNT(*) FROM marts.fct_portfolio_daily;
"
```

**Query 2 — Latest Portfolio Multi-Currency Valuation Snapshot:**
```bash
docker compose exec -T postgres psql -U de_user -d finance_dw -c "
WITH latest AS (SELECT MAX(valuation_date) AS max_dt FROM marts.fct_portfolio_daily)
SELECT
    f.valuation_date,
    f.ticker,
    a.asset_class,
    f.shares_held,
    f.close_price_usd,
    f.market_value_usd,
    f.cost_basis_usd,
    f.unrealized_pnl_usd,
    f.unrealized_pnl_pct,
    f.market_value_inr,
    f.market_value_eur
FROM marts.fct_portfolio_daily f
JOIN marts.dim_assets a ON f.ticker = a.ticker
JOIN latest l ON f.valuation_date = l.max_dt
ORDER BY f.market_value_usd DESC;
"
```

**Verified Output (`2026-12-11`):**
```text
 valuation_date | ticker | asset_class | shares_held | close_price_usd | market_value_usd | cost_basis_usd | unrealized_pnl_usd | unrealized_pnl_pct | market_value_inr | market_value_eur 
----------------+--------+-------------+-------------+-----------------+------------------+----------------+--------------------+--------------------+------------------+------------------
 2026-12-11     | VOO    | ETF         |   21.000000 |      648.429993 |         13617.03 |       11450.60 |            2166.43 |              18.92 |       1258485.90 |         12585.00
 2026-12-11     | AAPL   | Equity      |   20.000000 |      338.649994 |          6773.00 |        4552.40 |            2220.60 |              48.78 |        625960.65 |          6259.67
 2026-12-11     | GLD    | ETF         |   15.000000 |      340.790009 |          5111.85 |        4113.50 |             998.35 |              24.27 |        472437.19 |          4724.42
 2026-12-11     | MSFT   | Equity      |   10.000000 |      439.910004 |          4399.10 |        4233.67 |             165.43 |               3.91 |        406564.83 |          4065.69
```

**Query 3 — Weekend Forward-Fill Proof (`VOO`):**
```bash
docker compose exec -T postgres psql -U de_user -d finance_dw -c "
SELECT
    f.price_date,
    d.day_name,
    f.ticker,
    f.is_trading_day,
    f.close_price_usd,
    f.daily_return_pct
FROM marts.fct_daily_prices f
JOIN marts.dim_dates d ON f.price_date = d.date_day
WHERE f.ticker = 'VOO'
  AND f.price_date BETWEEN DATE '2026-12-04' AND DATE '2026-12-07'
ORDER BY f.price_date;
"
```

**Verified Output:**
```text
 price_date | day_name | ticker | is_trading_day | close_price_usd | daily_return_pct 
------------+----------+--------+----------------+-----------------+------------------
 2026-12-04 | Friday   | VOO    | t              |      669.369995 |          -1.4879
 2026-12-05 | Saturday | VOO    | f              |      669.369995 |           0.0000
 2026-12-06 | Sunday   | VOO    | f              |      669.369995 |           0.0000
 2026-12-07 | Monday   | VOO    | t              |      662.890015 |          -0.9681
```

**Query 4 — Total Daily Portfolio Equity Curve (Sample Bonus Query):**
```sql
SELECT
    f.valuation_date,
    d.day_name,
    SUM(f.market_value_usd) AS total_value_usd,
    SUM(f.cost_basis_usd) AS total_cost_basis_usd,
    SUM(f.unrealized_pnl_usd) AS total_pnl_usd,
    SUM(f.market_value_inr) AS total_value_inr
FROM marts.fct_portfolio_daily f
JOIN marts.dim_dates d ON f.valuation_date = d.date_day
GROUP BY f.valuation_date, d.day_name
ORDER BY f.valuation_date DESC
LIMIT 10;
```

---

### Phase 8 — Git Version Control & Pushing to GitHub

#### What & Why
We initialize Git locally, confirm `.gitignore` keeps secrets (`.env`), raw binary dumps (`data/raw/`), and dbt build artifacts (`dbt/target/`, `dbt/logs/`, `dbt/.user.yml`) out of source control, commit cleanly, and push via HTTPS using a GitHub Personal Access Token (PAT).

#### How
```bash
git init
git add .
git status   # Verify .env, data/raw/, dbt/target/, dbt/logs/, dbt/.user.yml are NOT listed

git config user.name "<your-github-username>"
git config user.email "<your-email-or-noreply>"

git commit -m "Initial commit: Docker-first Personal Finance / Market & FX ELT warehouse with Postgres and dbt"
git remote add origin https://github.com/<your-github-username>/finance-elt-warehouse.git
git push -u origin main
```

> **Authentication Note:** GitHub rejects standard account passwords for Git HTTPS operations. At the `Password` prompt, paste a GitHub **Personal Access Token (PAT)** with `repo` scope (`ghp_...`)—macOS Keychain saves it automatically—or authenticate once via `brew install gh && gh auth login`.

---

## 6. Operations & Troubleshooting Runbook

### 6.1 Daily Incremental Refresh Runbook
Whenever you want to pull the newest trading day's stock prices and FX rates and rebuild the warehouse:

```bash
cd /Users/manideepreddyannapureddy/.gemini/antigravity/scratch/finance-elt-warehouse
docker compose up -d
docker compose exec -T app python /workspace/ingestion/run_all.py
docker compose exec -T app dbt build --project-dir /workspace/dbt --profiles-dir /workspace/dbt
```

### 6.2 Container Lifecycle Cheat Sheet

| Action | Command | Data Impact |
|---|---|---|
| Pause containers cleanly | `docker compose stop` | Keeps containers and `pg_data` database volume intact |
| Resume paused containers | `docker compose start` | Fast resume, all tables preserved |
| Remove containers (keep DB) | `docker compose down` | Removes containers/network; **preserves `pg_data`** |
| Full factory reset (wipe DB) | `docker compose down -v` | **DESTRUCTIVE:** Deletes `pg_data` so `sql/init.sql` re-runs fresh |

### 6.3 Troubleshooting Matrix (Real Issues & Fixes)

| Symptom / Error | Root Cause | Exact Fix |
|---|---|---|
| `failed to solve: ... x509: "auth.docker.io" certificate is not trusted` during `docker compose up --build` | Docker BuildKit failed to fetch metadata for `python:3.12-slim` directly. | Run `docker pull python:3.12-slim` first via the Docker daemon, then re-run `docker compose up -d --build`. |
| `ModuleNotFoundError: No module named 'ingestion'` | Running `python /workspace/ingestion/run_all.py` puts `/workspace/ingestion` on `sys.path`, not `/workspace`. | Already solved in code via `sys.path.insert(0, str(Path(__file__).resolve().parent.parent))`, or invoke with `python -m ingestion.run_all`. |
| `syntax error at or near "IGNORE"` in forward-fill SQL | PostgreSQL 16 does not support `LAST_VALUE(x IGNORE NULLS)`. | Use the gaps-and-islands `COUNT(x) OVER (...)` + `FIRST_VALUE(x) OVER (PARTITION BY ..., grp ORDER BY ...)` pattern (implemented in `int_prices_filled` & `int_fx_filled`). |
| Models created in `public_staging` instead of `staging` | dbt's default `generate_schema_name` prefixes `target.schema`. | Ensure `dbt/macros/generate_schema_name.sql` is present. |
| Adminer fails to connect to `localhost` | Inside Adminer's container, `localhost` points to Adminer itself, not Postgres. | Set **Server** to `postgres` (the Compose service name). |
| `Password authentication is not supported for Git operations` | GitHub deprecated account password auth over HTTPS. | Paste a GitHub PAT (`repo` scope) at the password prompt, or use `gh auth login`. |

---

## 7. Cloud Production Migration Blueprint (AWS S3 + Snowflake)

This project was deliberately structured so migrating from Docker to an industry-standard cloud stack requires **zero rewrite of the analytical SQL logic**:

```mermaid
flowchart LR
    API["yfinance + Frankfurter API"] -->|"AWS Lambda / GitHub Actions"| S3["AWS S3 Raw Landing (s3://finance-dw/raw/*.parquet)"]
    S3 -->|"Snowpipe or Scheduled COPY INTO"| SF_RAW["Snowflake: FINANCE_DW.RAW"]
    SF_RAW -->|"dbt-snowflake (QUALIFY dedup)"| SF_STG["Snowflake: STAGING"]
    SF_STG -->|"dbt-snowflake"| SF_INT["Snowflake: INTERMEDIATE"]
    SF_INT -->|"dbt-snowflake"| SF_MARTS["Snowflake: MARTS (Star Schema)"]
    SF_MARTS -->|"BI Connector"| BI["Snowsight / Looker Studio / Tableau"]
```

### 7.1 Component-by-Component Mapping

| Local Docker Component | Cloud Production Equivalent | Migration Effort |
|---|---|---|
| `data/raw/*.parquet` | **AWS S3** bucket (`s3://<bucket>/raw/market_prices/...`) | Swap `df.to_parquet(local_path)` for `boto3` or `s3fs` S3 upload |
| `psycopg` `INSERT ... ON CONFLICT` | **Snowflake `COPY INTO`** (daily batch) or **Snowpipe** (event-driven S3 → SQS) | Replace `upsert_*()` in Python |
| `postgres:16-alpine` | **Snowflake** (`FINANCE_DW` database with `RAW`, `STAGING`, `INTERMEDIATE`, `MARTS`) | Run `CREATE SCHEMA` DDL once in Snowflake |
| `dbt-postgres` in `profiles.yml` | `dbt-snowflake` adapter with Snowflake key-pair/PAT auth | Update `dbt/profiles.yml` |
| `generate_series(...)` in `int_date_spine.sql` | `dbt_utils.date_spine` macro or Snowflake `GENERATOR(ROWCOUNT => ...)` | 5-line SQL dialect adjustment |
| `COUNT` + `FIRST_VALUE` forward-fill | Either keep as-is (works in Snowflake!) or simplify to `LAST_VALUE(col) IGNORE NULLS` | Optional cleanup |
| Manual `docker compose exec` | **GitHub Actions** cron workflow (or **Airflow** / **Dagster**) | Add `.github/workflows/daily_elt.yml` |

### 7.2 Important Snowpipe Design Note
Snowpipe replaces the **Load (L)** step, not the **Extract (E)** step—Snowflake still needs Python (AWS Lambda, GitHub Actions, or Snowflake External Network Access) to fetch from Yahoo Finance and Frankfurter into S3. Because Snowpipe is **append-only** (deduplicating by filename for 14 days, not by primary key), always add a `QUALIFY` deduplication step inside `stg_market_prices.sql` and `stg_fx_rates.sql` when migrating to Snowpipe:

```sql
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY price_date, ticker
    ORDER BY loaded_at DESC
) = 1
```
