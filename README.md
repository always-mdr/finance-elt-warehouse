# Personal Finance / Market & FX ELT Warehouse

A Docker-first Batch ELT and Dimensional Modeling data engineering project using **Python**, **PostgreSQL 16**, **Adminer**, and **dbt Core**.

## Documentation
- **[Full Technical Design & Step-by-Step Execution Playbook](docs/PROJECT_DOCUMENTATION.md)** — Complete architecture, ADRs, Star Schema & Data Dictionary, zero-to-live build instructions, verified outputs, troubleshooting runbook, and AWS S3 + Snowflake migration blueprint.

## Architecture

```text
[yfinance + Frankfurter API] ──(Python EL)──▶ [data/raw/*.parquet + Postgres: raw]
[portfolio_transactions.csv] ──(dbt seed)───▶ [Postgres: raw]
                                                     │
                                               (dbt Core SQL)
                                                     ▼
           [staging (views)] ──▶ [intermediate (views)] ──▶ [marts (Star Schema tables)]
```

## Quick Commands

```bash
# 1. Start Docker services (Postgres, Adminer, Python/dbt app)
docker compose up -d --build

# 2. Run idempotent Python Extract & Load
docker compose exec -T app python /workspace/ingestion/run_all.py

# 3. Verify dbt connection & run full build (seeds + models + tests)
docker compose exec -T app dbt debug --project-dir /workspace/dbt --profiles-dir /workspace/dbt
docker compose exec -T app dbt build --project-dir /workspace/dbt --profiles-dir /workspace/dbt

# 4. Generate dbt lineage docs
docker compose exec -T app dbt docs generate --project-dir /workspace/dbt --profiles-dir /workspace/dbt
```

## Inspecting Data
- **Adminer UI:** `http://localhost:8080`
  - System: `PostgreSQL` | Server: `postgres` | Username: `de_user` | Password: `de_password` | Database: `finance_dw`

## Mapping to AWS S3 + Snowflake Later
- `data/raw/*.parquet` → **AWS S3** raw landing zone
- `ingestion/*.py` Postgres `INSERT ... ON CONFLICT` → `COPY INTO` / `MERGE INTO` into **Snowflake** `RAW` schema
- `dbt/profiles.yml` `dbt-postgres` → `dbt-snowflake`
- `sql/init.sql` schemas (`raw`, `staging`, `intermediate`, `marts`) → Snowflake schemas in `FINANCE_DW`
