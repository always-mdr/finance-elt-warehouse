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
