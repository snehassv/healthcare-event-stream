"""
Load Synthea reference data (patients, providers, organizations) into Snowflake RAW
(.csv files -> Snowflake tables).

Why a batch load and not Kafka?
  Visits are EVENTS: they keep happening, so we stream them.
  Patients, providers and organizations are REFERENCE data: they change
  slowly, so a simple batch load is the right tool. Real companies do the same.

Every column is loaded as text (VARCHAR), like the events table.
dbt changes the types later, in staging.
Each run replaces the tables (full refresh). That's fine for small reference tables.

Usage (from the repo root, with the .venv active):
  python scripts/load_reference_data.py
"""

import sys
from pathlib import Path

import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

ROOT = Path(__file__).resolve().parents[1]
CSV_DIR = ROOT / "data/synthea/csv"
TABLES = {"patients.csv": "PATIENTS",
          "providers.csv": "PROVIDERS",
          "organizations.csv": "ORGANIZATIONS"}


def read_env(path):
    if not path.exists():
        sys.exit(f"Missing {path}. Run: cp .env.example .env  and fill it in.")
    env = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            key, value = line.split("=", 1)
            env[key.strip()] = value.strip()
    return env


def read_csv_as_text(path):
    # dtype=str keeps everything as text. Empty cells become NULL, not "nan".
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df = df.replace("", None)
    df.columns = [c.upper() for c in df.columns]
    return df


def main():
    env = read_env(ROOT / ".env")
    conn = snowflake.connector.connect(
        account=env["SNOWFLAKE_ACCOUNT"],
        user=env["SNOWFLAKE_USER"],                  # the loader user (writes to RAW)
        role=env["SNOWFLAKE_ROLE"],
        private_key_file=str(ROOT / env["SNOWFLAKE_PRIVATE_KEY_PATH"]),
        warehouse=env["SNOWFLAKE_WAREHOUSE"],
        database=env["SNOWFLAKE_DATABASE"],
        schema=env["SNOWFLAKE_SCHEMA"],
    )
    try:
        for file_name, table in TABLES.items():
            df = read_csv_as_text(CSV_DIR / file_name)
            ok, _, rows, _ = write_pandas(
                conn, df, table,
                auto_create_table=True,   # create the table from the CSV columns
                overwrite=True,           # full refresh: replace old rows
                quote_identifiers=False,  # plain UPPERCASE column names
            )
            print(f"{table:<14} {'ok' if ok else 'FAILED'}  {rows:,} rows")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
