"""
extract.py
----------
Stage 1 of the Energy ETL pipeline — EXTRACT.

Responsibility
--------------
Read raw source files exactly as they arrive (CSV and nested JSON),
perform zero business logic, and persist them to the staging area as
Parquet files.  Parquet is chosen for staging because it:
  - preserves dtypes across stages without re-parsing
  - is significantly faster to read than CSV for downstream stages
  - compresses well for large datasets

This stage is intentionally dumb: it should never filter, rename, or
enrich data.  If a source file is malformed, fail loudly here rather
than propagating silent corruption downstream.
"""

import json
import pandas as pd

from config import (
    SALES_RAW_PATH,
    CAPABILITY_RAW_PATH,
    SALES_STAGED_PATH,
    CAPABILITY_STAGED_PATH,
    get_logger,
)

logger = get_logger("extract")


# ── Extractors ────────────────────────────────────────────────────────────────

def extract_sales() -> pd.DataFrame:
    """
    Read the raw electricity sales CSV into a DataFrame and stage it.

    Returns
    -------
    pd.DataFrame
        Unmodified contents of electricity_sales.csv.

    Raises
    ------
    FileNotFoundError  : source file is missing
    pd.errors.ParserError : CSV is malformed
    """
    logger.info("Extracting sales data from: %s", SALES_RAW_PATH)

    if not SALES_RAW_PATH.exists():
        raise FileNotFoundError(f"Sales source file not found: {SALES_RAW_PATH}")

    df = pd.read_csv(SALES_RAW_PATH, dtype=str)   # read everything as str — transform will cast
    logger.info("Extracted %d rows, %d columns from sales CSV", len(df), len(df.columns))

    df.to_parquet(SALES_STAGED_PATH, index=False)
    logger.info("Sales raw data staged to: %s", SALES_STAGED_PATH)

    return df


def extract_capability() -> pd.DataFrame:
    """
    Read the raw electricity capability JSON, flatten the top-level list
    into a DataFrame (structure only, no renaming or casting), and stage it.

    Returns
    -------
    pd.DataFrame
        One row per JSON record; nested dicts exploded via json_normalize.

    Raises
    ------
    FileNotFoundError : source file is missing
    json.JSONDecodeError : JSON is malformed
    """
    logger.info("Extracting capability data from: %s", CAPABILITY_RAW_PATH)

    if not CAPABILITY_RAW_PATH.exists():
        raise FileNotFoundError(f"Capability source file not found: {CAPABILITY_RAW_PATH}")

    with open(CAPABILITY_RAW_PATH, "r") as f:
        records = json.load(f)

    if not isinstance(records, list):
        raise ValueError(f"Expected a JSON array at root; got {type(records).__name__}")

    # Structural flatten only — no renaming, no casting
    df = pd.json_normalize(records, sep="_")
    logger.info("Extracted %d records, %d columns from capability JSON", len(df), len(df.columns))

    df.to_parquet(CAPABILITY_STAGED_PATH, index=False)
    logger.info("Capability raw data staged to: %s", CAPABILITY_STAGED_PATH)

    return df


# ── Stage entry-point ─────────────────────────────────────────────────────────

def run_extract() -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Run the full extract stage for all data sources.

    Returns
    -------
    tuple[pd.DataFrame, pd.DataFrame]
        (sales_raw, capability_raw) — raw DataFrames for optional in-process chaining.
    """
    logger.info("=" * 55)
    logger.info("STAGE 1 — EXTRACT")
    logger.info("=" * 55)

    sales_raw      = extract_sales()
    capability_raw = extract_capability()

    logger.info("Extract stage complete. Staged files written to: %s", SALES_STAGED_PATH.parent)
    return sales_raw, capability_raw


if __name__ == "__main__":
    run_extract()
