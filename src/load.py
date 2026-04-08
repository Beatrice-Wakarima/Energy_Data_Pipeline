"""
load.py
-------
Stage 3 of the Energy ETL pipeline — LOAD.

Responsibility
--------------
Read clean Parquet files produced by transform.py and write the final
analysis-ready outputs to the output directory.

Why a dedicated load stage?
  - Decouples destination format from transformation logic.
    Changing from CSV → database, or adding a second destination
    (e.g., Parquet + CSV), only requires editing this file.
  - Centralises write-time concerns: file naming, encoding,
    date formatting, and any final summary / quality reporting.
"""

import pandas as pd

from config import (
    SALES_CLEAN_PATH,
    CAPABILITY_CLEAN_PATH,
    get_logger,
)
from transform import SALES_CLEAN_STAGED, CAPABILITY_CLEAN_STAGED

logger = get_logger("load")


# ── Loaders ───────────────────────────────────────────────────────────────────

def load_sales() -> pd.DataFrame:
    """
    Write the clean sales DataFrame to its final CSV destination.

    datetime columns are serialised as YYYY-MM-DD strings so that the
    output is immediately usable in Excel, BI tools, and SQL imports
    without any additional parsing.

    Returns
    -------
    pd.DataFrame
        The DataFrame that was written, for optional in-process inspection.
    """
    logger.info("Reading clean sales data from staging: %s", SALES_CLEAN_STAGED)
    df = pd.read_parquet(SALES_CLEAN_STAGED)

    # Format datetime as ISO string for human-readable CSV output
    df["period"] = df["period"].dt.strftime("%Y-%m-%d")

    df.to_csv(SALES_CLEAN_PATH, index=False, encoding="utf-8")
    logger.info(
        "Loaded %d rows → %s  (%.1f KB)",
        len(df),
        SALES_CLEAN_PATH,
        SALES_CLEAN_PATH.stat().st_size / 1024,
    )
    return df


def load_capability() -> pd.DataFrame:
    """
    Write the clean capability DataFrame to its final CSV destination.

    Returns
    -------
    pd.DataFrame
        The DataFrame that was written, for optional in-process inspection.
    """
    logger.info("Reading clean capability data from staging: %s", CAPABILITY_CLEAN_STAGED)
    df = pd.read_parquet(CAPABILITY_CLEAN_STAGED)

    df.to_csv(CAPABILITY_CLEAN_PATH, index=False, encoding="utf-8")
    logger.info(
        "Loaded %d rows → %s  (%.1f KB)",
        len(df),
        CAPABILITY_CLEAN_PATH,
        CAPABILITY_CLEAN_PATH.stat().st_size / 1024,
    )
    return df


def _print_summary(sales: pd.DataFrame, capability: pd.DataFrame) -> None:
    """Print a human-readable quality summary after loading."""
    separator = "─" * 55

    print(f"\n{separator}")
    print("  LOAD SUMMARY")
    print(separator)

    print(f"\n  electricity_sales_clean.csv")
    print(f"    Rows        : {len(sales):,}")
    print(f"    Columns     : {list(sales.columns)}")
    print(f"    Period range: {sales['period'].min()} → {sales['period'].max()}")
    print(f"    Price range : {sales['price'].min():.2f} – {sales['price'].max():.2f} ({sales['price_units'].iloc[0]})")
    print(f"\n  Preview (3 rows):")
    print(sales.head(3).to_string(index=False))

    print(f"\n{separator}")
    print(f"\n  electricity_capability_clean.csv")
    print(f"    Rows         : {len(capability):,}")
    print(f"    Columns      : {list(capability.columns)}")
    print(f"    Period range : {capability['period'].min()} → {capability['period'].max()}")
    print(f"    Energy types : {capability['energy_source_description'].nunique()} unique sources")
    print(f"\n  Preview (3 rows):")
    print(capability.head(3).to_string(index=False))

    print(f"\n{separator}\n")


# ── Stage entry-point ─────────────────────────────────────────────────────────

def run_load() -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Run the full load stage for all data sources.

    Returns
    -------
    tuple[pd.DataFrame, pd.DataFrame]
        (sales_final, capability_final)
    """
    logger.info("=" * 55)
    logger.info("STAGE 3 — LOAD")
    logger.info("=" * 55)

    sales_final      = load_sales()
    capability_final = load_capability()

    _print_summary(sales_final, capability_final)

    logger.info("Load stage complete. Outputs written to: %s", SALES_CLEAN_PATH.parent)
    return sales_final, capability_final


if __name__ == "__main__":
    run_load()
