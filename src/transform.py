"""
transform.py
------------
Stage 2 of the Energy ETL pipeline — TRANSFORM.

Responsibility
--------------
Read staged Parquet files produced by extract.py, apply all cleaning
and enrichment logic, and write clean Parquet files ready for loading.

All business rules live here and nowhere else:
  - dtype casting
  - null handling
  - column renaming and normalisation
  - derived / enrichment columns
  - data-quality assertions
"""

import pandas as pd

from config import (
    SALES_STAGED_PATH,
    CAPABILITY_STAGED_PATH,
    STAGING_DIR,
    get_logger,
)

logger = get_logger("transform")

# Intermediate clean files stay in staging; load.py picks them up
SALES_CLEAN_STAGED      = STAGING_DIR / "sales_clean.parquet"
CAPABILITY_CLEAN_STAGED = STAGING_DIR / "capability_clean.parquet"


# ── Helpers ───────────────────────────────────────────────────────────────────

def _assert_columns(df: pd.DataFrame, required: list[str], source: str) -> None:
    """Raise if any expected columns are absent — catches schema drift early."""
    missing = set(required) - set(df.columns)
    if missing:
        raise ValueError(f"[{source}] Missing expected columns: {missing}")


# ── Sales transformer ─────────────────────────────────────────────────────────

def transform_sales() -> pd.DataFrame:
    """
    Clean and enrich the staged electricity sales DataFrame.

    Transformations
    ---------------
    1. Schema validation — fail fast if upstream columns changed.
    2. Cast `price` to float64; rows that cannot be cast become NaN.
    3. Drop rows where `price` is NaN (no analytical value).
    4. Parse `period` (YYYY-MM string) into datetime64; extract
       integer `year` and `month` convenience columns.
    5. Rename `price-units` → `price_units` (hyphen breaks attribute access).
    6. Reorder columns logically and reset index.

    Returns
    -------
    pd.DataFrame
        Clean, enriched sales data.
    """
    logger.info("Reading staged sales data from: %s", SALES_STAGED_PATH)
    df = pd.read_parquet(SALES_STAGED_PATH)
    rows_in = len(df)
    logger.info("Loaded %d rows for transformation", rows_in)

    # 1. Schema validation
    _assert_columns(df, ["period", "stateid", "stateDescription",
                         "sectorid", "sectorName", "price", "price-units"], "sales")

    # 2. Cast price
    df["price"] = pd.to_numeric(df["price"], errors="coerce")

    # 3. Drop null prices
    df = df.dropna(subset=["price"])
    dropped = rows_in - len(df)
    logger.info("Dropped %d rows with null price  (%d rows remaining)", dropped, len(df))

    # 4. Parse period → datetime + year/month
    df["period"] = pd.to_datetime(df["period"], format="%Y-%m")
    df["year"]   = df["period"].dt.year.astype("int16")
    df["month"]  = df["period"].dt.month.astype("int8")

    # 5. Rename hyphenated column
    df = df.rename(columns={"price-units": "price_units"})

    # 6. Canonical column order + reset index
    df = df[["period", "year", "month", "stateid", "stateDescription",
             "sectorid", "sectorName", "price", "price_units"]]
    df = df.reset_index(drop=True)

    logger.info("Sales transformation complete — %d clean rows", len(df))
    df.to_parquet(SALES_CLEAN_STAGED, index=False)
    logger.info("Clean sales data staged to: %s", SALES_CLEAN_STAGED)

    return df


# ── Capability transformer ────────────────────────────────────────────────────

def transform_capability() -> pd.DataFrame:
    """
    Clean and normalise the staged electricity capability DataFrame.

    Transformations
    ---------------
    1. Schema validation — fail fast if upstream columns changed.
    2. Rename columns: fix source typo in state description field;
       convert camelCase / mixed names to consistent snake_case.
    3. Cast `period` to int16 (year only) and `capability` to float64.
    4. Reorder columns logically and reset index.

    Returns
    -------
    pd.DataFrame
        Clean, normalised capability data.
    """
    logger.info("Reading staged capability data from: %s", CAPABILITY_STAGED_PATH)
    df = pd.read_parquet(CAPABILITY_STAGED_PATH)
    logger.info("Loaded %d rows for transformation", len(df))

    # 1. Schema validation
    _assert_columns(df, ["period", "stateId", "statstateDescriptione",
                         "energySource_id", "energySource_description",
                         "energySource_capability", "energySource_capabilityUnits"],
                    "capability")

    # 2. Rename — fix typo + normalise to snake_case
    df = df.rename(columns={
        "stateId":                        "state_id",
        "statstateDescriptione":          "state_description",      # source typo fixed
        "energySource_id":                "energy_source_id",
        "energySource_description":       "energy_source_description",
        "energySource_capability":        "capability",
        "energySource_capabilityUnits":   "capability_units",
    })

    # 3. Cast dtypes
    df["period"]     = pd.to_numeric(df["period"],     errors="coerce").astype("Int16")
    df["capability"] = pd.to_numeric(df["capability"], errors="coerce")

    null_cap = df["capability"].isna().sum()
    if null_cap:
        logger.warning("%d rows have null capability after casting — investigate source data", null_cap)

    # 4. Canonical column order + reset index
    df = df[["period", "state_id", "state_description",
             "energy_source_id", "energy_source_description",
             "capability", "capability_units"]]
    df = df.reset_index(drop=True)

    logger.info("Capability transformation complete — %d clean rows", len(df))
    df.to_parquet(CAPABILITY_CLEAN_STAGED, index=False)
    logger.info("Clean capability data staged to: %s", CAPABILITY_CLEAN_STAGED)

    return df


# ── Stage entry-point ─────────────────────────────────────────────────────────

def run_transform() -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Run the full transform stage for all data sources.

    Returns
    -------
    tuple[pd.DataFrame, pd.DataFrame]
        (sales_clean, capability_clean)
    """
    logger.info("=" * 55)
    logger.info("STAGE 2 — TRANSFORM")
    logger.info("=" * 55)

    sales_clean      = transform_sales()
    capability_clean = transform_capability()

    logger.info("Transform stage complete.")
    return sales_clean, capability_clean


if __name__ == "__main__":
    run_transform()
