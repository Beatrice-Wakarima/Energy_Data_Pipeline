"""
config.py
Central configuration and logger for the Energy ETL pipeline.
All scripts import from here — change a path or setting in one place
and every stage picks it up automatically.
"""

import logging
import sys
from pathlib import Path

# Directory layout
BASE_DIR    = Path(__file__).parent
RAW_DIR     = Path("data/raw/")          # source files land here
STAGING_DIR = BASE_DIR / "staging"                    # extract  → staging
OUTPUT_DIR  = Path("data/outputs/")          # load     → final outputs

STAGING_DIR.mkdir(parents=True, exist_ok=True)
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Source file paths
SALES_RAW_PATH      = RAW_DIR / "electricity_sales.csv"
CAPABILITY_RAW_PATH = RAW_DIR / "electricity_capability_nested.json"

# Staging file paths (extract output / transform input) GED_PATH      = STAGING_DIR / "sales_raw.parquet"
CAPABILITY_STAGED_PATH = STAGING_DIR / "capability_raw.parquet"

# Output file paths (transform output / load input)
SALES_CLEAN_PATH      = OUTPUT_DIR / "electricity_sales_clean.csv"
CAPABILITY_CLEAN_PATH = OUTPUT_DIR / "electricity_capability_clean.csv"

# Logger 
LOG_FORMAT = "%(asctime)s  %(levelname)-8s  %(name)s — %(message)s"
LOG_DATE   = "%Y-%m-%d %H:%M:%S"


def get_logger(name: str) -> logging.Logger:
    """
    Return a named logger that writes to stdout with a consistent format.
    Calling this multiple times with the same name returns the same logger
    (Python's logging registry de-duplicates handlers).
    """
    logger = logging.getLogger(name)
    if not logger.handlers:                         # avoid duplicate handlers
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter(LOG_FORMAT, datefmt=LOG_DATE))
        logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    return logger
