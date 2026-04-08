"""
main.py
-------
Orchestrator for the Energy ETL pipeline.

Usage
-----
Run the full pipeline end-to-end:
    python main.py

Run individual stages in isolation (for debugging or partial reruns):
    python extract.py
    python transform.py
    python load.py

Architecture
------------
Each stage is a self-contained module with its own entry-point function:

    extract.py   — reads raw sources    → writes staging/  (raw Parquet)
    transform.py — reads staging/ (raw) → writes staging/  (clean Parquet)
    load.py      — reads staging/ (clean) → writes outputs/ (CSV)

This separation means:
  • Each stage can be tested, re-run, or swapped independently.
  • Failures are isolated — a bad source file fails in extract, not silently
    in transform.
  • Adding a new destination (e.g. a database) only touches load.py.
"""

import sys
import time

from config import get_logger
from extract import run_extract
from transform import run_transform
from load import run_load

logger = get_logger("main")


def run_pipeline() -> None:
    """
    Execute all three ETL stages sequentially and report total runtime.
    Exits with code 1 on any unhandled error so schedulers (cron, Airflow,
    etc.) can detect failures automatically.
    """
    logger.info("╔══════════════════════════════════════════════════════╗")
    logger.info("║          ENERGY ETL PIPELINE — STARTING             ║")
    logger.info("╚══════════════════════════════════════════════════════╝")

    pipeline_start = time.perf_counter()

    stages = [
        ("Extract",   run_extract),
        ("Transform", run_transform),
        ("Load",      run_load),
    ]

    for stage_name, stage_fn in stages:
        stage_start = time.perf_counter()
        try:
            stage_fn()
        except Exception as exc:
            logger.error("PIPELINE FAILED at stage [%s]: %s", stage_name, exc, exc_info=True)
            sys.exit(1)
        elapsed = time.perf_counter() - stage_start
        logger.info("Stage [%s] finished in %.2fs\n", stage_name, elapsed)

    total = time.perf_counter() - pipeline_start
    logger.info("╔══════════════════════════════════════════════════════╗")
    logger.info("║   PIPELINE COMPLETE  —  total runtime: %.2fs       ║", total)
    logger.info("╚══════════════════════════════════════════════════════╝")


if __name__ == "__main__":
    run_pipeline()
