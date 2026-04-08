# Energy ETL Pipeline

A modular, production-style data pipeline that extracts, transforms, and loads electricity sales and capability data. Built to replace a manual quarterly process with an automated monthly run.

---

## Project Structure

```
etl_pipeline/
├── config.py       # Shared paths, constants, and logger
├── extract.py      # Stage 1 — read raw sources into staging
├── transform.py    # Stage 2 — clean, validate, and enrich
├── load.py         # Stage 3 — write final outputs
└── main.py         # Orchestrator — runs all stages end-to-end
```

Each stage is a self-contained module with its own entry point. They can be run individually for debugging or chained together via `main.py`.

---

## Data Sources

| File | Format | Description |
|------|--------|-------------|
| `electricity_sales.csv` | CSV | Monthly electricity prices by state and sector |
| `electricity_capability_nested.json` | Nested JSON | Annual generation capability by state and energy source |

### Sales data dictionary

| Field | Type | Description |
|-------|------|-------------|
| `period` | `str` | Reporting month (YYYY-MM) |
| `stateid` | `str` | Two-letter state code |
| `stateDescription` | `str` | Full state name |
| `sectorid` | `str` | Sector code (e.g. COM, IND, RES) |
| `sectorName` | `str` | Sector name |
| `price` | `float` | Electricity price |
| `price-units` | `str` | Unit of price measurement |

---

## Pipeline Stages

### Stage 1 — Extract (`extract.py`)

Reads raw source files exactly as they arrive and writes them to a `staging/` directory as Parquet files. No business logic is applied here.

- Reads `electricity_sales.csv` → `staging/sales_raw.parquet`
- Reads `electricity_capability_nested.json` → `staging/capability_raw.parquet`
- Fails loudly if a source file is missing or malformed

> Staging with Parquet means if a later stage fails, you can rerun it without re-hitting the source files.

### Stage 2 — Transform (`transform.py`)

Reads staged Parquet files, applies all cleaning and enrichment logic, and writes clean Parquet files back to staging.

**Sales transformations:**
- Schema validation — fails fast if expected columns are missing
- Casts `price` to `float64`; unparseable values become `NaN`
- Drops rows where `price` is `NaN`
- Parses `period` string (YYYY-MM) into `datetime64`
- Extracts `year` and `month` as integer convenience columns
- Renames `price-units` → `price_units` (removes hyphen for attribute-safe access)

**Capability transformations:**
- Schema validation
- Flattens the nested `energySource` object into top-level columns
- Fixes a typo in the source field name (`statstateDescriptione` → `state_description`)
- Normalises all column names to `snake_case`
- Casts `period` to `int16` and `capability` to `float64`

### Stage 3 — Load (`load.py`)

Reads clean Parquet files from staging and writes the final analysis-ready CSVs to the output directory. Prints a quality summary after loading.

- Writes `electricity_sales_clean.csv`
- Writes `electricity_capability_clean.csv`
- Formats `datetime` columns as `YYYY-MM-DD` strings for compatibility with Excel and BI tools

---

## Output Schema

### `electricity_sales_clean.csv`

| Column | Type | Notes |
|--------|------|-------|
| `period` | `datetime64` | Parsed from YYYY-MM |
| `year` | `int16` | Extracted from period |
| `month` | `int8` | Extracted from period |
| `stateid` | `str` | |
| `stateDescription` | `str` | |
| `sectorid` | `str` | |
| `sectorName` | `str` | |
| `price` | `float64` | Null rows removed |
| `price_units` | `str` | Renamed from `price-units` |

### `electricity_capability_clean.csv`

| Column | Type | Notes |
|--------|------|-------|
| `period` | `int16` | Year only |
| `state_id` | `str` | |
| `state_description` | `str` | Source typo corrected |
| `energy_source_id` | `str` | |
| `energy_source_description` | `str` | |
| `capability` | `float64` | |
| `capability_units` | `str` | |

---

## Quickstart

### Requirements

```bash
pip install pandas pyarrow
```

### Run the full pipeline

```bash
python main.py
```

### Run individual stages

```bash
python extract.py    # Stage 1 only
python transform.py  # Stage 2 only (requires staging files from extract)
python load.py       # Stage 3 only (requires clean staging files from transform)
```

---

## Configuration

All file paths and settings are centralised in `config.py`. To point the pipeline at new monthly files, update the source paths there — no other files need to change.

```python
# config.py
RAW_DIR     = Path("/path/to/raw/files")
STAGING_DIR = BASE_DIR / "staging"
OUTPUT_DIR  = Path("/path/to/outputs")
```

---

## Error Handling

- **Missing source files** — `extract.py` raises `FileNotFoundError` with the exact path
- **Schema drift** — `transform.py` raises `ValueError` listing any missing columns before touching the data
- **Unexpected cast failures** — logged as warnings; rows are either dropped (price) or flagged (capability)
- **Stage failures** — `main.py` catches all exceptions, logs the failing stage, and exits with code `1` so schedulers (cron, Airflow, GitHub Actions) can detect and alert on failures automatically

---

## Scheduling

To run monthly, add a cron entry:

```cron
0 6 1 * * /usr/bin/python3 /path/to/etl_pipeline/main.py >> /var/log/energy_etl.log 2>&1
```

This triggers at 06:00 on the 1st of every month and appends all output to a log file.
