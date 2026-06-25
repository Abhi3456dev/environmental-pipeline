# Environmental Monitoring ETL Pipeline

A small ETL pipeline that pulls environmental readings from two different
sources — an automated sensor CSV export and a manually entered Excel field
sheet — cleans and validates them, and loads them into a SQL database.
Every row that gets dropped or corrected during cleaning is logged with
the exact source file and row it came from.

## What it does

| Step | Detail |
|---|---|
| **Extract** | Reads `data/air_quality_sensor_export.csv` (sensor feed) and `data/water_quality_field_readings.xlsx` (manual technician entries) |
| **Clean / Validate** | Normalizes station/site codes (case + whitespace), parses inconsistent date formats explicitly, coerces text-as-numbers, drops exact duplicates, range-checks every metric (e.g. pH must be 0–14, PM2.5 must be 0–1000) |
| **Transform** | Reshapes both sources into one shared table instead of keeping their original, incompatible column layouts |
| **Load** | Inserts into `sites` / `readings` tables via SQLAlchemy (MySQL or SQLite — same code, just a different connection string) |
| **Log** | Every missing value, bad type, out-of-range reading, or duplicate is written to `data_quality_log` with the source file and row it came from |
| **Idempotent** | A unique constraint on `(site_id, metric_name, reading_ts)` means re-running the pipeline never double-inserts |

## Quick start

```bash
pip install -r requirements.txt
python etl_pipeline.py
```

Runs against a local SQLite file (`etl_demo.db`) with zero setup. Output looks like:

```
ETL RUN SUMMARY
  Sites in DB:               8
  Readings inserted (run):   86
  Duplicates skipped (run):  0
  Data quality issues (run): 11
  Total readings in DB:      86
  Total quality-log rows:    11
```

### Pointing it at real MySQL

```bash
cp .env.example .env        # edit with real credentials
export DATABASE_URL="mysql+pymysql://user:password@host:3306/dbname"
python etl_pipeline.py
```

No code changes — SQLAlchemy handles the dialect difference between
SQLite and MySQL.

## Files

```
etl_pipeline.py       extract, clean, load, log
make_sample_data.py   regenerates the two sample source files
schema.sql            MySQL DDL reference (pipeline also creates this via ORM)
query_examples.sql    joins / aggregations / CRUD examples against loaded data
requirements.txt
.env.example
data/                 sample source files (CSV + Excel)
logs/                 timestamped run logs (created on first run)
```

## Inspecting results

```bash
sqlite3 etl_demo.db
.tables
SELECT * FROM data_quality_log;
```

Or run anything from `query_examples.sql`.

## Notes

- `readings` stores one row per metric instead of one column per metric.
  That's what lets the same table absorb a new source with a completely
  different set of columns, without an `ALTER TABLE`.
- Dates are parsed against an explicit list of formats instead of letting
  pandas guess. Silent format inference is exactly how `05/02` quietly
  becomes Feb 5th instead of May 2nd.
- Dropped/corrected rows go into a log instead of disappearing silently,
  so any missing reading can be traced back to its source file and row.
- Loads are idempotent via a DB-level unique constraint, so it's safe to
  run on a schedule (cron, Task Scheduler, etc.) without separate
  "first run" / "incremental run" logic.
