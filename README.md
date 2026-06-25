# Environmental Monitoring ETL Pipeline

A small, realistic ETL pipeline: pulls environmental data from two
heterogeneous sources (an automated sensor CSV export and a manually
entered Excel field sheet), cleans/validates it, and loads it into a SQL
database — with every dropped or corrected row logged for traceability.

Built to demonstrate the core data engineering loop: **extract → validate →
transform → load → log**, the same pattern used by real ingestion
pipelines (and the kind of work described in data management / ETL job
postings).

## Why environmental data?

Picked deliberately — heterogeneous environmental/field data (sensor feeds
+ manual readings, inconsistent formats, missing values) is a realistic
stand-in for the kind of multi-source data integration many data
engineering and environmental-consulting roles deal with day to day.

## What it actually does

| Step | Detail |
|---|---|
| **Extract** | Reads `data/air_quality_sensor_export.csv` (sensor feed) and `data/water_quality_field_readings.xlsx` (manual technician entries) |
| **Clean / Validate** | Normalizes station/site codes (case + whitespace), parses inconsistent date formats explicitly, coerces text-as-numbers, drops exact duplicates, range-checks every metric (e.g. pH must be 0–14, PM2.5 must be 0–1000) |
| **Transform** | Reshapes both wide sources into one shared "long" format table, so new sources with different columns can be added later without schema changes |
| **Load** | Inserts into `sites` / `readings` tables via SQLAlchemy (MySQL in production, SQLite for local dev — same code, just change `DATABASE_URL`) |
| **Log** | Every missing value, bad type, out-of-range reading, or duplicate is written to `data_quality_log` with the exact source file and row it came from |
| **Idempotent** | A unique constraint on `(site_id, metric_name, reading_ts)` means re-running the pipeline (e.g. on a daily cron) never double-inserts |

## Quick start

```bash
pip install -r requirements.txt
python etl_pipeline.py
```

That's it — it runs against a local SQLite file (`etl_demo.db`) with zero
setup. You'll see a summary like:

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

No code changes — SQLAlchemy abstracts the dialect difference between
SQLite and MySQL.

## Files

```
etl_pipeline.py       main pipeline: extract, clean, load, log
make_sample_data.py   regenerates the two messy sample source files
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

## Design notes worth mentioning in an interview

- **Long/narrow table format** for `readings` (one row per metric, not one
  column per metric) — lets the same table absorb new sources with
  completely different column layouts without an `ALTER TABLE`.
- **Explicit date-format parsing** instead of letting pandas guess —
  silent format inference is exactly how `05/02` becomes Feb 5th instead
  of May 2nd in real pipelines.
- **Data-quality log instead of silent drops** — every excluded row is
  traceable back to its source file and original row number.
- **Idempotent loads** via a DB-level unique constraint, so the same
  script is safe to schedule on a cron without building separate
  "first run" / "incremental run" logic.

## Resume bullets you can use

> **Environmental Data ETL Pipeline | Python, Pandas, SQLAlchemy, MySQL**
> - Built a Python ETL pipeline that ingests heterogeneous environmental data from CSV and Excel sources, validates and cleans 100+ records against type, range, and duplicate checks, and loads them into a normalized MySQL schema.
> - Designed a long-format database schema to absorb new heterogeneous data sources without schema changes, with a full data-quality log tracing every dropped or corrected row back to its source file and row number.
> - Implemented idempotent, duplicate-safe loading via database-level unique constraints, making the pipeline safe to run on a recurring schedule.
