"""
etl_pipeline.py
----------------
A small but realistic ETL pipeline for environmental monitoring data.

WHY THIS EXISTS
    Built as a portfolio project for data engineering / data management
    roles. It demonstrates the core loop most ETL/data-eng job descriptions
    ask for: pull data from multiple heterogeneous sources (CSV + Excel),
    validate and clean it, and load it into a SQL database — with every
    rejected/corrected row traceable in a data-quality log.

SOURCES (data/)
    air_quality_sensor_export.csv     -- automated sensor feed
    water_quality_field_readings.xlsx -- manual technician entries

DATABASE
    Defaults to a local SQLite file (etl_demo.db) so it runs out of the box
    with no setup. Point it at MySQL in production by setting:
        export DATABASE_URL="mysql+pymysql://user:password@host:3306/dbname"
    No code changes needed — SQLAlchemy handles the dialect difference.

USAGE
    python etl_pipeline.py
    python etl_pipeline.py --db-url sqlite:///etl_demo.db
    python etl_pipeline.py --csv data/air_quality_sensor_export.csv \
                            --excel data/water_quality_field_readings.xlsx
"""
import argparse
import logging
import os
import sys
from datetime import datetime

import pandas as pd
from sqlalchemy import (
    Column, DateTime, ForeignKey, Integer, Numeric, String,
    UniqueConstraint, create_engine, select,
)
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import declarative_base, sessionmaker

# ---------------------------------------------------------------------------
# Logging — console + a timestamped file under logs/
# ---------------------------------------------------------------------------
os.makedirs("logs", exist_ok=True)
LOG_FILE = f"logs/etl_run_{datetime.now():%Y%m%d_%H%M%S}.log"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    handlers=[logging.FileHandler(LOG_FILE), logging.StreamHandler(sys.stdout)],
)
log = logging.getLogger("etl")

# ---------------------------------------------------------------------------
# Schema (SQLAlchemy ORM — works against MySQL or SQLite unchanged)
# ---------------------------------------------------------------------------
Base = declarative_base()


class Site(Base):
    __tablename__ = "sites"
    site_id = Column(Integer, primary_key=True, autoincrement=True)
    site_code = Column(String(50), unique=True, nullable=False)
    site_name = Column(String(150), nullable=False)
    site_type = Column(String(50), nullable=False)
    created_at = Column(DateTime, default=datetime.utcnow)


class Reading(Base):
    __tablename__ = "readings"
    reading_id = Column(Integer, primary_key=True, autoincrement=True)
    site_id = Column(Integer, ForeignKey("sites.site_id"), nullable=False)
    source_file = Column(String(255), nullable=False)
    metric_name = Column(String(50), nullable=False)
    metric_value = Column(Numeric(10, 3), nullable=False)
    unit = Column(String(20))
    reading_ts = Column(DateTime, nullable=False)
    ingested_at = Column(DateTime, default=datetime.utcnow)
    __table_args__ = (UniqueConstraint("site_id", "metric_name", "reading_ts", name="uq_reading"),)


class DataQualityLog(Base):
    __tablename__ = "data_quality_log"
    log_id = Column(Integer, primary_key=True, autoincrement=True)
    source_file = Column(String(255), nullable=False)
    row_reference = Column(String(100))
    issue_type = Column(String(50), nullable=False)
    issue_detail = Column(String(500))
    logged_at = Column(DateTime, default=datetime.utcnow)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def parse_with_formats(value, formats):
    """Try a list of explicit datetime formats; return None if all fail.

    Explicit formats (rather than letting pandas 'guess') are used on
    purpose: silent date-format inference is exactly how May 2nd becomes
    February 5th in real pipelines.
    """
    if pd.isna(value):
        return None
    s = str(value).strip()
    for fmt in formats:
        try:
            return datetime.strptime(s, fmt)
        except ValueError:
            continue
    return None


def coerce_numeric(value):
    """Return (float_or_None, was_invalid_text). Blanks are NOT 'invalid text'."""
    if pd.isna(value) or str(value).strip() == "":
        return None, False
    try:
        return float(value), False
    except (TypeError, ValueError):
        return None, True


# ---------------------------------------------------------------------------
# Extract
# ---------------------------------------------------------------------------
def extract_csv(path):
    log.info(f"Extracting CSV: {path}")
    df = pd.read_csv(path, dtype=str)
    log.info(f"  -> {len(df)} rows read")
    return df


def extract_excel(path):
    log.info(f"Extracting Excel: {path}")
    df = pd.read_excel(path, dtype=str)
    log.info(f"  -> {len(df)} rows read")
    return df


# ---------------------------------------------------------------------------
# Transform / clean — air quality sensor feed
# ---------------------------------------------------------------------------
AIR_TIMESTAMP_FORMATS = ["%Y-%m-%d %H:%M", "%d/%m/%Y %H:%M"]
AIR_RANGES = {
    "pm25": (0, 1000), "pm10": (0, 1000), "co2_ppm": (300, 5000),
    "temperature_c": (-10, 55), "humidity_pct": (0, 100),
}
AIR_UNITS = {
    "pm25": "ug/m3", "pm10": "ug/m3", "co2_ppm": "ppm",
    "temperature_c": "C", "humidity_pct": "%",
}


def clean_air_quality(df, source_file, issues):
    df = df.copy()
    df["station_code"] = df["station_code"].str.strip().str.upper()
    df["reading_ts"] = df["timestamp"].apply(lambda v: parse_with_formats(v, AIR_TIMESTAMP_FORMATS))

    bad_ts = df["reading_ts"].isna()
    for idx in df[bad_ts].index:
        issues.append((source_file, f"row {idx+2}", "INVALID_TYPE",
                        f"unparseable timestamp: {df.at[idx, 'timestamp']!r}"))
    df = df[~bad_ts]

    before = len(df)
    df = df.drop_duplicates(subset=["station_code", "reading_ts"], keep="first")
    if before - len(df):
        issues.append((source_file, "n/a", "DUPLICATE",
                        f"{before - len(df)} duplicate station+timestamp rows dropped"))

    long_rows = []
    for idx, row in df.iterrows():
        for metric in AIR_RANGES:
            value, was_invalid = coerce_numeric(row[metric])
            ref = f"row {idx+2} ({row['station_code']} @ {row['reading_ts']})"
            if was_invalid:
                issues.append((source_file, ref, "INVALID_TYPE",
                                f"{metric}={row[metric]!r} is not numeric"))
                continue
            if value is None:
                issues.append((source_file, ref, "MISSING_VALUE", f"{metric} is blank"))
                continue
            lo, hi = AIR_RANGES[metric]
            if not (lo <= value <= hi):
                issues.append((source_file, ref, "OUT_OF_RANGE",
                                f"{metric}={value} outside expected [{lo}, {hi}]"))
                continue
            long_rows.append({
                "site_code": row["station_code"], "site_name": row["station_code"],
                "site_type": "air_quality_station", "metric_name": metric,
                "metric_value": value, "unit": AIR_UNITS[metric],
                "reading_ts": row["reading_ts"], "source_file": source_file,
            })
    return pd.DataFrame(long_rows)


# ---------------------------------------------------------------------------
# Transform / clean — water quality field readings
# ---------------------------------------------------------------------------
WATER_DATE_FORMATS = ["%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y"]
WATER_RANGES = {"ph": (0, 14), "turbidity_ntu": (0, 1000), "dissolved_oxygen_mgl": (0, 20)}
WATER_UNITS = {"ph": "pH", "turbidity_ntu": "NTU", "dissolved_oxygen_mgl": "mg/L"}
WATER_COL_MAP = {"pH": "ph", "Turbidity_NTU": "turbidity_ntu", "Dissolved_Oxygen_mgL": "dissolved_oxygen_mgl"}


def clean_water_quality(df, source_file, issues):
    df = df.copy()
    df["site_name_clean"] = df["Site Name"].str.strip().str.title()
    df["site_code"] = df["site_name_clean"].str.upper()
    df["reading_ts"] = df["Date"].apply(lambda v: parse_with_formats(v, WATER_DATE_FORMATS))

    bad_ts = df["reading_ts"].isna()
    for idx in df[bad_ts].index:
        issues.append((source_file, f"row {idx+2}", "INVALID_TYPE",
                        f"unparseable date: {df.at[idx, 'Date']!r}"))
    df = df[~bad_ts]

    before = len(df)
    df = df.drop_duplicates(subset=["site_code", "reading_ts"], keep="first")
    if before - len(df):
        issues.append((source_file, "n/a", "DUPLICATE",
                        f"{before - len(df)} duplicate site+date rows dropped"))

    long_rows = []
    for idx, row in df.iterrows():
        for excel_col, metric in WATER_COL_MAP.items():
            value, was_invalid = coerce_numeric(row[excel_col])
            ref = f"row {idx+2} ({row['site_name_clean']} @ {row['reading_ts'].date()})"
            if was_invalid:
                issues.append((source_file, ref, "INVALID_TYPE",
                                f"{metric}={row[excel_col]!r} is not numeric"))
                continue
            if value is None:
                issues.append((source_file, ref, "MISSING_VALUE", f"{metric} is blank"))
                continue
            lo, hi = WATER_RANGES[metric]
            if not (lo <= value <= hi):
                issues.append((source_file, ref, "OUT_OF_RANGE",
                                f"{metric}={value} outside expected [{lo}, {hi}]"))
                continue
            long_rows.append({
                "site_code": row["site_code"], "site_name": row["site_name_clean"],
                "site_type": "water_quality_site", "metric_name": metric,
                "metric_value": value, "unit": WATER_UNITS[metric],
                "reading_ts": row["reading_ts"], "source_file": source_file,
            })
    return pd.DataFrame(long_rows)


# ---------------------------------------------------------------------------
# Load
# ---------------------------------------------------------------------------
def get_or_create_site(session, site_code, site_name, site_type):
    site = session.execute(select(Site).where(Site.site_code == site_code)).scalar_one_or_none()
    if site:
        return site.site_id
    site = Site(site_code=site_code, site_name=site_name, site_type=site_type)
    session.add(site)
    session.commit()
    return site.site_id


def load_readings(session, long_df, issues, source_file):
    inserted, skipped_dupe = 0, 0
    for _, row in long_df.iterrows():
        site_id = get_or_create_site(session, row["site_code"], row["site_name"], row["site_type"])
        reading = Reading(
            site_id=site_id, source_file=row["source_file"], metric_name=row["metric_name"],
            metric_value=row["metric_value"], unit=row["unit"], reading_ts=row["reading_ts"],
        )
        session.add(reading)
        try:
            session.commit()
            inserted += 1
        except IntegrityError:
            session.rollback()
            skipped_dupe += 1
            issues.append((source_file, f"{row['site_code']}/{row['metric_name']}/{row['reading_ts']}",
                            "DUPLICATE", "already present in database — skipped re-insert"))
    return inserted, skipped_dupe


def flush_quality_log(session, issues):
    for source_file, ref, issue_type, detail in issues:
        session.add(DataQualityLog(
            source_file=source_file, row_reference=ref,
            issue_type=issue_type, issue_detail=detail,
        ))
    session.commit()


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Environmental monitoring ETL pipeline")
    parser.add_argument("--db-url", default=os.environ.get("DATABASE_URL", "sqlite:///etl_demo.db"))
    parser.add_argument("--csv", default="data/air_quality_sensor_export.csv")
    parser.add_argument("--excel", default="data/water_quality_field_readings.xlsx")
    args = parser.parse_args()

    log.info("=" * 70)
    log.info("ETL RUN START")
    log.info(f"Target database: {args.db_url}")

    engine = create_engine(args.db_url)
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    session = Session()

    issues = []

    # --- Extract + Clean ---
    air_raw = extract_csv(args.csv)
    air_long = clean_air_quality(air_raw, args.csv, issues)
    log.info(f"  air quality: {len(air_raw)} rows in -> {len(air_long)} clean metric-rows out")

    water_raw = extract_excel(args.excel)
    water_long = clean_water_quality(water_raw, args.excel, issues)
    log.info(f"  water quality: {len(water_raw)} rows in -> {len(water_long)} clean metric-rows out")

    # --- Load ---
    air_inserted, air_dupe = load_readings(session, air_long, issues, args.csv) if len(air_long) else (0, 0)
    water_inserted, water_dupe = load_readings(session, water_long, issues, args.excel) if len(water_long) else (0, 0)

    flush_quality_log(session, issues)

    n_sites = session.query(Site).count()
    n_readings = session.query(Reading).count()
    n_issues = session.query(DataQualityLog).count()

    log.info("-" * 70)
    log.info("ETL RUN SUMMARY")
    log.info(f"  Sites in DB:               {n_sites}")
    log.info(f"  Readings inserted (run):   {air_inserted + water_inserted}")
    log.info(f"  Duplicates skipped (run):  {air_dupe + water_dupe}")
    log.info(f"  Data quality issues (run): {len(issues)}")
    log.info(f"  Total readings in DB:      {n_readings}")
    log.info(f"  Total quality-log rows:    {n_issues}")
    log.info(f"  Log file:                  {LOG_FILE}")
    log.info("=" * 70)

    session.close()


if __name__ == "__main__":
    main()
