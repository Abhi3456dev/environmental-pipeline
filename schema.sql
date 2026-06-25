-- ===========================================================================
-- Environmental Monitoring Data Warehouse — Schema
-- Works on MySQL (target) and SQLite (local dev/demo, see etl_pipeline.py)
-- ===========================================================================
-- Design notes:
--   * `sites` holds every monitoring location, regardless of which source
--     system it came from (air quality sensors vs. manual water quality
--     field sheets).
--   * `readings` is stored in "long" format (one row per metric) instead of
--     one wide row per source. This is what lets ONE table absorb data from
--     multiple heterogeneous sources that don't share a column layout —
--     a new source with new metrics can be ingested without an ALTER TABLE.
--   * `data_quality_log` records every row that was dropped, corrected, or
--     flagged during cleaning, with enough detail to trace it back to the
--     exact source file and row.
-- ===========================================================================

CREATE TABLE IF NOT EXISTS sites (
    site_id     INTEGER PRIMARY KEY AUTO_INCREMENT,
    site_code   VARCHAR(50)  NOT NULL UNIQUE,   -- normalized, e.g. AQ-01, RIVER SITE A
    site_name   VARCHAR(150) NOT NULL,
    site_type   VARCHAR(50)  NOT NULL,          -- 'air_quality_station' | 'water_quality_site'
    created_at  DATETIME     DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS readings (
    reading_id    INTEGER PRIMARY KEY AUTO_INCREMENT,
    site_id       INTEGER      NOT NULL,
    source_file   VARCHAR(255) NOT NULL,
    metric_name   VARCHAR(50)  NOT NULL,        -- e.g. pm25, pH, dissolved_oxygen_mgL
    metric_value  DECIMAL(10,3) NOT NULL,
    unit          VARCHAR(20),
    reading_ts    DATETIME     NOT NULL,
    ingested_at   DATETIME     DEFAULT CURRENT_TIMESTAMP,
    FOREIGN KEY (site_id) REFERENCES sites(site_id),
    UNIQUE (site_id, metric_name, reading_ts)    -- prevents duplicate re-ingestion
);

CREATE TABLE IF NOT EXISTS data_quality_log (
    log_id        INTEGER PRIMARY KEY AUTO_INCREMENT,
    source_file   VARCHAR(255) NOT NULL,
    row_reference VARCHAR(100),                 -- e.g. "row 4" or a natural key
    issue_type    VARCHAR(50)  NOT NULL,         -- MISSING_VALUE | INVALID_TYPE | OUT_OF_RANGE | DUPLICATE
    issue_detail  TEXT,
    logged_at     DATETIME     DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_readings_site_metric ON readings (site_id, metric_name);
CREATE INDEX idx_quality_log_source ON data_quality_log (source_file);
