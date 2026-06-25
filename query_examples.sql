-- ===========================================================================
-- Example queries against the loaded data (run via mysql CLI / Workbench,
-- or `sqlite3 etl_demo.db` for the local demo database).
-- ===========================================================================

-- 1) JOIN — every reading with its site name and type
SELECT s.site_name, s.site_type, r.metric_name, r.metric_value, r.unit, r.reading_ts
FROM readings r
JOIN sites s ON s.site_id = r.site_id
ORDER BY s.site_name, r.reading_ts;

-- 2) AGGREGATION — average PM2.5 per air quality station
SELECT s.site_name, ROUND(AVG(r.metric_value), 1) AS avg_pm25
FROM readings r
JOIN sites s ON s.site_id = r.site_id
WHERE r.metric_name = 'pm25'
GROUP BY s.site_name
ORDER BY avg_pm25 DESC;

-- 3) AGGREGATION + JOIN — which source files generated the most data-quality issues
SELECT source_file, issue_type, COUNT(*) AS issue_count
FROM data_quality_log
GROUP BY source_file, issue_type
ORDER BY source_file, issue_count DESC;

-- 4) Sites with at least one out-of-range reading attempt (data quality flag)
SELECT DISTINCT row_reference, source_file, issue_detail
FROM data_quality_log
WHERE issue_type = 'OUT_OF_RANGE';

-- 5) Latest reading per site, per metric (window function — MySQL 8+/SQLite 3.25+)
SELECT site_name, metric_name, metric_value, reading_ts
FROM (
    SELECT s.site_name, r.metric_name, r.metric_value, r.reading_ts,
           ROW_NUMBER() OVER (PARTITION BY s.site_id, r.metric_name ORDER BY r.reading_ts DESC) AS rn
    FROM readings r
    JOIN sites s ON s.site_id = r.site_id
) ranked
WHERE rn = 1
ORDER BY site_name, metric_name;

-- 6) CRUD — update example: correct a site's display name
-- UPDATE sites SET site_name = 'River Site A (Upstream)' WHERE site_code = 'RIVER SITE A';

-- 7) CRUD — delete example: purge quality-log rows older than 90 days
-- DELETE FROM data_quality_log WHERE logged_at < DATE_SUB(NOW(), INTERVAL 90 DAY);
