"""
Generates two messy, heterogeneous source files to feed the ETL pipeline:
  1. data/air_quality_sensor_export.csv   -- simulates an automated sensor feed
  2. data/water_quality_field_readings.xlsx -- simulates manual technician entry

Both are deliberately messy (duplicates, blanks, bad types, inconsistent
casing/date formats, out-of-range values) so the cleaning step in
etl_pipeline.py has real work to do.
"""
import pandas as pd
import os

os.makedirs("data", exist_ok=True)

# ---------------------------------------------------------------------------
# Source 1: Air quality sensor export (CSV) — heterogeneous w/ messy values
# ---------------------------------------------------------------------------
air_rows = [
    ["AQ-01", "2026-05-01 08:00", 42.1, 88, 410, 24.5, 55],
    ["AQ-01", "2026-05-01 08:00", 42.1, 88, 410, 24.5, 55],   # exact duplicate
    ["aq-01", "2026-05-01 09:00", 45.6, 90, 415, 24.8, 54],   # inconsistent casing
    ["AQ-01", "01/05/2026 10:00", 47.2, "", 420, 25.1, 53],   # diff date format + blank
    ["AQ-02", "2026-05-01 08:00", "ERR", 75, 400, 23.9, 60],  # bad numeric value
    ["AQ-02", "2026-05-01 09:00", 38.4, 76, 402, 24.0, 59],
    ["AQ-02", "2026-05-01 10:00", 9999, 80, 405, 24.2, 58],   # outlier / sensor fault
    ["AQ-03", "2026-05-01 08:00", 30.2, 60, 390, 22.5, 65],
    ["AQ-03", "2026-05-01 09:00", -5, 58, 388, 22.7, 64],     # negative (impossible)
    ["AQ-03", "2026-05-01 10:00", 31.0, 59, 392, 22.9, 63],
    ["AQ-03", "2026-05-01 11:00", None, 61, 395, 23.0, 62],   # missing value
    ["AQ-04", "2026-05-01 08:00", 55.7, 95, 430, 26.0, 50],
    ["AQ-04", "2026-05-01 09:00", 56.2, 97, 432, 26.2, 49],
    ["AQ-04", "2026-05-01 10:00", 54.9, 94, 428, 25.9, 51],
]
air_df = pd.DataFrame(
    air_rows,
    columns=["station_code", "timestamp", "pm25", "pm10", "co2_ppm", "temperature_c", "humidity_pct"],
)
air_df.to_csv("data/air_quality_sensor_export.csv", index=False)

# ---------------------------------------------------------------------------
# Source 2: Water quality field readings (Excel) — manual entry, very messy
# ---------------------------------------------------------------------------
water_rows = [
    ["River Site A", "2026-05-01", 7.2, 4.5, 8.1, "R. Sharma", ""],
    ["river site a", "2026-05-01", 7.2, 4.5, 8.1, "R. Sharma", "duplicate of above"],
    ["River Site A ", "05/02/2026", 7.4, 5.1, 8.0, "R. Sharma", ""],   # trailing space + diff date fmt
    ["River Site B", "2026-05-01", "N/A", 6.2, 7.8, "K. Verma", "probe not working"],
    ["River Site B", "2026-05-02", 6.9, 6.0, 7.9, "K. Verma", ""],
    ["River Site B", "2026-05-03", 15.0, 5.8, 7.7, "K. Verma", "check sensor - pH out of range"],  # invalid pH
    ["Lake Site C", "2026-05-01", 7.0, "", 8.4, "R. Sharma", "turbidity not recorded"],
    ["Lake Site C", "2026-05-02", 7.1, 3.2, 8.3, "R. Sharma", ""],
    ["Lake Site C", "03-05-2026", 7.05, 3.4, 8.2, "R. Sharma", ""],     # DD-MM-YYYY format
    ["Lake Site D", "2026-05-01", 6.8, 4.0, "pending", "K. Verma", "DO meter pending calibration"],
    ["Lake Site D", "2026-05-02", 6.85, 4.1, 8.0, "K. Verma", ""],
]
water_df = pd.DataFrame(
    water_rows,
    columns=["Site Name", "Date", "pH", "Turbidity_NTU", "Dissolved_Oxygen_mgL", "Technician", "Notes"],
)
water_df.to_excel("data/water_quality_field_readings.xlsx", index=False)

print("Sample source files written to data/")
print(" -", os.path.abspath("data/air_quality_sensor_export.csv"))
print(" -", os.path.abspath("data/water_quality_field_readings.xlsx"))
