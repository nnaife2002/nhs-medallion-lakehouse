"""Project configuration: paths, source data, and reference values."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[2]

# --- Source data -----------------------------------------------------------
# NHS England, "Appointments in General Practice", October 2026 release.
# Practice-level crosstab zip (August-October 2026), downloaded 10 Dec 2026.
# Licence: Open Government Licence v3.0.
SOURCE_URL = "https://files.digital.nhs.uk/83/F0D40D/Practice_Level_Crosstab_Oct_26.zip"
SOURCE_PUBLICATION_URL = (
    "https://digital.nhs.uk/data-and-information/publications/statistical/"
    "appointments-in-general-practice/october-2026"
)
SOURCE_LICENCE = "Open Government Licence v3.0"
SOURCE_RELEASE = "Appointments in General Practice, October 2026"
SOURCE_FILES = [
    "Practice_Level_Crosstab_Midlands_North_Oct_26.csv",
    "Practice_Level_Crosstab_London_East_South_Oct_26.csv",
]
MAPPING_FILE = "Mapping.csv"

# --- Paths -----------------------------------------------------------------
RAW_DIR = PROJECT_ROOT / "data" / "raw"
SAMPLE_DIR = PROJECT_ROOT / "data" / "sample"
WAREHOUSE_DIR = PROJECT_ROOT / "data" / "warehouse"
EXPORT_DIR = PROJECT_ROOT / "data" / "exports"
DBT_DIR = PROJECT_ROOT / "dbt"

BRONZE_TABLE = "bronze_appointments"
BRONZE_MAPPING_TABLE = "bronze_practices"
SILVER_TABLE = "silver_appointments"
SILVER_MAPPING_TABLE = "silver_practices"
QUARANTINE_TABLE = "quarantine_appointments"

# --- Reference values (from the October 2026 release) -----------------------
# The source files use these exact values. Anything outside the sets below
# is treated as a data-quality failure and quarantined in silver.
VALID_HCP_TYPES = {"GP", "Other Practice staff", "Unknown"}
VALID_APPT_MODES = {
    "Face-to-Face",
    "Telephone",
    "Video Conference/Online",
    "Home Visit",
    "Unknown",
}
VALID_APPT_STATUSES = {"Attended", "DNA", "Unknown"}
VALID_TIME_BANDS = {
    "Same Day",
    "1 Day",
    "2 to 7 Days",
    "8 to 14 Days",
    "15 to 21 Days",
    "22 to 28 Days",
    "More than 28 Days",
    "Unknown / Data Issue",
}

# Natural grain of the crosstab: one row per practice, month, HCP type,
# mode, national category, time band and status.
GRAIN_COLUMNS = [
    "appointment_month",
    "gp_code",
    "hcp_type",
    "appt_mode",
    "national_category",
    "time_between_book_and_appt",
    "appt_status",
]

# Gold marts produced by the dbt project (dbt/models/marts/).
GOLD_MARTS = [
    "dim_practice",
    "fct_appointments",
    "mart_monthly_icb",
    "mart_mode_share",
    "mart_hcp_mix",
    "mart_attendance",
]
