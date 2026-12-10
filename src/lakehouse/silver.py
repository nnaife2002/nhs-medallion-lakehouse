"""Silver layer: cleaning, validation and quarantine.

Rules applied to the bronze appointments data:

* ``APPOINTMENT_MONTH_START_DATE`` is ``01OCT2026`` format (``ddMMMyyyy``)
  and is parsed to a real date; an unparseable value quarantines the row.
* String fields are trimmed; ``TIME_BETWEEN_BOOK_AND_APPT`` has a real
  quirk in the source (``"8  to 14 Days"`` with a double space) which is
  normalised to a single space.
* ``COUNT_OF_APPOINTMENTS`` must parse as an integer and be >= 0.
* ``HCP_TYPE``, ``APPT_MODE``, ``APPT_STATUS`` and the (normalised) time
  band must be in the known value sets from the October 2026 release.
* Rows are deduplicated on the natural grain; duplicates are counted and
  dropped (the first occurrence is kept).

Any row failing a rule goes to the quarantine table with a comma-separated
``_quarantine_reason`` code list, so nothing is silently dropped.
"""

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col,
    concat_ws,
    lit,
    regexp_replace,
    to_date,
    trim,
    when,
)

from . import config

# Raw column names as published.
RAW_MONTH = "APPOINTMENT_MONTH_START_DATE"
RAW_COUNT = "COUNT_OF_APPOINTMENTS"


def _reason_expr():
    """Build a comma-separated quarantine-reason expression.

    ``concat_ws`` skips nulls, so each failing rule contributes its code
    and a clean row gets an empty string.
    """
    return concat_ws(
        ",",
        when(col("appointment_month").isNull(), lit("invalid_month")),
        when(
            (col("gp_code").isNull()) | (trim(col("gp_code")) == ""),
            lit("missing_gp_code"),
        ),
        when(
            (col("count_of_appointments").isNull())
            | (col("count_of_appointments") < 0),
            lit("invalid_count"),
        ),
        when(
            ~col("hcp_type").isin(sorted(config.VALID_HCP_TYPES)),
            lit("unknown_hcp_type"),
        ),
        when(
            ~col("appt_mode").isin(sorted(config.VALID_APPT_MODES)),
            lit("unknown_appt_mode"),
        ),
        when(
            ~col("appt_status").isin(sorted(config.VALID_APPT_STATUSES)),
            lit("unknown_appt_status"),
        ),
        when(
            ~col("time_between_book_and_appt").isin(
                sorted(config.VALID_TIME_BANDS)
            ),
            lit("unknown_time_band"),
        ),
    )


def clean_appointments(bronze_df: DataFrame):
    """Clean bronze appointments into silver + quarantine.

    Returns ``(clean_df, quarantine_df, stats)`` where ``stats`` is a dict
    with row counts for bronze, clean, quarantined and duplicates removed.
    """
    bronze_count = bronze_df.count()

    df = (
        bronze_df
        .withColumn(
            "appointment_month",
            to_date(col(RAW_MONTH), "ddMMMyyyy"),
        )
        .withColumn("gp_code", trim(col("GP_CODE")))
        .withColumn("gp_name", trim(col("GP_NAME")))
        .withColumn("supplier", trim(col("SUPPLIER")))
        .withColumn("pcn_code", trim(col("PCN_CODE")))
        .withColumn("pcn_name", trim(col("PCN_NAME")))
        .withColumn(
            "sub_icb_location_code", trim(col("SUB_ICB_LOCATION_CODE"))
        )
        .withColumn(
            "sub_icb_location_name", trim(col("SUB_ICB_LOCATION_NAME"))
        )
        .withColumn("hcp_type", trim(col("HCP_TYPE")))
        .withColumn("appt_mode", trim(col("APPT_MODE")))
        .withColumn("national_category", trim(col("NATIONAL_CATEGORY")))
        .withColumn(
            "time_between_book_and_appt",
            # Source quirk: "8  to 14 Days" has a double space.
            regexp_replace(
                trim(col("TIME_BETWEEN_BOOK_AND_APPT")), "  +", " "
            ),
        )
        .withColumn("appt_status", trim(col("APPT_STATUS")))
        .withColumn(RAW_COUNT, col(RAW_COUNT).cast("int"))
        .withColumnRenamed(RAW_COUNT, "count_of_appointments")
    )

    df = df.withColumn("_quarantine_reason", _reason_expr())

    quarantine_df = df.filter(col("_quarantine_reason") != "").drop(
        "appointment_month"
    )
    quarantine_count = quarantine_df.count()

    clean_df = (
        df.filter(col("_quarantine_reason") == "")
        .drop("_quarantine_reason")
        .select(
            "appointment_month",
            "gp_code",
            "gp_name",
            "supplier",
            "pcn_code",
            "pcn_name",
            "sub_icb_location_code",
            "sub_icb_location_name",
            "hcp_type",
            "appt_mode",
            "national_category",
            "time_between_book_and_appt",
            "appt_status",
            "count_of_appointments",
            "_ingested_at",
            "_source_file",
            "_load_id",
        )
    )

    before_dedupe = clean_df.count()
    clean_df = clean_df.dropDuplicates(config.GRAIN_COLUMNS)
    deduped = before_dedupe - clean_df.count()

    stats = {
        "bronze_rows": bronze_count,
        "silver_rows": clean_df.count(),
        "quarantine_rows": quarantine_count,
        "duplicates_removed": deduped,
    }
    return clean_df, quarantine_df, stats


def clean_practices(bronze_df: DataFrame) -> DataFrame:
    """Clean the practice mapping file into a silver dimension source.

    One row per practice (``GP_CODE``). Rows with no practice code are
    dropped and counted by the caller via the row-count difference.
    """
    return (
        bronze_df
        .withColumn("gp_code", trim(col("GP_CODE")))
        .withColumn("gp_name", trim(col("GP_NAME")))
        .withColumn("supplier", trim(col("SUPPLIER")))
        .withColumn("pcn_code", trim(col("PCN_CODE")))
        .withColumn("pcn_name", trim(col("PCN_NAME")))
        .withColumn(
            "sub_icb_location_code", trim(col("SUB_ICB_LOCATION_CODE"))
        )
        .withColumn(
            "sub_icb_location_name", trim(col("SUB_ICB_LOCATION_NAME"))
        )
        .withColumn("icb_code", trim(col("ICB_CODE")))
        .withColumn("icb_name", trim(col("ICB_NAME")))
        .withColumn("region_code", trim(col("REGION_CODE")))
        .withColumn("region_name", trim(col("REGION_NAME")))
        .filter(col("gp_code").isNotNull() & (col("gp_code") != ""))
        .dropDuplicates(["gp_code"])
        .select(
            "gp_code",
            "gp_name",
            "supplier",
            "pcn_code",
            "pcn_name",
            "sub_icb_location_code",
            "sub_icb_location_name",
            "icb_code",
            "icb_name",
            "region_code",
            "region_name",
            "_ingested_at",
            "_source_file",
            "_load_id",
        )
    )
