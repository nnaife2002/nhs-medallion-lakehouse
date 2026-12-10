"""Unit tests for the silver layer: cleaning, validation, quarantine."""

import csv

from lakehouse import silver


def test_valid_row_passes_through_typed(
    spark, bronze_df, make_bronze_row
):
    df = bronze_df([make_bronze_row()])
    clean, quarantine, stats = silver.clean_appointments(df)
    assert stats["silver_rows"] == 1
    assert stats["quarantine_rows"] == 0
    row = clean.collect()[0]
    assert str(row["appointment_month"]) == "2026-10-01"
    assert row["count_of_appointments"] == 12
    assert row["gp_code"] == "A81001"


def test_invalid_month_is_quarantined(
    spark, bronze_df, make_bronze_row
):
    df = bronze_df(
        [make_bronze_row(APPOINTMENT_MONTH_START_DATE="NOTADATE")]
    )
    _, quarantine, stats = silver.clean_appointments(df)
    assert stats["quarantine_rows"] == 1
    assert "invalid_month" in quarantine.collect()[0]["_quarantine_reason"]


def test_negative_and_missing_counts_are_quarantined(
    spark, bronze_df, make_bronze_row
):
    df = bronze_df(
        [
            make_bronze_row(COUNT_OF_APPOINTMENTS="-3"),
            make_bronze_row(COUNT_OF_APPOINTMENTS=""),
        ]
    )
    _, quarantine, stats = silver.clean_appointments(df)
    assert stats["quarantine_rows"] == 2
    reasons = [r["_quarantine_reason"] for r in quarantine.collect()]
    assert all("invalid_count" in reason for reason in reasons)


def test_unknown_code_values_are_quarantined(
    spark, bronze_df, make_bronze_row
):
    df = bronze_df(
        [
            make_bronze_row(HCP_TYPE="Wizard"),
            make_bronze_row(APPT_MODE="Telegraph"),
            make_bronze_row(APPT_STATUS="Maybe"),
        ]
    )
    _, quarantine, stats = silver.clean_appointments(df)
    assert stats["quarantine_rows"] == 3
    reasons = sorted(r["_quarantine_reason"] for r in quarantine.collect())
    assert reasons == [
        "unknown_appt_mode",
        "unknown_appt_status",
        "unknown_hcp_type",
    ]


def test_missing_gp_code_is_quarantined(
    spark, bronze_df, make_bronze_row
):
    df = bronze_df([make_bronze_row(GP_CODE="")])
    _, quarantine, stats = silver.clean_appointments(df)
    assert stats["quarantine_rows"] == 1
    assert "missing_gp_code" in quarantine.collect()[0]["_quarantine_reason"]


def test_double_space_time_band_is_normalised(
    spark, bronze_df, make_bronze_row
):
    # Real quirk in the October 2026 source file: "8  to 14 Days".
    df = bronze_df(
        [make_bronze_row(TIME_BETWEEN_BOOK_AND_APPT="8  to 14 Days")]
    )
    clean, _, stats = silver.clean_appointments(df)
    assert stats["quarantine_rows"] == 0
    assert clean.collect()[0]["time_between_book_and_appt"] == "8 to 14 Days"


def test_duplicate_grain_rows_are_removed(
    spark, bronze_df, make_bronze_row
):
    df = bronze_df(
        [make_bronze_row(), make_bronze_row(), make_bronze_row(GP_CODE="A81002")]
    )
    _, _, stats = silver.clean_appointments(df)
    assert stats["bronze_rows"] == 3
    assert stats["silver_rows"] == 2
    assert stats["duplicates_removed"] == 1


def test_multiple_failures_list_all_reasons(
    spark, bronze_df, make_bronze_row
):
    df = bronze_df(
        [make_bronze_row(
            APPOINTMENT_MONTH_START_DATE="XX", COUNT_OF_APPOINTMENTS="-1"
        )]
    )
    _, quarantine, _ = silver.clean_appointments(df)
    reason = quarantine.collect()[0]["_quarantine_reason"]
    assert "invalid_month" in reason and "invalid_count" in reason


def test_clean_practices_dedupes_and_drops_blank_codes(spark, tmp_path):
    mapping_cols = [
        "GP_CODE", "GP_NAME", "SUPPLIER", "PCN_CODE", "PCN_NAME",
        "SUB_ICB_LOCATION_CODE", "SUB_ICB_LOCATION_NAME",
        "ICB_CODE", "ICB_NAME", "REGION_CODE", "REGION_NAME",
        "_ingested_at", "_source_file", "_load_id",
    ]
    rows = [
        {
            "GP_CODE": "A81001", "GP_NAME": "SURGERY ONE", "SUPPLIER": "TPP",
            "PCN_CODE": "U1", "PCN_NAME": "PCN 1",
            "SUB_ICB_LOCATION_CODE": "16C", "SUB_ICB_LOCATION_NAME": "SUB 16C",
            "ICB_CODE": "QHM", "ICB_NAME": "ICB 1",
            "REGION_CODE": "Y63", "REGION_NAME": "North East and Yorkshire",
            "_ingested_at": "2026-12-10 00:00:00",
            "_source_file": "mapping.csv", "_load_id": "test",
        },
        {
            "GP_CODE": "A81001", "GP_NAME": "SURGERY ONE", "SUPPLIER": "TPP",
            "PCN_CODE": "U1", "PCN_NAME": "PCN 1",
            "SUB_ICB_LOCATION_CODE": "16C", "SUB_ICB_LOCATION_NAME": "SUB 16C",
            "ICB_CODE": "QHM", "ICB_NAME": "ICB 1",
            "REGION_CODE": "Y63", "REGION_NAME": "North East and Yorkshire",
            "_ingested_at": "2026-12-10 00:00:00",
            "_source_file": "mapping.csv", "_load_id": "test",
        },
        {
            "GP_CODE": "", "GP_NAME": "NO CODE SURGERY", "SUPPLIER": "TPP",
            "PCN_CODE": "U1", "PCN_NAME": "PCN 1",
            "SUB_ICB_LOCATION_CODE": "16C", "SUB_ICB_LOCATION_NAME": "SUB 16C",
            "ICB_CODE": "QHM", "ICB_NAME": "ICB 1",
            "REGION_CODE": "Y63", "REGION_NAME": "North East and Yorkshire",
            "_ingested_at": "2026-12-10 00:00:00",
            "_source_file": "mapping.csv", "_load_id": "test",
        },
    ]
    path = tmp_path / "mapping.csv"
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=mapping_cols)
        writer.writeheader()
        writer.writerows(rows)
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .csv(str(path))
    )
    clean = silver.clean_practices(df)
    assert clean.count() == 1
    assert clean.collect()[0]["gp_code"] == "A81001"
