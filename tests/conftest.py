"""Shared pytest fixtures: a local Spark session with Delta Lake.

Note: the test DataFrames are built by writing rows to a temp CSV and
reading them back with ``spark.read.csv``. That keeps every test on the
JVM side of Spark — ``spark.createDataFrame`` from Python objects needs a
Python worker daemon, which cannot open its loopback socket in some
sandboxed environments (and is slower everywhere).
"""

import csv
import os
import sys
from pathlib import Path

import pytest

# Tests run from the project root; make the src tree importable.
PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

if not os.environ.get("JAVA_HOME"):
    for candidate in (
        Path.home() / ".local" / "jdk17",
        Path("/usr/lib/jvm/java-17-openjdk-amd64"),
        Path("/usr/lib/jvm/java-17-openjdk"),
    ):
        if (candidate / "bin" / "java").exists():
            os.environ["JAVA_HOME"] = str(candidate)
            break


@pytest.fixture(scope="session")
def spark():
    from lakehouse.spark import build_spark

    session = build_spark(app_name="nhs-lakehouse-tests", driver_memory="1g")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def raw_columns():
    return [
        "APPOINTMENT_MONTH_START_DATE",
        "GP_CODE",
        "GP_NAME",
        "SUPPLIER",
        "PCN_CODE",
        "PCN_NAME",
        "SUB_ICB_LOCATION_CODE",
        "SUB_ICB_LOCATION_NAME",
        "HCP_TYPE",
        "APPT_MODE",
        "NATIONAL_CATEGORY",
        "TIME_BETWEEN_BOOK_AND_APPT",
        "APPT_STATUS",
        "COUNT_OF_APPOINTMENTS",
        "_ingested_at",
        "_source_file",
        "_load_id",
    ]


def _make_bronze_row(**overrides):
    """One valid bronze row; override any field to build a bad row."""
    row = {
        "APPOINTMENT_MONTH_START_DATE": "01OCT2026",
        "GP_CODE": "A81001",
        "GP_NAME": "THE DENSHAM SURGERY",
        "SUPPLIER": "TPP",
        "PCN_CODE": "U89141",
        "PCN_NAME": "STOCKTON PCN",
        "SUB_ICB_LOCATION_CODE": "16C",
        "SUB_ICB_LOCATION_NAME": "NHS North East and North Cumbria ICB - 16C",
        "HCP_TYPE": "GP",
        "APPT_MODE": "Face-to-Face",
        "NATIONAL_CATEGORY": "General Consultation Routine",
        "TIME_BETWEEN_BOOK_AND_APPT": "Same Day",
        "APPT_STATUS": "Attended",
        "COUNT_OF_APPOINTMENTS": "12",
        "_ingested_at": "2026-12-10 00:00:00",
        "_source_file": "test.csv",
        "_load_id": "test",
    }
    row.update(overrides)
    return row


@pytest.fixture
def make_bronze_row():
    return _make_bronze_row


@pytest.fixture
def bronze_df(spark, raw_columns, tmp_path):
    """Factory: write rows to a temp CSV and read them back as a bronze
    DataFrame (all columns strings, exactly like the real ingest)."""

    def _build(rows, name="bronze.csv"):
        path = tmp_path / name
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.DictWriter(fh, fieldnames=raw_columns)
            writer.writeheader()
            writer.writerows(rows)
        return (
            spark.read
            .option("header", "true")
            .option("inferSchema", "false")
            .csv(str(path))
        )

    return _build
