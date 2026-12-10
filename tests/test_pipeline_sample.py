"""Integration test: run the whole pipeline on the committed sample data.

Builds bronze/silver/quarantine Delta tables in a temp directory, runs
dbt against a copied dbt project, and checks the gold marts and CSV
exports come out with the right totals.
"""

import csv
import shutil
from pathlib import Path

from lakehouse import config, pipeline

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _append_bad_rows(sample_input: Path) -> None:
    """Add three deliberately bad rows to the sample crosstab so the
    quarantine path is exercised end to end."""
    crosstab = sample_input / "Practice_Level_Crosstab_Sample.csv"
    with open(crosstab, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        fieldnames = reader.fieldnames
        rows = list(reader)
    bad = [dict(rows[0]) for _ in range(3)]
    bad[0]["APPOINTMENT_MONTH_START_DATE"] = "NOTADATE"
    bad[1]["COUNT_OF_APPOINTMENTS"] = "-5"
    bad[2]["HCP_TYPE"] = "Wizard"
    with open(crosstab, "a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writerows(bad)


def test_full_pipeline_on_sample(tmp_path):
    sample_input = tmp_path / "input"
    shutil.copytree(PROJECT_ROOT / "data" / "sample", sample_input)
    _append_bad_rows(sample_input)

    warehouse = tmp_path / "warehouse"
    exports = tmp_path / "exports"
    dbt_dir = tmp_path / "dbt"
    shutil.copytree(
        PROJECT_ROOT / "dbt", dbt_dir,
        ignore=shutil.ignore_patterns("target", "logs", "gold.duckdb*"),
    )

    manifest = pipeline.run(
        input_dir=sample_input,
        warehouse_dir=warehouse,
        export_dir=exports,
        dbt_dir=dbt_dir,
        load_id="test-run",
        driver_memory="1g",
    )

    assert manifest["bronze_rows"] > 1000
    assert manifest["silver_rows"] > 1000
    assert manifest["quarantine_rows"] == 3
    assert manifest["duplicates_removed"] >= 0
    assert manifest["total_appointments"] > 0
    assert manifest["mapping_rows"] > 0

    # Gold marts and CSV exports exist and agree with silver.
    assert set(manifest["gold_marts"]) == set(config.GOLD_MARTS)
    for mart, count in manifest["gold_marts"].items():
        assert count > 0, mart
        assert (exports / "gold" / f"{mart}.csv").exists()

    icb_csv = exports / "gold" / "mart_monthly_icb.csv"
    with open(icb_csv, newline="", encoding="utf-8") as fh:
        total = sum(int(r["total_appointments"]) for r in csv.DictReader(fh))
    assert total == manifest["total_appointments"]

    assert (warehouse / "manifest.json").exists()
