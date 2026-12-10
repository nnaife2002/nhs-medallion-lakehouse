"""Pipeline orchestration: bronze -> silver -> dbt gold -> CSV exports.

One function, ``run()``, drives the whole pipeline and writes a run
manifest (``data/warehouse/manifest.json``) with row counts, so every run
is auditable.
"""

import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from . import bronze, config, export, silver
from .spark import build_spark, delta_table_path


def _dbt_build(dbt_dir: Path, export_dir: Path) -> None:
    """Run ``dbt build`` (models + tests) in the dbt project directory.

    The absolute export directory is passed as the ``exports_path`` dbt
    variable so the sources resolve no matter where dbt is run from.
    """
    # Prefer the `dbt` console script next to the current interpreter
    # (the venv's bin dir is usually not on PATH when pytest runs).
    venv_dbt = Path(sys.executable).parent / "dbt"
    if venv_dbt.is_file() and os.access(venv_dbt, os.X_OK):
        command = [str(venv_dbt), "build"]
    elif shutil.which("dbt"):
        command = [shutil.which("dbt"), "build"]
    else:
        # Fall back to the module form (older dbt-core versions).
        command = [sys.executable, "-m", "dbt", "build"]
    result = subprocess.run(
        command + ["--profiles-dir", str(dbt_dir),
                   "--project-dir", str(dbt_dir),
                   "--vars", f'{{exports_path: "{export_dir}"}}'],
        cwd=str(dbt_dir),
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(
            "dbt build failed:\n"
            f"--- stdout ---\n{result.stdout}\n"
            f"--- stderr ---\n{result.stderr}"
        )


def run(input_dir: Path | None = None,
        warehouse_dir: Path | None = None,
        export_dir: Path | None = None,
        dbt_dir: Path | None = None,
        load_id: str | None = None,
        run_dbt: bool = True,
        driver_memory: str = "2g") -> dict:
    """Run the full pipeline and return the run manifest."""
    started = time.time()
    input_dir = input_dir or config.RAW_DIR
    warehouse_dir = warehouse_dir or config.WAREHOUSE_DIR
    export_dir = export_dir or config.EXPORT_DIR
    dbt_dir = dbt_dir or config.DBT_DIR
    load_id = load_id or datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")

    manifest: dict = {
        "load_id": load_id,
        "source": config.SOURCE_RELEASE,
        "source_url": config.SOURCE_URL,
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
    }

    spark = build_spark(driver_memory=driver_memory)
    try:
        # --- Bronze ------------------------------------------------------
        crosstab_files = sorted(
            str(p) for p in input_dir.glob("Practice_Level_Crosstab_*.csv")
        )
        if not crosstab_files:
            raise FileNotFoundError(
                f"No Practice_Level_Crosstab_*.csv files in {input_dir}. "
                "Run `python scripts/download_data.py` first."
            )
        bronze_df = bronze.ingest_csv(spark, crosstab_files, load_id)
        bronze.write_delta(
            bronze_df,
            delta_table_path(warehouse_dir, config.BRONZE_TABLE),
        )

        mapping_file = input_dir / config.MAPPING_FILE
        if not mapping_file.exists():
            raise FileNotFoundError(
                f"Mapping file not found: {mapping_file}. "
                "Run `python scripts/download_data.py` first."
            )
        bronze_mapping = bronze.ingest_csv(
            spark, [str(mapping_file)], load_id
        )
        bronze.write_delta(
            bronze_mapping,
            delta_table_path(warehouse_dir, config.BRONZE_MAPPING_TABLE),
        )

        # --- Silver ------------------------------------------------------
        clean_df, quarantine_df, stats = silver.clean_appointments(bronze_df)
        bronze.write_delta(
            clean_df,
            delta_table_path(warehouse_dir, config.SILVER_TABLE),
            partition_by=["appointment_month"],
        )
        bronze.write_delta(
            quarantine_df,
            delta_table_path(warehouse_dir, config.QUARANTINE_TABLE),
        )

        mapping_clean = silver.clean_practices(bronze_mapping)
        mapping_rows = mapping_clean.count()
        bronze.write_delta(
            mapping_clean,
            delta_table_path(warehouse_dir, config.SILVER_MAPPING_TABLE),
        )

        manifest.update(stats)
        manifest["mapping_rows"] = mapping_rows
        manifest["total_appointments"] = (
            clean_df.agg({"count_of_appointments": "sum"})
            .collect()[0][0]
        )

        # --- Exports for dbt ---------------------------------------------
        export.write_parquet(
            clean_df, export_dir / "silver_appointments.parquet"
        )
        export.write_parquet(
            mapping_clean, export_dir / "mapping.parquet"
        )
    finally:
        spark.stop()

    # --- Gold (dbt) -------------------------------------------------------
    if run_dbt:
        _dbt_build(dbt_dir, export_dir)
        gold_counts = export.export_gold_csvs(
            dbt_dir / "gold.duckdb", export_dir / "gold"
        )
        manifest["gold_marts"] = gold_counts

    manifest["duration_seconds"] = round(time.time() - started, 1)
    manifest["finished_at_utc"] = datetime.now(timezone.utc).isoformat()

    warehouse_dir.mkdir(parents=True, exist_ok=True)
    with open(warehouse_dir / "manifest.json", "w") as fh:
        json.dump(manifest, fh, indent=2)
    return manifest
