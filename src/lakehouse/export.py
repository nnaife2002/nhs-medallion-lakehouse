"""Exports: silver data for dbt, and gold marts for Power BI.

* Silver is exported as Parquet so the dbt project (DuckDB locally) can
  read it without a Spark cluster.
* Gold marts are exported from the dbt DuckDB database to CSV so they can
  be loaded straight into Power BI (see ``docs/power-bi-guide.md``).
"""

from pathlib import Path

import duckdb
from pyspark.sql import DataFrame

from . import config


def write_parquet(df: DataFrame, path: Path) -> None:
    df.write.mode("overwrite").parquet(str(path))


def export_gold_csvs(duckdb_path: Path, out_dir: Path) -> dict[str, int]:
    """Copy every gold mart from the dbt DuckDB database to CSV.

    Returns a dict of mart name -> row count.
    """
    out_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    con = duckdb.connect(str(duckdb_path), read_only=True)
    try:
        for mart in config.GOLD_MARTS:
            csv_path = out_dir / f"{mart}.csv"
            con.execute(
                f"COPY (SELECT * FROM {mart}) TO '{csv_path}' "
                "(HEADER, DELIMITER ',')"
            )
            counts[mart] = con.execute(
                f"SELECT COUNT(*) FROM {mart}"
            ).fetchone()[0]
    finally:
        con.close()
    return counts
