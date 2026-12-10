"""Bronze layer: raw ingestion, exactly as published.

Bronze keeps every source column as a string and adds ingestion metadata
(``_ingested_at``, ``_source_file``, ``_load_id``) so any row can be traced
back to the file it came from. No cleaning happens here.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp, input_file_name, lit


def ingest_csv(spark: SparkSession, paths: list[str], load_id: str) -> DataFrame:
    """Read one or more raw CSV files into a bronze DataFrame.

    All columns are read as strings on purpose: type coercion and
    validation belong to the silver layer, and a failed cast there must
    quarantine the row instead of failing the load.
    """
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "false")
        .csv(paths)
    )
    return (
        df.withColumn("_ingested_at", current_timestamp())
          .withColumn("_source_file", input_file_name())
          .withColumn("_load_id", lit(load_id))
    )


def write_delta(df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
    """Write a DataFrame as a Delta Lake table (overwrite)."""
    writer = df.write.format("delta").mode("overwrite")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)
