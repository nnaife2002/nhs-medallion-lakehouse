"""Spark session builder (local mode, Delta Lake enabled).

Runs without a Databricks workspace: Delta Lake is provided by the
``delta-spark`` pip package and Java 17 (``JAVA_HOME`` must point at a
JDK/JRE 17 installation).

Delta jars: ``configure_spark_with_delta_pip`` resolves them from Maven
Central at start-up. On machines where the JVM cannot reach Maven, run
``python scripts/fetch_delta_jars.py`` first; the builder then puts the
downloaded jars on the driver/executor classpaths instead.
"""

import os
import sys
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from . import config


def find_delta_jars() -> list[Path]:
    """Locate downloaded Delta jars, if any (see scripts/fetch_delta_jars.py)."""
    candidates = []
    env_dir = os.environ.get("DELTA_JARS_DIR")
    if env_dir:
        candidates.append(Path(env_dir))
    candidates.append(config.PROJECT_ROOT / ".delta-jars")
    candidates.append(Path.home() / ".cache" / "nhs-lakehouse" / "delta-jars")
    for directory in candidates:
        if not directory.is_dir():
            continue
        jars = sorted(directory.glob("delta-*.jar"))
        if jars and any("delta-spark" in jar.name for jar in jars):
            return jars
    return []


def build_spark(app_name: str = "nhs-medallion-lakehouse",
                driver_memory: str = "2g") -> SparkSession:
    """Build a local Spark session with Delta Lake support."""
    # Workers must use the same interpreter as this process (the venv
    # Python with PySpark installed). Without this, the JVM launches the
    # Python daemon with the system `python`, which has no PySpark and
    # dies immediately ("Broken pipe" from PythonWorkerFactory).
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    spark_tmp = config.PROJECT_ROOT / ".spark-tmp"
    spark_tmp.mkdir(parents=True, exist_ok=True)

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", driver_memory)
        .config("spark.driver.maxResultSize", "512m")
        # Keep spills on disk in the project tree, not in /tmp (often a
        # small tmpfs on shared machines).
        .config("spark.local.dir", str(spark_tmp))
        # Delta Lake: allow overwriting a table's schema on reload.
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
    )

    jars = find_delta_jars()
    if jars:
        # Put the jars on the driver/executor classpaths directly.
        # (Using spark.jars here makes the driver serve them over its
        # internal file server, which fails on some networks with
        # "Too large frame" Netty errors.)
        classpath = ":".join(str(jar) for jar in jars)
        builder = (
            builder.config("spark.driver.extraClassPath", classpath)
                   .config("spark.executor.extraClassPath", classpath)
        )
        return builder.getOrCreate()
    return configure_spark_with_delta_pip(builder).getOrCreate()


def delta_table_path(warehouse_dir: Path, table: str) -> str:
    return str(Path(warehouse_dir) / table)
