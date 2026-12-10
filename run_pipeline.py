#!/usr/bin/env python3
"""Run the NHS GP appointments medallion pipeline end to end.

    python run_pipeline.py              # full run on data/raw
    python run_pipeline.py --sample     # quick run on data/sample
    python run_pipeline.py --skip-dbt   # bronze + silver only

Requires Python 3.12 and Java 17. Set JAVA_HOME to a JDK/JRE 17
installation; if it is unset, common locations are tried automatically.
"""

import argparse
import json
import os
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from lakehouse import config, pipeline  # noqa: E402


def _ensure_java() -> None:
    """Point JAVA_HOME at a Java 17 install if it is not already set."""
    if os.environ.get("JAVA_HOME"):
        return
    candidates = [
        Path.home() / ".local" / "jdk17",
        Path("/usr/lib/jvm/java-17-openjdk-amd64"),
        Path("/usr/lib/jvm/java-17-openjdk"),
        Path("/opt/jdk17"),
    ]
    for candidate in candidates:
        java = candidate / "bin" / "java"
        if java.exists():
            os.environ["JAVA_HOME"] = str(candidate)
            return


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sample", action="store_true",
        help="Run on the committed sample data (data/sample) instead of data/raw.",
    )
    parser.add_argument(
        "--skip-dbt", action="store_true",
        help="Stop after bronze/silver; do not build the dbt gold layer.",
    )
    parser.add_argument(
        "--driver-memory", default="2g",
        help="Spark driver memory (default: 2g).",
    )
    args = parser.parse_args()

    _ensure_java()

    input_dir = config.SAMPLE_DIR if args.sample else config.RAW_DIR
    manifest = pipeline.run(
        input_dir=input_dir,
        run_dbt=not args.skip_dbt,
        driver_memory=args.driver_memory,
    )
    print(json.dumps(manifest, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
