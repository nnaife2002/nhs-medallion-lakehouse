#!/usr/bin/env python3
"""Build the committed sample data from the full raw files.

Takes a deterministic sample (every 500th row) of the October 2026
crosstab files plus the mapping rows for the sampled practices, and writes
them to ``data/sample/``. Tests and CI use the sample so the full 200 MB
download is not needed to verify the code.
"""

import csv
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from lakehouse import config  # noqa: E402

STEP = 500


def main() -> int:
    raw_dir = config.RAW_DIR
    sample_dir = config.SAMPLE_DIR
    sample_dir.mkdir(parents=True, exist_ok=True)

    sampled_codes: set[str] = set()
    out_path = sample_dir / "Practice_Level_Crosstab_Sample.csv"
    with open(out_path, "w", newline="", encoding="utf-8") as out_fh:
        writer = None
        for name in config.SOURCE_FILES:
            with open(raw_dir / name, newline="", encoding="utf-8") as in_fh:
                reader = csv.DictReader(in_fh)
                if writer is None:
                    writer = csv.DictWriter(out_fh, fieldnames=reader.fieldnames)
                    writer.writeheader()
                for i, row in enumerate(reader):
                    if i % STEP == 0:
                        writer.writerow(row)
                        sampled_codes.add(row["GP_CODE"])
    print(f"Wrote {out_path} ({len(sampled_codes)} practices sampled)")

    mapping_out = sample_dir / "Mapping.csv"
    with open(raw_dir / config.MAPPING_FILE, newline="", encoding="utf-8") as in_fh, \
            open(mapping_out, "w", newline="", encoding="utf-8") as out_fh:
        reader = csv.DictReader(in_fh)
        writer = csv.DictWriter(out_fh, fieldnames=reader.fieldnames)
        writer.writeheader()
        kept = 0
        for row in reader:
            if row["GP_CODE"] in sampled_codes:
                writer.writerow(row)
                kept += 1
    print(f"Wrote {mapping_out} ({kept} mapping rows)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
