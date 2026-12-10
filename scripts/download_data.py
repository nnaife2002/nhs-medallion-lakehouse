#!/usr/bin/env python3
"""Download the source data for this project (standard library only).

Downloads the NHS England "Appointments in General Practice, October 2026"
practice-level crosstab zip and extracts the two October 2026 regional
files plus the practice mapping file into ``data/raw/``.

Licence: Open Government Licence v3.0.
"""

import sys
import urllib.request
import zipfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from lakehouse import config  # noqa: E402

RAW_DIR = PROJECT_ROOT / "data" / "raw"
WANTED = config.SOURCE_FILES + [config.MAPPING_FILE]


def main() -> int:
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    zip_path = RAW_DIR / "gpad_oct26.zip"

    print(f"Downloading {config.SOURCE_URL}")
    urllib.request.urlretrieve(config.SOURCE_URL, zip_path)
    print(f"Saved {zip_path} ({zip_path.stat().st_size:,} bytes)")

    with zipfile.ZipFile(zip_path) as zf:
        for name in WANTED:
            zf.extract(name, RAW_DIR)
            extracted = RAW_DIR / name
            print(f"Extracted {name} ({extracted.stat().st_size:,} bytes)")

    print("Done. Run `python run_pipeline.py` to build the lakehouse.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
