"""Central configuration - no hardcoded paths."""
from __future__ import annotations

from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "outputs"
ODS_DIR = OUTPUT_DIR / "ods"
DWD_DIR = OUTPUT_DIR / "dwd"
DWS_DIR = OUTPUT_DIR / "dws"
ADS_DIR = OUTPUT_DIR / "ads"

for _d in (DATA_DIR, OUTPUT_DIR, ODS_DIR, DWD_DIR, DWS_DIR, ADS_DIR):
    _d.mkdir(parents=True, exist_ok=True)
