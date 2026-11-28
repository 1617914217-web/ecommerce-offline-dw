"""Central configuration — no hardcoded paths anywhere else in the project."""
from __future__ import annotations

import os
import sys
from pathlib import Path

# project root
BASE_DIR = Path(__file__).resolve().parent.parent

# Java home candidates
_CANDIDATES = [
    Path(os.environ.get("JAVA_HOME", "")),
    Path("C:/Program Files/JetBrains/IntelliJ IDEA 2025.3.3/jbr"),
    Path("C:/Program Files/JetBrains/PyCharm 2025.2.4/jbr"),
    Path("C:/Program Files/Microsoft/jdk-17.0.21.1-hotspot"),
]
JAVA_HOME_PATH: Path | None = None
for _c in _CANDIDATES:
    if (_c / "bin" / "java.exe").exists():
        JAVA_HOME_PATH = _c
        break

if JAVA_HOME_PATH is not None:
    os.environ["JAVA_HOME"] = str(JAVA_HOME_PATH)
    os.environ["PATH"] = str(JAVA_HOME_PATH / "bin") + os.pathsep + os.environ.get("PATH", "")

# data directories
DATA_DIR   = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "outputs"
ODS_DIR    = OUTPUT_DIR / "ods"
DWD_DIR    = OUTPUT_DIR / "dwd"
DWS_DIR    = OUTPUT_DIR / "dws"
ADS_DIR    = OUTPUT_DIR / "ads"

for _d in (DATA_DIR, OUTPUT_DIR, ODS_DIR, DWD_DIR, DWS_DIR, ADS_DIR):
    _d.mkdir(parents=True, exist_ok=True)


def get_spark_session(app_name: str = "ecommerce_offline_dw", local: bool = True):
    """Return a pre-configured SparkSession. Uses local[*] by default."""
    from pyspark.sql import SparkSession

    master = os.environ.get("SPARK_MASTER", "local[*]" if local else "yarn")

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.warehouse.dir", str(OUTPUT_DIR / "spark-warehouse"))
    )
    return builder.getOrCreate()
