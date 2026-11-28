"""Region dimension — static lookup, Type 1 (overwrite)."""
from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType

from config import DWD_DIR

logger = logging.getLogger(__name__)

DIM_REGION_SCHEMA = StructType([
    StructField("region_id", IntegerType(), False),
    StructField("region_name", StringType(), True),
    StructField("province", StringType(), True),
    StructField("city", StringType(), True),
    StructField("etl_time", StringType(), True),
])

_REGIONS = [
    (1, "\u5317\u4eac", "\u5317\u4eac", "\u5317\u4eac"),
    (2, "\u4e0a\u6d77", "\u4e0a\u6d77", "\u4e0a\u6d77"),
    (3, "\u5e7f\u5dde", "\u5e7f\u4e1c", "\u5e7f\u5dde"),
    (4, "\u6df1\u5733", "\u5e7f\u4e1c", "\u6df1\u5733"),
    (5, "\u676d\u5dde", "\u6d59\u6c5f", "\u676d\u5dde"),
    (6, "\u6210\u90fd", "\u56db\u5ddd", "\u6210\u90fd"),
    (7, "\u6b66\u6c49", "\u6e56\u5317", "\u6b66\u6c49"),
    (8, "\u5357\u4eac", "\u6c5f\u82cf", "\u5357\u4eac"),
]


def build(spark: SparkSession) -> DataFrame:
    """Write dim_region from hardcoded lookup."""
    from datetime import datetime
    rows = [
        (rid, rname, prov, city, datetime.now().strftime("%Y-%m-%d %H:%M:%S"))
        for rid, rname, prov, city in _REGIONS
    ]
    df = spark.createDataFrame(rows, DIM_REGION_SCHEMA)
    out = DWD_DIR / "dim_region"
    df.write.mode("overwrite").parquet(str(out))
    logger.info("[dwd] dim_region: %d rows -> %s", len(rows), out)
    return df
