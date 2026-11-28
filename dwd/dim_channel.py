"""Channel dimension — Type 1 (overwrite), static reference."""
from __future__ import annotations

import logging
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, TimestampType

from config import DWD_DIR

logger = logging.getLogger(__name__)

DIM_CHANNEL_SCHEMA = StructType([
    StructField("channel_id", IntegerType(), False),
    StructField("channel_name", StringType(), True),
    StructField("channel_type", StringType(), True),
    StructField("etl_time", TimestampType(), False),
])

_CHANNELS = [
    (1, "App", "online"),
    (2, "\u5fae\u4fe1\u5c0f\u7a0b\u5e8f", "online"),
    (3, "PC \u7f51\u7ad9", "online"),
    (4, "\u7ebf\u4e0b\u95e8\u5e97", "offline"),
]


def build(spark: SparkSession) -> DataFrame:
    """Build dim_channel from hardcoded lookup."""
    etl_now = datetime.now()
    rows = [(cid, cname, ctype, etl_now) for cid, cname, ctype in _CHANNELS]
    df = spark.createDataFrame(rows, DIM_CHANNEL_SCHEMA)
    out = DWD_DIR / "dim_channel"
    df.write.mode("overwrite").parquet(str(out))
    logger.info("[dwd] dim_channel: %d rows -> %s", len(rows), out)
    return df
