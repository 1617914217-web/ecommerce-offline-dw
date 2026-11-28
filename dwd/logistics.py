"""DWD logistics fact table. Granularity: one row per logistics event."""
from __future__ import annotations
import logging
from datetime import datetime
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window
from config import DWD_DIR, ODS_DIR
logger = logging.getLogger(__name__)


def build(spark: SparkSession, date_str: str | None = None) -> DataFrame:
    if date_str is None:
        date_str = datetime.now().strftime("%Y-%m-%d")
    path = ODS_DIR / "ods_logistics"
    if not list(path.glob("*.parquet")):
        logger.error("[dwd_logistics] ODS not found")
        return spark.createDataFrame([], "logistics_id long")
    raw = spark.read.parquet(str(path))
    win = Window.partitionBy("logistics_id").orderBy(F.col("ingest_time").desc_nulls_last())
    deduped = raw.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")
    result = deduped.select(
        F.col("logistics_id"), F.col("order_id"),
        F.col("node_code"), F.col("node_description"),
        F.col("event_time"),
        F.date_format(F.col("event_time"), "yyyyMMdd").cast("int").alias("date_key"),
        F.col("operator"), F.col("remark"),
        F.col("batch_id"), F.col("dt"),
        F.current_timestamp().alias("etl_time"),
    )
    out = DWD_DIR / "dwd_logistics"
    result.write.mode("overwrite").partitionBy("dt").parquet(str(out))
    logger.info("[dwd] dwd_logistics: written to %s", out)
    return result
