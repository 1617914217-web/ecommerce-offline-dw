"""DWD refund fact table. Granularity: one row per refund_id."""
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
    path = ODS_DIR / "ods_refund"
    if not list(path.glob("*.parquet")):
        logger.error("[dwd_refund] ODS not found")
        return spark.createDataFrame([], "refund_id string")
    raw = spark.read.parquet(str(path))
    win = Window.partitionBy("refund_id").orderBy(F.col("ingest_time").desc_nulls_last())
    deduped = raw.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")
    result = deduped.select(
        F.monotonically_increasing_id().alias("refund_detail_id"),
        F.col("refund_id"), F.col("order_id"), F.col("user_id"),
        F.col("refund_amount"), F.col("refund_reason"), F.col("refund_type"),
        F.col("apply_time"), F.col("refund_status"), F.col("finish_time"),
        F.date_format(F.col("apply_time"), "yyyyMMdd").cast("int").alias("date_key"),
        F.col("batch_id"), F.col("dt"),
        F.current_timestamp().alias("etl_time"),
    )
    out = DWD_DIR / "dwd_refund"
    result.write.mode("overwrite").partitionBy("dt").parquet(str(out))
    logger.info("[dwd] dwd_refund: written to %s", out)
    return result
