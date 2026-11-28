"""DWD payment fact table. Granularity: one row per payment_id."""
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
    path = ODS_DIR / "ods_payment"
    if not list(path.glob("*.parquet")):
        logger.error("[dwd_payment] ODS not found")
        return spark.createDataFrame([], "payment_id string")
    raw = spark.read.parquet(str(path))
    win = Window.partitionBy("payment_id").orderBy(F.col("ingest_time").desc_nulls_last())
    deduped = raw.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1).drop("_rn")
    result = deduped.select(
        F.monotonically_increasing_id().alias("payment_detail_id"),
        F.col("payment_id"), F.col("order_id"), F.col("user_id"),
        F.col("payment_amount"), F.col("payment_method"),
        F.col("payment_time"),
        F.date_format(F.col("payment_time"), "yyyyMMdd").cast("int").alias("date_key"),
        F.col("payment_status"), F.col("batch_id"), F.col("dt"),
        F.current_timestamp().alias("etl_time"),
    )
    out = DWD_DIR / "dwd_payment"
    result.write.mode("overwrite").partitionBy("dt").parquet(str(out))
    logger.info("[dwd] dwd_payment: written to %s", out)
    return result
