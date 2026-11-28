"""DWS 店铺日度汇总 —— 每天每个有订单的店铺一条记录。

事实粒度：store_id + dt
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DWD_DIR, DWS_DIR, get_spark_session


def build_store_daily(dt: str, spark: SparkSession | None = None) -> DataFrame:
    """构建店铺日度指标。

    仅从 dwd_order_detail 聚合。

    Args:
        dt: 分区日期，格式 "yyyy-MM-dd"。
        spark: 可选的已有 SparkSession。

    Returns:
        DataFrame，列：dt, store_id, order_count, order_amount,
        user_count, etl_time。
    """
    close_spark = spark is None
    if spark is None:
        spark = get_spark_session()

    try:
        order_df = spark.read.parquet(str(DWD_DIR / "dwd_order_detail")).filter(F.col("dt") == dt)

        store_agg = (
            order_df
            .filter(F.col("order_status") != "cancelled")
            .groupBy("store_id")
            .agg(
                F.countDistinct("order_id").alias("order_count"),
                F.sum("item_amount").alias("order_amount"),
                F.countDistinct("user_id").alias("user_count"),
            )
            .filter(F.col("store_id").isNotNull())
        )

        result = (
            store_agg
            .withColumn("dt", F.lit(dt))
            .withColumn("etl_time", F.current_timestamp())
            .select(
                "dt", "store_id",
                "order_count", "order_amount", "user_count",
                "etl_time",
            )
        )

        output_path = str(DWS_DIR / "dws_store_daily")
        result.write.mode("overwrite").partitionBy("dt").parquet(output_path)

        return result
    finally:
        if close_spark:
            spark.stop()
