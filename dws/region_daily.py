"""DWS 地区日度汇总 —— 每天每个有订单的地区一条记录。

事实粒度：region_id + dt
通过 dwd_order_detail 与 dim_user 关联获取用户所在地区。
关联时按订单时间匹配维度有效版本，避免历史订单被错误映射到用户当前地区。
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DWD_DIR, DWS_DIR, get_spark_session


def build_region_daily(dt: str, spark: SparkSession | None = None) -> DataFrame:
    """构建地区日度指标。

    Args:
        dt: 分区日期，格式 "yyyy-MM-dd"。
        spark: 可选的已有 SparkSession。

    Returns:
        DataFrame，列：dt, region_id, order_count, order_amount,
        user_count, etl_time。
    """
    close_spark = spark is None
    if spark is None:
        spark = get_spark_session()

    try:
        order_df = spark.read.parquet(str(DWD_DIR / "dwd_order_detail")).filter(F.col("dt") == dt)
        user_dim  = spark.read.parquet(str(DWD_DIR / "dim_user"))

        # 按订单时间匹配维度有效版本（SCD Type 2）
        # dim_user 含 effective_start_date, effective_end_date, current_flag
        order_with_region = (
            order_df
            .filter(F.col("order_status") != "cancelled")
            .join(
                user_dim,
                on=[
                    order_df["user_id"] == user_dim["user_id"],
                    order_df["order_time"] >= user_dim["effective_start_date"],
                    order_df["order_time"] < user_dim["effective_end_date"],
                ],
                how="inner",
            )
            .select(order_df["user_id"], order_df["order_id"], order_df["item_amount"],
                     user_dim["region_id"])
        )

        region_agg = (
            order_with_region
            .groupBy("region_id")
            .agg(
                F.countDistinct("order_id").alias("order_count"),
                F.sum("item_amount").alias("order_amount"),
                F.countDistinct("user_id").alias("user_count"),
            )
            .filter(F.col("region_id").isNotNull())
        )

        result = (
            region_agg
            .withColumn("dt", F.lit(dt))
            .withColumn("etl_time", F.current_timestamp())
            .select(
                "dt", "region_id",
                "order_count", "order_amount", "user_count",
                "etl_time",
            )
        )

        output_path = str(DWS_DIR / "dws_region_daily")
        result.write.mode("overwrite").partitionBy("dt").parquet(output_path)

        return result
    finally:
        if close_spark:
            spark.stop()
