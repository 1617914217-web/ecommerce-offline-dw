"""ADS 每日 GMV 报表。

指标口径：
  GMV = 有效订单（order_status != 'cancelled'）的 item_amount 合计。
  不扣除退款、不扣除优惠券（按商品金额统计）。

输出粒度：dt（每日一行）。
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DWD_DIR, ADS_DIR, get_spark_session


def build_gmv_daily(dt: str, spark: SparkSession | None = None) -> DataFrame:
    """构建每日 GMV。

    Args:
        dt: 分区日期。
        spark: 可选的已有 SparkSession。

    Returns:
        DataFrame，列：dt, gmv, order_count, order_user_count, etl_time。
    """
    close_spark = spark is None
    if spark is None:
        spark = get_spark_session()

    try:
        order_df = spark.read.parquet(str(DWD_DIR / "dwd_order_detail")).filter(F.col("dt") == dt)

        valid_orders = order_df.filter(F.col("order_status") != "cancelled")

        result = (
            valid_orders
            .agg(
                F.sum("item_amount").alias("gmv"),
                F.countDistinct("order_id").alias("order_count"),
                F.countDistinct("user_id").alias("order_user_count"),
            )
            .withColumn("dt", F.lit(dt))
            .withColumn("etl_time", F.current_timestamp())
            .select("dt", "gmv", "order_count", "order_user_count", "etl_time")
        )

        # 无数据时也要产出当天行（以 0 填充），方便 BI 看板连续展示
        if result.count() == 0:
            result = spark.createDataFrame(
                [(dt, 0.0, 0, 0)],
                schema="dt string, gmv double, order_count long, order_user_count long",
            ).withColumn("etl_time", F.current_timestamp())

        output_path = str(ADS_DIR / "ads_gmv_daily")
        result.write.mode("overwrite").partitionBy("dt").parquet(output_path)

        return result
    finally:
        if close_spark:
            spark.stop()
