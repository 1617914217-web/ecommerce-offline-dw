"""ADS 每日支付转化率报表。

指标口径：
  支付转化率 = 支付用户数 / 下单用户数
  - 下单用户：按 order_time 归属当天，从 dwd_order_detail 取 distinct user_id。
  - 支付用户：按 payment_time 归属当天，从 dwd_payment 取 payment_status='success' 的 distinct user_id。
  两个用户集合的时间窗口均以各自事件时间为准，不做互斥过滤。

输出粒度：dt（每日一行）。
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DWD_DIR, ADS_DIR, get_spark_session


def build_payment_conversion(dt: str, spark: SparkSession | None = None) -> DataFrame:
    """构建每日支付转化率。

    Args:
        dt: 分区日期。
        spark: 可选的已有 SparkSession。

    Returns:
        DataFrame，列：dt, order_user_count, payment_user_count,
        conversion_rate, etl_time。
    """
    close_spark = spark is None
    if spark is None:
        spark = get_spark_session()

    try:
        # 下单用户：按 order_time 归属 dt
        order_df = spark.read.parquet(str(DWD_DIR / "dwd_order_detail")).filter(F.col("dt") == dt)
        order_users = (
            order_df
            .filter(F.date_trunc("day", F.col("order_time")) == F.lit(dt).cast("date"))
            .select("user_id")
            .distinct()
        )
        order_user_count = order_users.count()

        # 支付用户：按 payment_time 归属 dt，仅成功支付
        pay_df = spark.read.parquet(str(DWD_DIR / "dwd_payment")).filter(F.col("dt") == dt)
        pay_users = (
            pay_df
            .filter(
                (F.col("payment_status") == "success")
                & (F.date_trunc("day", F.col("payment_time")) == F.lit(dt).cast("date"))
            )
            .select("user_id")
            .distinct()
        )
        payment_user_count = pay_users.count()

        # 计算转化率，避免除零
        conversion_rate = round(payment_user_count / order_user_count, 4) if order_user_count > 0 else 0.0

        result = spark.createDataFrame(
            [(dt, order_user_count, payment_user_count, conversion_rate)],
            schema="dt string, order_user_count long, payment_user_count long, conversion_rate double",
        ).withColumn("etl_time", F.current_timestamp())

        output_path = str(ADS_DIR / "ads_payment_conversion")
        result.write.mode("overwrite").partitionBy("dt").parquet(output_path)

        return result
    finally:
        if close_spark:
            spark.stop()
