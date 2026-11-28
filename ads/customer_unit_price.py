"""ADS 每日客单价报表。

指标口径：
  客单价 = 成功支付金额 / 支付用户数（用户口径）
  - 支付金额：按 payment_time 归属当天，payment_status='success'。
  - 支付用户数：同上条件下的 distinct user_id。
  客单价是不可加事实，不能跨天简单求和。

输出粒度：dt（每日一行）。
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DWD_DIR, ADS_DIR, get_spark_session


def build_customer_unit_price(dt: str, spark: SparkSession | None = None) -> DataFrame:
    """构建每日客单价。

    Args:
        dt: 分区日期。
        spark: 可选的已有 SparkSession。

    Returns:
        DataFrame，列：dt, payment_amount, payment_user_count,
        unit_price, etl_time。
    """
    close_spark = spark is None
    if spark is None:
        spark = get_spark_session()

    try:
        pay_df = spark.read.parquet(str(DWD_DIR / "dwd_payment")).filter(F.col("dt") == dt)

        # 按 payment_time 归属当天，仅成功支付
        daily_pay = (
            pay_df
            .filter(
                (F.col("payment_status") == "success")
                & (F.date_trunc("day", F.col("payment_time")) == F.lit(dt).cast("date"))
            )
            .agg(
                F.sum("payment_amount").alias("payment_amount"),
                F.countDistinct("user_id").alias("payment_user_count"),
            )
            .collect()
        )

        payment_amount = float(daily_pay[0]["payment_amount"] or 0)
        payment_user_count = int(daily_pay[0]["payment_user_count"] or 0)

        unit_price = round(payment_amount / payment_user_count, 2) if payment_user_count > 0 else 0.0

        result = spark.createDataFrame(
            [(dt, payment_amount, payment_user_count, unit_price)],
            schema="dt string, payment_amount double, payment_user_count long, unit_price double",
        ).withColumn("etl_time", F.current_timestamp())

        output_path = str(ADS_DIR / "ads_customer_unit_price")
        result.write.mode("overwrite").partitionBy("dt").parquet(output_path)

        return result
    finally:
        if close_spark:
            spark.stop()
