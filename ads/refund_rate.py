"""ADS 每日退款率报表。

指标口径：
  退款率 = 退款完成金额 / 成功支付金额
  - 退款金额：按 complete_time 归属当天，refund_status='completed'。
  - 支付金额：按 payment_time 归属当天，payment_status='success'。
  两者按各自事件时间独立统计，不做跨日对齐。

输出粒度：dt（每日一行）。
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DWD_DIR, ADS_DIR, get_spark_session


def build_refund_rate(dt: str, spark: SparkSession | None = None) -> DataFrame:
    """构建每日退款率。

    Args:
        dt: 分区日期。
        spark: 可选的已有 SparkSession。

    Returns:
        DataFrame，列：dt, payment_amount, refund_amount,
        refund_rate, etl_time。
    """
    close_spark = spark is None
    if spark is None:
        spark = get_spark_session()

    try:
        # 支付金额：按 payment_time 归属 dt，仅成功支付
        pay_df = spark.read.parquet(str(DWD_DIR / "dwd_payment")).filter(F.col("dt") == dt)
        payment_amt_row = (
            pay_df
            .filter(
                (F.col("payment_status") == "success")
                & (F.date_trunc("day", F.col("payment_time")) == F.lit(dt).cast("date"))
            )
            .agg(F.sum("payment_amount").alias("payment_amount"))
            .collect()
        )
        payment_amount = float(payment_amt_row[0]["payment_amount"] or 0)

        # 退款金额：按 complete_time 归属 dt，仅已完成退款
        refund_df = spark.read.parquet(str(DWD_DIR / "dwd_refund")).filter(F.col("dt") == dt)
        refund_amt_row = (
            refund_df
            .filter(
                (F.col("refund_status") == "completed")
                & (F.date_trunc("day", F.col("complete_time")) == F.lit(dt).cast("date"))
            )
            .agg(F.sum("refund_amount").alias("refund_amount"))
            .collect()
        )
        refund_amount = float(refund_amt_row[0]["refund_amount"] or 0)

        refund_rate = round(refund_amount / payment_amount, 4) if payment_amount > 0 else 0.0

        result = spark.createDataFrame(
            [(dt, payment_amount, refund_amount, refund_rate)],
            schema="dt string, payment_amount double, refund_amount double, refund_rate double",
        ).withColumn("etl_time", F.current_timestamp())

        output_path = str(ADS_DIR / "ads_refund_rate")
        result.write.mode("overwrite").partitionBy("dt").parquet(output_path)

        return result
    finally:
        if close_spark:
            spark.stop()
