"""DWS 用户日度汇总 —— 每天每个有下单行为的用户一条记录。

事实粒度：user_id + dt
订单金额、支付金额、退款金额均为可加事实（在各自事实表粒度上求和）。
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DWD_DIR, DWS_DIR, get_spark_session


def build_user_daily(dt: str, spark: SparkSession | None = None) -> DataFrame:
    """构建用户日度指标。

    从 dwd_order_detail（有效订单）、dwd_payment（成功支付）、
    dwd_refund（已完成退款）三张事实表聚合。

    Args:
        dt: 分区日期，格式 "yyyy-MM-dd"。
        spark: 可选的已有 SparkSession；若未传入则自动创建并在方法结束后关闭。

    Returns:
        DataFrame，列：dt, user_id, order_count, order_amount,
        payment_count, payment_amount, refund_count, refund_amount,
        first_order_time, last_order_time, etl_time。
    """
    close_spark = spark is None
    if spark is None:
        spark = get_spark_session()

    try:
        order_df = spark.read.parquet(str(DWD_DIR / "dwd_order_detail")).filter(F.col("dt") == dt)
        pay_df   = spark.read.parquet(str(DWD_DIR / "dwd_payment")).filter(F.col("dt") == dt)
        refund_df = spark.read.parquet(str(DWD_DIR / "dwd_refund")).filter(F.col("dt") == dt)

        # 用户订单 —— 排除已取消订单
        user_order = (
            order_df
            .filter(F.col("order_status") != "cancelled")
            .groupBy("user_id")
            .agg(
                F.countDistinct("order_id").alias("order_count"),
                F.sum("item_amount").alias("order_amount"),
                F.min("order_time").alias("first_order_time"),
                F.max("order_time").alias("last_order_time"),
            )
        )

        # 用户支付 —— 仅成功支付
        user_pay = (
            pay_df
            .filter(F.col("payment_status") == "success")
            .groupBy("user_id")
            .agg(
                F.countDistinct("payment_id").alias("payment_count"),
                F.sum("payment_amount").alias("payment_amount"),
            )
        )

        # 用户退款 —— 仅已完成退款
        user_refund = (
            refund_df
            .filter(F.col("refund_status") == "completed")
            .groupBy("user_id")
            .agg(
                F.countDistinct("refund_id").alias("refund_count"),
                F.sum("refund_amount").alias("refund_amount"),
            )
        )

        # 全外连接：允许仅有退款而无支付、仅有订单而无支付等边界情况
        result = (
            user_order
            .join(user_pay, "user_id", "full_outer")
            .join(user_refund, "user_id", "full_outer")
            .fillna(
                0,
                ["order_count", "order_amount", "payment_count",
                 "payment_amount", "refund_count", "refund_amount"],
            )
            .filter(F.col("user_id").isNotNull())
        )

        # 当日零订单的用户不产出记录（日度汇总，非快照）
        result = result.filter(F.col("order_count") > 0)

        result = (
            result
            .withColumn("dt", F.lit(dt))
            .withColumn("etl_time", F.current_timestamp())
            .select(
                "dt", "user_id",
                "order_count", "order_amount",
                "payment_count", "payment_amount",
                "refund_count", "refund_amount",
                "first_order_time", "last_order_time",
                "etl_time",
            )
        )

        output_path = str(DWS_DIR / "dws_user_daily")
        result.write.mode("overwrite").partitionBy("dt").parquet(output_path)

        return result
    finally:
        if close_spark:
            spark.stop()
