"""DWS 商品日度汇总 —— 每天每个被下单商品一条记录。

事实粒度：product_id + dt
订单数量和金额是可加事实（明细行级别的 item_amount 不会跨行重复）。
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DWD_DIR, DWS_DIR, get_spark_session


def build_product_daily(dt: str, spark: SparkSession | None = None) -> DataFrame:
    """构建商品日度指标。

    从 dwd_order_detail 和 dwd_refund 聚合。

    Args:
        dt: 分区日期，格式 "yyyy-MM-dd"。
        spark: 可选的已有 SparkSession。

    Returns:
        DataFrame，列：dt, product_id, order_count, order_quantity,
        order_amount, refund_count, refund_amount, etl_time。
    """
    close_spark = spark is None
    if spark is None:
        spark = get_spark_session()

    try:
        order_df = spark.read.parquet(str(DWD_DIR / "dwd_order_detail")).filter(F.col("dt") == dt)
        refund_df = spark.read.parquet(str(DWD_DIR / "dwd_refund")).filter(F.col("dt") == dt)

        # 商品订单 —— 排除取消订单
        prod_order = (
            order_df
            .filter(F.col("order_status") != "cancelled")
            .groupBy("product_id")
            .agg(
                F.countDistinct("order_id").alias("order_count"),
                F.sum("quantity").alias("order_quantity"),
                F.sum("item_amount").alias("order_amount"),
            )
        )

        # 商品退款 —— 仅已完成退款
        prod_refund = (
            refund_df
            .filter(F.col("refund_status") == "completed")
            .groupBy("product_id")
            .agg(
                F.countDistinct("refund_id").alias("refund_count"),
                F.sum("refund_amount").alias("refund_amount"),
            )
        )

        result = (
            prod_order
            .join(prod_refund, "product_id", "full_outer")
            .fillna(0, ["order_count", "order_quantity", "order_amount",
                         "refund_count", "refund_amount"])
            .filter(F.col("product_id").isNotNull())
        )

        # 当日零订单商品不产出
        result = result.filter(F.col("order_count") > 0)

        result = (
            result
            .withColumn("dt", F.lit(dt))
            .withColumn("etl_time", F.current_timestamp())
            .select(
                "dt", "product_id",
                "order_count", "order_quantity", "order_amount",
                "refund_count", "refund_amount",
                "etl_time",
            )
        )

        output_path = str(DWS_DIR / "dws_product_daily")
        result.write.mode("overwrite").partitionBy("dt").parquet(output_path)

        return result
    finally:
        if close_spark:
            spark.stop()
