"""ADS 每日发货及时率报表。

指标口径：
  发货及时率 = 及时发货订单数 / 应发货订单数
  - 应发货订单：dwd_order_detail 中 order_status 非 'cancelled' 的订单。
  - 及时发货：dwd_logistics 中 logistics_node='shipped' 且
    logistics_time 在对应订单 order_time 的 2 天（48 小时）之内。

输出粒度：dt（每日一行，按应发货订单的 order_time 归属当天）。
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from config import DWD_DIR, ADS_DIR, get_spark_session


def build_shipment_timeliness(dt: str, spark: SparkSession | None = None) -> DataFrame:
    """构建每日发货及时率。

    Args:
        dt: 分区日期。
        spark: 可选的已有 SparkSession。

    Returns:
        DataFrame，列：dt, should_ship_count, shipped_on_time_count,
        timeliness_rate, etl_time。
    """
    close_spark = spark is None
    if spark is None:
        spark = get_spark_session()

    try:
        # 应发货订单（当日下单且非取消）
        order_df = spark.read.parquet(str(DWD_DIR / "dwd_order_detail")).filter(F.col("dt") == dt)
        should_ship = (
            order_df
            .filter(
                (F.col("order_status") != "cancelled")
                & (F.date_trunc("day", F.col("order_time")) == F.lit(dt).cast("date"))
            )
            .select("order_id", "order_time")
            .distinct()
        )
        should_ship_count = should_ship.count()

        if should_ship_count == 0:
            result = spark.createDataFrame(
                [(dt, 0, 0, 0.0)],
                schema="dt string, should_ship_count long, shipped_on_time_count long, timeliness_rate double",
            ).withColumn("etl_time", F.current_timestamp())
        else:
            # 已发货物流节点
            logistics_df = spark.read.parquet(str(DWD_DIR / "dwd_logistics")).filter(
                F.col("logistics_node") == "shipped"
            )

            # 关联订单，判断是否在 2 天内发货
            shipped_orders = (
                should_ship
                .join(logistics_df, "order_id", "inner")
                .filter(
                    F.unix_timestamp("logistics_time") - F.unix_timestamp("order_time") <= 2 * 24 * 3600
                )
                .select("order_id")
                .distinct()
            )
            shipped_on_time_count = shipped_orders.count()
            timeliness_rate = round(shipped_on_time_count / should_ship_count, 4)

            result = spark.createDataFrame(
                [(dt, should_ship_count, shipped_on_time_count, timeliness_rate)],
                schema="dt string, should_ship_count long, shipped_on_time_count long, timeliness_rate double",
            ).withColumn("etl_time", F.current_timestamp())

        output_path = str(ADS_DIR / "ads_shipment_timeliness")
        result.write.mode("overwrite").partitionBy("dt").parquet(output_path)

        return result
    finally:
        if close_spark:
            spark.stop()
