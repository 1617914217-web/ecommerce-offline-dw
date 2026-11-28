"""ADS report tables — stable datasets for BI consumption.

Reports:
  1. ads_daily_gmv         — daily GMV by region / channel
  2. ads_payment_conversion — payment conversion rate
  3. ads_refund_rate        — refund rate analysis
  4. ads_delivery_sla       — delivery timeliness
  5. ads_customer_atv       — customer average transaction value
"""
from __future__ import annotations
import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from config import DWD_DIR, ADS_DIR
logger = logging.getLogger(__name__)


def _read_dwd(spark: SparkSession, table: str) -> DataFrame | None:
    path = DWD_DIR / table
    if list(path.glob("*.parquet")):
        return spark.read.parquet(str(path))
    return None


def _write_ads(df: DataFrame, table: str) -> None:
    out = ADS_DIR / table
    df.write.mode("overwrite").partitionBy("dt").parquet(str(out))
    logger.info("[ads] %s: %d rows -> %s", table, df.count(), out)


def build_daily_gmv(spark: SparkSession) -> DataFrame | None:
    """ADS daily GMV: valid order item amount by region and channel.

    Metric: GMV = sum(item_amount) for orders with order_status != cancelled.
    Excludes cancelled orders. Does NOT exclude discounts — item_amount is
    already net of line-level discounts (order-level discounts are not
    distributed to items, so item_amount is the closest per-item figure).
    """
    od = _read_dwd(spark, "dwd_order_detail")
    if od is None:
        return None
    valid = od.filter(F.col("order_status") != "\u5df2\u53d6\u6d88")
    agg = (
        valid.groupBy("dt", "store_id", "channel_id")
        .agg(
            F.countDistinct("order_id").alias("order_cnt"),
            F.sum("item_amount").alias("gmv"),
            F.sum("quantity").alias("item_qty"),
        )
        .withColumn("etl_time", F.current_timestamp())
    )
    _write_ads(agg, "ads_daily_gmv")
    return agg


def build_payment_conversion(spark: SparkSession) -> DataFrame | None:
    """ADS payment conversion rate.

    Formula: paying_users / ordering_users (same day window).
    paying_users: distinct users with payment_status == paid.
    ordering_users: distinct users who placed orders.
    """
    od = _read_dwd(spark, "dwd_order_detail")
    if od is None:
        return None
    agg = (
        od.groupBy("dt")
        .agg(
            F.countDistinct("user_id").alias("total_users"),
            F.countDistinct(
                F.when(F.col("payment_status") == "\u5df2\u652f\u4ed8", F.col("user_id"))
            ).alias("paid_users"),
        )
        .withColumn(
            "payment_conversion_rate",
            F.round(F.col("paid_users") / F.col("total_users"), 4),
        )
        .withColumn("etl_time", F.current_timestamp())
    )
    _write_ads(agg, "ads_payment_conversion")
    return agg


def build_refund_rate(spark: SparkSession) -> DataFrame | None:
    """ADS refund rate.

    Formula: refund_amount / payment_amount.
    Counted by refund apply date.
    """
    pay = _read_dwd(spark, "dwd_payment")
    ref = _read_dwd(spark, "dwd_refund")
    if pay is None or ref is None:
        return None
    pay_agg = pay.groupBy("dt").agg(
        F.sum("payment_amount").alias("total_paid"),
    )
    ref_agg = ref.groupBy("dt").agg(
        F.sum("refund_amount").alias("total_refunded"),
        F.countDistinct("refund_id").alias("refund_cnt"),
    )
    joined = pay_agg.join(ref_agg, "dt", "left")
    result = joined.withColumn(
        "refund_rate",
        F.round(F.coalesce(F.col("total_refunded"), F.lit(0)) / F.col("total_paid"), 4),
    ).withColumn("etl_time", F.current_timestamp())
    _write_ads(result, "ads_refund_rate")
    return result


def build_delivery_sla(spark: SparkSession) -> DataFrame | None:
    """ADS delivery timeliness.

    Ships within 24h of order creation = on-time.
    Formula: on_time_orders / total_shipped_orders.
    """
    log_df = _read_dwd(spark, "dwd_logistics")
    if log_df is None:
        return None
    # pivot: for each order_id, get order_created time and shipped time
    created = log_df.filter(F.col("node_code") == "order_created").select(
        F.col("order_id"), F.col("event_time").alias("created_time")
    )
    shipped = log_df.filter(F.col("node_code") == "shipped").select(
        F.col("order_id"), F.col("event_time").alias("shipped_time")
    )
    sla = created.join(shipped, "order_id", "inner")
    sla = sla.withColumn(
        "delivery_hours",
        F.round((F.col("shipped_time").cast("long") - F.col("created_time").cast("long")) / 3600.0, 1),
    )
    result = sla.withColumn(
        "dt", F.date_format(F.col("created_time"), "yyyy-MM-dd")
    ).groupBy("dt").agg(
        F.count("order_id").alias("total_shipped"),
        F.sum(F.when(F.col("delivery_hours") <= 24, 1).otherwise(0)).alias("on_time_shipped"),
    ).withColumn(
        "on_time_rate",
        F.round(F.col("on_time_shipped") / F.col("total_shipped"), 4),
    ).withColumn("etl_time", F.current_timestamp())
    _write_ads(result, "ads_delivery_sla")
    return result


def build_customer_atv(spark: SparkSession) -> DataFrame | None:
    """ADS customer average transaction value (ATV / unit price).

    Formula: payment_amount / paying_users.
    """
    pay = _read_dwd(spark, "dwd_payment")
    if pay is None:
        return None
    result = pay.groupBy("dt").agg(
        F.sum("payment_amount").alias("total_paid"),
        F.countDistinct("user_id").alias("paying_users"),
    ).withColumn(
        "atv",
        F.round(F.col("total_paid") / F.col("paying_users"), 2),
    ).withColumn("etl_time", F.current_timestamp())
    _write_ads(result, "ads_customer_atv")
    return result


def build_all(spark: SparkSession, date_str: str) -> dict[str, int]:
    """Build all ADS reports."""
    results: dict[str, int] = {}
    for fn in [
        build_daily_gmv, build_payment_conversion, build_refund_rate,
        build_delivery_sla, build_customer_atv,
    ]:
        df = fn(spark)
        name = fn.__name__.replace("build_", "ads_")
        results[name] = df.count() if df is not None else 0
    return results
