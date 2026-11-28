"""DWS aggregate tables built from DWD fact and dimension tables."""
from __future__ import annotations
import logging
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from config import DWD_DIR, DWS_DIR
logger = logging.getLogger(__name__)


def _read_dwd(spark: SparkSession, table: str) -> DataFrame | None:
    path = DWD_DIR / table
    if list(path.glob("*.parquet")):
        return spark.read.parquet(str(path))
    return None


def _write_dws(df: DataFrame, table: str) -> None:
    out = DWS_DIR / table
    df.write.mode("overwrite").partitionBy("dt").parquet(str(out))
    logger.info("[dws] %s: %d rows -> %s", table, df.count(), out)


def build_user_daily(spark: SparkSession) -> DataFrame | None:
    """DWS user daily: orders, GMV, payment per user per day."""
    od = _read_dwd(spark, "dwd_order_detail")
    if od is None:
        return None
    agg = (
        od.groupBy("user_id", "dt")
        .agg(
            F.countDistinct("order_id").alias("order_cnt"),
            F.sum("item_amount").alias("gmv"),
            F.sum(F.when(F.col("payment_status") == "\u5df2\u652f\u4ed8", F.col("item_amount")).otherwise(0)).alias("paid_amount"),
            F.countDistinct("product_id").alias("product_cnt"),
            F.sum("quantity").alias("item_qty"),
        )
        .withColumn("etl_time", F.current_timestamp())
    )
    _write_dws(agg, "dws_user_daily")
    return agg


def build_product_daily(spark: SparkSession) -> DataFrame | None:
    """DWS product daily: sales per product per day."""
    od = _read_dwd(spark, "dwd_order_detail")
    if od is None:
        return None
    agg = (
        od.groupBy("product_id", "dt")
        .agg(
            F.countDistinct("order_id").alias("order_cnt"),
            F.sum("item_amount").alias("gmv"),
            F.sum("quantity").alias("sold_qty"),
            F.countDistinct("user_id").alias("buyer_cnt"),
        )
        .withColumn("etl_time", F.current_timestamp())
    )
    _write_dws(agg, "dws_product_daily")
    return agg


def build_store_daily(spark: SparkSession) -> DataFrame | None:
    """DWS store daily: sales per store per day."""
    od = _read_dwd(spark, "dwd_order_detail")
    if od is None:
        return None
    agg = (
        od.groupBy("store_id", "dt")
        .agg(
            F.countDistinct("order_id").alias("order_cnt"),
            F.sum("item_amount").alias("gmv"),
            F.countDistinct("user_id").alias("buyer_cnt"),
            F.sum("quantity").alias("item_qty"),
        )
        .withColumn("etl_time", F.current_timestamp())
    )
    _write_dws(agg, "dws_store_daily")
    return agg


def build_region_daily(spark: SparkSession) -> DataFrame | None:
    """DWS region daily: sales per region per day."""
    od = _read_dwd(spark, "dwd_order_detail")
    if od is None:
        return None
    orders = spark.read.parquet(str(DWD_DIR / "dwd_order_detail"))
    # region_id is in the order, so we need it from the order_detail
    # For simplicity, we can join with dim_region through the order
    # but since region_id is not in order_detail, we approximate via store
    dim_store = _read_dwd(spark, "dim_store")
    if dim_store is None:
        return None
    store_current = dim_store.filter(F.col("is_current") == True).select("store_id", "region_id")
    joined = od.join(store_current, "store_id", "left")
    agg = (
        joined.groupBy("region_id", "dt")
        .agg(
            F.countDistinct("order_id").alias("order_cnt"),
            F.sum("item_amount").alias("gmv"),
            F.countDistinct("user_id").alias("buyer_cnt"),
        )
        .withColumn("etl_time", F.current_timestamp())
    )
    _write_dws(agg, "dws_region_daily")
    return agg


def build_all(spark: SparkSession, date_str: str) -> dict[str, int]:
    """Build all DWS aggregates."""
    results: dict[str, int] = {}
    for fn in [build_user_daily, build_product_daily, build_store_daily, build_region_daily]:
        df = fn(spark)
        name = fn.__name__.replace("build_", "dws_")
        results[name] = df.count() if df is not None else 0
    return results
