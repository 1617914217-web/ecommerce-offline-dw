"""DWD order detail fact table.

Granularity: one row per order_id + product_id (i.e. per order_item_id).

Joins ods_order_item with ods_order to bring in order-level context.
Deduplicates on order_item_id.  Validates FKs against dim tables.
"""
from __future__ import annotations

import logging
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

from config import DWD_DIR, ODS_DIR

logger = logging.getLogger(__name__)


def build(spark: SparkSession, date_str: str | None = None) -> DataFrame:
    """Build dwd_order_detail from ODS order and order_item tables."""
    if date_str is None:
        date_str = datetime.now().strftime("%Y-%m-%d")

    # read ODS tables
    ods_order_path = ODS_DIR / "ods_order"
    ods_item_path = ODS_DIR / "ods_order_item"
    if not list(ods_order_path.glob("*.parquet")) or not list(ods_item_path.glob("*.parquet")):
        logger.error("[dwd_order_detail] ODS tables not found. Run ODSLoader first.")
        return spark.createDataFrame([], "order_detail_id long, order_id string")

    orders = spark.read.parquet(str(ods_order_path))
    items = spark.read.parquet(str(ods_item_path))

    # dedup items by order_item_id (keep latest)
    win_item = Window.partitionBy("order_item_id").orderBy(
        F.col("ingest_time").desc_nulls_last()
    )
    items_dedup = (
        items
        .withColumn("_rn", F.row_number().over(win_item))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # dedup orders by order_id
    win_order = Window.partitionBy("order_id").orderBy(
        F.col("ingest_time").desc_nulls_last()
    )
    orders_dedup = (
        orders
        .withColumn("_rn", F.row_number().over(win_order))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # join items with orders
    joined = (
        items_dedup.alias("i")
        .join(
            orders_dedup.alias("o"),
            F.col("i.order_id") == F.col("o.order_id"),
            "left",
        )
        .select(
            F.col("i.order_item_id"),
            F.col("i.order_id"),
            F.col("i.product_id"),
            F.col("i.quantity"),
            F.col("i.unit_price"),
            F.col("i.original_price"),
            F.col("i.discount_amount").alias("item_discount"),
            F.col("i.item_amount"),
            F.col("o.user_id"),
            F.col("o.store_id"),
            F.col("o.channel_id"),
            F.col("o.order_time"),
            F.col("o.order_amount"),
            F.col("o.discount_amount").alias("order_discount"),
            F.col("o.order_status"),
            F.col("o.payment_status"),
            F.col("i.batch_id"),
            F.col("i.dt"),
            F.col("o.dt").alias("order_dt"),
        )
    )

    # compute date_key from order_time
    joined = joined.withColumn(
        "date_key",
        F.date_format(F.col("order_time"), "yyyyMMdd").cast("int"),
    )

    # FK validation — check if dimension keys exist
    dim_paths = {
        "user": DWD_DIR / "dim_user",
        "product": DWD_DIR / "dim_product",
        "store": DWD_DIR / "dim_store",
        "channel": DWD_DIR / "dim_channel",
    }
    for dim_name, dim_path in dim_paths.items():
        if not list(dim_path.glob("*.parquet")):
            logger.warning("[dwd_order_detail] dim_%s not found — skipping FK check", dim_name)
            continue
        dim_df = spark.read.parquet(str(dim_path))
        dim_key = f"{dim_name}_id"
        if dim_key in dim_df.columns:
            dim_keys = {
                int(r[dim_key]) for r in dim_df.select(dim_key).distinct().collect()
            }
            # log count of FK violations
            fk_violations = joined.filter(
                F.col(dim_key).isNotNull() & ~F.col(dim_key).isin(dim_keys)
            ).count()
            if fk_violations > 0:
                logger.warning(
                    "[dwd_order_detail] %d FK violations on %s", fk_violations, dim_key
                )

    # select final columns
    result = joined.select(
        F.monotonically_increasing_id().alias("order_detail_id"),
        F.col("order_id"),
        F.col("order_item_id"),
        F.col("user_id"),
        F.col("product_id"),
        F.col("store_id"),
        F.col("channel_id"),
        F.col("date_key"),
        F.col("order_time"),
        F.col("quantity"),
        F.col("unit_price"),
        F.col("original_price"),
        F.col("item_discount").alias("discount_amount"),
        F.col("item_amount"),
        F.col("order_amount"),
        F.col("order_status"),
        F.col("payment_status"),
        F.col("batch_id"),
        F.col("dt"),
        F.current_timestamp().alias("etl_time"),
    )

    # write partitioned by dt
    out = DWD_DIR / "dwd_order_detail"
    result.write.mode("overwrite").partitionBy("dt").parquet(str(out))
    logger.info("[dwd] dwd_order_detail: %d rows -> %s", result.count(), out)
    return result
