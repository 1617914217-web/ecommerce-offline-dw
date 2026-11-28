"""Product dimension — SCD Type 2 on product_name, category_id, brand, unit_price, status.

Business key: product_id.
"""
from __future__ import annotations

import logging
from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DoubleType,
    DateType, BooleanType, TimestampType, LongType,
)

from config import DWD_DIR, ODS_DIR

logger = logging.getLogger(__name__)

_END_OF_TIME = "9999-12-31"

DIM_PRODUCT_SCHEMA = StructType([
    StructField("product_key", LongType(), False),
    StructField("product_id", IntegerType(), False),
    StructField("product_name", StringType(), True),
    StructField("category_id", IntegerType(), True),
    StructField("brand", StringType(), True),
    StructField("unit_price", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("eff_start_date", DateType(), False),
    StructField("eff_end_date", DateType(), False),
    StructField("is_current", BooleanType(), False),
    StructField("etl_time", TimestampType(), False),
])

# hardcoded product master since ODS may not have a dedicated table
_PRODUCT_MASTER = [
    (101, "iPhone 15 Pro", 11, "Apple", 8999.0, "active"),
    (102, "MacBook Air M3", 12, "Apple", 10999.0, "active"),
    (103, "\u534e\u4e3a P60 Pro", 11, "\u534e\u4e3a", 6988.0, "active"),
    (104, "ThinkPad X1 Carbon", 12, "Lenovo", 9999.0, "active"),
    (201, "\u8fd0\u52a8\u9774", 21, "Nike", 599.0, "active"),
    (202, "\u8fde\u8863\u88d9", 22, "ZARA", 399.0, "active"),
    (203, "\u725b\u4ed4\u5916\u5957", 21, "Levi's", 799.0, "active"),
    (301, "\u5927\u8863\u67dc", 31, "\u5168\u53cb", 3299.0, "active"),
    (302, "\u56db\u4ef6\u5957", 32, "\u6c34\u661f", 499.0, "active"),
    (303, "\u6c99\u53d1", 31, "\u6797\u6c0f\u6728\u4e1a", 2599.0, "active"),
    (401, "\u7cbe\u534e\u6db2", 4, "Lanc\u00f4me", 1080.0, "active"),
    (402, "\u53e3\u7ea2", 4, "YSL", 350.0, "active"),
    (501, "\u6709\u673a\u5927\u7c73", 5, "\u6b63\u5927", 68.0, "active"),
    (502, "\u725b\u5976", 5, "\u8499\u725b", 55.0, "active"),
    (601, "\u300a\u6570\u636e\u4ed3\u5e93\u6838\u5fc3\u6280\u672f\u300b", 6, "\u673a\u68b0\u5de5\u4e1a\u51fa\u7248\u793e", 99.0, "active"),
    (602, "\u94a2\u7b14", 6, "LAMY", 280.0, "active"),
]


def _read_existing(spark: SparkSession) -> DataFrame | None:
    path = DWD_DIR / "dim_product"
    try:
        if list(path.glob("*.parquet")):
            return spark.read.parquet(str(path))
    except Exception:
        pass
    return None


def build(spark: SparkSession) -> DataFrame:
    """Build/refresh dim_product using SCD Type 2 logic."""
    today = date.today()
    yesterday = today.replace(day=today.day - 1) if today.day > 1 else today
    etl_now = datetime.now()

    incoming_rows = [
        (pid, pname, cid, brand, price, status)
        for pid, pname, cid, brand, price, status in _PRODUCT_MASTER
    ]
    incoming = spark.createDataFrame(incoming_rows, [
        "product_id", "product_name", "category_id", "brand", "unit_price", "status",
    ])

    existing = _read_existing(spark)
    if existing is None:
        rows: list[dict] = []
        for idx, (pid, pname, cid, brand, price, status) in enumerate(_PRODUCT_MASTER, start=1):
            rows.append({
                "product_key": idx,
                "product_id": pid,
                "product_name": pname,
                "category_id": cid,
                "brand": brand,
                "unit_price": price,
                "status": status,
                "eff_start_date": today,
                "eff_end_date": date.fromisoformat(_END_OF_TIME),
                "is_current": True,
                "etl_time": etl_now,
            })
        result = spark.createDataFrame(rows, DIM_PRODUCT_SCHEMA)
        out = DWD_DIR / "dim_product"
        result.write.mode("overwrite").parquet(str(out))
        logger.info("[dim_product] first load: %d rows -> %s", len(rows), out)
        return result

    # SCD2 merge
    existing_current = existing.filter(F.col("is_current") == True)
    joined = (
        existing_current.alias("old")
        .join(incoming.alias("new"), F.col("old.product_id") == F.col("new.product_id"), "full_outer")
        .select(
            F.coalesce(F.col("old.product_id"), F.col("new.product_id")).alias("product_id"),
            F.col("old.product_key"),
            F.col("old.product_name").alias("old_name"),
            F.col("new.product_name").alias("new_name"),
            F.col("old.category_id").alias("old_cat"),
            F.col("new.category_id").alias("new_cat"),
            F.col("old.brand").alias("old_brand"),
            F.col("new.brand").alias("new_brand"),
            F.col("old.unit_price").alias("old_price"),
            F.col("new.unit_price").alias("new_price"),
            F.col("old.status").alias("old_status"),
            F.col("new.status").alias("new_status"),
        )
    )

    classified = joined.withColumn(
        "row_type",
        F.when(F.col("product_key").isNull(), F.lit("new_insert"))
         .when(
             F.col("new_name").eqNullSafe(F.col("old_name"))
             & F.col("new_cat").eqNullSafe(F.col("old_cat"))
             & F.col("new_brand").eqNullSafe(F.col("old_brand"))
             & F.col("new_price").eqNullSafe(F.col("old_price"))
             & F.col("new_status").eqNullSafe(F.col("old_status")),
             F.lit("unchanged"),
         )
         .otherwise(F.lit("changed")),
    )

    unchanged = existing.join(
        classified.filter(F.col("row_type") == "unchanged").select("product_id"),
        on="product_id", how="inner",
    ).select("product_key", "product_id", "product_name", "category_id", "brand",
              "unit_price", "status", "eff_start_date", "eff_end_date", "is_current", "etl_time")

    closed_old = (
        existing.join(
            classified.filter(F.col("row_type") == "changed").select("product_id"),
            on="product_id", how="inner",
        )
        .filter(F.col("is_current") == True)
        .select(
            "product_key", "product_id", "product_name", "category_id", "brand",
            "unit_price", "status", "eff_start_date",
            F.lit(yesterday).cast(DateType()).alias("eff_end_date"),
            F.lit(False).alias("is_current"),
            F.current_timestamp().alias("etl_time"),
        )
    )

    max_existing_key = existing.agg(F.max("product_key")).collect()[0][0] or 0
    new_rows = classified.filter(F.col("row_type").isin("changed", "new_insert"))
    new_rows_pd = new_rows.toPandas()
    insert_rows: list[dict] = []
    next_key = int(max_existing_key) + 1
    for _, row in new_rows_pd.iterrows():
        insert_rows.append({
            "product_key": next_key,
            "product_id": int(row["product_id"]),
            "product_name": row.get("new_name") or row.get("old_name"),
            "category_id": int(row["new_cat"]) if row.get("new_cat") is not None
                           else (int(row["old_cat"]) if row.get("old_cat") is not None else None),
            "brand": row.get("new_brand") or row.get("old_brand"),
            "unit_price": float(row["new_price"]) if row.get("new_price") is not None
                          else (float(row["old_price"]) if row.get("old_price") is not None else None),
            "status": row.get("new_status") or row.get("old_status"),
            "eff_start_date": today,
            "eff_end_date": date.fromisoformat(_END_OF_TIME),
            "is_current": True,
            "etl_time": etl_now,
        })
        next_key += 1

    new_inserts = spark.createDataFrame(insert_rows, DIM_PRODUCT_SCHEMA)
    result = unchanged.unionByName(closed_old).unionByName(new_inserts)
    out = DWD_DIR / "dim_product"
    result.write.mode("overwrite").parquet(str(out))
    logger.info("[dim_product] SCD2 merge -> %s", out)
    return result
