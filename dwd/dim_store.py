"""Store dimension — SCD Type 2 on store_name, region_id, store_type, status.

Business key: store_id.
"""
from __future__ import annotations

import logging
from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType,
    DateType, BooleanType, TimestampType, LongType,
)

from config import DWD_DIR

logger = logging.getLogger(__name__)

_END_OF_TIME = "9999-12-31"

DIM_STORE_SCHEMA = StructType([
    StructField("store_key", LongType(), False),
    StructField("store_id", IntegerType(), False),
    StructField("store_name", StringType(), True),
    StructField("region_id", IntegerType(), True),
    StructField("store_type", StringType(), True),
    StructField("status", StringType(), True),
    StructField("eff_start_date", DateType(), False),
    StructField("eff_end_date", DateType(), False),
    StructField("is_current", BooleanType(), False),
    StructField("etl_time", TimestampType(), False),
])

_STORE_MASTER = [
    (1, "\u4eac\u4e1c\u81ea\u8425\u5e97 01", 1, "\u81ea\u8425", "active"),
    (2, "\u54c1\u724c\u65d7\u8230\u5e97 A", 1, "\u65d7\u8230\u5e97", "active"),
    (3, "\u4eac\u4e1c\u81ea\u8425\u5e97 02", 2, "\u81ea\u8425", "active"),
    (4, "\u8054\u8425\u5e97 B", 2, "\u8054\u8425", "active"),
    (5, "\u54c1\u724c\u65d7\u8230\u5e97 C", 3, "\u65d7\u8230\u5e97", "active"),
    (6, "\u4eac\u4e1c\u81ea\u8425\u5e97 03", 4, "\u81ea\u8425", "active"),
    (7, "\u8054\u8425\u5e97 D", 5, "\u8054\u8425", "active"),
    (8, "\u65d7\u8230\u5e97 E", 6, "\u65d7\u8230\u5e97", "active"),
]


def _read_existing(spark: SparkSession) -> DataFrame | None:
    path = DWD_DIR / "dim_store"
    try:
        if list(path.glob("*.parquet")):
            return spark.read.parquet(str(path))
    except Exception:
        pass
    return None


def build(spark: SparkSession) -> DataFrame:
    """Build/refresh dim_store with SCD Type 2."""
    today = date.today()
    yesterday = today.replace(day=today.day - 1) if today.day > 1 else today
    etl_now = datetime.now()

    incoming_rows = [
        (sid, sname, rid, stype, status)
        for sid, sname, rid, stype, status in _STORE_MASTER
    ]
    incoming = spark.createDataFrame(incoming_rows, [
        "store_id", "store_name", "region_id", "store_type", "status",
    ])

    existing = _read_existing(spark)
    if existing is None:
        rows: list[dict] = []
        for idx, (sid, sname, rid, stype, status) in enumerate(_STORE_MASTER, start=1):
            rows.append({
                "store_key": idx,
                "store_id": sid,
                "store_name": sname,
                "region_id": rid,
                "store_type": stype,
                "status": status,
                "eff_start_date": today,
                "eff_end_date": date.fromisoformat(_END_OF_TIME),
                "is_current": True,
                "etl_time": etl_now,
            })
        result = spark.createDataFrame(rows, DIM_STORE_SCHEMA)
        out = DWD_DIR / "dim_store"
        result.write.mode("overwrite").parquet(str(out))
        logger.info("[dim_store] first load: %d rows -> %s", len(rows), out)
        return result

    existing_current = existing.filter(F.col("is_current") == True)
    joined = (
        existing_current.alias("old")
        .join(incoming.alias("new"), F.col("old.store_id") == F.col("new.store_id"), "full_outer")
        .select(
            F.coalesce(F.col("old.store_id"), F.col("new.store_id")).alias("store_id"),
            F.col("old.store_key"),
            F.col("old.store_name").alias("old_name"),
            F.col("new.store_name").alias("new_name"),
            F.col("old.region_id").alias("old_region"),
            F.col("new.region_id").alias("new_region"),
            F.col("old.store_type").alias("old_type"),
            F.col("new.store_type").alias("new_type"),
            F.col("old.status").alias("old_status"),
            F.col("new.status").alias("new_status"),
        )
    )

    classified = joined.withColumn(
        "row_type",
        F.when(F.col("store_key").isNull(), F.lit("new_insert"))
         .when(
             F.col("new_name").eqNullSafe(F.col("old_name"))
             & F.col("new_region").eqNullSafe(F.col("old_region"))
             & F.col("new_type").eqNullSafe(F.col("old_type"))
             & F.col("new_status").eqNullSafe(F.col("old_status")),
             F.lit("unchanged"),
         )
         .otherwise(F.lit("changed")),
    )

    unchanged = existing.join(
        classified.filter(F.col("row_type") == "unchanged").select("store_id"),
        on="store_id", how="inner",
    ).select("store_key", "store_id", "store_name", "region_id", "store_type",
              "status", "eff_start_date", "eff_end_date", "is_current", "etl_time")

    closed_old = (
        existing.join(
            classified.filter(F.col("row_type") == "changed").select("store_id"),
            on="store_id", how="inner",
        )
        .filter(F.col("is_current") == True)
        .select(
            "store_key", "store_id", "store_name", "region_id", "store_type",
            "status", "eff_start_date",
            F.lit(yesterday).cast(DateType()).alias("eff_end_date"),
            F.lit(False).alias("is_current"),
            F.current_timestamp().alias("etl_time"),
        )
    )

    max_existing_key = existing.agg(F.max("store_key")).collect()[0][0] or 0
    new_rows = classified.filter(F.col("row_type").isin("changed", "new_insert"))
    new_rows_pd = new_rows.toPandas()
    insert_rows: list[dict] = []
    next_key = int(max_existing_key) + 1
    for _, row in new_rows_pd.iterrows():
        insert_rows.append({
            "store_key": next_key,
            "store_id": int(row["store_id"]),
            "store_name": row.get("new_name") or row.get("old_name"),
            "region_id": int(row["new_region"]) if row.get("new_region") is not None
                         else (int(row["old_region"]) if row.get("old_region") is not None else None),
            "store_type": row.get("new_type") or row.get("old_type"),
            "status": row.get("new_status") or row.get("old_status"),
            "eff_start_date": today,
            "eff_end_date": date.fromisoformat(_END_OF_TIME),
            "is_current": True,
            "etl_time": etl_now,
        })
        next_key += 1

    new_inserts = spark.createDataFrame(insert_rows, DIM_STORE_SCHEMA)
    result = unchanged.unionByName(closed_old).unionByName(new_inserts)
    out = DWD_DIR / "dim_store"
    result.write.mode("overwrite").parquet(str(out))
    logger.info("[dim_store] SCD2 merge -> %s", out)
    return result
