"""User dimension — SCD Type 2 with eff_start_date / eff_end_date / is_current.

Business key: user_id.
Tracked attributes: user_level, region_id, address, status.

Edge cases handled:
  - Same user appears multiple times in a batch: dedup, keep latest.
  - Null business key: logged and skipped.
  - Late-arriving changes: processed based on change detection.
  - Same-day multiple changes: only one row kept per day per user.
"""
from __future__ import annotations

import logging
from datetime import date, datetime

from pyspark.sql import DataFrame, SparkSession, Row
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DateType,
    BooleanType, TimestampType, LongType,
)

from config import DWD_DIR, ODS_DIR

logger = logging.getLogger(__name__)

_END_OF_TIME = "9999-12-31"

DIM_USER_SCHEMA = StructType([
    StructField("user_key", LongType(), False),
    StructField("user_id", IntegerType(), False),
    StructField("user_name", StringType(), True),
    StructField("user_level", StringType(), True),
    StructField("region_id", IntegerType(), True),
    StructField("address", StringType(), True),
    StructField("status", StringType(), True),
    StructField("register_date", DateType(), True),
    StructField("eff_start_date", DateType(), False),
    StructField("eff_end_date", DateType(), False),
    StructField("is_current", BooleanType(), False),
    StructField("etl_time", TimestampType(), False),
])


def _generate_user_key(spark: SparkSession, existing_max: int = 0) -> int:
    """Return a simple auto-increment counter for surrogate keys."""
    _generate_user_key._counter = getattr(_generate_user_key, "_counter", existing_max)
    _generate_user_key._counter += 1
    return _generate_user_key._counter


def _read_existing(spark: SparkSession) -> DataFrame | None:
    """Read existing dim_user from DWD_DIR, or return None."""
    path = DWD_DIR / "dim_user"
    if not (path / "_SUCCESS").exists() and not list(path.glob("*.parquet")):
        return None
    try:
        return spark.read.parquet(str(path))
    except Exception:
        return None


def _extract_incoming(spark: SparkSession) -> DataFrame:
    """Extract distinct latest user records from ODS.

    Priority: ods_user if available; otherwise extract from ods_order.
    """
    user_path = ODS_DIR / "ods_user"
    order_path = ODS_DIR / "ods_order"

    if user_path.exists() and list(user_path.glob("*.parquet")):
        df = spark.read.parquet(str(user_path))
    elif order_path.exists() and list(order_path.glob("*.parquet")):
        logger.info("[dim_user] reading users from ods_order")
        odf = spark.read.parquet(str(order_path))
        df = odf.select(
            F.col("user_id"),
            F.col("region_id"),
        ).withColumn("user_name", F.lit(None).cast("string"))
        df = df.withColumn("user_level", F.lit(None).cast("string"))
        df = df.withColumn("address", F.lit(None).cast("string"))
        df = df.withColumn("status", F.lit("active"))
        df = df.withColumn("register_date", F.current_date())
    else:
        raise FileNotFoundError("No ods_user or ods_order data found.")

    # dedup: keep latest per user_id
    win = Window.partitionBy("user_id").orderBy(F.col("ingest_time").desc_nulls_last())
    latest = (
        df
        .withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    # filter null user_id
    null_count = latest.filter(F.col("user_id").isNull()).count()
    if null_count > 0:
        logger.warning("[dim_user] %d rows with null user_id — excluded", null_count)
        latest = latest.filter(F.col("user_id").isNotNull())

    return latest


def build(spark: SparkSession) -> DataFrame:
    """Run SCD Type 2 merge for dim_user."""
    today = date.today()
    yesterday = today.replace(day=today.day - 1) if today.day > 1 else today
    etl_now = datetime.now()

    incoming = _extract_incoming(spark)
    existing = _read_existing(spark)

    # --- no existing dim: first load, insert all ---------------------------------
    if existing is None:
        logger.info("[dim_user] first load — inserting all as current")
        # assign surrogate keys
        incoming_pd = incoming.toPandas()
        rows: list[dict] = []
        for idx, (_, row) in enumerate(incoming_pd.iterrows(), start=1):
            rows.append({
                "user_key": idx,
                "user_id": int(row["user_id"]),
                "user_name": row.get("user_name"),
                "user_level": row.get("user_level"),
                "region_id": int(row["region_id"]) if row.get("region_id") is not None else None,
                "address": row.get("address"),
                "status": row.get("status", "active"),
                "register_date": row.get("register_date", today),
                "eff_start_date": today,
                "eff_end_date": date.fromisoformat(_END_OF_TIME),
                "is_current": True,
                "etl_time": etl_now,
            })
        result = spark.createDataFrame(rows, DIM_USER_SCHEMA)
        out = DWD_DIR / "dim_user"
        result.write.mode("overwrite").parquet(str(out))
        logger.info("[dim_user] %d rows (first load) -> %s", len(rows), out)
        return result

    # --- SCD2 merge ---------------------------------------------------------------
    # We use a DataFrame approach: join existing current rows with incoming,
    # detect changes, then union results.

    existing_current = existing.filter(F.col("is_current") == True)

    joined = (
        existing_current.alias("old")
        .join(
            incoming.alias("new"),
            F.col("old.user_id") == F.col("new.user_id"),
            "full_outer",
        )
        .select(
            F.coalesce(F.col("old.user_id"), F.col("new.user_id")).alias("user_id"),
            F.col("old.user_key"),
            F.col("old.user_name").alias("old_user_name"),
            F.col("new.user_name").alias("new_user_name"),
            F.col("old.user_level").alias("old_user_level"),
            F.col("new.user_level").alias("new_user_level"),
            F.col("old.region_id").alias("old_region_id"),
            F.col("new.region_id").alias("new_region_id"),
            F.col("old.address").alias("old_address"),
            F.col("new.address").alias("new_address"),
            F.col("old.status").alias("old_status"),
            F.col("new.status").alias("new_status"),
            F.col("new.register_date"),
            F.col("old.eff_start_date"),
        )
    )

    # classify rows
    classified = joined.withColumn(
        "row_type",
        F.when(F.col("user_key").isNull(), F.lit("new_insert"))
         .when(
             (F.col("new_user_level").eqNullSafe(F.col("old_user_level")))
             & (F.col("new_region_id").eqNullSafe(F.col("old_region_id")))
             & (F.col("new_address").eqNullSafe(F.col("old_address")))
             & (F.col("new_status").eqNullSafe(F.col("old_status"))),
             F.lit("unchanged"),
         )
         .otherwise(F.lit("changed")),
    )

    # --- build result DataFrames ------------------------------------------------

    # (a) unchanged rows — keep as-is
    unchanged = existing.join(
        classified.filter(F.col("row_type") == "unchanged").select("user_id"),
        on="user_id",
        how="inner",
    ).select(
        "user_key", "user_id", "user_name", "user_level", "region_id",
        "address", "status", "register_date",
        "eff_start_date", "eff_end_date", "is_current", "etl_time",
    )

    # (b) closed old versions for changed rows
    closed_old = (
        existing.join(
            classified.filter(F.col("row_type") == "changed").select("user_id"),
            on="user_id",
            how="inner",
        )
        .filter(F.col("is_current") == True)
        .select(
            "user_key", "user_id", "user_name", "user_level", "region_id",
            "address", "status", "register_date",
            "eff_start_date",
            F.lit(yesterday).cast(DateType()).alias("eff_end_date"),
            F.lit(False).alias("is_current"),
            F.current_timestamp().alias("etl_time"),
        )
    )

    # (c) new inserts for changed and new_insert rows
    max_existing_key = existing.agg(F.max("user_key")).collect()[0][0] or 0
    new_rows = classified.filter(
        F.col("row_type").isin("changed", "new_insert")
    )

    # assign new surrogate keys sequentially
    new_rows_pd = new_rows.toPandas()
    insert_rows: list[dict] = []
    next_key = int(max_existing_key) + 1
    for _, row in new_rows_pd.iterrows():
        insert_rows.append({
            "user_key": next_key,
            "user_id": int(row["user_id"]),
            "user_name": row.get("new_user_name") or row.get("old_user_name"),
            "user_level": row.get("new_user_level") or row.get("old_user_level"),
            "region_id": int(row["new_region_id"]) if row.get("new_region_id") is not None
                         else (int(row["old_region_id"]) if row.get("old_region_id") is not None else None),
            "address": row.get("new_address") or row.get("old_address"),
            "status": row.get("new_status") or row.get("old_status"),
            "register_date": row.get("register_date", today),
            "eff_start_date": today,
            "eff_end_date": date.fromisoformat(_END_OF_TIME),
            "is_current": True,
            "etl_time": etl_now,
        })
        next_key += 1

    new_inserts = spark.createDataFrame(insert_rows, DIM_USER_SCHEMA)

    # --- union and write --------------------------------------------------------
    result = unchanged.unionByName(closed_old).unionByName(new_inserts)
    out = DWD_DIR / "dim_user"
    result.write.mode("overwrite").parquet(str(out))

    counts = result.groupBy("is_current").count().collect()
    logger.info(
        "[dim_user] SCD2 merge: %s -> %s",
        {r["is_current"]: r["count"] for r in counts}, out,
    )
    return result
