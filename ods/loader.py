"""ODSLoader: reads CDC batches and writes deduplicated ODS Parquet tables."""
from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import Window

from config import DATA_DIR, ODS_DIR
from .schemas import ODS_BEHAVIOR_LOG, ODS_SCHEMAS

logger = logging.getLogger(__name__)

_TABLE_KEYS: dict[str, str | list[str]] = {
    "ods_order": "order_id",
    "ods_order_item": "order_item_id",
    "ods_payment": "payment_id",
    "ods_refund": "refund_id",
    "ods_logistics": "logistics_id",
    "ods_user": "user_id",
    "ods_behavior_log": "event_id",
}


class ODSLoader:
    """Load CDC batches into the Operational Data Store.

    Usage::

        spark = get_spark_session()
        loader = ODSLoader()
        loader.load_all(spark)
    """

    def __init__(self) -> None:
        self._loaded: set[str] = set()

    # ------------------------------------------------------------------
    # single-table load
    # ------------------------------------------------------------------

    def load_table(
        self, spark: SparkSession, table_name: str, date_str: str | None = None
    ) -> DataFrame | None:
        """Load a single ODS table from CDC batches, deduplicate, and persist.

        Args:
            spark: active session.
            table_name: e.g. "ods_order", "ods_payment", ...
            date_str: partition key (YYYY-MM-DD). Defaults to today.

        Returns the written DataFrame, or None if no batches found.
        """
        if date_str is None:
            date_str = datetime.now().strftime("%Y-%m-%d")

        source_table = table_name.replace("ods_", "")
        cdc_dir = DATA_DIR / "cdc_batches" / source_table
        if not cdc_dir.exists():
            logger.warning("[ods] %s: no CDC batches at %s", table_name, cdc_dir)
            return None

        batch_dirs = sorted(cdc_dir.glob("batch_*"))
        if not batch_dirs:
            logger.warning("[ods] %s: empty batch directory", table_name)
            return None

        # read and union all batches
        dfs: list[DataFrame] = []
        for bdir in batch_dirs:
            parquet_files = list(bdir.glob("*.parquet"))
            if not parquet_files:
                continue
            df = spark.read.parquet(str(bdir))
            dfs.append(df)

        if not dfs:
            logger.warning("[ods] %s: no parquet files in batches", table_name)
            return None

        raw = dfs[0]
        for df in dfs[1:]:
            raw = raw.unionByName(df, allowMissingColumns=True)

        # add metadata columns
        enriched = (
            raw
            .withColumn("ingest_time", F.current_timestamp())
            .withColumn("source", F.lit("cdc_simulator"))
            .withColumn("batch_id", F.col("cdc_source_batch"))
            .withColumn("dt", F.lit(date_str))
        )
        # ensure op_type exists (cdc_simulator adds it; behavior_log may not)
        if "op_type" not in enriched.columns:
            enriched = enriched.withColumn("op_type", F.lit("insert"))

        # deduplicate: for each business key + batch_id, keep the latest row
        key = _TABLE_KEYS.get(table_name, _TABLE_KEYS["ods_order"])
        key_cols = [key] if isinstance(key, str) else list(key)

        # filter null business keys, emit warning
        null_count = enriched.filter(
            F.greatest(*[F.col(c).isNull().cast("int") for c in key_cols]) > 0
        ).count()
        if null_count > 0:
            logger.warning(
                "[ods] %s: %d rows with null business key — excluded",
                table_name, null_count,
            )
        enriched = enriched.dropna(subset=key_cols)

        # op_type priority: insert(1) > update(2) > delete(3)
        op_rank = (
            F.when(F.col("op_type") == "insert", 1)
             .when(F.col("op_type") == "update", 2)
             .when(F.col("op_type") == "delete", 3)
             .otherwise(4)
        )

        win = Window.partitionBy(key_cols + ["batch_id"]).orderBy(
            F.col("cdc_timestamp").desc_nulls_last(),
            op_rank.asc(),
        )
        deduped = (
            enriched
            .withColumn("_rn", F.row_number().over(win))
            .filter(F.col("_rn") == 1)
            .drop("_rn")
            .drop("cdc_source_batch", "cdc_timestamp")
        )

        # write partitioned by dt
        out_path = ODS_DIR / table_name
        deduped.write.mode("overwrite").partitionBy("dt").parquet(str(out_path))

        self._loaded.add(table_name)
        logger.info(
            "[ods] %s: %d rows written to %s",
            table_name, deduped.count(), out_path,
        )
        return deduped

    # ------------------------------------------------------------------
    # behavior log (JSONL -> Parquet)
    # ------------------------------------------------------------------

    def load_behavior_log(self, spark: SparkSession, date_str: str | None = None) -> DataFrame | None:
        """Load behavior logs from the daily JSONL file into ODS."""
        if date_str is None:
            date_str = datetime.now().strftime("%Y-%m-%d")

        jsonl_path = DATA_DIR / date_str / "behavior_logs.jsonl"
        if not jsonl_path.exists():
            logger.warning("[ods] behavior_log: file not found at %s", jsonl_path)
            return None

        df = spark.read.json(str(jsonl_path), schema=ODS_BEHAVIOR_LOG)
        enriched = (
            df
            .withColumn("ingest_time", F.current_timestamp())
            .withColumn("source", F.lit("behavior_log_file"))
            .withColumn("batch_id", F.lit(f"bh_{date_str}"))
            .withColumn("op_type", F.lit("insert"))
            .withColumn("dt", F.lit(date_str))
        )

        out_path = ODS_DIR / "ods_behavior_log"
        enriched.write.mode("overwrite").partitionBy("dt").parquet(str(out_path))

        self._loaded.add("ods_behavior_log")
        logger.info("[ods] ods_behavior_log: %d events written", enriched.count())
        return enriched

    # ------------------------------------------------------------------
    # load-all orchestrator
    # ------------------------------------------------------------------

    def load_all(self, spark: SparkSession, date_str: str | None = None) -> dict[str, int]:
        """Run the full ODS pipeline: business tables + behavior log.

        Returns {table_name: row_count}.  Skips tables whose CDC batches are
        missing (a warning is logged).
        """
        if date_str is None:
            date_str = datetime.now().strftime("%Y-%m-%d")

        results: dict[str, int] = {}
        tables = [
            "ods_order", "ods_order_item", "ods_payment",
            "ods_refund", "ods_logistics", "ods_user",
        ]
        for tbl in tables:
            df = self.load_table(spark, tbl, date_str)
            results[tbl] = df.count() if df is not None else 0

        # behavior log is a special case
        bh_df = self.load_behavior_log(spark, date_str)
        results["ods_behavior_log"] = bh_df.count() if bh_df is not None else 0

        return results
