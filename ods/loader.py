"""ODSLoader: reads CDC batches from simulator, deduplicates, writes ODS partitioned by dt.

ODS 层保留源数据形态，增加 ingest_time、source、batch_id 等采集字段，
不在此层修改业务含义。
"""
from __future__ import annotations

import logging
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from config import DATA_DIR, ODS_DIR

logger = logging.getLogger(__name__)

_BUSINESS_TABLES = [
    "od_order", "od_order_item", "od_payment", "od_refund", "od_logistics",
]

_TABLE_KEYS: dict[str, str] = {
    "od_order": "order_id",
    "od_order_item": "order_item_id",
    "od_payment": "payment_id",
    "od_refund": "refund_id",
    "od_logistics": "logistics_id",
}


class ODSLoader:
    """Load CDC batches into the Operational Data Store.

    Usage:
        loader = ODSLoader()
        loader.load_all()
    """

    def load_all(self) -> int:
        cdc_base = DATA_DIR / "cdc_batches"
        if not cdc_base.exists():
            logger.warning("[ods] CDC batch directory not found at %s", cdc_base)
            return 0

        total_rows = 0
        for tbl in _BUSINESS_TABLES:
            rows = self._load_table(tbl, cdc_base)
            total_rows += rows

        logger.info("[ods] ODS load complete: %d rows across %d tables", total_rows, len(_BUSINESS_TABLES))
        return total_rows

    def _load_table(self, table_name: str, cdc_base: Path) -> int:
        tbl_dir = cdc_base / table_name
        if not tbl_dir.exists():
            logger.warning("[ods] %s: no CDC batches at %s", table_name, tbl_dir)
            return 0

        batch_dirs = sorted(tbl_dir.glob("batch_*"))
        if not batch_dirs:
            logger.warning("[ods] %s: no batch directories", table_name)
            return 0

        logger.info("[ods] %s: reading %d batch directories", table_name, len(batch_dirs))

        dfs: list[pd.DataFrame] = []
        for bdir in batch_dirs:
            parquet_files = list(bdir.glob("*.parquet"))
            if not parquet_files:
                continue
            try:
                batch_df = pd.read_parquet(bdir)
                dfs.append(batch_df)
            except Exception as e:
                logger.warning("[ods] %s: failed to read %s: %s", table_name, bdir, e)

        if not dfs:
            return 0

        raw = pd.concat(dfs, ignore_index=True)
        today_str = datetime.now().strftime("%Y-%m-%d")

        if "ingest_time" not in raw.columns:
            raw["ingest_time"] = pd.Timestamp.now()
        if "source" not in raw.columns:
            raw["source"] = "cdc_simulator"
        if "op_type" not in raw.columns:
            raw["op_type"] = "insert"
        if "batch_id" not in raw.columns:
            raw["batch_id"] = "unknown"
        raw["dt"] = today_str

        key_col = _TABLE_KEYS.get(table_name)
        if key_col and key_col in raw.columns:
            null_count = raw[key_col].isna().sum()
            if null_count > 0:
                logger.warning(
                    "[ods] %s: %d rows with null %s -- excluded",
                    table_name, null_count, key_col,
                )
                raw = raw.dropna(subset=[key_col])

            op_priority = {"insert": 1, "update": 2, "delete": 3}
            raw["_op_rank"] = raw["op_type"].map(op_priority).fillna(4).astype(int)
            raw["_time_sort"] = pd.to_datetime(raw.get("ingest_time", pd.Timestamp.now()))

            raw = raw.sort_values(
                [key_col, "batch_id", "_time_sort", "_op_rank"],
                ascending=[True, True, False, True],
            )
            raw = raw.drop_duplicates(subset=[key_col, "batch_id"], keep="first")
            raw = raw.drop(columns=["_op_rank", "_time_sort"])

        out_path = ODS_DIR / table_name
        out_path.mkdir(parents=True, exist_ok=True)
        raw.to_parquet(out_path, partition_cols=["dt"], engine="pyarrow", compression="snappy")

        logger.info("[ods] %s: %d rows -> %s", table_name, len(raw), out_path)
        return len(raw)
