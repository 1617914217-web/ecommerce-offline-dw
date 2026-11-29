"""DWD logistics fact table.

Granularity: one row per logistics event (per logistics_node per order).
"""
from __future__ import annotations

import logging
from datetime import datetime

import pandas as pd
import pyarrow.parquet as pq

from config import DWD_DIR, ODS_DIR

logger = logging.getLogger(__name__)


def _read_ods(table_path):
    if not table_path.exists() or not list(table_path.glob("dt=*")):
        return pd.DataFrame()
    return pq.read_table(str(table_path)).to_pandas()


def build(date_str: str | None = None) -> pd.DataFrame:
    """Build dwd_logistics from ODS logistics."""
    if date_str is None:
        date_str = datetime.now().strftime("%Y-%m-%d")

    raw = _read_ods(ODS_DIR / "od_logistics")

    if raw.empty:
        logger.error("[dwd_logistics] ODS not found")
        return pd.DataFrame()

    if "ingest_time" in raw.columns:
        raw = raw.sort_values("ingest_time", ascending=False)
    raw = raw.drop_duplicates(subset=["logistics_id", "logistics_node"], keep="first").reset_index(drop=True)

    result = pd.DataFrame()
    result["logistics_detail_id"] = range(1, len(raw) + 1)
    result["logistics_id"] = raw["logistics_id"]
    result["order_id"] = raw["order_id"]
    result["user_id"] = raw["user_id"]
    result["logistics_node"] = raw["logistics_node"]
    result["logistics_status"] = raw["logistics_status"]
    result["carrier"] = raw["carrier"]
    result["tracking_no"] = raw["tracking_no"]
    result["node_time"] = pd.to_datetime(raw["node_time"])
    result["date_key"] = pd.to_datetime(raw["node_time"]).dt.strftime("%Y%m%d").astype(int)
    result["batch_id"] = raw["batch_id"]
    result["dt"] = raw["dt"] = date_str  # override ODS load date with business date
    result["etl_time"] = pd.Timestamp.now()

    out = DWD_DIR / "dwd_logistics"
    out.mkdir(parents=True, exist_ok=True)
    result.to_parquet(out, partition_cols=["dt"], engine="pyarrow", compression="snappy")
    logger.info("[dwd] dwd_logistics: %d rows -> %s", len(result), out)
    return result


build_dwd_logistics = build
