"""DWD refund fact table.

Granularity: one row per refund_id.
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
    """Build dwd_refund from ODS refund."""
    if date_str is None:
        date_str = datetime.now().strftime("%Y-%m-%d")

    raw = _read_ods(ODS_DIR / "od_refund")

    if raw.empty:
        logger.error("[dwd_refund] ODS not found")
        return pd.DataFrame()

    if "ingest_time" in raw.columns:
        raw = raw.sort_values("ingest_time", ascending=False)
    raw = raw.drop_duplicates(subset=["refund_id"], keep="first").reset_index(drop=True)

    result = pd.DataFrame()
    result["refund_detail_id"] = range(1, len(raw) + 1)
    result["refund_id"] = raw["refund_id"]
    result["order_id"] = raw["order_id"]
    result["order_item_id"] = raw["order_item_id"]
    result["user_id"] = raw["user_id"]
    result["refund_amount"] = raw["refund_amount"]
    result["refund_reason"] = raw["refund_reason"]
    result["refund_status"] = raw["refund_status"]
    result["apply_time"] = pd.to_datetime(raw["apply_time"])
    result["complete_time"] = pd.to_datetime(raw["complete_time"])
    result["date_key"] = pd.to_datetime(raw["apply_time"]).dt.strftime("%Y%m%d").astype(int)
    result["batch_id"] = raw["batch_id"]
    result["dt"] = raw["dt"] = date_str  # override ODS load date with business date
    result["etl_time"] = pd.Timestamp.now()

    out = DWD_DIR / "dwd_refund"
    out.mkdir(parents=True, exist_ok=True)
    result.to_parquet(out, partition_cols=["dt"], engine="pyarrow", compression="snappy")
    logger.info("[dwd] dwd_refund: %d rows -> %s", len(result), out)
    return result


build_dwd_refund = build
