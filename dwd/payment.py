"""DWD payment fact table.

Granularity: one row per payment_id.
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
    """Build dwd_payment from ODS payment."""
    if date_str is None:
        date_str = datetime.now().strftime("%Y-%m-%d")

    raw = _read_ods(ODS_DIR / "od_payment")

    if raw.empty:
        logger.error("[dwd_payment] ODS not found")
        return pd.DataFrame()

    if "ingest_time" in raw.columns:
        raw = raw.sort_values("ingest_time", ascending=False)
    raw = raw.drop_duplicates(subset=["payment_id"], keep="first").reset_index(drop=True)

    result = pd.DataFrame()
    result["payment_detail_id"] = range(1, len(raw) + 1)
    result["payment_id"] = raw["payment_id"]
    result["order_id"] = raw["order_id"]
    result["user_id"] = raw["user_id"]
    result["payment_amount"] = raw["payment_amount"]
    result["payment_method"] = raw["payment_method"]
    result["payment_time"] = pd.to_datetime(raw["payment_time"])
    result["date_key"] = pd.to_datetime(raw["payment_time"]).dt.strftime("%Y%m%d").astype(int)
    result["payment_status"] = raw["payment_status"]
    result["batch_id"] = raw["batch_id"]
    result["dt"] = raw["dt"] = date_str  # override ODS load date with business date
    result["etl_time"] = pd.Timestamp.now()

    out = DWD_DIR / "dwd_payment"
    out.mkdir(parents=True, exist_ok=True)
    result.to_parquet(out, partition_cols=["dt"], engine="pyarrow", compression="snappy")
    logger.info("[dwd] dwd_payment: %d rows -> %s", len(result), out)
    return result


build_dwd_payment = build
