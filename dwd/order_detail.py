"""DWD order detail fact table.

Granularity: one row per order_item_id (one product line in one order).
Joins od_order_item with od_order to bring order-level context.
"""
from __future__ import annotations

import logging
from datetime import datetime

import pandas as pd
import pyarrow.parquet as pq

from config import DWD_DIR, ODS_DIR

logger = logging.getLogger(__name__)


def _read_ods(table_path):
    """Read a partitioned Parquet dataset from the ODS directory."""
    if not table_path.exists() or not list(table_path.glob("dt=*")):
        return pd.DataFrame()
    return pq.read_table(str(table_path)).to_pandas()


def build(date_str: str | None = None) -> pd.DataFrame:
    """Build dwd_order_detail from ODS order and order_item."""
    if date_str is None:
        date_str = datetime.now().strftime("%Y-%m-%d")

    orders = _read_ods(ODS_DIR / "od_order")
    items = _read_ods(ODS_DIR / "od_order_item")

    if orders.empty:
        logger.error("[dwd_order_detail] ODS od_order not found")
        return pd.DataFrame()
    if items.empty:
        logger.error("[dwd_order_detail] ODS od_order_item not found")
        return pd.DataFrame()

    # Dedup items by order_item_id
    if "ingest_time" in items.columns:
        items = items.sort_values("ingest_time", ascending=False)
    items = items.drop_duplicates(subset=["order_item_id"], keep="first").reset_index(drop=True)

    # Dedup orders by order_id
    if "ingest_time" in orders.columns:
        orders = orders.sort_values("ingest_time", ascending=False)
    orders = orders.drop_duplicates(subset=["order_id"], keep="first").reset_index(drop=True)

    # Join items with orders
    joined = items.merge(
        orders.add_prefix("o_"),
        left_on="order_id",
        right_on="o_order_id",
        how="left",
    )

    result = pd.DataFrame()
    result["order_detail_id"] = range(1, len(joined) + 1)
    result["order_id"] = joined["order_id"]
    result["order_item_id"] = joined["order_item_id"]
    result["user_id"] = joined["o_user_id"]
    result["product_id"] = joined["product_id"]
    result["store_id"] = joined["o_store_id"]
    result["channel_id"] = joined["o_channel_id"]
    result["date_key"] = pd.to_datetime(joined["o_order_time"]).dt.strftime("%Y%m%d").astype(int)
    result["order_time"] = pd.to_datetime(joined["o_order_time"])
    result["quantity"] = joined["quantity"]
    result["unit_price"] = joined["unit_price"]
    result["original_price"] = joined["original_price"]
    result["discount_amount"] = joined["discount_amount"]
    result["item_amount"] = joined["item_amount"]
    result["order_total_amount"] = joined["o_total_amount"]
    result["order_actual_amount"] = joined["o_actual_amount"]
    result["order_status"] = joined["o_order_status"]
    result["batch_id"] = joined["batch_id"]
    result["dt"] = joined["dt"] = date_str  # override ODS load date with business date
    result["etl_time"] = pd.Timestamp.now()

    out = DWD_DIR / "dwd_order_detail"
    out.mkdir(parents=True, exist_ok=True)
    result.to_parquet(out, partition_cols=["dt"], engine="pyarrow", compression="snappy")
    logger.info("[dwd] dwd_order_detail: %d rows -> %s", len(result), out)
    return result


build_dwd_order_detail = build
