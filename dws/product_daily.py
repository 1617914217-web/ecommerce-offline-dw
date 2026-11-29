"""DWS product daily - one row per product_id + dt.

Granularity: product_id + dt.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd
import numpy as np

from config import DWD_DIR, DWS_DIR

import logging
logger = logging.getLogger(__name__)


def build(dt: str | None = None) -> pd.DataFrame:
    """Build DWS product daily aggregates."""
    if dt is None:
        dt = datetime.now().strftime("%Y-%m-%d")

    order_df = _read_partition(DWD_DIR / "dwd_order_detail", dt)
    refund_df = _read_partition(DWD_DIR / "dwd_refund", dt)

    if order_df.empty:
        return pd.DataFrame()

    valid_orders = order_df[order_df["order_status"] != "cancelled"]
    prod_order = valid_orders.groupby("product_id", as_index=False).agg(
        order_count=("order_id", "nunique"),
        order_quantity=("quantity", "sum"),
        order_amount=("item_amount", "sum"),
    )

    prod_refund = pd.DataFrame(columns=["product_id", "refund_count", "refund_amount"])
    if not refund_df.empty:
        completed_refund = refund_df[refund_df["refund_status"] == "completed"]
        refund_with_product = completed_refund.merge(
            order_df[["order_item_id", "product_id"]].drop_duplicates(),
            on="order_item_id", how="left",
        )
        prod_refund = refund_with_product.groupby("product_id", as_index=False).agg(
            refund_count=("refund_id", "nunique"),
            refund_amount=("refund_amount", "sum"),
        )

    result = prod_order.merge(prod_refund, on="product_id", how="left").fillna(0)
    result = result[result["order_count"] > 0]

    result["dt"] = dt
    result["etl_time"] = pd.Timestamp.now()

    result = result[["dt", "product_id", "order_count", "order_quantity",
                     "order_amount", "refund_count", "refund_amount", "etl_time"]]

    out = DWS_DIR / "dws_product_daily"
    out.mkdir(parents=True, exist_ok=True)
    result.to_parquet(out, partition_cols=["dt"], engine="pyarrow", compression="snappy")
    return result


def _read_partition(path, dt):
    if not list(path.glob("*.parquet")) and not list(path.glob("dt=*")):
        return pd.DataFrame()
    try:
        return pd.read_parquet(path, filters=[("dt", "==", dt)])
    except Exception:
        return pd.DataFrame()


build_product_daily = build
build_dws_product_daily = build
