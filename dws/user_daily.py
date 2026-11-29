"""DWS user daily - one row per user_id + dt per day.

Granularity: user_id + dt.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd
import numpy as np

from config import DWD_DIR, DWS_DIR


def build(dt: str | None = None) -> pd.DataFrame:
    """Build DWS user daily aggregates."""
    if dt is None:
        dt = datetime.now().strftime("%Y-%m-%d")

    order_df = _read_partition(DWD_DIR / "dwd_order_detail", dt)
    pay_df = _read_partition(DWD_DIR / "dwd_payment", dt)
    refund_df = _read_partition(DWD_DIR / "dwd_refund", dt)

    if order_df.empty:
        logger.warning("[dws_user_daily] no order data for dt=%s", dt)
        return pd.DataFrame()

    # user orders (exclude cancelled)
    valid_orders = order_df[order_df["order_status"] != "cancelled"]
    user_order = valid_orders.groupby("user_id", as_index=False).agg(
        order_count=("order_id", "nunique"),
        order_amount=("item_amount", "sum"),
        first_order_time=("order_time", "min"),
        last_order_time=("order_time", "max"),
    )

    # user payments (success only)
    user_pay = pd.DataFrame(columns=["user_id", "payment_count", "payment_amount"])
    if not pay_df.empty:
        success_pay = pay_df[pay_df["payment_status"] == "success"]
        user_pay = success_pay.groupby("user_id", as_index=False).agg(
            payment_count=("payment_id", "nunique"),
            payment_amount=("payment_amount", "sum"),
        )

    # user refunds (completed only)
    user_refund = pd.DataFrame(columns=["user_id", "refund_count", "refund_amount"])
    if not refund_df.empty:
        completed_refund = refund_df[refund_df["refund_status"] == "completed"]
        user_refund = completed_refund.groupby("user_id", as_index=False).agg(
            refund_count=("refund_id", "nunique"),
            refund_amount=("refund_amount", "sum"),
        )

    # Merge all
    result = user_order.merge(user_pay, on="user_id", how="left")
    result = result.merge(user_refund, on="user_id", how="left")
    result = result.fillna(0)

    # Only users with orders
    result = result[result["order_count"] > 0]

    result["dt"] = dt
    result["etl_time"] = pd.Timestamp.now()

    result = result[["dt", "user_id", "order_count", "order_amount",
                     "payment_count", "payment_amount",
                     "refund_count", "refund_amount",
                     "first_order_time", "last_order_time", "etl_time"]]

    out = DWS_DIR / "dws_user_daily"
    out.mkdir(parents=True, exist_ok=True)
    result.to_parquet(out, partition_cols=["dt"], engine="pyarrow", compression="snappy")
    return result


def _read_partition(path, dt):
    """Read a single dt partition from a parquet directory."""
    import pyarrow.parquet as pq
    if not list(path.glob("*.parquet")) and not list(path.glob("dt=*")):
        return pd.DataFrame()
    try:
        return pd.read_parquet(path, filters=[("dt", "==", dt)])
    except Exception:
        return pd.DataFrame()


import logging
logger = logging.getLogger(__name__)

build_user_daily = build
build_dws_user_daily = build
