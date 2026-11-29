"""DWS store daily - one row per store_id + dt.

Granularity: store_id + dt.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd
import numpy as np

from config import DWD_DIR, DWS_DIR

import logging
logger = logging.getLogger(__name__)


def build(dt: str | None = None) -> pd.DataFrame:
    """Build DWS store daily aggregates."""
    if dt is None:
        dt = datetime.now().strftime("%Y-%m-%d")

    order_df = _read_partition(DWD_DIR / "dwd_order_detail", dt)

    if order_df.empty:
        return pd.DataFrame()

    valid_orders = order_df[order_df["order_status"] != "cancelled"]
    store_agg = valid_orders.groupby("store_id", as_index=False).agg(
        order_count=("order_id", "nunique"),
        order_amount=("item_amount", "sum"),
        user_count=("user_id", "nunique"),
    )
    store_agg = store_agg[store_agg["store_id"].notna()]

    result = store_agg.copy()
    result["dt"] = dt
    result["etl_time"] = pd.Timestamp.now()

    result = result[["dt", "store_id", "order_count", "order_amount", "user_count", "etl_time"]]

    out = DWS_DIR / "dws_store_daily"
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


build_store_daily = build
build_dws_store_daily = build
