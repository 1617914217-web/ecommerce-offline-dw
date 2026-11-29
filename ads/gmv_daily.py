"""ADS daily GMV report.

Metric: GMV = sum(item_amount) for orders with order_status != 'cancelled'.
Does NOT deduct refunds. Does NOT exclude discounts (item_amount is net).
Output: one row per dt.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd
import numpy as np

from config import DWD_DIR, ADS_DIR

import logging
logger = logging.getLogger(__name__)


def build(dt: str | None = None) -> pd.DataFrame:
    """Build daily GMV."""
    if dt is None:
        dt = datetime.now().strftime("%Y-%m-%d")

    order_df = _read_partition(DWD_DIR / "dwd_order_detail", dt)

    if order_df.empty:
        result = pd.DataFrame([{"dt": dt, "gmv": 0.0, "order_count": 0, "order_user_count": 0}])
    else:
        valid = order_df[order_df["order_status"] != "cancelled"]
        gmv = valid["item_amount"].sum()
        order_count = valid["order_id"].nunique()
        order_user_count = valid["user_id"].nunique()
        result = pd.DataFrame([{
            "dt": dt,
            "gmv": round(float(gmv), 2),
            "order_count": int(order_count),
            "order_user_count": int(order_user_count),
        }])

    result["etl_time"] = pd.Timestamp.now()
    result = result[["dt", "gmv", "order_count", "order_user_count", "etl_time"]]

    out = ADS_DIR / "ads_gmv_daily"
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


build_gmv_daily = build
build_ads_gmv_daily = build
