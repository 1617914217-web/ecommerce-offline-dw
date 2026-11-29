"""DWS region daily - one row per region_id + dt.

Granularity: region_id + dt.
Joins order_detail with dim_user (SCD2) using order_time to match
valid dimension version.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd
import numpy as np

from config import DWD_DIR, DWS_DIR

import logging
logger = logging.getLogger(__name__)


def build(dt: str | None = None) -> pd.DataFrame:
    """Build DWS region daily aggregates using SCD2-aware user dimension join."""
    if dt is None:
        dt = datetime.now().strftime("%Y-%m-%d")

    order_df = _read_partition(DWD_DIR / "dwd_order_detail", dt)

    if order_df.empty:
        return pd.DataFrame()

    user_dim_path = DWD_DIR / "dim_user"
    if not list(user_dim_path.glob("*.parquet")):
        logger.warning("[dws_region_daily] dim_user not found")
        return pd.DataFrame()

    user_dim = pd.read_parquet(user_dim_path)

    # SCD2-aware join: order_time must be within [eff_start_date, eff_end_date)
    valid_orders = order_df[order_df["order_status"] != "cancelled"].copy()
    valid_orders["order_time_dt"] = pd.to_datetime(valid_orders["order_time"]).dt.date

    user_dim["eff_start_date"] = pd.to_datetime(user_dim["eff_start_date"]).dt.date
    user_dim["eff_end_date"] = pd.to_datetime(user_dim["eff_end_date"]).dt.date

    # Merge on user_id then filter by effective date range
    merged = valid_orders.merge(
        user_dim[["user_id", "default_region_id", "eff_start_date", "eff_end_date"]],
        on="user_id", how="inner",
    )
    merged = merged[
        (merged["order_time_dt"] >= merged["eff_start_date"]) &
        (merged["order_time_dt"] < merged["eff_end_date"])
    ]

    region_agg = merged.groupby("default_region_id", as_index=False).agg(
        order_count=("order_id", "nunique"),
        order_amount=("item_amount", "sum"),
        user_count=("user_id", "nunique"),
    )
    region_agg = region_agg.rename(columns={"default_region_id": "region_id"})
    region_agg = region_agg[region_agg["region_id"].notna()]

    result = region_agg.copy()
    result["dt"] = dt
    result["etl_time"] = pd.Timestamp.now()

    result = result[["dt", "region_id", "order_count", "order_amount", "user_count", "etl_time"]]

    out = DWS_DIR / "dws_region_daily"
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


build_region_daily = build
build_dws_region_daily = build
