"""ADS daily shipment timeliness rate.

Metric: timeliness_rate = shipped_on_time_orders / should_ship_orders.
shipped_on_time: node_time - order_time <= 48 hours.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd

from config import DWD_DIR, ADS_DIR

import logging
logger = logging.getLogger(__name__)


def build(dt: str | None = None) -> pd.DataFrame:
    """Build daily shipment timeliness."""
    if dt is None:
        dt = datetime.now().strftime("%Y-%m-%d")

    order_df = _read_partition(DWD_DIR / "dwd_order_detail", dt)
    logistics_path = DWD_DIR / "dwd_logistics"

    if not list(logistics_path.glob("*.parquet")) and not list(logistics_path.glob("dt=*")):
        logistics_df = pd.DataFrame()
    else:
        logistics_df = pd.read_parquet(logistics_path)

    dt_date = pd.Timestamp(dt).date()

    if order_df.empty:
        result = pd.DataFrame([{
            "dt": dt, "should_ship_count": 0, "shipped_on_time_count": 0,
            "timeliness_rate": 0.0, "etl_time": pd.Timestamp.now(),
        }])
    else:
        should_ship = order_df[
            (order_df["order_status"] != "cancelled") &
            (pd.to_datetime(order_df["order_time"]).dt.date == dt_date)
        ][["order_id", "order_time"]].drop_duplicates()

        should_ship_count = len(should_ship)

        if should_ship_count == 0 or logistics_df.empty:
            result = pd.DataFrame([{
                "dt": dt, "should_ship_count": should_ship_count,
                "shipped_on_time_count": 0, "timeliness_rate": 0.0,
                "etl_time": pd.Timestamp.now(),
            }])
        else:
            shipped = logistics_df[logistics_df["logistics_node"] == "shipped"]
            merged = should_ship.merge(shipped, on="order_id", how="inner")
            merged["order_time_ts"] = pd.to_datetime(merged["order_time_x"] if "order_time_x" in merged.columns else merged["order_time"])
            merged["node_time_ts"] = pd.to_datetime(merged["node_time"])
            merged["hours_diff"] = (merged["node_time_ts"] - merged["order_time_ts"]).dt.total_seconds() / 3600
            shipped_on_time = merged[merged["hours_diff"] <= 48]["order_id"].nunique()
            timeliness_rate = round(shipped_on_time / should_ship_count, 4) if should_ship_count > 0 else 0.0

            result = pd.DataFrame([{
                "dt": dt,
                "should_ship_count": int(should_ship_count),
                "shipped_on_time_count": int(shipped_on_time),
                "timeliness_rate": timeliness_rate,
                "etl_time": pd.Timestamp.now(),
            }])

    out = ADS_DIR / "ads_shipment_timeliness"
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


build_shipment_timeliness = build
build_ads_shipment_timeliness = build
