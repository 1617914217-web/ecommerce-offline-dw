"""ADS daily payment conversion rate.

Metric: payment_conversion_rate = paying_users / ordering_users.
- ordering_users: distinct users with orders on dt (by order_time).
- paying_users: distinct users with payment_status='success' on dt (by payment_time).
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd

from config import DWD_DIR, ADS_DIR

import logging
logger = logging.getLogger(__name__)


def build(dt: str | None = None) -> pd.DataFrame:
    """Build daily payment conversion rate."""
    if dt is None:
        dt = datetime.now().strftime("%Y-%m-%d")

    order_df = _read_partition(DWD_DIR / "dwd_order_detail", dt)
    pay_df = _read_partition(DWD_DIR / "dwd_payment", dt)

    dt_date = pd.Timestamp(dt).date()

    ordering_users = 0
    if not order_df.empty:
        day_orders = order_df[pd.to_datetime(order_df["order_time"]).dt.date == dt_date]
        ordering_users = day_orders["user_id"].nunique()

    paying_users = 0
    if not pay_df.empty:
        day_pay = pay_df[
            (pay_df["payment_status"] == "success") &
            (pd.to_datetime(pay_df["payment_time"]).dt.date == dt_date)
        ]
        paying_users = day_pay["user_id"].nunique()

    conversion_rate = round(paying_users / ordering_users, 4) if ordering_users > 0 else 0.0

    result = pd.DataFrame([{
        "dt": dt,
        "order_user_count": int(ordering_users),
        "payment_user_count": int(paying_users),
        "conversion_rate": conversion_rate,
        "etl_time": pd.Timestamp.now(),
    }])

    out = ADS_DIR / "ads_payment_conversion"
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


build_payment_conversion = build
build_ads_payment_conversion = build
