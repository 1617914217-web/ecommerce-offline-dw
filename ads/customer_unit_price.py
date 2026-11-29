"""ADS daily customer unit price (average transaction value).

Metric: unit_price = successful_payment_amount / paying_users.
Unit price is non-additive; cannot be summed across days.
"""
from __future__ import annotations

from datetime import datetime

import pandas as pd

from config import DWD_DIR, ADS_DIR

import logging
logger = logging.getLogger(__name__)


def build(dt: str | None = None) -> pd.DataFrame:
    """Build daily customer unit price."""
    if dt is None:
        dt = datetime.now().strftime("%Y-%m-%d")

    pay_df = _read_partition(DWD_DIR / "dwd_payment", dt)

    dt_date = pd.Timestamp(dt).date()

    payment_amount = 0.0
    payment_user_count = 0
    if not pay_df.empty:
        day_pay = pay_df[
            (pay_df["payment_status"] == "success") &
            (pd.to_datetime(pay_df["payment_time"]).dt.date == dt_date)
        ]
        payment_amount = day_pay["payment_amount"].sum()
        payment_user_count = day_pay["user_id"].nunique()

    unit_price = round(payment_amount / payment_user_count, 2) if payment_user_count > 0 else 0.0

    result = pd.DataFrame([{
        "dt": dt,
        "payment_amount": round(float(payment_amount), 2),
        "payment_user_count": int(payment_user_count),
        "unit_price": unit_price,
        "etl_time": pd.Timestamp.now(),
    }])

    out = ADS_DIR / "ads_customer_unit_price"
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


build_customer_unit_price = build
build_ads_customer_unit_price = build
